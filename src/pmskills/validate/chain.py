"""Checks of the raw log downloads against the Polygon node's block headers and receipts, for
`pmskills validate --deep`; they need the node's RPC (`config.POLYGON_RPC_URL`).

raw.py compares the files with the manifest the downloader wrote, so a unit written from an
eth_getLogs answer with too few logs passes there. These compare them with the chain. A key is a
(topic, contract) pair of a layer's source: an exchange's OrderFilled, a fee module's
FeeRefunded (`KEYS`, plus any other pair stored in the month).

- deep.blocks, per month (`YYYY-MM`, every layer's folder of the month at once, so each header is
  read once), unit by unit: the headers of the month's range are contiguous and each parentHash
  is the previous block's hash; every log's block hash and timestamp are its header's; every block
  with a log of a key has the key's topic and contract in its logsBloom; and every block whose
  logsBloom shows a key with no log of it stored is read again, as raw receipts
  (debug_getRawReceipts), which must show none; a block with a bloom has logs, so an answer with
  no receipts, as from a node that lacks them, raises. A bloom never misses a
  log, so no block lost all of a key's logs. For a key with no log in the month (a contract not yet
  deployed), whose bloom matches are all chance ones, a seeded sample of INACTIVE_SAMPLE of them
  is read: a month whose logs of the key were all lost has them in most of its matches.
- deep.receipts, per month folder (`layer/YYYY-MM`): for a sample of blocks (RANDOM_BLOCKS seeded random ones, the TOP_BLOCKS with the
  most logs, the first and the last), the receipts of eth_getBlockReceipts, RLP-encoded (EIP-2718
  typed envelopes) into a Merkle-Patricia trie keyed by rlp(index), give the header's
  receiptsRoot, and the source's logs in them equal the stored ones field by field, so a block
  that lost some of its logs fails when it is in the sample.

Memory stays small for the node's allocation: one unit's headers and logs per worker. Keccak, RLP
and the trie come from the `deep` extra, imported where used.
"""

import json
import random
import threading
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import duckdb
import polars as pl

from pmskills.config import NODE_WORKERS, POLYGON_RPC_URL
from pmskills.contracts import (
    EXCHANGES_V1,
    EXCHANGES_V2,
    FEE_MODULES,
    ORDER_FILLED_V1,
    ORDER_FILLED_V2,
)
from pmskills.download.logs import unit_name, units
from pmskills.download.rpc import RPC, RPCError
from pmskills.paths import DataPaths, sql_path
from pmskills.validate.core import MAX_EXAMPLES, Outcome
from pmskills.validate.raw import LAYERS, folder, month_scopes

Key = tuple[str, str]  # (topic, contract)
KEYS: dict[str, list[Key]] = {
    "trades_v1": [(ORDER_FILLED_V1, a) for a in EXCHANGES_V1],
    "trades_v2": [(ORDER_FILLED_V2, a) for a in EXCHANGES_V2],
    "fee_refunds": [(t, a) for a, t in FEE_MODULES.items()],
}
HEADER_BATCH = 100  # headers per batch request
INACTIVE_SAMPLE = 200
RANDOM_BLOCKS = 200
TOP_BLOCKS = 50
SEED = 20260713
_local = threading.local()


def node() -> RPC:
    """This thread's session to the node's RPC."""
    if not hasattr(_local, "rpc"):
        _local.rpc = RPC(POLYGON_RPC_URL)
    return _local.rpc


def keccak256(b: bytes) -> bytes:
    """Keccak-256 (Ethereum's, not SHA3-256)."""
    from Crypto.Hash import keccak

    return keccak.new(digest_bits=256, data=b).digest()


def bloom_bits(item: bytes) -> list[int]:
    """The three bloom bit positions of an address or topic (yellow paper, M3:2048)."""
    h = keccak256(item)
    return [((h[i] << 8) | h[i + 1]) & 2047 for i in (0, 2, 4)]


def key_bits(key: Key) -> list[int]:
    """The bloom bits of a key: its topic's and its contract's."""
    return [b for item in key for b in bloom_bits(bytes.fromhex(item[2:]))]


def in_bloom(bloom: bytes, bits: list[int]) -> bool:
    """Whether all bits are set in a 256-byte logsBloom (bit 0 is the last byte's lowest bit)."""
    return all(bloom[255 - x // 8] >> (x % 8) & 1 for x in bits)


def encode_receipt(r: dict) -> bytes:
    """Consensus encoding of a receipt: rlp([status, cumulativeGas, bloom, logs]), typed if type > 0."""
    import rlp

    logs = [
        [
            bytes.fromhex(lg["address"][2:]),
            [bytes.fromhex(t[2:]) for t in lg["topics"]],
            bytes.fromhex(lg["data"][2:]),
        ]
        for lg in r["logs"]
    ]
    status = b"\x01" if int(r["status"], 16) else b""
    body = bytes(
        rlp.encode(
            [status, int(r["cumulativeGasUsed"], 16), bytes.fromhex(r["logsBloom"][2:]), logs]
        )
    )
    t = int(r.get("type", "0x0"), 16)
    return body if t == 0 else bytes([t]) + body


def receipts_root(receipts: list[dict]) -> str:
    """Merkle-Patricia trie root of the receipts, keyed by rlp(transaction index)."""
    import rlp
    from trie.hexary import HexaryTrie

    t = HexaryTrie(db={})
    for i, r in enumerate(receipts):
        t[rlp.encode(i)] = encode_receipt(r)
    return "0x" + t.root_hash.hex()


def headers(rpc: RPC, first: int, last: int) -> list[dict]:
    """The headers of blocks [first, last], in batches of HEADER_BATCH."""
    out = []
    for s in range(first, last + 1, HEADER_BATCH):
        calls = [
            ("eth_getHeaderByNumber", [hex(n)]) for n in range(s, min(s + HEADER_BATCH, last + 1))
        ]
        out += rpc.batch(calls)
    return out


def header_map(rpc: RPC, blocks: list[int]) -> dict[int, dict]:
    """The headers of `blocks`, by number."""
    return {
        int(h["number"], 16): h
        for i in range(0, len(blocks), HEADER_BATCH)
        for h in rpc.batch(
            [("eth_getHeaderByNumber", [hex(n)]) for n in blocks[i : i + HEADER_BATCH]]
        )
    }


def unit_blocks(files: list[Path]) -> dict[int, dict]:
    """Per block of raw unit files (one unit's, of each layer): its logs, distinct block hashes and
    timestamps, and keys."""
    if not files:
        return {}
    df = (
        pl.scan_parquet(files)
        .select(
            block=pl.col("blockNumber").str.slice(2).str.to_integer(base=16),
            hash="blockHash",
            ts=pl.col("blockTimestamp").str.slice(2).str.to_integer(base=16),
            key=pl.concat_str(pl.col("topics").list.first(), "address", separator=" "),
        )
        .group_by("block")
        .agg(
            logs=pl.len(),
            hashes=pl.col("hash").unique(),
            stamps=pl.col("ts").unique(),
            keys=pl.col("key").unique(),
        )
        .collect()
    )
    return {
        r["block"]: r | {"keys": {tuple(k.split(" ")) for k in r["keys"]}}
        for r in df.iter_rows(named=True)
    }


def check_unit(files: list[Path], first: int, last: int, keys: list[Key]) -> dict:
    """deep.blocks on one unit: its headers against the logs of its files. Returns the numbers of
    the unit, the blocks that break a rule, and per key the blocks whose bloom shows it with no log
    of it."""
    heads = headers(node(), first, last)
    blocks = unit_blocks(files)
    bits = {k: key_bits(k) for k in keys}
    numbers = [int(h["number"], 16) for h in heads]
    out: dict = {
        "contiguous": numbers == list(range(first, last + 1)),
        "first_parent": heads[0]["parentHash"],
        "last_hash": heads[-1]["hash"],
        "breaks": [n for n, a, b in zip(numbers[1:], heads, heads[1:], strict=False)
                   if b["parentHash"] != a["hash"]],
        "logs": sum(b["logs"] for b in blocks.values()),
        "blocks_with_logs": len(blocks),
        "header_mismatch": sorted(set(blocks) - set(numbers)),
        "not_in_bloom": [],
        "candidates": {k: [] for k in keys},
    }  # fmt: skip
    for n, h in zip(numbers, heads, strict=True):
        bloom = bytes.fromhex(h["logsBloom"][2:])
        b = blocks.get(n)
        have = b["keys"] if b else set()
        if b and (b["hashes"] != [h["hash"]] or b["stamps"] != [int(h["timestamp"], 16)]):
            out["header_mismatch"].append(n)
        for k in keys:
            if in_bloom(bloom, bits[k]) != (k in have):
                (out["candidates"][k] if k not in have else out["not_in_bloom"]).append(n)
    return out


def receipt_keys(receipts: list[str], keys: set[Key]) -> set[Key]:
    """The keys of `keys` with a log in a block's raw receipts (hex consensus encodings, as
    debug_getRawReceipts gives them). A log holds its contract's address, so only a receipt whose
    hex holds a key's contract is decoded."""
    import rlp

    out: set[Key] = set()
    for r in receipts:
        wanted = {k for k in keys - out if k[1][2:] in r}
        if wanted:
            b = bytes.fromhex(r[2:])
            logs = rlp.decode(b[1:] if b[0] < 0x80 else b)[3]  # typed envelope: a type byte first
            out |= wanted & {("0x" + lg[1][0].hex(), "0x" + lg[0].hex()) for lg in logs if lg[1]}
    return out


def block_keys(n: int, keys: set[Key]) -> set[Key]:
    """The keys of `keys` with a log in block n, from its raw receipts: a third of
    eth_getBlockReceipts' bytes and no JSON fields to parse, so a process reads three times as
    many blocks a second. Raises when the node returns no receipts, as for a block it lacks them
    of: block n's bloom shows a key, so it has logs."""
    receipts = node().call("debug_getRawReceipts", [hex(n)])
    if not receipts:
        raise RPCError(f"block {n}: the node returned no receipts")
    return receipt_keys(receipts, keys)


def month_range(paths: DataPaths, scope: str) -> tuple[Path, dict]:
    """The folder of a `layer/YYYY-MM` scope and its _range.json."""
    d = folder(paths, scope)
    return d, json.loads((d / "_range.json").read_text())


def months(paths: DataPaths) -> dict[str, list[Path]]:
    """Every month with a raw folder, as a scope `YYYY-MM`, with the files of all its folders."""
    out: dict[str, list[Path]] = {}
    for scope, files in month_scopes(paths).items():
        out.setdefault(scope.split("/")[1], []).extend(files)
    return {m: sorted(f) for m, f in sorted(out.items())}


def month_grid(paths: DataPaths, month: str) -> tuple[dict, list[tuple[int, int, list[Path]]]]:
    """The union of the ranges of `month`'s raw folders ({first, last, layers}) and its units,
    each with the unit file of every folder whose range holds it. The folders of a month share
    their first block and unit (the grid is anchored at the month's first block); the latest
    month's may end apart. Raises ValueError when they do not share them."""
    ranges = {}
    for layer in LAYERS:
        d = folder(paths, f"{layer}/{month}")
        if d.is_dir():
            ranges[layer] = (d, json.loads((d / "_range.json").read_text()))
    if len({(r["first"], r["unit"]) for _, r in ranges.values()}) != 1:
        raise ValueError(f"{month}: the folders' ranges do not share a first block and unit")
    first, unit = next((r["first"], r["unit"]) for _, r in ranges.values())
    last = max(r["last"] for _, r in ranges.values())
    grid = [
        (a, b, [d / unit_name(a, min(b, r["last"])) for d, r in ranges.values() if a <= r["last"]])
        for a, b in units(first, last, unit)
    ]
    return {"first": first, "last": last, "layers": sorted(ranges)}, grid


def stored_keys(files: list[Path]) -> set[Key]:
    """The keys of the logs in the raw unit files `files`."""
    if not files:
        return set()
    with duckdb.connect() as con:
        rows = con.execute(
            f"select distinct topics[1], address from read_parquet([{', '.join(map(sql_path, files))}])"
        ).fetchall()
    return {(t, a) for t, a in rows}


def check_blocks(paths: DataPaths, scope: str) -> Outcome:
    """deep.blocks on one month (`YYYY-MM`)."""
    rng, grid = month_grid(paths, scope)
    active = stored_keys([f for _, _, files in grid for f in files])
    keys = sorted({k for layer in rng["layers"] for k in KEYS[layer]} | active)
    with ThreadPoolExecutor(NODE_WORKERS) as pool:
        res = list(pool.map(lambda u: check_unit(u[2], u[0], u[1], keys), grid))
    breaks = [n for r in res for n in r["breaks"]] + [
        u[0] for u, a, b in zip(grid[1:], res, res[1:], strict=False)
        if b["first_parent"] != a["last_hash"]
    ]  # fmt: skip
    gaps = [u[0] for u, r in zip(grid, res, strict=True) if not r["contiguous"]]
    mismatch = sorted(n for r in res for n in r["header_mismatch"])
    not_in_bloom = sorted({n for r in res for n in r["not_in_bloom"]})
    sample = random.Random(f"{SEED} {scope}")
    recheck: dict[int, set[Key]] = {}
    matches = {}
    for k in keys:
        blocks = [n for r in res for n in r["candidates"][k]]
        matches[" ".join(k)] = len(blocks)
        if k not in active:
            blocks = sample.sample(blocks, min(len(blocks), INACTIVE_SAMPLE))
        for n in blocks:
            recheck.setdefault(n, set()).add(k)
    with ThreadPoolExecutor(NODE_WORKERS) as pool:
        found = dict(
            zip(recheck, pool.map(lambda n: block_keys(n, recheck[n]), recheck), strict=True)
        )
    hidden = sorted(n for n, ks in recheck.items() if found[n] & ks)
    observed = {
        "layers": rng["layers"], "blocks": rng["last"] - rng["first"] + 1, "units": len(grid),
        "logs": sum(r["logs"] for r in res),
        "blocks_with_logs": sum(r["blocks_with_logs"] for r in res),
        "keys_without_logs": sorted(" ".join(k) for k in keys if k not in active),
        "bloom_matches_without_logs": matches, "blocks_rechecked": len(recheck),
        "gaps": len(gaps), "parent_link_breaks": len(breaks), "header_mismatches": len(mismatch),
        "logs_missing_from_bloom": len(not_in_bloom), "blocks_with_lost_logs": len(hidden),
    }  # fmt: skip
    problems = (
        [f"unit {n}: headers not contiguous" for n in gaps[:MAX_EXAMPLES]]
        + [f"block {n}: parentHash is not the previous block's hash" for n in breaks[:MAX_EXAMPLES]]
        + [f"block {n}: a log's block hash or timestamp is not its header's" for n in mismatch[:MAX_EXAMPLES]]
        + [f"block {n}: a stored log's key is not in the logsBloom" for n in not_in_bloom[:MAX_EXAMPLES]]
        + [f"block {n}: the receipts hold {sorted(found[n] & recheck[n])}, none stored" for n in hidden[:MAX_EXAMPLES]]
    )  # fmt: skip
    if problems:
        bad = len(gaps) + len(breaks) + len(mismatch) + len(not_in_bloom) + len(hidden)
        return Outcome(False, f"{bad:,} blocks disagree with the chain", observed, problems)
    detail = (
        f"{observed['blocks']:,} headers linked, {observed['logs']:,} logs in their blocks, "
        f"{len(recheck):,} bloom matches without logs read again: none lost"
    )
    return Outcome(True, detail, observed)


def source_logs(layer: str, receipts: list[dict]) -> set[tuple]:
    """The logs of `layer`'s source (its topics and contracts, `raw.LAYERS`) in a block's
    receipts, as comparable tuples."""
    topics, addresses, _, _ = LAYERS[layer]
    return {
        (lg["transactionHash"], int(lg["logIndex"], 16), int(lg["transactionIndex"], 16),
         lg["blockHash"], lg["address"], tuple(lg["topics"]), lg["data"])
        for r in receipts for lg in r["logs"]
        if lg["topics"] and lg["topics"][0] in topics
        and (addresses is None or lg["address"] in addresses)
    }  # fmt: skip


def sample_blocks(files: list[Path], first: int, last: int, scope: str) -> list[int]:
    """deep.receipts' blocks of a month folder: RANDOM_BLOCKS seeded by the scope, the TOP_BLOCKS
    with the most logs in `files`, the first and the last."""
    top = []
    if files:
        with duckdb.connect() as con:
            top = con.execute(
                f"select blockNumber::bigint as b from read_parquet([{', '.join(map(sql_path, files))}]) "
                f"group by b order by count(*) desc, b limit {TOP_BLOCKS}"
            ).fetchall()
    rng = random.Random(f"{SEED} {scope}")
    spread = rng.sample(range(first, last + 1), min(RANDOM_BLOCKS, last - first + 1))
    return sorted({first, last, *spread, *(b for (b,) in top)})


def stored_logs(files: list[Path], blocks: list[int]) -> dict[int, set[tuple]]:
    """The stored logs of `blocks` in the raw unit files `files`, by block, as `source_logs`."""
    out: dict[int, set[tuple]] = {n: set() for n in blocks}
    if not files:
        return out
    with duckdb.connect() as con:
        rows = con.execute(
            f"""select blockNumber::bigint, transactionHash, logIndex::bigint,
                    transactionIndex::bigint, blockHash, address, topics, data
                from read_parquet([{", ".join(map(sql_path, files))}])
                where blockNumber::bigint in ({", ".join(map(str, blocks))})"""
        ).fetchall()
    for n, *log in rows:
        log[5] = tuple(log[5])
        out[n].add(tuple(log))
    return out


def check_block(layer: str, n: int, root: str, ours: set[tuple]) -> tuple[str, bool]:
    """deep.receipts on block n: which of its receipts give `root`, its receiptsRoot (`all`;
    `last_excluded`, as Bor appends the state-sync receipt, which the header commits to from a fork
    on; or `none`), and whether the source's logs in them equal `ours`."""
    receipts = node().call("eth_getBlockReceipts", [hex(n)])
    if receipts_root(receipts) == root:
        variant = "all"
    elif receipts and receipts_root(receipts[:-1]) == root:
        variant = "last_excluded"
    else:
        variant = "none"
    return variant, source_logs(layer, receipts) == ours


def check_receipts(paths: DataPaths, scope: str) -> Outcome:
    """deep.receipts on one month folder."""
    layer = scope.split("/")[0]
    d, rng = month_range(paths, scope)
    files = sorted(d.glob("*.parquet"))
    blocks = sample_blocks(files, rng["first"], rng["last"], scope)
    ours = stored_logs(files, blocks)
    roots = {n: h["receiptsRoot"] for n, h in header_map(node(), blocks).items()}
    with ThreadPoolExecutor(NODE_WORKERS) as pool:
        res = list(pool.map(lambda n: check_block(layer, n, roots[n], ours[n]), blocks))
    bad_root = [n for n, (v, _) in zip(blocks, res, strict=True) if v == "none"]
    bad_logs = [n for n, (_, same) in zip(blocks, res, strict=True) if not same]
    observed = {
        "blocks": len(blocks), "logs_compared": sum(len(v) for v in ours.values()),
        "root_matches": {v: sum(r[0] == v for r in res) for v in ("all", "last_excluded")},
        "root_mismatches": len(bad_root), "log_mismatches": len(bad_logs),
    }  # fmt: skip
    problems = [f"block {n}: its receipts do not give its receiptsRoot" for n in bad_root] + [
        f"block {n}: the stored logs differ from the receipts'" for n in bad_logs
    ]
    if problems:
        detail = f"{len(problems)} problems in {len(blocks)} sampled blocks"
        return Outcome(False, detail, observed, problems)
    detail = (
        f"{len(blocks)} sampled blocks: their receipts give their receiptsRoot, "
        f"{observed['logs_compared']:,} stored logs equal theirs"
    )
    return Outcome(True, detail, observed)
