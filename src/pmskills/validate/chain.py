"""Checks of the raw log downloads against the Polygon node's block headers and receipts, for
`pmskills validate --deep`; they need the node's RPC (`config.POLYGON_RPC_URL`).

raw.py compares the files with the manifest the downloader wrote, so a unit written from an
eth_getLogs answer with too few logs passes there. These compare them with the chain. A layer's source
is its topics and contracts (`raw.LAYERS`): the exchanges' OrderFilled, and FeeRefunded of any
contract.

- deep.blocks, per month (`YYYY-MM`, every layer's folder of the month at once, so each block is
  read once), unit by unit: the headers of the month's range are contiguous and each parentHash
  is the previous block's hash; every log's block hash and timestamp are its header's; and in
  every block, the logs of each source's (topic, contract) pairs in the block's receipts are as
  many as those stored. Only the receipts of blocks whose logsBloom may hold a source's log are
  read: a bloom never misses a log, so the others have none, and a stored log in one of them
  fails. Blocks come from Bor's freezer (freezer.py), read straight from its files by a process
  per CPU, or from the node's RPC for the newest blocks, not yet frozen (eth_getHeaderByNumber,
  debug_getRawReceipts). The freezer's first block of the month must have the node's hash, so the
  files are the node's chain; a block whose bloom shows a source's log but that has no receipts,
  as in a node that lacks them, raises.
- deep.receipts, per month folder (`layer/YYYY-MM`): for a sample of blocks (RANDOM_BLOCKS seeded random ones, the TOP_BLOCKS with the
  most logs, the first and the last), the receipts of eth_getBlockReceipts, RLP-encoded (EIP-2718
  typed envelopes) into a Merkle-Patricia trie keyed by rlp(index), give the header's
  receiptsRoot, and the source's logs in them equal the stored ones field by field, so a block
  that lost some of its logs fails when it is in the sample.

Memory stays small for the node's allocation: one unit's headers and logs, and FREEZER_CHUNK
blocks' receipts, per worker. Keccak, RLP, the trie and snappy come from the `deep` extra, imported
where used.
"""

import json
import multiprocessing
import os
import random
import threading
from collections.abc import Iterator
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
from pathlib import Path

import duckdb
import polars as pl

from pmskills.config import NODE_WORKERS, POLYGON_FREEZER, POLYGON_RPC_URL
from pmskills.download.logs import unit_name, units
from pmskills.download.rpc import RPC
from pmskills.paths import DataPaths, sql_path
from pmskills.validate import freezer
from pmskills.validate.core import MAX_EXAMPLES, Outcome
from pmskills.validate.raw import LAYERS, folder, month_scopes

Key = tuple[str, str]  # (topic, contract)
Source = tuple[
    frozenset[str], frozenset[str] | None, int
]  # topics, contracts (None: any), last block
Block = tuple[int, str, str, int, bytes]  # number, hash, parentHash, timestamp, logsBloom
HEADER_BATCH = 100  # headers per batch request
FREEZER_CHUNK = 100  # blocks of receipts read at once; a 2026 block's are about 0.75 MB
RANDOM_BLOCKS = 200
TOP_BLOCKS = 50
SEED = 20260713
_local = threading.local()
_tables: dict[tuple[Path, str], freezer.Table] = {}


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


def unit_blocks(files: list[Path], first: int, last: int) -> dict[int, dict]:
    """Per block first..last of raw unit files (one unit's, of each layer): its distinct block
    hashes and timestamps, and its logs per key (topic, contract)."""
    if not files:
        return {}
    lf = (
        pl.scan_parquet(files)
        .select(
            block=pl.col("blockNumber").str.slice(2).str.to_integer(base=16),
            hash="blockHash",
            ts=pl.col("blockTimestamp").str.slice(2).str.to_integer(base=16),
            topic=pl.col("topics").list.first(),
            address="address",
        )
        .filter(pl.col("block").is_between(first, last))
    )
    heads, keys = pl.collect_all([
        lf.group_by("block").agg(hashes=pl.col("hash").unique(), stamps=pl.col("ts").unique()),
        lf.group_by("block", "topic", "address").len(),
    ])  # fmt: skip
    out = {r["block"]: r | {"counts": {}} for r in heads.iter_rows(named=True)}
    for n, topic, address, count in keys.iter_rows():
        out[n]["counts"][(topic, address)] = count
    return out


def log_counts(receipts: bytes, topics: list[str]) -> dict[Key, int]:
    """The logs per key (topic, contract) in a block's RLP receipts (the freezer's storage
    encoding, or the consensus one of debug_getRawReceipts) whose first topic is one of `topics`.
    A log is rlp([address, topics, data]): 0x94 and the contract's 20 bytes, the topics' list header
    (0xe1 for one topic; 0xf8 then 0x42, 0x63 or 0x84 for two to four), 0xa0 and the first topic.
    The topic is found by bytes.find, at C speed; a match by chance inside a log's data would need
    the 55 bytes of that pattern."""
    out: dict[Key, int] = {}
    for topic in topics:
        needle = b"\xa0" + bytes.fromhex(topic[2:])
        i = receipts.find(needle)
        while i >= 0:
            head = 1 if receipts[i - 1] == 0xE1 else 2 if receipts[i - 2] == 0xF8 and receipts[i - 1] in (0x42, 0x63, 0x84) else 0  # fmt: skip
            a = i - head - 21
            if head and a >= 0 and receipts[a] == 0x94:
                k = (topic, "0x" + receipts[a + 1 : a + 21].hex())
                out[k] = out.get(k, 0) + 1
            i = receipts.find(needle, i + 33)
    return out


def layer_sources(rng: dict) -> list[Source]:
    """The sources of a month's layers (`month_grid`), each with its folder's last block."""
    out: list[Source] = []
    for x in rng["layers"]:
        topics, contracts, _, _ = LAYERS[x]
        out.append(
            (frozenset(topics), None if contracts is None else frozenset(contracts), rng["ends"][x])
        )
    return out


def wanted(key: Key, n: int, sources: list[Source]) -> bool:
    """Whether a log of `key` in block n is one of a source's."""
    return any(
        n <= last and key[0] in topics and (contracts is None or key[1] in contracts)
        for topics, contracts, last in sources
    )


def bloom_filter(
    sources: list[Source],
) -> list[tuple[list[list[int]], list[list[int]] | None, int]]:
    """The bloom bits of each source's topics and contracts."""

    def bits(items: frozenset[str]) -> list[list[int]]:
        return [bloom_bits(bytes.fromhex(x[2:])) for x in sorted(items)]

    return [(bits(t), None if c is None else bits(c), last) for t, c, last in sources]


def may_hold(bloom: bytes, n: int, filt: list) -> bool:
    """Whether block n's logsBloom may hold a log of a source (`bloom_filter`)."""
    return any(
        n <= last and any(in_bloom(bloom, t) for t in topics)
        and (contracts is None or any(in_bloom(bloom, c) for c in contracts))
        for topics, contracts, last in filt
    )  # fmt: skip


def table(folder: Path, name: str) -> freezer.Table:
    """This process's handle on a freezer table."""
    if (folder, name) not in _tables:
        _tables[(folder, name)] = freezer.Table(folder, name)
    return _tables[(folder, name)]


def frozen_headers(folder: Path, first: int, last: int) -> list[Block]:
    """Blocks first..last's headers from the freezer at `folder`; a block's hash is the Keccak of
    its RLP header."""
    import rlp

    out = []
    for item in table(folder, "headers").read(first, last):
        h = rlp.decode(item)
        out.append((int.from_bytes(h[8]), "0x" + keccak256(item).hex(), "0x" + h[0].hex(),
                    int.from_bytes(h[11]), h[6]))  # fmt: skip
    return out


def node_headers(first: int, last: int) -> list[Block]:
    """Blocks first..last's headers from the node."""
    return [
        (int(h["number"], 16), h["hash"], h["parentHash"], int(h["timestamp"], 16),
         bytes.fromhex(h["logsBloom"][2:]))
        for h in headers(node(), first, last)
    ]  # fmt: skip


def runs(blocks: list[int], most: int) -> list[tuple[int, int]]:
    """Ascending `blocks` as runs of consecutive numbers, each of at most `most`."""
    out: list[tuple[int, int]] = []
    for n in blocks:
        if out and out[-1][1] == n - 1 and n - out[-1][0] < most:
            out[-1] = (out[-1][0], n)
        else:
            out.append((n, n))
    return out


def frozen_receipts(folder: Path, blocks: list[int]) -> Iterator[tuple[int, bytes]]:
    """The receipts of `blocks` from the freezer at `folder`, FREEZER_CHUNK blocks a read."""
    t = table(folder, "receipts")
    for a, b in runs(blocks, FREEZER_CHUNK):
        yield from zip(range(a, b + 1), t.read(a, b), strict=True)


def node_receipts(blocks: list[int]) -> Iterator[tuple[int, bytes]]:
    """The receipts of `blocks` from the node, as raw consensus encodings."""
    for n in blocks:
        raw = node().call("debug_getRawReceipts", [hex(n)])
        yield n, b"".join(bytes.fromhex(r[2:]) for r in raw)


def check_part(
    files: list[Path], first: int, last: int, sources: list[Source], frozen: Path | None
) -> dict:
    """deep.blocks on blocks first..last of a unit, from the freezer at `frozen` or, when None,
    the node: their headers against the unit's files, and the source logs in the receipts of the
    blocks whose bloom may hold one against the stored ones. Returns the numbers of the part and
    the blocks that break a rule."""
    heads = frozen_headers(frozen, first, last) if frozen else node_headers(first, last)
    blocks = unit_blocks(files, first, last)
    filt = bloom_filter(sources)
    read = [n for n, _, _, _, bloom in heads if may_hold(bloom, n, filt)]
    topics = sorted({t for ts, _, _ in sources for t in ts})
    found = {}
    for n, receipts in frozen_receipts(frozen, read) if frozen else node_receipts(read):
        if len(receipts) < 2:  # nothing, or rlp([])
            raise ValueError(f"block {n}: no receipts, though its logsBloom shows a source's log")
        found[n] = {k: c for k, c in log_counts(receipts, topics).items() if wanted(k, n, sources)}
    numbers = [h[0] for h in heads]
    lost = sorted(n for n in set(found) | set(blocks)
                  if found.get(n, {}) != (blocks[n]["counts"] if n in blocks else {}))  # fmt: skip
    return {
        "contiguous": numbers == list(range(first, last + 1)),
        "first_parent": heads[0][2],
        "last_hash": heads[-1][1],
        "breaks": [b[0] for a, b in zip(heads, heads[1:], strict=False) if b[2] != a[1]],
        "logs": sum(sum(b["counts"].values()) for b in blocks.values()),
        "blocks_with_logs": len(blocks),
        "blocks_read": len(read),
        "header_mismatch": sorted(set(blocks) - set(numbers)) + [
            n for n, h, _, ts, _ in heads
            if n in blocks and (blocks[n]["hashes"] != [h] or blocks[n]["stamps"] != [ts])
        ],
        "count_mismatch": len(lost),
        "count_examples": [(n, found.get(n, {}), blocks[n]["counts"] if n in blocks else {})
                           for n in lost[:MAX_EXAMPLES]],
    }  # fmt: skip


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
    """The union of the ranges of `month`'s raw folders ({first, last, layers, ends}: `ends` the
    last block of each layer's folder) and its units,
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
    ends = {x: r["last"] for x, (_, r) in ranges.items()}
    return {"first": first, "last": last, "layers": sorted(ranges), "ends": ends}, grid


def cpus() -> int:
    """The CPUs this process may run on: a Slurm step's, not the whole node's."""
    affinity = getattr(os, "sched_getaffinity", None)  # Linux only
    return len(affinity(0)) if affinity else os.cpu_count() or 1


def check_blocks(paths: DataPaths, scope: str) -> Outcome:
    """deep.blocks on one month (`YYYY-MM`)."""
    rng, grid = month_grid(paths, scope)
    sources = layer_sources(rng)
    span = freezer.span(POLYGON_FREEZER)
    parts = []  # (files, first, last, frozen)
    for a, b, files in grid:
        if a in span and b not in span:  # the freezer ends in this unit
            parts += [(files, a, span.stop - 1, True), (files, span.stop, b, False)]
        else:
            parts.append((files, a, b, a in span))
    spawn = multiprocessing.get_context("spawn")  # a forked Polars can deadlock
    with (
        ProcessPoolExecutor(cpus(), mp_context=spawn) as procs,
        ThreadPoolExecutor(NODE_WORKERS) as threads,
    ):
        futures = [
            procs.submit(check_part, files, a, b, sources, POLYGON_FREEZER)
            if frozen else threads.submit(check_part, files, a, b, sources, None)
            for files, a, b, frozen in parts
        ]  # fmt: skip
        res = [f.result() for f in futures]
    first_frozen = next((a for _, a, _, frozen in parts if frozen), None)
    foreign = first_frozen is not None and (
        frozen_headers(POLYGON_FREEZER, first_frozen, first_frozen)[0][1]
        != node().call("eth_getHeaderByNumber", [hex(first_frozen)])["hash"]
    )
    breaks = [n for r in res for n in r["breaks"]] + [
        p[1] for p, a, b in zip(parts[1:], res, res[1:], strict=False)
        if b["first_parent"] != a["last_hash"]
    ]  # fmt: skip
    gaps = [p[1] for p, r in zip(parts, res, strict=True) if not r["contiguous"]]
    mismatch = sorted(n for r in res for n in r["header_mismatch"])
    lost = [x for r in res for x in r["count_examples"]]
    observed = {
        "layers": rng["layers"], "blocks": rng["last"] - rng["first"] + 1, "units": len(grid),
        "frozen_blocks": sum(b - a + 1 for _, a, b, frozen in parts if frozen),
        "logs": sum(r["logs"] for r in res),
        "blocks_with_logs": sum(r["blocks_with_logs"] for r in res),
        "blocks_read": sum(r["blocks_read"] for r in res),
        "gaps": len(gaps), "parent_link_breaks": len(breaks), "header_mismatches": len(mismatch),
        "count_mismatches": sum(r["count_mismatch"] for r in res),
    }  # fmt: skip
    problems = (
        [f"block {first_frozen}: the freezer's hash is not the node's"] * foreign
        + [f"unit {n}: headers not contiguous" for n in gaps[:MAX_EXAMPLES]]
        + [f"block {n}: parentHash is not the previous block's hash" for n in breaks[:MAX_EXAMPLES]]
        + [f"block {n}: a log's block hash or timestamp is not its header's" for n in mismatch[:MAX_EXAMPLES]]
        + [f"block {n}: the receipts hold {chain} of the sources' logs, the files {ours}"
           for n, chain, ours in lost[:MAX_EXAMPLES]]
    )  # fmt: skip
    if problems:
        bad = foreign + len(gaps) + len(breaks) + len(mismatch) + observed["count_mismatches"]
        return Outcome(False, f"{bad:,} blocks disagree with the chain", observed, problems)
    detail = (
        f"{observed['blocks']:,} headers linked, {observed['logs']:,} logs in their blocks, "
        f"the receipts of {observed['blocks_read']:,} blocks hold as many"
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
    on; or `none`), and whether the source's logs in the receipts the root commits to equal `ours`
    (a log in an uncommitted last receipt is checked against nothing, so it fails)."""
    receipts = node().call("eth_getBlockReceipts", [hex(n)])
    if receipts_root(receipts) == root:
        variant, committed = "all", receipts
    elif receipts and receipts_root(receipts[:-1]) == root:
        variant, committed = "last_excluded", receipts[:-1]
    else:
        variant, committed = "none", receipts
    return variant, source_logs(layer, committed) == ours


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
