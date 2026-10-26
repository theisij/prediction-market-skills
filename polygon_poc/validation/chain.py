"""Checks of one extraction against the local node's block headers and receipts.

    python chain.py --raw RAW --decoded OUT.parquet --start-block A --end-block B --out DIR > chain.json

Needs pycryptodome, rlp and trie (uv run --with ...). Writes DIR/headers.parquet (every header of
[A, B]) for canonical.py. Checks, each PASS or FAIL with its numbers:
- header_chain: headers A..B are contiguous and each parentHash is the previous block's hash.
- event_headers: every event's block hash and timestamp equal its block header's.
- bloom_completeness: every block with events has the OrderFilled topic and each of its exchanges'
  addresses in its logsBloom; every block whose bloom also matches the topic and an exchange with
  no event captured there (in blocks without events or alongside other exchanges' events) is
  re-read through eth_getBlockReceipts, which must show no OrderFilled log of that exchange. A
  bloom never misses a log, so this proves no block lost all of an exchange's events; losing some
  of one exchange's events in a block is covered by receipts_root (sample), the second extraction
  and the wzsg comparison.
- receipts_root: for a sample of blocks (seeded random plus the blocks with the most events), the
  receipts from eth_getBlockReceipts are RLP-encoded (EIP-2718 typed envelopes), put in a
  Merkle-Patricia trie keyed by rlp(index), and the trie root must equal the header's
  receiptsRoot; the exchange OrderFilled logs of those receipts must equal ours field by field.
"""

import argparse
import json
import os
import random
import sys
from multiprocessing import Pool

import polars as pl
import rlp
from Crypto.Hash import keccak
from trie import HexaryTrie

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "collector"))
from contracts import EXCHANGES, ORDER_FILLED  # noqa: E402
from rpc import RPC  # noqa: E402

HEADER_FIELDS = ["number", "hash", "parentHash", "timestamp", "transactionsRoot", "receiptsRoot"]
_rpc: RPC | None = None


def init(url: str) -> None:
    """Per-process RPC session."""
    global _rpc
    _rpc = RPC(url)


def header_batch(span: tuple[int, int]) -> list[dict]:
    """Headers of blocks [a, b] in one batch request, with logsBloom."""
    assert _rpc is not None
    a, b = span
    heads = _rpc.batch([("eth_getBlockByNumber", [hex(n), False]) for n in range(a, b + 1)])
    return [{k: h[k] for k in [*HEADER_FIELDS, "logsBloom"]} for h in heads]


def fetch_headers(url: str, a: int, b: int, workers: int) -> pl.DataFrame:
    """Every header of [a, b] from the node, numbers and timestamps as integers."""
    spans = [(s, min(s + 99, b)) for s in range(a, b + 1, 100)]
    with Pool(workers, init, (url,)) as pool:
        rows = [h for batch in pool.imap(header_batch, spans) for h in batch]
    return pl.DataFrame(rows).with_columns(
        pl.col("number", "timestamp").str.slice(2).str.to_integer(base=16)
    )


def keccak256(b: bytes) -> bytes:
    """Keccak-256 (Ethereum's, not SHA3-256)."""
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
    logs = [
        [
            bytes.fromhex(lg["address"][2:]),
            [bytes.fromhex(t[2:]) for t in lg["topics"]],
            bytes.fromhex(lg["data"][2:]),
        ]
        for lg in r["logs"]
    ]
    status = b"\x01" if int(r["status"], 16) else b""
    body = rlp.encode(
        [status, int(r["cumulativeGasUsed"], 16), bytes.fromhex(r["logsBloom"][2:]), logs]
    )
    t = int(r.get("type", "0x0"), 16)
    return body if t == 0 else bytes([t]) + body


def receipt_contracts(n: int) -> tuple[int, set[str]]:
    """The exchanges with an OrderFilled log in block n, from its receipts."""
    assert _rpc is not None
    return n, {lg[4] for lg in exchange_logs(_rpc.call("eth_getBlockReceipts", [hex(n)]))}


def receipts_root(receipts: list[dict]) -> str:
    """Merkle-Patricia trie root of the receipts, keyed by rlp(transaction index)."""
    t = HexaryTrie(db={})
    for i, r in enumerate(receipts):
        t[rlp.encode(i)] = encode_receipt(r)
    return "0x" + t.root_hash.hex()


def exchange_logs(receipts: list[dict]) -> set[tuple]:
    """The exchange OrderFilled logs in a block's receipts, as comparable tuples."""
    return {
        (lg["transactionHash"], int(lg["logIndex"], 16), int(lg["transactionIndex"], 16),
         lg["blockHash"], lg["address"], tuple(lg["topics"]), lg["data"])
        for r in receipts for lg in r["logs"]
        if lg["address"] in EXCHANGES and lg["topics"] and lg["topics"][0] == ORDER_FILLED
    }  # fmt: skip


def receipts_check(rpc: RPC, blocks: list[int], heads: pl.DataFrame, raw: pl.DataFrame) -> dict:
    """Receipts-root reconstruction and log equality for the given blocks."""
    roots = dict(heads.select("number", "receiptsRoot").iter_rows())
    ours: dict[int, set] = {}
    for r in raw.filter(pl.col("bn").is_in(blocks)).iter_rows(named=True):
        ours.setdefault(r["bn"], set()).add(
            (r["transactionHash"], int(r["logIndex"], 16), int(r["transactionIndex"], 16),
             r["blockHash"], r["address"], tuple(r["topics"]), r["data"])
        )  # fmt: skip
    root_fail, root_variant, log_fail, n_logs, n_receipts = (
        [],
        {"all": 0, "last_excluded": 0},
        [],
        0,
        0,
    )
    for n in blocks:
        rc = rpc.call("eth_getBlockReceipts", [hex(n)])
        n_receipts += len(rc)
        # Bor appends the state-sync receipt to eth_getBlockReceipts; whether the header commits
        # to it depends on the fork, so both forms are tried and the matching one recorded.
        if receipts_root(rc) == roots[n]:
            root_variant["all"] += 1
        elif rc and receipts_root(rc[:-1]) == roots[n]:
            root_variant["last_excluded"] += 1
        else:
            root_fail.append(n)
        got = exchange_logs(rc)
        n_logs += len(got)
        if got != ours.get(n, set()):
            log_fail.append(n)
    return {
        "pass": not root_fail and not log_fail,
        "blocks_checked": len(blocks),
        "receipts_encoded": n_receipts,
        "root_matches": root_variant,
        "root_mismatches": root_fail[:20],
        "orderfilled_logs_compared": n_logs,
        "log_mismatch_blocks": log_fail[:20],
    }


def main() -> None:
    """Run the chain checks and print them as JSON."""
    p = argparse.ArgumentParser()
    p.add_argument("--raw", required=True)
    p.add_argument("--decoded", required=True)
    p.add_argument("--start-block", type=int, required=True)
    p.add_argument("--end-block", type=int, required=True)
    p.add_argument("--out", required=True)
    p.add_argument("--rpc", default="http://127.0.0.1:8545")
    p.add_argument("--workers", type=int, default=16)
    p.add_argument("--random-blocks", type=int, default=200)
    p.add_argument("--top-blocks", type=int, default=50)
    p.add_argument("--seed", type=int, default=20260713)
    a = p.parse_args()
    lo, hi = a.start_block, a.end_block
    rpc = RPC(a.rpc)

    heads = fetch_headers(a.rpc, lo, hi, a.workers)
    heads.write_parquet(os.path.join(a.out, "headers.parquet"))
    prev = heads["hash"].shift(1)
    chain = {
        "pass": heads["number"].to_list() == list(range(lo, hi + 1))
        and bool((heads["parentHash"].slice(1) == prev.slice(1)).all()),
        "headers": heads.height,
        "parent_link_breaks": int((heads["parentHash"].slice(1) != prev.slice(1)).sum()),
    }

    dec = pl.scan_parquet(a.decoded)
    ev = (
        dec.join(
            heads.lazy().select(
                block_number="number", hh="hash", ht=pl.from_epoch("timestamp", time_unit="s")
            ),
            on="block_number",
            how="left",
        )
        .select(
            events=pl.len(),
            no_header=pl.col("hh").null_count(),
            hash_mismatch=(pl.col("block_hash") != pl.col("hh")).sum(),
            timestamp_mismatch=(
                pl.col("block_timestamp") != pl.col("ht").dt.replace_time_zone("UTC")
            ).sum(),
        )
        .collect()
        .row(0, named=True)
    )
    event_headers = {
        "pass": ev["no_header"] == ev["hash_mismatch"] == ev["timestamp_mismatch"] == 0
    }
    event_headers |= {k: int(v) for k, v in ev.items()}

    per_block = dict(dec.group_by("block_number").len().collect().iter_rows())
    contracts_in_block = {
        (b, c) for b, c in dec.select("block_number", "contract").unique().collect().iter_rows()
    }
    topic_bits = bloom_bits(bytes.fromhex(ORDER_FILLED[2:]))
    addr_bits = {c: bloom_bits(bytes.fromhex(c[2:])) for c in EXCHANGES}
    missing_in_bloom, candidates = 0, {}  # block -> exchanges with events captured there
    for n, bloom_hex in heads.select("number", "logsBloom").iter_rows():
        bloom = bytes.fromhex(bloom_hex[2:])
        have = {c for c in EXCHANGES if (n, c) in contracts_in_block}
        if have and not (
            in_bloom(bloom, topic_bits) and all(in_bloom(bloom, addr_bits[c]) for c in have)
        ):
            missing_in_bloom += 1
        if in_bloom(bloom, topic_bits) and any(
            in_bloom(bloom, addr_bits[c]) for c in EXCHANGES if c not in have
        ):
            candidates[n] = have
    with Pool(a.workers, init, (a.rpc,)) as pool:
        found = dict(pool.imap_unordered(receipt_contracts, candidates, chunksize=16))
    hidden = sorted(n for n, have in candidates.items() if found[n] - have)
    bloom = {
        "pass": missing_in_bloom == 0 and not hidden,
        "blocks": heads.height,
        "blocks_with_events": len(per_block),
        "blocks_without_events": heads.height - len(per_block),
        "event_blocks_missing_from_bloom": missing_in_bloom,
        "bloom_matches_rechecked": len(candidates),
        "bloom_matches_rechecked_in_blocks_with_events": sum(bool(h) for h in candidates.values()),
        "blocks_with_hidden_events": hidden[:20],
    }

    rng = random.Random(a.seed)
    top = sorted(per_block, key=per_block.get, reverse=True)[: a.top_blocks]
    sample = sorted(set(rng.sample(range(lo, hi + 1), a.random_blocks)) | {lo, hi} | set(top))
    raw = (
        pl.scan_parquet(f"{a.raw}/*.parquet")
        .with_columns(bn=pl.col("blockNumber").str.slice(2).str.to_integer(base=16))
        .filter(pl.col("bn").is_in(sample))
        .collect()
    )
    rc = receipts_check(rpc, sample, heads, raw)
    rc["max_events_in_a_block"] = per_block[top[0]]

    out = {
        "header_chain": chain,
        "event_headers": event_headers,
        "bloom_completeness": bloom,
        "receipts_root": rc,
    }
    out["all_pass"] = all(v["pass"] for v in out.values())
    print(json.dumps(out, indent=1))


if __name__ == "__main__":
    main()
