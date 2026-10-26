"""Completeness checks for one fetched-and-decoded week.

    python validate.py --raw RAW --decoded OUT.parquet --start-block A --end-block B \
        --start-ts T0 --end-ts T1 [--rpc URL] [--ref-rpc URL] [--samples 300] > results.json

Checks, each reported as pass/fail with its numbers:
1. block coverage: the raw unit files tile [A, B] with no gap or overlap;
2. boundaries: block A is the first with timestamp >= T0, block B the last before T1;
3. uniqueness of (transaction_hash, log_index); no `removed` logs;
4. contract coverage: both exchange-V2 contracts present;
5. canonical chain: sampled block hashes equal the node's canonical hashes;
6. receipts: for sampled blocks, the OrderFilled logs in eth_getBlockReceipts (a code path
   independent of eth_getLogs and the log index) equal ours, field by field;
7. optional --ref-rpc: an independent node, queried with eth_getLogs over sampled windows,
   returns the same (transaction_hash, log_index) sets.
"""

import argparse
import json
import os
import random
import sys

import polars as pl

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "collector"))
from contracts import EXCHANGES, ORDER_FILLED  # noqa: E402
from rpc import RPC, block_ts  # noqa: E402


def coverage(raw: str, a: int, b: int) -> dict:
    """Check that the unit files tile [a, b] exactly."""
    spans = sorted(
        tuple(map(int, f[:-8].split("_"))) for f in os.listdir(raw) if f.endswith(".parquet")
    )
    gaps = [(p[1], q[0]) for p, q in zip(spans, spans[1:], strict=False) if q[0] != p[1] + 1]
    ok = bool(spans) and spans[0][0] == a and spans[-1][1] == b and not gaps
    return {
        "pass": ok,
        "units": len(spans),
        "first": spans[0][0],
        "last": spans[-1][1],
        "gaps_or_overlaps": gaps[:10],
    }


def receipt_logs(rpc: RPC, n: int) -> set[tuple]:
    """OrderFilled logs of the exchanges in block n, read from its receipts."""
    out = set()
    for rc in rpc.call("eth_getBlockReceipts", [hex(n)]):
        for lg in rc["logs"]:
            if (
                lg["address"].lower() in EXCHANGES
                and lg["topics"]
                and lg["topics"][0] == ORDER_FILLED
            ):
                out.add(
                    (
                        lg["transactionHash"],
                        int(lg["logIndex"], 16),
                        lg["address"].lower(),
                        tuple(lg["topics"]),
                        lg["data"],
                    )
                )
    return out


def main() -> None:
    """Run every check and print a JSON report."""
    p = argparse.ArgumentParser()
    p.add_argument("--raw", required=True)
    p.add_argument("--decoded", required=True)
    p.add_argument("--start-block", type=int, required=True)
    p.add_argument("--end-block", type=int, required=True)
    p.add_argument("--start-ts", type=int, required=True)
    p.add_argument("--end-ts", type=int, required=True)
    p.add_argument("--rpc", default="http://127.0.0.1:8545")
    p.add_argument("--ref-rpc")
    p.add_argument("--samples", type=int, default=300)
    a = p.parse_args()
    rng = random.Random(0)
    rpc = RPC(a.rpc)
    rep: dict = {}

    rep["block_coverage"] = coverage(a.raw, a.start_block, a.end_block)
    ts = {
        n: block_ts(rpc, n)
        for n in (a.start_block - 1, a.start_block, a.end_block, a.end_block + 1)
    }
    rep["boundaries"] = {
        "pass": ts[a.start_block - 1] < a.start_ts <= ts[a.start_block]
        and ts[a.end_block] < a.end_ts <= ts[a.end_block + 1],
        "timestamps": {str(k): v for k, v in ts.items()},
    }

    df = pl.read_parquet(a.decoded)
    dup = df.height - df.select("transaction_hash", "log_index").n_unique()
    rep["uniqueness"] = {
        "pass": dup == 0 and not df["removed"].any(),
        "rows": df.height,
        "duplicates": dup,
        "removed": int(df["removed"].sum()),
    }
    by = dict(df.group_by("exchange").len().iter_rows())
    rep["contract_coverage"] = {
        "pass": by.get("ctf_v2", 0) > 0 and by.get("negrisk_v2", 0) > 0,
        "rows_by_exchange": by,
    }
    in_range = df["block_number"].is_between(a.start_block, a.end_block).all()
    rep["range"] = {
        "pass": bool(in_range),
        "min_block": df["block_number"].min(),
        "max_block": df["block_number"].max(),
    }

    blocks = rng.sample(range(a.start_block, a.end_block + 1), a.samples)
    hashes = dict(
        df.filter(pl.col("block_number").is_in(blocks))
        .select("block_number", "block_hash")
        .unique()
        .iter_rows()
    )
    bad_hash = [
        n
        for n, h in hashes.items()
        if rpc.call("eth_getBlockByNumber", [hex(n), False])["hash"] != h
    ]
    rep["canonical_chain"] = {
        "pass": not bad_hash,
        "blocks_checked": len(hashes),
        "mismatches": bad_hash[:10],
    }

    raw = (
        pl.scan_parquet(f"{a.raw}/*.parquet")
        .with_columns(bn=pl.col("blockNumber").str.slice(2).str.to_integer(base=16))
        .filter(pl.col("bn").is_in(blocks))
        .collect()
    )
    mism, n_logs = [], 0
    for n in blocks:
        ours = {
            (
                r["transactionHash"],
                int(r["logIndex"], 16),
                r["address"],
                tuple(r["topics"]),
                r["data"],
            )
            for r in raw.filter(pl.col("bn") == n).iter_rows(named=True)
        }
        theirs = receipt_logs(rpc, n)
        n_logs += len(theirs)
        if ours != theirs:
            mism.append({"block": n, "ours": len(ours), "receipts": len(theirs)})
    rep["receipts"] = {
        "pass": not mism,
        "blocks_checked": len(blocks),
        "logs_compared": n_logs,
        "mismatches": mism[:10],
    }

    if a.ref_rpc:
        ref, mism, n_ref = RPC(a.ref_rpc, timeout=60), [], 0
        for s in rng.sample(range(a.start_block, a.end_block - 9), 30):
            flt = {
                "fromBlock": hex(s),
                "toBlock": hex(s + 9),
                "address": list(EXCHANGES),
                "topics": [[ORDER_FILLED]],
            }
            theirs = {
                (lg["transactionHash"], int(lg["logIndex"], 16))
                for lg in ref.call("eth_getLogs", [flt])
            }
            ours = set(
                df.filter(pl.col("block_number").is_between(s, s + 9))
                .select("transaction_hash", "log_index")
                .iter_rows()
            )
            n_ref += len(theirs)
            if ours != theirs:
                mism.append({"first": s, "ours": len(ours), "ref": len(theirs)})
        rep["reference_node"] = {
            "pass": not mism,
            "url": a.ref_rpc,
            "windows": 30,
            "blocks_per_window": 10,
            "logs_compared": n_ref,
            "mismatches": mism[:10],
        }

    rep["all_pass"] = all(v["pass"] for v in rep.values() if isinstance(v, dict) and "pass" in v)
    print(json.dumps(rep, indent=2, default=str))


if __name__ == "__main__":
    main()
