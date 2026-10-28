"""File-level integrity checks for one extraction: manifest, raw logs, decoded Parquet. No RPC.

    python files.py --raw RAW --decoded OUT.parquet --start-block A --end-block B > files.json

Needs eth-abi (uv run --with eth-abi). Checks, each PASS or FAIL with its numbers:
- manifest_coverage: the last record of every unit is "ok"; the ok units tile [A, B] with no gap
  or overlap; each unit file exists, its SHA-256 equals the manifest's and its row count equals the
  manifest's event count; no unit file is missing from the manifest.
- raw_events: (transaction_hash, log_index) unique; each log lies inside its unit's block range;
  address is an expected exchange; topic0 is OrderFilled with 4 topics; data is 7 words; hashes and
  indices are well-formed hex; none is `removed`.
- raw_to_decoded: the decoded key set equals the raw key set, one row each.
- parquet: the decoded file reads in full, schema as expected, no nulls, SHA-256 recorded.
- abi_independent: eth-abi decodes a random sample of raw logs; every decoded field must match,
  amounts compared as Python integers (no precision loss).
- determinism: decoding the raw files again gives a frame equal to the stored Parquet.
"""

import argparse
import json
import os
import random
from pathlib import Path

import polars as pl
from decode_dir import decode_dir
from eth_abi import decode as abi_decode

from pmskills.exchange_v2.contracts import EXCHANGES, ORDER_FILLED
from pmskills.exchange_v2.fetch import latest_records as unit_records
from pmskills.exchange_v2.fetch import sha256, unit_name

KEY = ["transaction_hash", "log_index"]
SCHEMA = {
    "block_number": pl.Int64, "block_timestamp": pl.Datetime("us", "UTC"),
    "transaction_hash": pl.String, "transaction_index": pl.Int32, "log_index": pl.Int32,
    "block_hash": pl.String, "contract": pl.String, "exchange": pl.String, "event_name": pl.String,
    "order_hash": pl.String, "maker": pl.String, "taker": pl.String, "side": pl.Int8,
    "maker_amount_filled": pl.Int64, "taker_amount_filled": pl.Int64, "fee": pl.Int64,
    "builder": pl.String, "metadata": pl.String, "removed": pl.Boolean, "token_id": pl.String,
}  # fmt: skip
DATA_TYPES = ["uint8", "uint256", "uint256", "uint256", "uint256", "bytes32", "bytes32"]


def latest_records(raw: str) -> dict[tuple[int, int], dict]:
    """The last manifest record of every unit (`pmskills.exchange_v2.fetch.latest_records`), keyed
    by (first, last): a rerun's record supersedes the earlier one (a failed unit retried and now
    ok). Raises FileNotFoundError without a manifest."""
    if not os.path.exists(os.path.join(raw, "_manifest.jsonl")):
        raise FileNotFoundError(os.path.join(raw, "_manifest.jsonl"))
    return {(r["first"], r["last"]): r for r in unit_records(Path(raw)).values()}


def manifest_coverage(raw: str, a: int, b: int) -> dict:
    """Check the manifest: all units ok, exact tiling of [a, b], files match their records."""
    recs = latest_records(raw)
    ok = sorted(k for k, r in recs.items() if r["status"] == "ok")
    failed = sorted(k for k, r in recs.items() if r["status"] != "ok")
    gaps = [(p[1], q[0]) for p, q in zip(ok, ok[1:], strict=False) if q[0] != p[1] + 1]
    files = {f for f in os.listdir(raw) if f.endswith(".parquet")}
    bad_files = []
    for k in ok:
        r, name = recs[k], unit_name(*k)
        path = os.path.join(raw, name)
        if (
            name not in files
            or sha256(path) != r["sha256"]
            or pl.scan_parquet(path).select(pl.len()).collect().item() != r["logs"]
        ):
            bad_files.append(name)
    unlisted = sorted(files - {unit_name(*k) for k in ok})
    tiled = bool(ok) and ok[0][0] == a and ok[-1][1] == b and not gaps
    return {
        "pass": tiled and not failed and not bad_files and not unlisted,
        "units_ok": len(ok),
        "units_failed": len(failed),
        "blocks_covered": sum(y - x + 1 for x, y in ok),
        "blocks_expected": b - a + 1,
        "gaps_or_overlaps": gaps[:20],
        "files_bad_checksum_or_count": bad_files[:20],
        "files_not_in_manifest": unlisted[:20],
        "events_in_manifest": sum(recs[k]["logs"] for k in ok),
        "attempts_total": sum(recs[k]["attempts"] for k in ok),
        "units_split_or_retried": sum(recs[k]["attempts"] > 1 for k in ok),
    }


def raw_frame(raw: str) -> pl.LazyFrame:
    """All raw unit files, with each row's unit range parsed from its file name."""
    return pl.scan_parquet(f"{raw}/*.parquet", include_file_paths="file").with_columns(
        unit_first=pl.col("file").str.extract(r"(\d{10})_\d{10}\.parquet$").cast(pl.Int64),
        unit_last=pl.col("file").str.extract(r"\d{10}_(\d{10})\.parquet$").cast(pl.Int64),
        bn=pl.col("blockNumber").str.slice(2).str.to_integer(base=16),
    )


def raw_events(raw: str, a: int, b: int) -> dict:
    """Validity of every raw log: unique key, in range, expected contract and event, well-formed."""
    hx = r"^0x[0-9a-f]+$"
    c = (
        raw_frame(raw)
        .select(
            rows=pl.len(),
            duplicates=pl.len() - pl.struct("transactionHash", "logIndex").n_unique(),
            outside_unit=(~pl.col("bn").is_between("unit_first", "unit_last")).sum(),
            outside_range=(~pl.col("bn").is_between(a, b)).sum(),
            unexpected_contract=(~pl.col("address").is_in(list(EXCHANGES))).sum(),
            wrong_topic0=(pl.col("topics").list.get(0) != ORDER_FILLED).sum(),
            wrong_topic_count=(pl.col("topics").list.len() != 4).sum(),
            wrong_data_length=(pl.col("data").str.len_bytes() != 2 + 64 * 7).sum(),
            bad_tx_hash=(~pl.col("transactionHash").str.contains(r"^0x[0-9a-f]{64}$")).sum(),
            bad_block_hash=(~pl.col("blockHash").str.contains(r"^0x[0-9a-f]{64}$")).sum(),
            bad_log_index=(~pl.col("logIndex").str.contains(hx)).sum(),
            bad_tx_index=(~pl.col("transactionIndex").str.contains(hx)).sum(),
            removed=pl.col("removed").sum(),
            nulls=pl.sum_horizontal(pl.all().exclude("file").null_count()),
        )
        .collect()
        .row(0, named=True)
    )
    counts = {k: int(v) for k, v in c.items()}
    return {"pass": all(v == 0 for k, v in counts.items() if k != "rows"), **counts}


def raw_to_decoded(raw: str, dec: pl.DataFrame) -> dict:
    """The decoded key set equals the raw key set, one decoded row per raw log."""
    rk = (
        raw_frame(raw)
        .select(
            transaction_hash=pl.col("transactionHash"),
            log_index=pl.col("logIndex").str.slice(2).str.to_integer(base=16).cast(pl.Int32),
        )
        .collect()
    )
    dk = dec.select(KEY)
    only_raw = rk.join(dk, on=KEY, how="anti").height
    only_dec = dk.join(rk, on=KEY, how="anti").height
    return {
        "pass": rk.height == dk.height and only_raw == 0 and only_dec == 0,
        "raw_rows": rk.height,
        "decoded_rows": dk.height,
        "raw_not_decoded": only_raw,
        "decoded_not_raw": only_dec,
    }


def parquet_check(path: str, dec: pl.DataFrame) -> dict:
    """Schema, nulls, key uniqueness and checksum of the decoded Parquet file."""
    schema = dict(pl.read_parquet_schema(path))
    nulls = {k: v for k, v in dec.null_count().row(0, named=True).items() if v}
    dups = dec.height - dec.select(KEY).n_unique()
    return {
        "pass": schema == SCHEMA and not nulls and dups == 0,
        "rows": dec.height,
        "schema_matches": schema == SCHEMA,
        "schema_diff": {k: str(v) for k, v in schema.items() if SCHEMA.get(k) != v},
        "null_counts": nulls,
        "duplicate_keys": dups,
        "bytes": os.path.getsize(path),
        "sha256": sha256(path),
    }


def abi_independent(raw: str, dec: pl.DataFrame, n: int, seed: int) -> dict:
    """Decode a random sample of raw logs with eth-abi and compare every field exactly."""
    lf = raw_frame(raw).drop("file", "unit_first", "unit_last", "bn")
    rows = lf.select(pl.len()).collect().item()
    idx = random.Random(seed).sample(range(rows), min(n, rows))  # only these rows are read
    sample = lf.with_row_index("_i").filter(pl.col("_i").is_in(idx)).drop("_i").collect()
    ours = {
        (r["transaction_hash"], r["log_index"]): r
        for r in dec.join(
            sample.select(
                transaction_hash=pl.col("transactionHash"),
                log_index=pl.col("logIndex").str.slice(2).str.to_integer(base=16).cast(pl.Int32),
            ),
            on=KEY,
        ).iter_rows(named=True)
    }
    mism: dict[str, int] = {}
    for r in sample.iter_rows(named=True):
        side, token, mk, tk, fee, builder, meta = abi_decode(
            DATA_TYPES, bytes.fromhex(r["data"][2:])
        )
        t = r["topics"]
        exp = {
            "block_number": int(r["blockNumber"], 16),
            "block_timestamp": int(r["blockTimestamp"], 16),
            "transaction_index": int(r["transactionIndex"], 16),
            "block_hash": r["blockHash"],
            "contract": r["address"],
            "exchange": EXCHANGES[r["address"]],
            "order_hash": t[1],
            "maker": abi_decode(["address"], bytes.fromhex(t[2][2:]))[0].lower(),
            "taker": abi_decode(["address"], bytes.fromhex(t[3][2:]))[0].lower(),
            "side": side,
            "token_id": str(token),
            "maker_amount_filled": mk,
            "taker_amount_filled": tk,
            "fee": fee,
            "builder": "0x" + builder.hex(),
            "metadata": "0x" + meta.hex(),
        }
        got = ours.get((r["transactionHash"], int(r["logIndex"], 16)))
        if got is None:
            mism["missing"] = mism.get("missing", 0) + 1
            continue
        got = {**got, "block_timestamp": int(got["block_timestamp"].timestamp())}
        for k, v in exp.items():
            if got[k] != v:  # Int64 vs Python int compares exactly
                mism[k] = mism.get(k, 0) + 1
    return {"pass": not mism, "sampled": sample.height, "seed": seed, "mismatches": mism}


def main() -> None:
    """Run the file checks and print them as JSON."""
    p = argparse.ArgumentParser()
    p.add_argument("--raw", required=True)
    p.add_argument("--decoded", required=True)
    p.add_argument("--start-block", type=int, required=True)
    p.add_argument("--end-block", type=int, required=True)
    p.add_argument("--abi-sample", type=int, default=200_000)
    p.add_argument("--seed", type=int, default=20260713)
    a = p.parse_args()
    dec = pl.read_parquet(a.decoded)
    out = {
        "manifest_coverage": manifest_coverage(a.raw, a.start_block, a.end_block),
        "raw_events": raw_events(a.raw, a.start_block, a.end_block),
        "raw_to_decoded": raw_to_decoded(a.raw, dec),
        "parquet": parquet_check(a.decoded, dec),
        "abi_independent": abi_independent(a.raw, dec, a.abi_sample, a.seed),
    }
    again = decode_dir(a.raw)
    out["determinism"] = {"pass": again.equals(dec), "rows": again.height}
    out["all_pass"] = all(v["pass"] for v in out.values())
    print(json.dumps(out, indent=1))


if __name__ == "__main__":
    main()
