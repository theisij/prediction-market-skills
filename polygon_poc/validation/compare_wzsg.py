"""Compare our decoded week with the wzsg/polymarket-orderfilled-v2 dataset (Hugging Face).

    python compare_wzsg.py OURS.parquet WZSG_DIR START_BLOCK END_BLOCK [RPC] > compare.json

wzsg covers the two exchange-V2 contracts only, so the protocol-V2 proxy is left out of our side.
Rows are matched on (transaction_hash, log_index); every shared field of the matched rows is
compared after putting both sides in one form (lower-case hex, amounts as decimal strings).
Neither side is assumed correct: with RPC given, each event found on one side only (up to 50) is
looked up in its transaction receipt on that node.
"""

import json
import sys

import polars as pl

from pmskills.exchange_v2.contracts import EXCHANGES, ORDER_FILLED
from pmskills.exchange_v2.rpc import RPC

FIELDS = [
    "block_number", "contract", "order_hash", "maker", "taker", "side", "token_id",
    "maker_amount_filled", "taker_amount_filled", "fee", "builder", "metadata",
]  # fmt: skip
HEX = ["contract", "order_hash", "maker", "taker", "builder", "metadata"]
# wzsg stores the contract as a label, not an address.
WZSG_CONTRACTS = {
    "ctf_exchange_v2": "0xe111180000d2663c0091e4f400237545b87b996b",
    "negrisk_ctf_exchange_v2": "0xe2222d279d744050d28e00520010520000310f59",
}


def norm(lf: pl.LazyFrame) -> pl.LazyFrame:
    """Shared fields in one form: lower-case hex, integers as Int64, amounts as decimal strings."""
    return lf.select(
        pl.col("transaction_hash").str.to_lowercase(),
        pl.col("log_index").cast(pl.Int64),
        pl.col("block_number").cast(pl.Int64),
        pl.col("side").cast(pl.Int64),
        pl.col("token_id").cast(pl.String),
        *[pl.col(c).cast(pl.String) for c in ["maker_amount_filled", "taker_amount_filled", "fee"]],
        *[pl.col(c).str.to_lowercase() for c in HEX],
    )


def in_receipt(rpc: RPC, tx: str, log_index: int) -> bool:
    """Whether the transaction's receipt holds an exchange OrderFilled log at log_index."""
    r = rpc.call("eth_getTransactionReceipt", [tx])
    return any(
        int(lg["logIndex"], 16) == log_index
        and lg["address"] in EXCHANGES
        and lg["topics"][:1] == [ORDER_FILLED]
        for lg in (r or {}).get("logs", [])
    )


def daily(lf: pl.LazyFrame, ts: str) -> dict[str, int]:
    """Event count per UTC day."""
    d = lf.group_by(day=pl.col(ts).dt.date().cast(pl.String)).len().sort("day").collect()
    return dict(d.iter_rows())


def field_mismatches(both: pl.DataFrame) -> dict[str, int]:
    """Per field, the joined rows where ours and wzsg's (suffix _ref) differ; a null on one side
    counts as a difference."""
    return {f: int(both[f].ne_missing(both[f"{f}_ref"]).sum()) for f in FIELDS}


def main() -> None:
    """Print row counts, the one-sided keys and the per-field mismatch counts as JSON."""
    ours_path, wzsg_dir, a, b = sys.argv[1], sys.argv[2], int(sys.argv[3]), int(sys.argv[4])
    ours_lf = pl.scan_parquet(ours_path).filter(
        pl.col("exchange").is_in(["ctf_v2", "negrisk_v2"]), pl.col("block_number").is_between(a, b)
    )
    wz_lf = pl.scan_parquet(f"{wzsg_dir}/**/*.parquet", hive_partitioning=True)
    span = (
        wz_lf.select(lo=pl.col("block_number").min(), hi=pl.col("block_number").max())
        .collect()
        .row(0)
    )
    if not (span[0] <= a and span[1] >= b):
        print(json.dumps({"status": "NOT VERIFIED", "pass": False, "wzsg_blocks": span}))
        return
    ours = norm(ours_lf).collect()
    ref = (
        norm(
            pl.scan_parquet(f"{wzsg_dir}/**/*.parquet", hive_partitioning=True).filter(
                pl.col("block_number").is_between(a, b)
            )
        )
        .with_columns(pl.col("contract").replace(WZSG_CONTRACTS))
        .collect()
    )
    key = ["transaction_hash", "log_index"]
    only_ours = ours.join(ref, on=key, how="anti")
    only_ref = ref.join(ours, on=key, how="anti")
    both = ours.join(ref, on=key, how="inner", suffix="_ref")
    mismatch = field_mismatches(both)
    out = {
        "rows_ours": ours.height,
        "rows_wzsg": ref.height,
        "duplicate_keys_wzsg": ref.height - ref.select(key).n_unique(),
        "per_contract_ours": dict(ours.group_by("contract").len().iter_rows()),
        "per_contract_wzsg": dict(ref.group_by("contract").len().iter_rows()),
        "only_ours": only_ours.height,
        "only_wzsg": only_ref.height,
        "matched": both.height,
        "field_mismatches": mismatch,
        "only_ours_blocks": only_ours["block_number"].unique().sort().head(20).to_list(),
        "only_wzsg_blocks": only_ref["block_number"].unique().sort().head(20).to_list(),
        "unique_tx_ours": ours["transaction_hash"].n_unique(),
        "unique_tx_wzsg": ref["transaction_hash"].n_unique(),
        "daily_ours": daily(ours_lf, "block_timestamp"),
        "daily_wzsg": daily(wz_lf.filter(pl.col("block_number").is_between(a, b)), "datetime"),
        "wzsg_blocks_downloaded": span,
    }
    if len(sys.argv) > 5:
        rpc = RPC(sys.argv[5])
        out["receipt_lookup"] = {
            side: {
                f"{t}:{i}": in_receipt(rpc, t, i) for t, i in df.select(key).head(50).iter_rows()
            }
            for side, df in [("only_ours", only_ours), ("only_wzsg", only_ref)]
        }
    out["pass"] = (
        out["rows_ours"] == out["rows_wzsg"]
        and out["duplicate_keys_wzsg"] == 0
        and out["only_ours"] == 0
        and out["only_wzsg"] == 0
        and not any(mismatch.values())
    )
    out["status"] = "PASS" if out["pass"] else "FAIL"
    print(json.dumps(out, indent=1))


if __name__ == "__main__":
    main()
