"""Compare our decoded week with the wzsg/polymarket-orderfilled-v2 dataset (Hugging Face).

    python compare_wzsg.py OURS.parquet WZSG_DIR START_BLOCK END_BLOCK > compare.json

wzsg covers the two exchange-V2 contracts only, so the protocol-V2 proxy is left out of our side.
Rows are matched on (transaction_hash, log_index); every shared field of the matched rows is
compared after putting both sides in one form (lower-case hex, amounts as decimal strings).
"""

import json
import sys

import polars as pl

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


def main() -> None:
    """Print row counts, the one-sided keys and the per-field mismatch counts as JSON."""
    ours_path, wzsg_dir, a, b = sys.argv[1], sys.argv[2], int(sys.argv[3]), int(sys.argv[4])
    ours = norm(
        pl.scan_parquet(ours_path).filter(pl.col("exchange").is_in(["ctf_v2", "negrisk_v2"]))
    ).collect()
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
    mismatch = {f: int((both[f] != both[f"{f}_ref"]).sum()) for f in FIELDS}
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
    }
    out["pass"] = out["only_ours"] == 0 and out["only_wzsg"] == 0 and not any(mismatch.values())
    print(json.dumps(out, indent=1))


if __name__ == "__main__":
    main()
