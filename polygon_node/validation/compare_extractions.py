"""Compare two independent extractions of the same block range (different batch sizes and workers).

    python compare_extractions.py A.parquet B.parquet > compare_extractions.json

Both runs read the same node, so this tests the collector (batching, splitting, retries, ordering,
decoding), not the chain data. Expected: equal event-id sets and identical decoded rows.
"""

import json
import sys

import polars as pl

KEY = ["transaction_hash", "log_index"]


def main() -> None:
    """Print key-set differences and whether the decoded tables are identical."""
    a, b = (pl.read_parquet(p).sort("block_number", "log_index") for p in sys.argv[1:3])
    only_a = a.join(b, on=KEY, how="anti").height
    only_b = b.join(a, on=KEY, how="anti").height
    identical = a.equals(b)
    print(
        json.dumps(
            {
                "pass": only_a == 0 and only_b == 0 and identical,
                "rows_a": a.height,
                "rows_b": b.height,
                "only_a": only_a,
                "only_b": only_b,
                "decoded_rows_identical": identical,
            },
            indent=1,
        )
    )


if __name__ == "__main__":
    main()
