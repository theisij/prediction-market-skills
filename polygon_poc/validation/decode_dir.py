"""Decode a folder of raw OrderFilled unit files into one typed Parquet table, with the package's
`decode` and `finish`; print the row count and timings as JSON. Used by the POC's collector and
validation scripts; the pipeline decodes unit by unit in `process trades`.

    python decode_dir.py RAW OUT.parquet
"""

import glob
import json
import sys
import time
from collections.abc import Sequence

import polars as pl

from pmskills.process.fills import decode_v2, finish

# Raw files decoded at once. A month of raw columns does not fit in 240 GB, not even with the
# streaming engine, nor does a month-wide tokenId conversion (191M logs in May 2026, measured on
# Yale); 100 units hold ~14M logs.
BATCH_FILES = 100


def decode_dir(raw_dir: str, columns: Sequence[str] = ()) -> pl.DataFrame:
    """Decode RAW/*.parquet into the final table, sorted by (block_number, log_index). `columns`,
    which must include those two, limits the table to them and token_id.

    Batches of files are finished one by one: the unit files of a folder are named by their
    non-overlapping block ranges, so the batches in file order are already in block order.
    """
    files = sorted(glob.glob(f"{raw_dir}/*.parquet"))
    parts = []
    for i in range(0, len(files), BATCH_FILES):
        rows = decode_v2(pl.scan_parquet(files[i : i + BATCH_FILES]))
        if columns:
            rows = rows.select(*columns, "token_id_hex", "_overflow")
        parts.append(finish(rows.collect()))
    return pl.concat(parts)


def main() -> None:
    """Decode RAW/*.parquet into OUT, timing the decode and the write separately."""
    raw_dir, out = sys.argv[1], sys.argv[2]
    t0 = time.perf_counter()
    df = decode_dir(raw_dir)
    t1 = time.perf_counter()
    df.write_parquet(out, compression="zstd", compression_level=3, row_group_size=1 << 20)
    t2 = time.perf_counter()
    print(
        json.dumps(
            {
                "rows": df.height,
                "decode_s": t1 - t0,
                "write_s": t2 - t1,
                "rows_per_s_decode": df.height / (t1 - t0),
            }
        )
    )


if __name__ == "__main__":
    main()
