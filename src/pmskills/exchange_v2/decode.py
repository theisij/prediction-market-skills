"""Decode raw OrderFilled logs (fetch.py output) into one typed Parquet table.

    python -m pmskills.exchange_v2.decode RAW OUT.parquet

Columns follow the exchange-V2 ABI (contracts.py). Amounts and fees are uint256 on chain; they are stored as
Int64 after checking that the high bits are zero (6-decimal amounts need ~40 bits), so an overflow
fails loudly instead of truncating. tokenId uses the full 256 bits and is stored as a decimal string.
"""

import glob
import json
import sys
import time
from collections.abc import Sequence
from pathlib import Path

import polars as pl

from pmskills.exchange_v2.contracts import (
    DATA_WORDS,
    EXCHANGES,
    FEE_REFUNDED,
    FEE_REFUNDED_OLD,
    ORDER_FILLED,
)
from pmskills.paths import sql_path

# Raw files decoded at once. A month of raw columns does not fit in 240 GB, not even with the
# streaming engine, nor does a month-wide tokenId conversion (191M logs in May 2026, measured on
# Yale); 100 units hold ~14M logs.
BATCH_FILES = 100
INT_WORDS = ["side", "maker_amount_filled", "taker_amount_filled", "fee"]


def hex_int(col: str) -> pl.Expr:
    """Parse a 0x-prefixed hex string column as Int64."""
    return pl.col(col).str.slice(2).str.to_integer(base=16)


def decode(raw: pl.LazyFrame) -> pl.LazyFrame:
    """Raw logs to typed OrderFilled rows, one per (transaction_hash, log_index)."""
    words = {w: pl.col("data").str.slice(2 + 64 * i, 64) for i, w in enumerate(DATA_WORDS)}
    return (
        raw.filter(pl.col("topics").list.get(0) == ORDER_FILLED)
        .with_columns(**words)
        .with_columns(
            # high 49 hex digits (196 bits) must be zero for the Int64 parse below to be exact
            _overflow=pl.any_horizontal(
                [pl.col(w).str.slice(0, 49) != "0" * 49 for w in INT_WORDS]
            ),
            **{w: pl.col(w).str.slice(49).str.to_integer(base=16) for w in INT_WORDS},
        )
        .select(
            block_number=hex_int("blockNumber"),
            block_timestamp=pl.from_epoch(
                hex_int("blockTimestamp"), time_unit="s"
            ).dt.replace_time_zone("UTC"),
            transaction_hash=pl.col("transactionHash"),
            transaction_index=hex_int("transactionIndex").cast(pl.Int32),
            log_index=hex_int("logIndex").cast(pl.Int32),
            block_hash=pl.col("blockHash"),
            contract=pl.col("address"),
            exchange=pl.col("address").replace_strict(EXCHANGES),
            event_name=pl.lit("OrderFilled"),
            order_hash=pl.col("topics").list.get(1),
            maker="0x" + pl.col("topics").list.get(2).str.slice(26),
            taker="0x" + pl.col("topics").list.get(3).str.slice(26),
            side=pl.col("side").cast(pl.Int8),
            token_id_hex=pl.col("token_id"),
            maker_amount_filled=pl.col("maker_amount_filled"),
            taker_amount_filled=pl.col("taker_amount_filled"),
            fee=pl.col("fee"),
            builder="0x" + pl.col("builder"),
            metadata="0x" + pl.col("metadata"),
            removed=pl.col("removed"),
            _overflow=pl.col("_overflow"),
        )
    )


def refunds_sql(files: Sequence[Path]) -> str:
    """DuckDB query of the refund logs of both fee modules (contracts.py) in the raw files `files`:
    transaction_hash, order_hash (null for the old module), account (the old module's recipient;
    null for the new, whose refunds are matched by order hash), asset_hex (the old module's asset,
    64 hex digits; null for the new) and refund, in the units of the charged fee. A refund beyond
    Int64 fails the query.

    SQL rather than Polars, so a month of refunds (243M in 2026-03) streams into the trade table's
    join instead of being collected first."""
    paths = ", ".join(sql_path(f) for f in files)
    # data words start at 3 + 64 i (1-based): new (id, refund); old (token, to, id, amount)
    return f"""
        select
            transactionHash as transaction_hash,
            if(new, topics[2], null) as order_hash,
            if(new, null, '0x' || substr(data, 91, 40)) as account,
            if(new, null, substr(data, 131, 64)) as asset_hex,
            if(
                substr(amount, 1, 49) = '{"0" * 49}', ('0x' || substr(amount, 50))::bigint,
                error('a fee refund is beyond Int64')
            ) as refund
        from (
            select
                transactionHash, topics, data, topics[1] = '{FEE_REFUNDED}' as new,
                substr(data, if(new, 67, 195), 64) as amount
            from read_parquet([{paths}])
            where topics[1] in ('{FEE_REFUNDED}', '{FEE_REFUNDED_OLD}')
        )
    """


def decimal_ids(hexes: pl.Series) -> pl.Series:
    """256-bit token ids, hex without 0x, as decimal strings; each distinct id is converted once,
    as they are few."""
    ids = hexes.unique()
    dec = pl.Series([str(int(h, 16)) for h in ids], dtype=pl.String)
    return hexes.replace_strict(ids, dec, return_dtype=pl.String)


def finish(rows: pl.DataFrame) -> pl.DataFrame:
    """Decoded rows with the overflow checked and tokenId as a decimal string, sorted by
    (block_number, log_index)."""
    if rows["_overflow"].any():
        raise ValueError(f"{rows['_overflow'].sum()} logs have amounts beyond Int64")
    return (
        rows.drop("_overflow")
        .with_columns(token_id=decimal_ids(rows["token_id_hex"]))
        .drop("token_id_hex")
        .sort("block_number", "log_index")
    )


def decode_dir(raw_dir: str, columns: Sequence[str] = ()) -> pl.DataFrame:
    """Decode RAW/*.parquet into the final table, sorted by (block_number, log_index). `columns`,
    which must include those two, limits the table to them and token_id.

    Batches of files are finished one by one: the unit files of a folder are named by their
    non-overlapping block ranges, so the batches in file order are already in block order.
    """
    files = sorted(glob.glob(f"{raw_dir}/*.parquet"))
    parts = []
    for i in range(0, len(files), BATCH_FILES):
        rows = decode(pl.scan_parquet(files[i : i + BATCH_FILES]))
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
