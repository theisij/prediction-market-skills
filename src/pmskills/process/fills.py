"""Raw log units (download/logs.py) to typed fills, one interim file per unit; and the fee refunds
as a DuckDB view (`refunds_sql`).

Columns follow the event layouts in contracts.py. Amounts and fees are uint256 on chain; they are
stored as Int64 after checking that the high bits are zero (6-decimal amounts need ~40 bits), so an
overflow fails loudly instead of truncating. Token and asset ids use the full 256 bits and are
stored as decimal strings.
"""

from collections.abc import Sequence
from pathlib import Path

import polars as pl

from pmskills.contracts import (
    DATA_WORDS_V1,
    DATA_WORDS_V2,
    EXCHANGE_V3,
    EXCHANGES_V2,
    FEE_REFUNDED,
    FEE_REFUNDED_OLD,
    ORDER_FILLED_V1,
    ORDER_FILLED_V2,
    PARLAY_MODULE,
)
from pmskills.paths import sql_path

AMOUNT_WORDS = ["maker_amount_filled", "taker_amount_filled", "fee"]
# The high 49 hex digits (196 bits) of a word must be zero for its Int64 parse to be exact.
HIGH = "0" * 49


def hex_int(col: str) -> pl.Expr:
    """Parse a 0x-prefixed hex string column as Int64."""
    return pl.col(col).str.slice(2).str.to_integer(base=16)


def data_words(words: list[str]) -> dict[str, pl.Expr]:
    """The 64-hex-digit words of the data section, by name."""
    return {w: pl.col("data").str.slice(2 + 64 * i, 64) for i, w in enumerate(words)}


def overflow(words: list[str]) -> pl.Expr:
    """Whether any of the data words `words` is beyond Int64."""
    return pl.any_horizontal([pl.col(w).str.slice(0, 49) != HIGH for w in words])


def word_ints(words: list[str]) -> dict[str, pl.Expr]:
    """The data words `words` as Int64, from their low 15 hex digits (`overflow` checks the
    rest)."""
    return {w: pl.col(w).str.slice(49).str.to_integer(base=16) for w in words}


def address(topic: int) -> pl.Expr:
    """The address in indexed topic `topic`, 0x-prefixed."""
    return "0x" + pl.col("topics").list.get(topic).str.slice(26)


def decode_v1(raw: pl.LazyFrame) -> pl.LazyFrame:
    """Raw logs to typed exchange V1 OrderFilled rows, in the columns the trade table reads
    (`trades.v1_fills_sql`), with the asset ids still as hex (`v1_fills` converts them)."""
    return (
        raw.filter(pl.col("topics").list.get(0) == ORDER_FILLED_V1)
        .with_columns(**data_words(DATA_WORDS_V1))
        .with_columns(_overflow=overflow(AMOUNT_WORDS), **word_ints(AMOUNT_WORDS))
        .select(
            timestamp=hex_int("blockTimestamp"),
            block_number=hex_int("blockNumber"),
            log_index=hex_int("logIndex").cast(pl.Int32),
            maker=address(2),
            taker=address(3),
            maker_asset_hex=pl.col("maker_asset_id"),
            taker_asset_hex=pl.col("taker_asset_id"),
            makerAmountFilled=pl.col("maker_amount_filled"),
            takerAmountFilled=pl.col("taker_amount_filled"),
            fee=pl.col("fee"),
            transactionHash=pl.col("transactionHash"),
            orderHash=pl.col("topics").list.get(1),
            _overflow=pl.col("_overflow"),
        )
    )


def decode_v2(raw: pl.LazyFrame) -> pl.LazyFrame:
    """Raw logs to typed exchange V2 OrderFilled rows, one per (transaction_hash, log_index)."""
    int_words = ["side", *AMOUNT_WORDS]
    return (
        raw.filter(pl.col("topics").list.get(0) == ORDER_FILLED_V2)
        .with_columns(**data_words(DATA_WORDS_V2))
        .with_columns(_overflow=overflow(int_words), **word_ints(int_words))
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
            exchange=pl.col("address").replace_strict(EXCHANGES_V2),
            event_name=pl.lit("OrderFilled"),
            order_hash=pl.col("topics").list.get(1),
            maker=address(2),
            taker=address(3),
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


def check_overflow(rows: pl.DataFrame) -> pl.DataFrame:
    """`rows` without the `_overflow` flag; raises ValueError if any row has it."""
    if rows["_overflow"].any():
        raise ValueError(f"{rows['_overflow'].sum()} logs have amounts beyond Int64")
    return rows.drop("_overflow")


def decimal_ids(hexes: pl.Series) -> pl.Series:
    """256-bit token ids, hex without 0x, as decimal strings; each distinct id is converted once,
    as they are few."""
    ids = hexes.unique()
    dec = pl.Series([str(int(h, 16)) for h in ids], dtype=pl.String)
    return hexes.replace_strict(ids, dec, return_dtype=pl.String)


def finish(rows: pl.DataFrame) -> pl.DataFrame:
    """Decoded exchange V2 rows with the overflow checked and tokenId as a decimal string, sorted
    by (block_number, log_index)."""
    rows = check_overflow(rows)
    return (
        rows.with_columns(token_id=decimal_ids(rows["token_id_hex"]))
        .drop("token_id_hex")
        .sort("block_number", "log_index")
    )


def v1_fills(raw: Path) -> pl.DataFrame:
    """The exchange V1 fills of a raw log unit in chain order, typed as the trade table reads them
    (`trades.v1_fills_sql`): timestamp in Unix seconds, accounts, asset ids as decimal strings
    ('0' is USDC), amounts and fee as Int64 in six decimals, transaction and order hash; and the
    log's key, block number and log index (`trades.reconcile`)."""
    rows = check_overflow(decode_v1(pl.scan_parquet(raw)).collect())
    return rows.with_columns(
        makerAssetId=decimal_ids(rows["maker_asset_hex"]),
        takerAssetId=decimal_ids(rows["taker_asset_hex"]),
    ).select(
        "timestamp", "maker", "taker", "makerAssetId", "takerAssetId", "makerAmountFilled",
        "takerAmountFilled", "fee", "transactionHash", "orderHash", "block_number", "log_index",
    )  # fmt: skip


def v2_fills(raw: Path) -> pl.DataFrame:
    """The trade table columns, before the market join, of the exchange V2 fills in a raw log unit,
    in block order. The maker's order side gives the direction: a BUY (side 0) gives makerAmount
    pUSD for takerAmount tokens, a SELL the reverse. The fee, set at match time, is pUSD on top of
    the amounts. ExchangeV3 parlay fills are left out (#40). The log's key, block number and log
    index, comes last (`trades.reconcile`)."""
    columns = ["block_number", "log_index", "block_timestamp", "maker", "taker", "side",
               "maker_amount_filled", "taker_amount_filled", "fee"]  # fmt: skip
    parlay = (pl.col("contract") == EXCHANGE_V3) & pl.col("token_id_hex").str.starts_with(
        PARLAY_MODULE
    )
    buy = pl.col("side") == 0
    maker, taker = pl.col("maker_amount_filled"), pl.col("taker_amount_filled")
    rows = decode_v2(pl.scan_parquet(raw)).filter(~parlay)
    return finish(rows.select(*columns, "token_id_hex", "_overflow").collect()).select(
        timestamp=pl.col("block_timestamp"),
        account=pl.col("maker"),
        counterparty=pl.col("taker"),
        token_id=pl.col("token_id"),
        direction=pl.when(buy).then(1).otherwise(-1).cast(pl.Int8),
        shares=pl.when(buy).then(taker).otherwise(maker) / 1e6,
        usdc=pl.when(buy).then(maker).otherwise(taker) / 1e6,
        is_taker=pl.col("taker").is_in(list(EXCHANGES_V2)),
        fee=pl.col("fee") / 1e6,
        block_number=pl.col("block_number"),
        log_index=pl.col("log_index"),
    )


def write(rows: pl.DataFrame, out: Path) -> None:
    """Write `rows` to `out` through a file renamed into place, so a killed run leaves none."""
    out.parent.mkdir(parents=True, exist_ok=True)
    tmp = out.with_suffix(".tmp")
    rows.write_parquet(tmp)
    tmp.rename(out)


def convert_v1_unit(raw: Path, out: Path) -> None:
    """Write the exchange V1 fills (`v1_fills`) of the raw log unit `raw` to `out`."""
    write(v1_fills(raw), out)


def convert_v2_unit(raw: Path, out: Path) -> None:
    """Write the exchange V2 fills (`v2_fills`) of the raw log unit `raw` to `out`."""
    write(v2_fills(raw), out)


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
                substr(amount, 1, 49) = '{HIGH}', ('0x' || substr(amount, 50))::bigint,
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
