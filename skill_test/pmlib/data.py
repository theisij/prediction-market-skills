"""Section 1 of main_20251231_working.ipynb: markets, mappings, trades, PnL, event split.

Each function reproduces one block of the original notebook; the cell numbers
in the docstrings refer to main_20251231_working.ipynb (commit 8ac6549).
Behaviour is kept as in the original, except where a docstring says otherwise.

Changes from the original, approved by Yunhan on 2026-10-07:
- trade amounts are converted to Float64 on load (the file stores Float32,
  and Float32 group sums lose up to 1.6% on the largest markets)
- summed PnL with |PnL| < PNL_ZERO_TOL is set to exactly 0 (see `zero_small`)
- first/last trade time is min/max of datetime, not row order
Commit aaaa580 holds the version that reproduces the original exactly.
"""
import json
import pickle
from datetime import datetime

import numpy as np
import pandas as pd
import polars as pl

from .config import (INPUTS, START_DATE, END_DATE_NEXT, SPLIT_SEED, PCT_TRAIN,
                     TAGS_MAIN, CTF_ADDR, NEGRISK_ADDR, PNL_ZERO_TOL)


def zero_small(e: pl.Expr) -> pl.Expr:
    """Set a summed PnL to exactly 0 when |PnL| < PNL_ZERO_TOL (rounding noise)."""
    return pl.when(e.abs() < PNL_ZERO_TOL).then(pl.lit(0.0)).otherwise(e)


# ── 1.1 Markets ──────────────────────────────────────────────────────────────
def load_markets() -> pd.DataFrame:
    """Markets created on/after START_DATE and closed before END_DATE_NEXT,
    with event fields, insider-prone label, tags and topic (cells 25-28)."""
    df = pd.read_parquet(INPUTS["markets"])
    df["createdAt_dt"] = pd.to_datetime(df["createdAt"], format="mixed")
    df["closedTime_dt"] = pd.to_datetime(df["closedTime"], format="mixed", errors="coerce")
    df["volume"] = df["volume"].astype(float)

    df = df[(df["createdAt_dt"] >= START_DATE) & (df["closedTime_dt"] < END_DATE_NEXT)].copy()
    df["token_first"] = df["clobTokenIds"].apply(lambda x: json.loads(x)[0] if isinstance(x, str) else None)

    # event fields from the first (only) event record; `!= None` kept from the original
    df["event_id"] = df["events"].apply(lambda x: int(x[0]["id"]) if x != None else None)  # noqa: E711
    df["event_title"] = df["events"].apply(lambda x: x[0]["title"] if x != None else None)  # noqa: E711
    df["event_volume"] = df["events"].apply(lambda x: x[0]["volume"] if x != None else None)  # noqa: E711
    df["event_creation"] = df["events"].apply(lambda x: x[0]["createdAt"] if x != None else None)  # noqa: E711
    df["event_closed"] = df["events"].apply(lambda x: x[0]["closedTime"] if x != None else None)  # noqa: E711

    df["outcomePrices_first"] = df["outcomePrices"].apply(lambda x: json.loads(x)[0] if isinstance(x, str) else None)
    df["num_markets_per_event"] = df.groupby("event_id")["conditionId"].transform("nunique")

    # insider-prone label (yes / unclear / no)
    df_class = pd.read_parquet(INPUTS["markets_classified"])
    df = pd.merge(df, df_class[["id", "insider_prone"]], on="id", how="left")

    # tags and topic: flag_<tag> = 1 if the event carries the tag; topic = last main tag in TAGS_MAIN
    link = load_event_tags()
    df = pd.merge(df, link, how="left", on="event_id")
    df["topic"] = df["topic"].fillna("Others")
    return df


def load_event_tags() -> pd.DataFrame:
    """Event -> tag list, main-tag flags and topic (cell 27)."""
    link = pd.read_parquet(INPUTS["link_event_tag"])
    link["event_id"] = link["event_id"].astype(int)
    for tag in TAGS_MAIN:
        link[f"flag_{tag}"] = link["tag_label"].apply(lambda x: 1 if tag in x else 0)
        link.loc[link[f"flag_{tag}"] == 1, "topic"] = tag
    return link


def build_market_tokens(df_markets: pd.DataFrame) -> pd.DataFrame:
    """One row per (market, outcome token), binary markets only (cell 31)."""
    def _to_list(x):
        if isinstance(x, list):
            return x
        if isinstance(x, str):
            try:
                return json.loads(x)
            except json.JSONDecodeError:
                return [None, None]
        return [None, None]

    tok = df_markets.copy()
    tok["clobTokenIds"] = tok["clobTokenIds"].apply(_to_list)
    tok["outcomes"] = tok["outcomes"].apply(_to_list)
    tok["outcomePrices"] = tok["outcomePrices"].apply(_to_list)
    tok["outcomes_count"] = tok["outcomes"].apply(lambda x: len(x))
    tok = tok[tok["outcomes_count"] == 2]
    tok = tok.explode(["clobTokenIds", "outcomes", "outcomePrices"], ignore_index=True)
    tok["outcomePrices"] = tok["outcomePrices"].astype(float)
    return tok


# ── 1.2 Mapping tables ───────────────────────────────────────────────────────
def load_mappings() -> dict:
    """String ids -> integer ids for assets, markets and accounts (cells 36, 39)."""
    out = {}
    for key in ["asset", "market", "account"]:
        with open(INPUTS[f"{key}_mapping"], "rb") as f:
            out[key] = pickle.load(f)
    return out


def exchange_ids(account_mapping: dict) -> tuple:
    """Integer ids of the CTF and NegRisk exchange contracts (cell 129)."""
    return account_mapping.get(CTF_ADDR, None), account_mapping.get(NEGRISK_ADDR, None)


def map_markets(df_markets: pd.DataFrame, df_tokens: pd.DataFrame, mappings: dict) -> tuple:
    """Convert to polars and attach integer market / token ids (cells 32, 38)."""
    df_map_asset = pl.DataFrame({"assetid_str": list(mappings["asset"].keys()),
                                 "assetid_int": list(mappings["asset"].values())})
    df_map_market = pl.DataFrame({"conditionId": list(mappings["market"].keys()),
                                  "marketid_int": list(mappings["market"].values())})

    mk = pl.from_pandas(df_markets).join(df_map_market, on="conditionId", how="inner")

    tok = (
        pl.from_pandas(df_tokens)
        .join(df_map_asset, left_on="clobTokenIds", right_on="assetid_str", how="inner")
        .join(df_map_asset.select(["assetid_str", "assetid_int"]), left_on="token_first",
              right_on="assetid_str", how="inner", suffix="_first")
        .join(df_map_market, left_on="conditionId", right_on="conditionId", how="inner")
    )
    return mk, tok


# ── 1.3 Trades ───────────────────────────────────────────────────────────────
def load_trades(usdc_id: int) -> pl.DataFrame:
    """All maker-side trades in the sample period, before linking to markets (cells 41-42).

    Section 2.1 (Figure 1) uses this frame; everything else uses `link_trades`.
    """
    raw = pl.scan_parquet(INPUTS["trades"]).collect(engine="streaming")
    raw = raw.rename({
        "makerAmountFilled": "maker_amount_filled",
        "takerAmountFilled": "taker_amount_filled",
        "makerAssetId": "maker_asset_id",
        "takerAssetId": "taker_asset_id",
        "transactionHash": "transaction_hash",
        "orderHash": "order_hash",
    }).with_columns(
        # stored as Float32; Float64 so that sums do not lose precision
        pl.col("maker_amount_filled").cast(pl.Float64),
        pl.col("taker_amount_filled").cast(pl.Float64),
    )
    usdc_maker = pl.col("maker_asset_id") == usdc_id
    tr = raw.with_columns(
        pl.from_epoch("timestamp", time_unit="s").alias("datetime"),
        # +1: maker gives USDC and buys the outcome token; -1: maker sells it
        pl.when(usdc_maker).then(pl.lit(1)).otherwise(pl.lit(-1)).alias("maker_direction"),
        pl.when(pl.col("taker_asset_id") == usdc_id).then(pl.lit(1)).otherwise(pl.lit(-1)).alias("taker_direction"),
        pl.when(pl.col("taker_asset_id") == usdc_id).then(pl.col("maker_asset_id"))
          .otherwise(pl.col("taker_asset_id")).alias("token_id"),
        pl.when(usdc_maker).then(pl.col("maker_amount_filled"))
          .otherwise(pl.col("taker_amount_filled")).alias("amount_usdc"),
        pl.when(usdc_maker).then(pl.col("taker_amount_filled"))
          .otherwise(pl.col("maker_amount_filled")).alias("share_token"),
    )
    tr = tr.with_columns((pl.col("amount_usdc") / pl.col("share_token")).alias("price"))
    tr = tr.select(["transaction_hash", "order_hash", "datetime", "maker", "maker_direction", "taker",
                    "token_id", "amount_usdc", "share_token", "price"])
    return tr.filter(
        (pl.col("datetime") >= datetime.strptime(START_DATE, "%Y-%m-%d"))
        & (pl.col("datetime") < datetime.strptime(END_DATE_NEXT, "%Y-%m-%d"))
    )


def link_trades(df_trade: pl.DataFrame, df_tokens: pl.DataFrame) -> pl.DataFrame:
    """Trades in sample markets with outcome, market, event, topic and maker PnL (cells 44-45)."""
    tr = df_trade.join(
        df_tokens.select(["assetid_int", "outcomePrices", "assetid_int_first", "marketid_int", "event_id", "topic"]),
        left_on="token_id", right_on="assetid_int", how="inner",
    )
    return tr.with_columns(
        ((pl.col("outcomePrices") - pl.col("price")) * pl.col("share_token") * pl.col("maker_direction"))
        .alias("pnl_actual")
    )


def add_trade_columns(tr: pl.DataFrame, ctf_id: int, negrisk_id: int, df_events: pl.DataFrame) -> pl.DataFrame:
    """Columns that later sections rebuilt many times, computed once.

    - flag_taker / flag_maker: maker/taker role of the order (cell 130)
    - *_firsttoken: price, outcome and direction expressed in the market's first token (cell 186)
    - flag_train: 1 if the trade's event is in the training set, 0 if test (cell 51)
    """
    is_first = pl.col("token_id") == pl.col("assetid_int_first")
    tr = tr.with_columns(
        pl.when((pl.col("taker") == ctf_id) | (pl.col("taker") == negrisk_id))
          .then(pl.lit(1)).otherwise(pl.lit(0)).alias("flag_taker"),
        pl.when((pl.col("taker") != ctf_id) & (pl.col("taker") != negrisk_id))
          .then(pl.lit(1)).otherwise(pl.lit(0)).alias("flag_maker"),
        pl.when(is_first).then(pl.col("price")).otherwise(1 - pl.col("price")).alias("price_firsttoken"),
        pl.when(is_first).then(pl.col("outcomePrices")).otherwise(1 - pl.col("outcomePrices")).alias("outcomeprice_firsttoken"),
        pl.when(is_first).then(pl.col("maker_direction")).otherwise(-pl.col("maker_direction")).alias("maker_direction_firsttoken"),
    )
    return tr.join(df_events.select(["event_id", "flag_train"]), on="event_id", how="left")


def sort_trades(tr: pl.DataFrame) -> pl.DataFrame:
    """Fix a row order so that every later step that depends on order is reproducible.

    The original frame has no defined order (it comes out of a join).
    """
    return tr.sort(["datetime", "transaction_hash", "order_hash", "maker", "taker", "token_id",
                    "share_token", "amount_usdc"])


# ── Account statistics (cells 45, 52) ────────────────────────────────────────
def account_stats(tr: pl.DataFrame) -> pl.DataFrame:
    """Account-level PnL and activity for any set of trades (full, train or test).

    Same definitions as cell 45 (full sample) and cell 52 (train/test), except
    first/last trade time (min/max of datetime, row order in the original) and
    summed PnL near zero set to 0 (total_pnl and the PnL behind the win rates).
    """
    acc = tr.group_by("maker").agg(
        pl.min("datetime").alias("datetime_firsttrade"),
        pl.max("datetime").alias("datetime_lasttrade"),
        zero_small(pl.sum("pnl_actual")).alias("total_pnl"),
        pl.n_unique("marketid_int").alias("num_markets"),
        pl.n_unique("event_id").alias("num_events"),
        pl.n_unique("topic").alias("num_topics"),
        pl.count("transaction_hash").alias("num_trades"),
        pl.sum("amount_usdc").alias("total_amount_usdc"),
        pl.sum("share_token").alias("total_share_token"),
        pl.mean("amount_usdc").alias("avg_amount_per_trade"),
    )
    # win rates: share of markets / events with positive PnL
    win_mkt = (tr.group_by(["maker", "marketid_int"]).agg(zero_small(pl.sum("pnl_actual")).alias("pnl_market"))
               .group_by("maker").agg((pl.col("pnl_market") > 0).cast(pl.Int32).mean().alias("winrate_market")))
    win_evt = (tr.group_by(["maker", "event_id"]).agg(zero_small(pl.sum("pnl_actual")).alias("pnl_event"))
               .group_by("maker").agg((pl.col("pnl_event") > 0).cast(pl.Int32).mean().alias("winrate_event")))
    acc = (acc.join(win_mkt, on="maker", how="left").join(win_evt, on="maker", how="left")
              .with_columns((pl.col("num_trades") / pl.col("num_markets")).alias("avg_trades_per_market")))
    return acc.sort("maker")


# ── 1.4 Sample selection and event split (cells 49-50) ───────────────────────
def restrict_markets(df_markets: pl.DataFrame, tr: pl.DataFrame) -> pl.DataFrame:
    """Keep markets with at least one trade in the sample (cell 49)."""
    return df_markets.filter(pl.col("marketid_int").is_in(tr["marketid_int"].unique().implode()))


def split_events(df_markets: pl.DataFrame, seed: int = SPLIT_SEED) -> pl.DataFrame:
    """Event table with a random 50/50 train/test split (cell 50): sorted event ids,
    np.random.RandomState(seed).permutation, first half = training.

    seed 0 since 2026-10-08 (Yunhan); the paper's split is seed 2026 (PAPER_SPLIT_SEED).
    RandomState(seed).permutation draws the same stream as np.random.seed(seed);
    np.random.permutation(...) in the original.
    """
    ev = (df_markets.select(["event_id", "createdAt_dt", "closedTime_dt", "volume"])
          .group_by("event_id")
          .agg(pl.min("createdAt_dt").alias("event_createdAt_dt"),
               pl.max("closedTime_dt").alias("event_closedTime_dt"),
               pl.sum("volume").alias("event_volume"))
          .to_pandas())
    ev["event_close_date"] = ev["event_closedTime_dt"].dt.date
    ev["event_close_monthend"] = ev["event_closedTime_dt"].dt.tz_localize(None).dt.to_period("M").dt.to_timestamp("M")

    rng = np.random.RandomState(seed)
    event_ids = np.sort(ev["event_id"].unique())
    shuffled = rng.permutation(event_ids)
    idx_train = int(len(shuffled) * PCT_TRAIN)
    train_events = set(shuffled[:idx_train])
    ev["flag_train"] = ev["event_id"].apply(lambda x: 1 if x in train_events else 0)
    # back to polars with the same event_id type as the trades, so joins match
    return (pl.from_pandas(ev)
            .with_columns(pl.col("event_id").cast(df_markets.schema["event_id"]))
            .sort("event_id"))


# ── Account-event table (input to the skill test) ────────────────────────────
def account_event_table(tr: pl.DataFrame) -> pl.DataFrame:
    """One row per (account, event): PnL, markets, trades, volume, train flag.

    Sorted by (maker, event_id); ae_id is the row number. This fixed order is
    what makes the simulated flips reproducible.
    """
    ae = (tr.group_by(["maker", "event_id"])
          .agg(zero_small(pl.sum("pnl_actual")).alias("pnl_ae"),
               pl.n_unique("marketid_int").alias("n_markets_ae"),
               pl.len().alias("n_trades_ae"),
               pl.sum("amount_usdc").alias("amount_usdc_ae"),
               pl.first("flag_train").alias("flag_train"))
          .sort(["maker", "event_id"]))
    return ae.with_row_index("ae_id")


# ── 1.5 Account records (cell 54) ────────────────────────────────────────────
def load_accounts(account_mapping: dict) -> pl.DataFrame:
    """Account creation / last-trade times, with the integer account id `maker` (cells 54, 250)."""
    acc = pd.read_parquet(INPUTS["accounts"])
    acc["creation_dt"] = pd.to_datetime(acc["creationTimestamp"], unit="s", utc=True)
    acc["lastTradedTimestamp"] = acc["lastTradedTimestamp"].replace("0", np.nan)
    acc["lastTraded_dt"] = pd.to_datetime(acc["lastTradedTimestamp"], unit="s", utc=True)
    acc["lastSeen_dt"] = pd.to_datetime(acc["lastSeenTimestamp"], unit="s", utc=True)
    df_map = pl.DataFrame({"id": list(account_mapping.keys()), "maker": list(account_mapping.values())})
    return pl.from_pandas(acc).join(df_map, on="id", how="inner")
