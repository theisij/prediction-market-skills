"""Paths, input file versions and constants for the clean pipeline.

Every path in the pipeline is built from ROOT, so the code does not depend on
the working directory. The pipeline writes only under OUT (Output_clean/);
`out_path` enforces this.
"""
from pathlib import Path

# ── Folders ──────────────────────────────────────────────────────────────────
# config.py -> pmlib -> clean -> Code -> Insider (project root)
ROOT = Path(__file__).resolve().parents[3]

DATA_POLY = ROOT / "Data" / "polymarket"          # raw inputs, read only
REF_OUTPUT = ROOT / "Output"                      # old results, read only (reference)

OUT = ROOT / "Output_clean"                       # the only place the pipeline writes
INTERMEDIATE = OUT / "intermediate"
TABLES = OUT / "tables"
FIGURES = OUT / "figures"
CHECKS = OUT / "checks"

# ── Input files (versions pinned here, nowhere else) ─────────────────────────
INPUTS = {
    "markets":          DATA_POLY / "market" / "polymarket_markets_20260125.parquet",
    "markets_classified": DATA_POLY / "processed" / "market" / "df_markets_classified.parquet",
    "link_event_tag":   DATA_POLY / "processed" / "linkingtable" / "link_eventid_tag_20260125.parquet",
    "asset_mapping":    DATA_POLY / "processed" / "mapping" / "asset_mapping_20251231.pkl",
    "market_mapping":   DATA_POLY / "processed" / "mapping" / "market_mapping_20251231.pkl",
    "account_mapping":  DATA_POLY / "processed" / "mapping" / "account_mapping_20251231.pkl",
    "trades":           DATA_POLY / "processed" / "trade" / "polymarket_trades_20251231.parquet",
    "accounts":         DATA_POLY / "account" / "polymarket_accounts_20260131.parquet",
    # UMA oracle data per market (first proposal, disputes, settlement), built from Polygon logs (report 18)
    "markets_uma":      DATA_POLY / "market" / "polymarket_markets_uma_20260125.parquet",
}

# ── Sample period ────────────────────────────────────────────────────────────
START_DATE = "2023-01-01"
END_DATE = "2025-12-31"
END_DATE_NEXT = "2026-01-01"      # exclusive upper bound

# ── Train/test split of events ───────────────────────────────────────────────
SPLIT_SEED = 0                    # Yunhan, 2026-10-08 (the paper's split used 2026)
PAPER_SPLIT_SEED = 2026           # only to check the code against the paper's stored split
PCT_TRAIN = 0.5

# ── Topics (Section 1.1 of the original notebook) ────────────────────────────
# main tags with over 1% of trading volume; when an event carries several,
# the LAST one in this list sets `topic` (original behaviour, kept as is)
TAGS_MAIN = ["Sports", "Politics", "Crypto", "Culture", "Economy", "Finance", "Tech"]

# ── PnL that is zero up to floating-point rounding ───────────────────────────
# a summed PnL with |PnL| < PNL_ZERO_TOL ($) is set to exactly 0, so that its
# sign (win / loss, Lucky / Unlucky) does not depend on summation order
# (Yunhan, 2026-10-07)
PNL_ZERO_TOL = 1e-9

# ── Exchange contracts: a trade whose taker is one of these is a taker order ─
CTF_ADDR = "0x4bFb41d5B3570DeFd03C39a9A4D8dE6Bd8B8982E".lower()
NEGRISK_ADDR = "0xC5d563A36AE78145C45a50134d48A1215220f80a".lower()


def out_path(rel: str, root: Path = OUT, overwrite: bool = False) -> Path:
    """Return a safe output path under Output_clean/.

    Refuses any path outside OUT, and refuses to replace an existing file
    unless overwrite=True. Creates the parent folder.
    """
    p = (root / rel).resolve()
    if not p.is_relative_to(OUT.resolve()):
        raise PermissionError(f"Refusing to write outside {OUT}: {p}")
    if p.exists() and not overwrite:
        raise FileExistsError(f"{p} exists; pass overwrite=True to replace it")
    p.parent.mkdir(parents=True, exist_ok=True)
    return p
