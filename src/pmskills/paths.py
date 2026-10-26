"""The pipeline's data folders. Every path in the package is built here."""

from dataclasses import dataclass
from datetime import date
from pathlib import Path

# The repo's data/ folder, the default base directory of the command line.
DEFAULT_DATA_DIR: Path = Path(__file__).resolve().parents[2] / "data"

# The repo's .env file (git-ignored), read by the command line for GRAPH_API_KEY.
ENV_FILE: Path = DEFAULT_DATA_DIR.parent / ".env"


def sql_path(path: Path) -> str:
    """`path` as a DuckDB string literal, its quotes doubled so any folder name is safe in SQL."""
    return "'" + path.as_posix().replace("'", "''") + "'"


def is_current(out: Path, inputs: list[Path]) -> bool:
    """Whether `out` exists and is at least as new as every input."""
    return out.exists() and out.stat().st_mtime >= max(f.stat().st_mtime for f in inputs)


@dataclass(frozen=True)
class DataPaths:
    """The data folders, all under one base directory.

    base_dir/
        raw/        # downloaded data, as it arrives, never modified
        interim/    # analysis tables built from raw
        processed/  # the monthly classification files
    """

    base_dir: Path

    @property
    def raw_dir(self) -> Path:
        """Downloaded data."""
        return self.base_dir / "raw"

    @property
    def raw_markets_dir(self) -> Path:
        """Events, markets and tags from the Gamma API."""
        return self.raw_dir / "markets"

    @property
    def raw_trades_dir(self) -> Path:
        """Exchange V1 fills from the subgraph, one folder per month, one file per day."""
        return self.raw_dir / "trades"

    @property
    def raw_trades_exchange_v2_dir(self) -> Path:
        """Exchange V2 fills from a Polygon node, one folder per month, one file per block unit."""
        return self.raw_dir / "trades_exchange_v2"

    @property
    def interim_dir(self) -> Path:
        """Analysis tables built from the raw data."""
        return self.base_dir / "interim"

    @property
    def interim_markets_file(self) -> Path:
        """The market table, one row per binary market."""
        return self.interim_dir / "markets.parquet"

    @property
    def interim_trades_dir(self) -> Path:
        """The trade table, one file per month of fills."""
        return self.interim_dir / "trades"

    @property
    def interim_account_events_file(self) -> Path:
        """The account-event table, one row per account, event and month of resolution."""
        return self.interim_dir / "account_events.parquet"

    def account_events_file(self, last: date) -> Path:
        """The account-event table of the sample ending at month-end `last`."""
        return self.interim_dir / f"account_events_{last:%Y-%m-%d}.parquet"

    @property
    def processed_dir(self) -> Path:
        """The monthly classification files."""
        return self.base_dir / "processed"

    def classification_file(self, month_end: date) -> Path:
        """The classification file of a month-end."""
        return self.processed_dir / f"classification_{month_end:%Y-%m-%d}.parquet"
