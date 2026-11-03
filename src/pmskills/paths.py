"""The pipeline's data folders. Every path in the package is built here."""

import math
import os
import time
from dataclasses import dataclass
from datetime import date
from pathlib import Path

from pmskills.config import BUILD_VERSIONS

# The repo's data/ folder, the default base directory of the command line.
DEFAULT_DATA_DIR: Path = Path(__file__).resolve().parents[2] / "data"

# The repo's .env file (git-ignored), read by the command line for GRAPH_API_KEY.
ENV_FILE: Path = DEFAULT_DATA_DIR.parent / ".env"


def sql_path(path: Path) -> str:
    """`path` as a DuckDB string literal, its quotes doubled so any folder name is safe in SQL."""
    return "'" + path.as_posix().replace("'", "''") + "'"


def is_current(out: Path, inputs: list[Path], since: float = 0.0) -> bool:
    """Whether `out` exists, is at least as new as every input (true with none) and is newer than
    `since`, the start of a rebuild (`start_rebuild`): a file dated in the clock tick of that start
    may predate it, so it is rebuilt."""
    if not out.exists():
        return False
    t = out.stat().st_mtime
    return t > since and t >= max((f.stat().st_mtime for f in inputs), default=0.0)


def fs_now(folder: Path) -> float:
    """The time by the clock that dates the files in `folder`: the modification time of a file
    created there. Rebuilds and month builds are dated by it, so they compare with file times
    even when this machine's clock differs from the file server's."""
    f = folder / f".now.{os.getpid()}"
    f.touch()
    t = f.stat().st_mtime
    f.unlink()
    return t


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
    def raw_trades_v1_dir(self) -> Path:
        """Exchange V1 fills from the node, one folder of log units per month."""
        return self.raw_dir / "trades_v1"

    @property
    def raw_trades_exchange_v2_dir(self) -> Path:
        """Exchange V2 fills from a Polygon node, one folder per month, one file per block unit."""
        return self.raw_dir / "trades_exchange_v2"

    @property
    def raw_fee_refunds_dir(self) -> Path:
        """Exchange V1 fee refunds from a Polygon node, one folder per month, one file per block
        unit."""
        return self.raw_dir / "fee_refunds"

    @property
    def interim_dir(self) -> Path:
        """Analysis tables built from the raw data."""
        return self.base_dir / "interim"

    def version_file(self, layer: str) -> Path:
        """The code version (`config.BUILD_VERSIONS`) of the interim layer `layer`, dated by the
        start of the rebuild that version needed."""
        return self.interim_dir / "_versions" / layer

    @property
    def interim_markets_file(self) -> Path:
        """The market table, one row per binary market."""
        return self.interim_dir / "markets.parquet"

    @property
    def interim_trades_exchange_v1_dir(self) -> Path:
        """The fields of the raw exchange V1 days that the trade table reads, one file per day."""
        return self.interim_dir / "trades_exchange_v1"

    def exchange_v1_day_file(self, raw: Path) -> Path:
        """The typed copy of the raw exchange V1 day `raw` (raw/trades/YYYY-MM/X.jsonl.gz)."""
        name = raw.name.replace(".jsonl.gz", ".parquet")
        return self.interim_trades_exchange_v1_dir / raw.parent.name / name

    @property
    def interim_trades_exchange_v2_dir(self) -> Path:
        """The exchange V2 fills of the raw log units, one file per unit."""
        return self.interim_dir / "trades_exchange_v2"

    def exchange_v2_unit_file(self, raw: Path) -> Path:
        """The fills of the raw exchange V2 log unit `raw` (raw/trades_exchange_v2/YYYY-MM/X)."""
        return self.interim_trades_exchange_v2_dir / raw.parent.name / raw.name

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


def rebuilt_since(paths: DataPaths, layer: str) -> float:
    """Outputs of `layer` older than this time are stale: the start of its rebuild for the current
    code version (`start_rebuild`), 0 for version 1 with none recorded, and infinity when its
    recorded version is another."""
    f = paths.version_file(layer)
    version = int(f.read_text()) if f.exists() else 1
    if version != BUILD_VERSIONS[layer]:
        return math.inf
    return f.stat().st_mtime if f.exists() else 0.0


def start_rebuild(paths: DataPaths, layer: str, force: bool = False) -> float:
    """Start rebuilding `layer` if its code version changed, or if `force`: record the current
    version, dated now, so every output not newer than that is rebuilt, also by a later run after
    an interruption. Waits until the file clock has moved past that time, so files written
    afterwards are newer. Return `rebuilt_since`."""
    if force or rebuilt_since(paths, layer) == math.inf:
        f = paths.version_file(layer)
        f.parent.mkdir(parents=True, exist_ok=True)
        tmp = f.with_name(f".{layer}.{os.getpid()}.tmp")
        tmp.write_text(str(BUILD_VERSIONS[layer]))
        tmp.rename(f)
        while fs_now(f.parent) <= f.stat().st_mtime:
            time.sleep(0.001)
    return rebuilt_since(paths, layer)
