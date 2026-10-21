"""The pipeline's data folders. Every path in the package is built here."""

from dataclasses import dataclass
from pathlib import Path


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
    def interim_dir(self) -> Path:
        """Analysis tables built from the raw data."""
        return self.base_dir / "interim"

    @property
    def processed_dir(self) -> Path:
        """The monthly classification files."""
        return self.base_dir / "processed"
