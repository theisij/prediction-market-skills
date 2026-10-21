"""Command line: `pmskills download markets`."""

import argparse
import logging
from datetime import UTC, date, datetime
from pathlib import Path

from pmskills.download.markets import download_markets, make_session
from pmskills.paths import DEFAULT_DATA_DIR, DataPaths


def main(argv: list[str] | None = None) -> None:
    """Parse the arguments and run the requested stage."""
    parser = argparse.ArgumentParser(prog="pmskills", description=__doc__)
    parser.add_argument("--data-dir", type=Path, default=DEFAULT_DATA_DIR)
    stages = parser.add_subparsers(dest="stage", required=True)
    download = stages.add_parser("download", help="download raw data")
    download.add_argument("source", choices=["markets"])
    window = (
        "only events and markets ending between 00:00 UTC of these dates "
        "(development; use a separate --data-dir)"
    )
    download.add_argument("--end-date-min", type=date.fromisoformat, help=window)
    download.add_argument("--end-date-max", type=date.fromisoformat, help=window)
    args = parser.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    download_markets(
        DataPaths(args.data_dir),
        make_session(),
        datetime.now(UTC),
        end_date_min=args.end_date_min,
        end_date_max=args.end_date_max,
    )
