"""Command line: `pmskills download markets | trades`."""

import argparse
import logging
import os
from datetime import UTC, date, datetime
from pathlib import Path

from pmskills.config import GRAPH_CONNECTIONS
from pmskills.download import trades
from pmskills.download.markets import download_markets, make_session
from pmskills.paths import DEFAULT_DATA_DIR, DataPaths


def main(argv: list[str] | None = None) -> None:
    """Parse the arguments and run the requested stage."""
    parser = argparse.ArgumentParser(prog="pmskills", description=__doc__)
    parser.add_argument("--data-dir", type=Path, default=DEFAULT_DATA_DIR)
    stages = parser.add_subparsers(dest="stage", required=True)
    download = stages.add_parser("download", help="download raw data")
    download.add_argument("source", choices=["markets", "trades"])
    window = (
        "only events and markets ending between 00:00 UTC of these dates "
        "(development; use a separate --data-dir)"
    )
    download.add_argument("--end-date-min", type=date.fromisoformat, help=window)
    download.add_argument("--end-date-max", type=date.fromisoformat, help=window)
    download.add_argument(
        "--connections", type=int, default=GRAPH_CONNECTIONS, help="trades: days in parallel"
    )
    args = parser.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    paths = DataPaths(args.data_dir)
    if args.source == "trades":
        if args.end_date_min or args.end_date_max:
            parser.error("the end-date window applies to markets only")
        key = os.environ.get("GRAPH_API_KEY")
        if not key:
            parser.error("GRAPH_API_KEY is not set (uv run --env-file .env pmskills ...)")
        session = trades.make_session(key, args.connections)
        trades.download_trades(paths, session, connections=args.connections)
        return
    download_markets(
        paths,
        make_session(),
        datetime.now(UTC),
        end_date_min=args.end_date_min,
        end_date_max=args.end_date_max,
    )
