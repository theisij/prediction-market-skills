"""Fetch every missing unit of a block range of exchange OrderFilled logs from the node, with
`pmskills.exchange_v2.fetch.fetch_range`; print a progress line every 100 units and the run's
summary as JSON. The POC's collector (run_week.sbatch, benchmarks/scale.sh); the pipeline fetches
through `pmskills download`.

    python fetch_range.py --rpc http://127.0.0.1:8545 --start 95900000 --end 96200000 --out RAW --workers 8
"""

import argparse
import json
import sys
import time

from pmskills.exchange_v2.fetch import fetch_range


def main() -> None:
    """Fetch all missing units of the range given on the command line; print progress and the
    run's summary."""
    p = argparse.ArgumentParser()
    p.add_argument("--rpc", default="http://127.0.0.1:8545")
    p.add_argument("--start", type=int, required=True)
    p.add_argument("--end", type=int, required=True, help="last block, inclusive")
    p.add_argument("--unit", type=int, default=200)
    p.add_argument("--workers", type=int, default=8)
    p.add_argument("--out", required=True)
    a = p.parse_args()

    t0, seen = time.time(), {"units": 0, "logs": 0}

    def show(rec: dict) -> None:
        """Print a progress line every 100 units."""
        seen["units"] += 1
        seen["logs"] += rec.get("logs", 0)
        if seen["units"] % 100 == 0:
            dt, n = time.time() - t0, seen["logs"]
            print(
                f"{seen['units']} units  {n:,} logs  {dt:.0f} s  {n / dt:,.0f} logs/s", flush=True
            )

    try:
        summary = fetch_range(a.rpc, a.start, a.end, a.unit, a.workers, a.out, show)
    except ValueError as e:
        sys.exit(str(e))
    print(json.dumps(summary))
    if summary["failed_units"]:
        sys.exit(f"{summary['failed_units']} units failed; rerun to retry them")


if __name__ == "__main__":
    main()
