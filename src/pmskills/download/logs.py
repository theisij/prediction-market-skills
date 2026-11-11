"""Fetch every log of a source (`LOG_SOURCES`) in a block range from the node, stored as received.

The range is cut into units of `unit` blocks. Each unit is one file, RAW/{first}_{last}.parquet
(written to a temp name, then renamed); a restart skips units with a file and an "ok" manifest
record; files from another start or unit stop the run, so units never overlap.
The run also stops if the node lacks part of the range (past its head, or no receipts at the start).
A unit's eth_getLogs call is split in half on any error until it succeeds, which
adapts the batch size to dense blocks. Every JSON field is kept as the node returned it (hex
strings); process/fills.py parses them. `pmskills download trades-v1` and `trades-v2` (the
exchanges' OrderFilled logs) and `pmskills download fee-refunds` (FeeRefunded logs) run
`fetch_range` once per month folder (`month_range`).

RAW/_manifest.jsonl gets one record per unit: block range, status, event count, eth_getLogs calls,
extraction time, RPC endpoint, output path, output SHA-256 and timings. A unit whose calls keep
failing is recorded as "failed" with no output file, never as an empty result, and the run exits
non-zero. RAW/_range.json holds the run's range and unit, written before any unit, so an
interrupted run leaves its missing units visible (`failed_units`).
"""

import datetime
import hashlib
import json
import os
import time
from collections.abc import Callable
from multiprocessing import Pool
from pathlib import Path

import polars as pl

from pmskills.contracts import LOG_SOURCES
from pmskills.download.rpc import RPC, block_ts, first_block_at

RAW_SCHEMA = {
    "address": pl.String, "topics": pl.List(pl.String), "data": pl.String,
    "blockNumber": pl.String, "blockHash": pl.String, "blockTimestamp": pl.String,
    "transactionHash": pl.String, "transactionIndex": pl.String, "logIndex": pl.String,
    "removed": pl.Boolean,
}  # fmt: skip
_rpc: RPC | None = None


def get_logs(
    rpc: RPC, a: int, b: int, calls: list[int], source: str = "order_filled_v2"
) -> list[dict]:
    """All logs of `source` (`LOG_SOURCES`) in blocks [a, b], halving the range on errors."""
    flt = {"fromBlock": hex(a), "toBlock": hex(b), **LOG_SOURCES[source]}
    for attempt in range(8):
        try:
            calls[0] += 1
            return rpc.call("eth_getLogs", [flt])
        except Exception:  # noqa: BLE001 - response too large, timeout or transport error
            if b > a:
                m = (a + b) // 2
                return get_logs(rpc, a, m, calls, source) + get_logs(rpc, m + 1, b, calls, source)
            time.sleep(min(2**attempt, 30))
    raise RuntimeError(f"block {a}: eth_getLogs failed 8 times")


def add_timestamps(rpc: RPC, logs: list[dict]) -> None:
    """Fill blockTimestamp from the block headers when the node does not include it in logs."""
    missing = sorted({lg["blockNumber"] for lg in logs if "blockTimestamp" not in lg})
    if not missing:
        return
    heads = rpc.batch([("eth_getBlockByNumber", [n, False]) for n in missing])
    ts = {h["number"]: h["timestamp"] for h in heads}
    for lg in logs:
        if "blockTimestamp" not in lg:
            lg["blockTimestamp"] = ts[lg["blockNumber"]]


def init(url: str) -> None:
    """Per-process RPC session."""
    global _rpc
    _rpc = RPC(url)


def sha256(path: str) -> str:
    """SHA-256 of a file, hex."""
    h = hashlib.sha256()
    with open(path, "rb") as f:
        while b := f.read(1 << 24):
            h.update(b)
    return h.hexdigest()


def fetch_unit(job: tuple[int, int, str, str]) -> dict:
    """Fetch one unit (first, last, folder, source), write its raw file, and return its manifest
    record."""
    a, b, out, source = job
    rpc = _rpc
    assert rpc is not None
    rpc.latencies.clear()
    t0, calls, b0 = time.perf_counter(), [0], rpc.bytes_in
    rec = {"first": a, "last": b, "rpc": rpc.url, "pid": os.getpid()}
    try:
        logs = get_logs(rpc, a, b, calls, source)
        add_timestamps(rpc, logs)
    except Exception as e:  # noqa: BLE001 - recorded as a failed unit, never as an empty one
        now = datetime.datetime.now(datetime.UTC).isoformat()
        return {
            **rec,
            "status": "failed",
            "error": repr(e),
            "attempts": calls[0],
            "extracted_at": now,
        }
    t1 = time.perf_counter()
    df = pl.DataFrame([{k: lg.get(k) for k in RAW_SCHEMA} for lg in logs], schema=RAW_SCHEMA)
    t2 = time.perf_counter()
    path = os.path.join(out, unit_name(a, b))
    df.write_parquet(path + ".tmp", compression="zstd")
    os.replace(path + ".tmp", path)
    t3 = time.perf_counter()
    lat = rpc.latencies
    return {
        **rec, "status": "ok", "logs": len(logs), "attempts": calls[0],
        "extracted_at": datetime.datetime.now(datetime.UTC).isoformat(), "path": path, "sha256": sha256(path),
        "bytes": rpc.bytes_in - b0, "rpc_s": t1 - t0, "frame_s": t2 - t1, "write_s": t3 - t2,
        "lat_mean": sum(lat) / len(lat), "lat_max": max(lat), "done_at": time.time(),
    }  # fmt: skip


def units(start: int, end: int, unit: int) -> list[tuple[int, int]]:
    """The (first, last) block ranges that tile [start, end] in steps of unit."""
    return [(s, min(s + unit - 1, end)) for s in range(start, end + 1, unit)]


def unit_name(first: int, last: int) -> str:
    """File name of a unit."""
    return f"{first:010d}_{last:010d}.parquet"


def check_range(rpc: RPC, start: int, end: int) -> str | None:
    """Why the node cannot serve [start, end], or None. Past its head, or below its oldest
    receipts, eth_getLogs may return [] instead of an error, which would be stored as empty units."""
    head = int(rpc.call("eth_blockNumber", []), 16)
    if end > head:
        return f"end block {end} is past the node's head {head}"
    try:
        receipts = rpc.call("eth_getBlockReceipts", [hex(start)])
    except Exception as e:  # noqa: BLE001 - any error means the node lacks the block's receipts
        receipts = e
    if not isinstance(receipts, list):
        return f"the node has no receipts for start block {start}: {receipts!r}"
    return None


def answers(url: str) -> bool:
    """Whether the node at `url` answers a call: a run whose units keep failing stops only when it
    does not."""
    try:
        RPC(url).call("eth_blockNumber", [])
    except Exception:  # noqa: BLE001 - any failure is no answer
        return False
    return True


def off_grid(existing: set[str], grid: list[tuple[int, int]]) -> list[str]:
    """Existing unit files that are not units of the current grid (another start block or unit size)."""
    return sorted(existing - {unit_name(a, b) for a, b in grid})


def write_range(folder: Path, rng: dict) -> None:
    """Write a folder's _range.json, unless it already holds `rng`: a run that adds no block leaves
    the file, and with it the checks of the folder that `pmskills validate` keeps, untouched."""
    f = folder / "_range.json"
    try:
        if json.loads(f.read_text()) == rng:
            return
    except (OSError, ValueError):
        pass
    f.write_text(json.dumps(rng))


def fetch_range(
    url: str,
    start: int,
    end: int,
    unit: int,
    workers: int,
    out: str,
    on_unit: Callable[[dict], None] = lambda rec: None,
    source: str = "order_filled_v2",
) -> dict:
    """Fetch every missing unit of [start, end] of the logs of `source` into `out` with a pool of
    `workers` processes and return the run's summary; `on_unit` gets each unit's manifest record
    once it is written.

    Raises ValueError, before fetching anything, if the node cannot serve the range or `out` holds
    units of another grid; RuntimeError once twice `workers` units in a row have failed and the
    node does not answer, as when it went down (the failures are in the manifest, so a rerun
    fetches them).
    """
    if why := check_range(RPC(url), start, end):
        raise ValueError(why)
    os.makedirs(out, exist_ok=True)
    done = {f for f in os.listdir(out) if f.endswith(".parquet")}
    grid = units(start, end, unit)
    if stray := off_grid(done, grid):
        raise ValueError(
            f"{len(stray)} files in {out} (e.g. {stray[0]}) are not on this run's grid: "
            "rerun with the same start and unit, or use a new folder"
        )
    write_range(Path(out), {"first": start, "last": end, "unit": unit})
    jobs = [(x, y, out, source) for x, y in todo(Path(out), grid)]
    if not jobs:
        return {
            "workers": workers,
            "units": 0,
            "logs": 0,
            "wall_s": 0.0,
            "logs_per_s": 0.0,
            "failed_units": 0,
        }
    manifest = Path(out) / "_manifest.jsonl"
    if manifest.exists() and manifest.stat().st_size:
        with open(manifest, "rb+") as f:  # a record cut off by a kill: end its line first
            f.seek(-1, os.SEEK_END)
            if f.read(1) != b"\n":
                f.write(b"\n")
    t0, n, failed, streak = time.time(), 0, 0, 0
    with (
        Pool(workers, init, (url,)) as pool,
        open(manifest, "a") as st,
    ):
        for rec in pool.imap_unordered(fetch_unit, jobs):
            rec.update(workers=workers, unit=unit)
            st.write(json.dumps(rec) + "\n")
            st.flush()
            n += rec.get("logs", 0)
            failed += rec["status"] != "ok"
            streak = streak + 1 if rec["status"] != "ok" else 0
            on_unit(rec)
            if streak >= 2 * workers:  # each unit spends minutes failing: stop if the node is down
                if not answers(url):
                    raise RuntimeError(
                        f"{out}: {streak} units in a row failed ({rec['error']}) and the node does "
                        "not answer: is it up? A rerun fetches the failed units"
                    )
                streak = 0  # the node is up: these blocks fail, not the node, so go on
    dt = time.time() - t0
    return {
        "workers": workers,
        "units": len(jobs),
        "logs": n,
        "wall_s": dt,
        "logs_per_s": n / max(dt, 1e-9),
        "failed_units": failed,
    }


def latest_records(out: Path) -> dict[str, dict]:
    """Each unit's latest manifest record in `out`, by file name. A line cut off (a run killed, or a
    full disk, mid-write) is skipped: its unit then has no record and is fetched again."""
    latest = {}
    if (out / "_manifest.jsonl").exists():
        with open(out / "_manifest.jsonl") as f:
            for line in f:
                try:
                    rec = json.loads(line)
                except json.JSONDecodeError:
                    continue
                latest[unit_name(rec["first"], rec["last"])] = rec
    return latest


def latest_status(out: Path) -> dict[str, str]:
    """The status of each unit's latest manifest record in `out`, by file name."""
    return {name: rec["status"] for name, rec in latest_records(out).items()}


def manifest_logs(out: Path, files: set[str]) -> int:
    """The logs of the unit files `files` (names) in `out`, each counted from its latest manifest
    record if "ok"."""
    return sum(
        rec["logs"]
        for name, rec in latest_records(out).items()
        if rec["status"] == "ok" and name in files
    )


def todo(out: Path, grid: list[tuple[int, int]]) -> list[tuple[int, int]]:
    """The units of `grid` still to fetch into `out`: those without a file or whose latest manifest
    record is not "ok" (a file written by a run that stopped before recording it)."""
    latest = latest_status(out)
    return [
        (a, b)
        for a, b in grid
        if latest.get(unit_name(a, b)) != "ok" or not (out / unit_name(a, b)).exists()
    ]


def failed_units(out: Path) -> list[str]:
    """The units of the range in out/_range.json not fetched yet (missing, or a latest manifest
    record that is not "ok"), as file names. Raises ValueError when `out` has no _range.json."""
    if not (out / "_range.json").exists():
        raise ValueError(f"{out}: no _range.json; rerun its download")
    r = json.loads((out / "_range.json").read_text())
    return [unit_name(a, b) for a, b in todo(out, units(r["first"], r["last"], r["unit"]))]


def next_month(day: datetime.date) -> datetime.date:
    """The first day of the month after the month of `day`."""
    return (day.replace(day=28) + datetime.timedelta(days=4)).replace(day=1)


def epoch(day: datetime.date) -> int:
    """Unix time of midnight UTC at the start of `day`."""
    return int(datetime.datetime(day.year, day.month, day.day, tzinfo=datetime.UTC).timestamp())


def month_range(rpc: RPC, month: datetime.date, unit: int, lo: int = 0) -> tuple[int, int] | None:
    """The blocks [first, last] of the month of `month` (UTC) that the node can serve on the unit
    grid from the month's first block: the whole month once the node has finalized its last block,
    else up to the last whole unit below the node's finalized block, so later runs only add units
    and no stored block can be reorganised away. None when no whole unit is there yet. `lo` is a
    block at or before the month's first, to shorten the search."""
    head = int(rpc.call("eth_getBlockByNumber", ["finalized", False])["number"], 16)
    start, end = epoch(month.replace(day=1)), epoch(next_month(month))
    first = first_block_at(rpc, start, lo, head)
    if block_ts(rpc, head) >= end:
        return first, first_block_at(rpc, end, first, head) - 1
    last = first + (head + 1 - first) // unit * unit - 1
    return (first, last) if last >= first and block_ts(rpc, first) >= start else None


def fetch_months(
    url: str,
    raw_dir: Path,
    first_month: datetime.date,
    unit: int,
    workers: int,
    on_unit: Callable[[dict], None] = lambda rec: None,
    source: str = "order_filled_v2",
    last_month: datetime.date | None = None,
) -> list[Path]:
    """Fetch the logs of `source` of every month from `first_month` to `last_month` (default: the
    node's finalized block) into raw_dir/YYYY-MM/, one folder per month as `fetch_range` writes
    it, and return the folders. Finished units are skipped.

    Raises RuntimeError after a month with failed units; a rerun retries them.
    """
    rpc, lo, month, folders = RPC(url), 0, first_month, []
    while (last_month is None or month <= last_month) and (
        rng := month_range(rpc, month, unit, lo)
    ):
        out = raw_dir / f"{month:%Y-%m}"
        summary = fetch_range(url, *rng, unit, workers, str(out), on_unit, source)
        if summary["failed_units"]:
            raise RuntimeError(f"{out}: {summary['failed_units']} units failed; rerun to retry")
        folders.append(out)
        lo, month = rng[1] + 1, next_month(month)
    return folders
