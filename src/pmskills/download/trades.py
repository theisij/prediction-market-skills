"""Exchange V1 fills (`orderFilledEvents`) from the Polymarket subgraph, one file per UTC day.

A one-time download: the V1 history ends at the cutover to exchange V2 and no longer changes.
Days run in parallel, newest (busiest) first. Within a day, fills are read in timestamp order
(ties come back sorted by id). Billing is per request, so each request asks for several pages of
1000 fills as aliased fields with consecutive skips. The next request starts at the last timestamp
received and skips the rows of that second already stored, so requests never overlap.

Each response is appended to `trades_<day>.jsonl.part` and synced to disk before the next request,
so the `.part` file is its own checkpoint: a restart reads the resume point from its tail. A
finished day is gzipped to `trades_<day>.jsonl.gz`, verified, and the `.part` file removed; days
with a `.gz` file are never requested again. Billing and key errors stop the run at once; other
errors are retried with backoff and half the pages, and a request that keeps failing stops the
run rather than leave a gap.
"""

import gzip
import json
import logging
import os
import threading
import time
from concurrent.futures import FIRST_EXCEPTION, ThreadPoolExecutor, wait
from datetime import UTC, date, datetime, timedelta
from itertools import pairwise
from pathlib import Path
from typing import Any

import requests
from requests.adapters import HTTPAdapter

from pmskills import ui
from pmskills.config import (
    GRAPH_BACKOFF,
    GRAPH_BACKOFF_MAX,
    GRAPH_CONNECTIONS,
    GRAPH_GATEWAY_URL,
    GRAPH_PAGE_SIZE,
    GRAPH_PAGES_PER_QUERY,
    GRAPH_RETRIES,
    GRAPH_TIMEOUT,
    SAMPLE_START,
    TRADES_GZIP_LEVEL,
    TRADES_LAST_DAY,
    V1_SUBGRAPH_ID,
)
from pmskills.paths import DataPaths

log = logging.getLogger(__name__)

V1_URL = f"{GRAPH_GATEWAY_URL}/{V1_SUBGRAPH_ID}"

FIELDS = (
    "id transactionHash timestamp orderHash maker { id } taker { id } "
    "makerAssetId takerAssetId makerAmountFilled takerAmountFilled fee"
)

# Gateway errors that no retry can fix (github.com/edgeandnode/gateway, src/auth.rs).
FATAL_ERRORS = ("payment required", "spend limit", "api key", "not authorized")


class FatalError(RuntimeError):
    """An error that stops the whole run: billing, the key, or a malformed response."""


class Stats:
    """Counts across all threads, logged about once a minute."""

    def __init__(self, n_days: int, every: float = 60.0) -> None:
        self.lock = threading.Lock()
        self.n_days, self.every = n_days, every
        self.last_log = time.monotonic()
        self.queries = self.retries = self.rows = self.days = 0
        self.window_rows = 0
        self.latencies: list[float] = []
        self.advance: ui.Advance = lambda n=1, info="": None

    def response(self, rows: int, latency: float) -> None:
        """Record one stored response, and log if a minute has passed."""
        with self.lock:
            self.rows += rows
            self.window_rows += rows
            self.latencies.append(latency)
            if time.monotonic() - self.last_log >= self.every:
                self.log()

    def day_done(self) -> None:
        """Count a finished day and advance the progress by it."""
        with self.lock:
            self.days += 1
            rows, retries = self.rows, self.retries
        self.advance(info=f"{ui.human(rows)} rows · {retries} retries")

    def log(self) -> None:
        """Log totals, and rate and median latency since the last log. Caller holds the lock."""
        now = time.monotonic()
        lat = sorted(self.latencies)
        log.info(
            "%d/%d days, %d rows, %d queries (%d retries), %.0f rows/s, median %.1f s per query",
            self.days,
            self.n_days,
            self.rows,
            self.queries,
            self.retries,
            self.window_rows / max(now - self.last_log, 1e-9),
            lat[len(lat) // 2] if lat else 0.0,
        )
        self.last_log, self.window_rows, self.latencies = now, 0, []


def make_session(api_key: str, connections: int = GRAPH_CONNECTIONS) -> requests.Session:
    """A session sending the key in the Authorization header, one pooled connection per thread.

    No transport-level retries: `fetch` retries everything itself, so every query is counted.
    """
    if not api_key:
        raise FatalError("no Graph API key: set GRAPH_API_KEY (docs/guide.md)")
    session = requests.Session()
    session.headers["Authorization"] = f"Bearer {api_key}"
    session.mount("https://", HTTPAdapter(pool_maxsize=connections))
    return session


def check_key(session: requests.Session, url: str) -> None:
    """Send one small query, so that a wrong or unfunded key stops the run before any day starts.

    Raises FatalError when the gateway refuses the key or its billing; any other failure is left
    to the download's own retries.
    """
    resp = session.post(
        url, json={"query": "{ _meta { block { number } } }"}, timeout=GRAPH_TIMEOUT
    )
    if resp.status_code in (401, 402, 403):
        raise FatalError(f"the gateway refused the key: HTTP {resp.status_code}: {resp.text[:200]}")
    if any(f in resp.text.lower() for f in FATAL_ERRORS):
        raise FatalError(f"the gateway refused the key: {resp.text[:200]}")


def day_bounds(day: date) -> tuple[int, int]:
    """Unix seconds of the day's first second and of the next day's."""
    start = int(datetime(day.year, day.month, day.day, tzinfo=UTC).timestamp())
    return start, start + 86400


def day_file(raw_dir: Path, day: date) -> Path:
    """The finished file of `day`, in its month's folder."""
    return raw_dir / f"{day:%Y-%m}" / f"trades_{day.isoformat()}.jsonl.gz"


def part_file(out: Path) -> Path:
    """The in-progress file next to the finished file `out`."""
    return out.with_name(out.name.removesuffix(".gz") + ".part")


def build_query(pages: int) -> str:
    """A query for `pages` consecutive pages from ($ts, $skip), as aliases p0, p1, ..."""
    args = ", ".join(f"$s{j}: Int!" for j in range(pages))
    body = " ".join(
        f"p{j}: orderFilledEvents(first: {GRAPH_PAGE_SIZE}, skip: $s{j}, orderBy: timestamp, "
        f"orderDirection: asc, where: {{timestamp_gte: $ts, timestamp_lt: $end}}) {{ {FIELDS} }}"
        for j in range(pages)
    )
    return f"query ($ts: BigInt!, $end: BigInt!, {args}) {{ {body} }}"


def fetch(
    session: requests.Session, url: str, ts: int, end: int, skip: int, stats: Stats
) -> tuple[list[dict[str, Any]], int]:
    """Fills with ts <= timestamp < end after skipping `skip`, up to GRAPH_PAGES_PER_QUERY pages
    in one query; return them and the number of pages asked for.

    Retries transient failures (network, 5xx, 429, indexer errors) with capped exponential
    backoff and half the pages; raises FatalError on billing or key errors, or after
    GRAPH_RETRIES failures.
    """
    error = ""
    for attempt in range(GRAPH_RETRIES):
        pages = max(1, GRAPH_PAGES_PER_QUERY >> attempt)
        if attempt:
            with stats.lock:
                stats.retries += 1
            time.sleep(min(GRAPH_BACKOFF * 2 ** (attempt - 1), GRAPH_BACKOFF_MAX))
        with stats.lock:
            stats.queries += 1
        variables: dict[str, Any] = {"ts": str(ts), "end": str(end)}
        variables |= {f"s{j}": skip + j * GRAPH_PAGE_SIZE for j in range(pages)}
        try:
            resp = session.post(
                url,
                json={"query": build_query(pages), "variables": variables},
                timeout=GRAPH_TIMEOUT,
            )
            if resp.status_code in (401, 402, 403):
                raise FatalError(f"HTTP {resp.status_code}: {resp.text[:200]}")
            if resp.status_code == 429 or resp.status_code >= 500:
                error = f"HTTP {resp.status_code}"
            else:
                body = resp.json()
                errors = body.get("errors")
                if not errors and resp.status_code == 200:
                    data = body["data"]
                    return [r for j in range(pages) for r in data[f"p{j}"]], pages
                error = str(errors or f"HTTP {resp.status_code}: {resp.text[:200]}")
        except (requests.RequestException, ValueError, KeyError, TypeError, AttributeError) as e:
            error = repr(e)
        if any(f in error.lower() for f in FATAL_ERRORS):
            raise FatalError(error)
        log.warning("ts=%d skip=%d, attempt %d failed: %s", ts, skip, attempt + 1, error[:300])
    raise FatalError(f"ts={ts} skip={skip} failed {GRAPH_RETRIES} times: {error[:300]}")


def check_rows(rows: list[dict[str, Any]], after: tuple[int, str], end: int, pages: int) -> None:
    """Raise FatalError unless the rows continue strictly in (timestamp, id) order from `after`,
    the last stored fill, and end before `end`.

    The skip over a second's stored rows is exact only if every request returns that second's
    fills in id order; this catches an indexer that does not.
    """
    keys = [(int(r["timestamp"]), r["id"]) for r in rows]
    if len(rows) > pages * GRAPH_PAGE_SIZE:
        raise FatalError(f"response after {after}: more rows than asked for")
    if keys and not (
        after < keys[0] and keys[-1][0] < end and all(a < b for a, b in pairwise(keys))
    ):
        raise FatalError(f"response after {after}: not in (timestamp, id) order or outside the day")


def tied(rows: list[dict[str, Any]]) -> int:
    """The number of rows at the end of `rows` sharing the last row's timestamp."""
    last = rows[-1]["timestamp"]
    n = 0
    for r in reversed(rows):
        if r["timestamp"] != last:
            break
        n += 1
    return n


def next_position(rows: list[dict[str, Any]], ts: int, skip: int) -> tuple[int, int]:
    """Where the next query starts: the last timestamp received, skipping its rows already held."""
    last = int(rows[-1]["timestamp"])
    return (last, skip + len(rows)) if last == ts else (last, tied(rows))


def resume_point(part: Path, start: int) -> tuple[int, int, tuple[int, str]]:
    """The (timestamp, skip, last stored fill) to resume a day from its `.part` file.

    A line cut short by a crash is truncated first. Then the tail is read, doubling the read
    until it holds a row of an earlier second, to count the rows of the last second.
    """
    with open(part, "rb+") as f:
        size = f.seek(0, os.SEEK_END)
        chunk = 1 << 20
        while True:  # truncate after the last newline
            begin = max(0, size - chunk)
            f.seek(begin)
            cut = f.read().rfind(b"\n")
            if cut >= 0 or begin == 0:
                size = begin + cut + 1
                f.truncate(size)
                break
            chunk *= 2
        chunk = 1 << 20
        while size:
            begin = max(0, size - chunk)
            f.seek(begin)
            lines = f.read(size - begin).splitlines()[1 if begin else 0 :]
            rows = [json.loads(line) for line in lines]
            n = tied(rows)
            if n < len(rows) or begin == 0:
                last = (int(rows[-1]["timestamp"]), rows[-1]["id"])
                return last[0], n, last
            chunk *= 2
    return start, 0, (start - 1, "")


def finish_day(part: Path, out: Path) -> int:
    """Gzip `part` to `out`, verify the copy line for line, then remove `part`; return the rows."""
    tmp = out.with_name(out.name + ".tmp")
    n = 0
    with open(part, "rb") as src, gzip.open(tmp, "wb", compresslevel=TRADES_GZIP_LEVEL) as dst:
        while block := src.read(1 << 24):
            n += block.count(b"\n")
            dst.write(block)
    with gzip.open(tmp, "rb") as f:
        m = sum(block.count(b"\n") for block in iter(lambda: f.read(1 << 24), b""))
    if m != n:
        raise FatalError(f"{tmp}: {m} lines after gzip, {n} before")
    with open(tmp, "rb") as f:
        os.fsync(f.fileno())
    tmp.rename(out)
    part.unlink()
    return n


def download_day(
    session: requests.Session,
    url: str,
    raw_dir: Path,
    day: date,
    stop: threading.Event,
    stats: Stats,
) -> None:
    """Download one day to its `.part` file, resuming from it, and finish it unless stopped."""
    out = day_file(raw_dir, day)
    part = part_file(out)
    out.parent.mkdir(parents=True, exist_ok=True)
    start, end = day_bounds(day)
    ts, skip, after = resume_point(part, start) if part.exists() else (start, 0, (start - 1, ""))
    with open(part, "ab") as f:
        while not stop.is_set():
            t = time.monotonic()
            rows, pages = fetch(session, url, ts, end, skip, stats)
            check_rows(rows, after, end, pages)
            if rows:
                f.write("".join(json.dumps(r) + "\n" for r in rows).encode())
                f.flush()
                os.fsync(f.fileno())
                ts, skip = next_position(rows, ts, skip)
                after = (int(rows[-1]["timestamp"]), rows[-1]["id"])
            stats.response(len(rows), time.monotonic() - t)
            if len(rows) < pages * GRAPH_PAGE_SIZE:
                break
        else:
            return
    n = finish_day(part, out)
    stats.day_done()
    log.info("%s: %d fills", day, n)


def download_trades(
    paths: DataPaths,
    session: requests.Session,
    first_day: date = SAMPLE_START,
    last_day: date = TRADES_LAST_DAY,
    connections: int = GRAPH_CONNECTIONS,
) -> list[date]:
    """Download every day from `first_day` to `last_day` without a finished file, newest first;
    return the days done. Makes no query when every day is finished; otherwise checks the key
    first."""
    raw_dir = paths.raw_trades_dir
    days = [last_day - timedelta(days=i) for i in range((last_day - first_day).days + 1)]
    for day in days:  # a crash between rename and unlink leaves a .part next to a finished day
        if day_file(raw_dir, day).exists():
            part_file(day_file(raw_dir, day)).unlink(missing_ok=True)
    todo = [d for d in days if not day_file(raw_dir, d).exists()]
    log.info("%d of %d days to download, %d connections", len(todo), len(days), connections)
    if not todo:
        return []
    url = V1_URL
    check_key(session, url)
    stop, stats = threading.Event(), Stats(len(todo))
    with ui.progress(len(todo), "days") as stats.advance, ThreadPoolExecutor(connections) as pool:
        futures = [pool.submit(download_day, session, url, raw_dir, d, stop, stats) for d in todo]
        try:
            wait(futures, return_when=FIRST_EXCEPTION)
        finally:
            # After a failed day or Ctrl-C, running days store their current response and stop,
            # and queued days never start.
            stop.set()
            for f in futures:
                f.cancel()
    failed = [f for f in futures if not f.cancelled() and f.exception()]
    with stats.lock:
        stats.log()
    if failed:
        raise failed[0].exception()  # type: ignore[misc]
    return todo
