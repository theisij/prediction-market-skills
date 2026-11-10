"""Events, markets and tags from the Gamma API, as jsonl.gz files in data/raw/markets/.

The first download asks the keyset endpoints for every id from 0 to the highest, 100 ids per
request over parallel connections, so no record is missed whatever its fields. Later runs page
the keyset endpoints newest update first and stop at the first record not updated since the
previous run, so they fetch only what changed. Gamma rewrites `updatedAt` in batches and a record
updated while we page jumps behind the cursor, so they page more than once (`fetch_updated`).
(Offset paging on /events and /markets is capped at a few thousand records.) Every request asks
for both protocol versions, and requests to each endpoint are spaced to stay under its rate limit,
whatever the number of threads. Tags are few and fetched in full on every run. Each run writes new
files named by its start time; existing files are never touched, so a record can appear in several
files and the latest `updatedAt` wins.
"""

import gzip
import json
import logging
import threading
import time
from collections import deque
from collections.abc import Iterable, Iterator
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, date, datetime
from functools import partial
from itertools import islice, takewhile
from pathlib import Path
from typing import Any

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from pmskills import ui
from pmskills.config import (
    GAMMA_API_URL,
    GAMMA_BACKOFF,
    GAMMA_CONNECTIONS,
    GAMMA_GZIP_LEVEL,
    GAMMA_PAGE_SIZE,
    GAMMA_PASS_OVERLAP,
    GAMMA_PASSES,
    GAMMA_RATE,
    GAMMA_REFRESH_OVERLAP,
    GAMMA_RETRIES,
    GAMMA_TIMEOUT,
    GAMMA_VERSIONS,
)
from pmskills.paths import DataPaths

log = logging.getLogger(__name__)

STAMP_FORMAT = "%Y%m%dT%H%M%SZ"

Params = dict[str, str | list[str]]


class RateLimiter:
    """Spaces calls at least 1 / `rate` seconds apart, across all threads that share it."""

    def __init__(self, rate: float) -> None:
        self.interval = 1 / rate
        self.lock = threading.Lock()
        self.next_slot = time.monotonic()

    def wait(self) -> None:
        """Block until this caller's slot, then reserve the next one."""
        with self.lock:
            now = time.monotonic()
            slot = max(self.next_slot, now)
            self.next_slot = slot + self.interval
        time.sleep(slot - now)


LIMITERS: dict[str, RateLimiter] = {name: RateLimiter(rate) for name, rate in GAMMA_RATE.items()}


def gamma_adapter(connections: int = GAMMA_CONNECTIONS) -> HTTPAdapter:
    """An HTTPS adapter with a pool of `connections` that retries rate-limited and failed
    requests with exponential backoff. The retries bypass the rate limiter."""
    retry = Retry(
        total=GAMMA_RETRIES,
        backoff_factor=GAMMA_BACKOFF,
        status_forcelist=(429, 500, 502, 503, 504),
        respect_retry_after_header=True,
    )
    return HTTPAdapter(max_retries=retry, pool_maxsize=connections)


def make_session() -> requests.Session:
    """A session with the default `gamma_adapter`."""
    session = requests.Session()
    session.mount("https://", gamma_adapter())
    return session


def fetch_keyset(
    session: requests.Session, url: str, key: str, params: Params
) -> Iterator[dict[str, Any]]:
    """Yield every record of a keyset endpoint, all versions, following `next_cursor`."""
    params = {**params, "limit": str(GAMMA_PAGE_SIZE), "version": list(GAMMA_VERSIONS)}
    while True:
        LIMITERS[key].wait()
        resp = session.get(url, params=params, timeout=GAMMA_TIMEOUT)
        resp.raise_for_status()
        body = resp.json()
        records = body.get(key) or []
        yield from records
        cursor = body.get("next_cursor")
        if not records or not cursor:
            return
        params = {**params, "after_cursor": cursor}


def fetch_offset(session: requests.Session, name: str) -> Iterator[dict[str, Any]]:
    """Yield every record of the limit/offset endpoint `name`, until a page comes back short."""
    offset = 0
    while True:
        params = {"limit": GAMMA_PAGE_SIZE, "offset": offset}
        LIMITERS[name].wait()
        resp = session.get(f"{GAMMA_API_URL}/{name}", params=params, timeout=GAMMA_TIMEOUT)
        resp.raise_for_status()
        records = resp.json()
        yield from records
        if len(records) < GAMMA_PAGE_SIZE:
            return
        offset += GAMMA_PAGE_SIZE


def max_id(session: requests.Session, name: str) -> int:
    """The highest id of `name` ("events" or "markets"), open or closed."""
    url = f"{GAMMA_API_URL}/{name}/keyset"
    params: Params = {"order": "id", "ascending": "false"}
    return max(
        int(next(fetch_keyset(session, url, name, {**params, "closed": closed}))["id"])
        for closed in ("true", "false")
    )


def fetch_id_block(session: requests.Session, name: str, start: int) -> list[dict[str, Any]]:
    """Every record of `name` with an id in [start, start + GAMMA_PAGE_SIZE), open or closed.

    One request: the block fits in one page, and the API sends a cursor after a full page anyway.
    """
    ids = [str(i) for i in range(start, start + GAMMA_PAGE_SIZE)]
    url = f"{GAMMA_API_URL}/{name}/keyset"
    records = fetch_keyset(session, url, name, {"id": ids, "closed": "any"})
    return list(islice(records, GAMMA_PAGE_SIZE))


def scan_ids(
    session: requests.Session, name: str, top: int, connections: int = GAMMA_CONNECTIONS
) -> Iterator[dict[str, Any]]:
    """Every record of `name` with an id up to `top`, in id blocks over `connections` threads.

    Shows progress in id blocks, with the records found and the request rate.
    """
    starts = range(0, top + 1, GAMMA_PAGE_SIZE)
    t0 = time.monotonic()
    n = 0
    fetch = partial(fetch_id_block, session, name)
    todo = iter(starts)
    pool = ThreadPoolExecutor(connections)
    try:
        with ui.progress(len(starts), f"{name} id blocks") as advance:
            # At most two blocks per connection in flight, so blocks fetched faster than they are
            # written cannot pile up in memory.
            pending = deque(pool.submit(fetch, s) for s in islice(todo, 2 * connections))
            for i in range(1, len(starts) + 1):
                block = pending.popleft().result()
                pending.extend(pool.submit(fetch, s) for s in islice(todo, 1))
                yield from block
                n += len(block)
                rate = i / max(time.monotonic() - t0, 1e-9)
                advance(info=f"{ui.human(n)} records · {rate:.1f} req/s")
    finally:
        # On an error, drop the blocks not yet started.
        pool.shutdown(cancel_futures=True)


def updated_since(
    records: Iterable[dict[str, Any]], cutoff: datetime | None
) -> Iterable[dict[str, Any]]:
    """The leading records updated at or after `cutoff`, for records sorted newest update first.

    Lazy: the pages behind the first older record are never requested. No cutoff keeps all.
    """
    if cutoff is None:
        return records
    return takewhile(lambda r: datetime.fromisoformat(r["updatedAt"]) >= cutoff, records)


def fetch_updated(
    session: requests.Session, name: str, cutoff: datetime | None, window: Params
) -> Iterator[dict[str, Any]]:
    """Records of `name` updated since `cutoff` (all if None), restricted to `window`.

    A record updated during a pass jumps behind the cursor, and one that closes moves to the
    stream already read, so that pass misses it. Each later pass fetches what changed since the
    previous pass began, in less time; what the last pass misses, the next run's cutoff
    covers. A record can come twice, which `process.markets.latest` resolves.

    Gamma's CDN caches each URL for 5 minutes, so a repeated request gets the page it got before.
    The API ignores `nocache`; its value makes each pass's URLs new, so every pass reads fresh pages.
    """
    url = f"{GAMMA_API_URL}/{name}/keyset"
    for _ in range(GAMMA_PASSES):
        started = datetime.now(UTC)
        # Without ids, closed=any is refused and /markets/keyset defaults to open markets only, so
        # ask for closed and open separately. Each stream is sorted by update time on its own, so
        # the cutoff applies per stream.
        for closed in ("true", "false"):
            params: Params = {
                "order": "updatedAt",
                "ascending": "false",
                "closed": closed,
                "nocache": started.isoformat(),
                **window,
            }
            yield from updated_since(fetch_keyset(session, url, name, params), cutoff)
        cutoff = started - GAMMA_PASS_OVERLAP


def last_download(raw_dir: Path, name: str) -> datetime | None:
    """Start time of the latest completed download of `name`, read from the file names."""
    stamps = [
        datetime.strptime(p.name.removeprefix(f"{name}_").removesuffix(".jsonl.gz"), STAMP_FORMAT)
        for p in raw_dir.glob(f"{name}_*.jsonl.gz")
    ]
    return max(stamps).replace(tzinfo=UTC) if stamps else None


def write_jsonl_gz(records: Iterable[dict[str, Any]], path: Path) -> int:
    """Write records as gzipped JSON lines; return the count.

    Writes to a `.part` file renamed at the end, so a failed run leaves no file that would move
    the next run's cutoff.
    """
    tmp = path.with_name(path.name + ".part")
    n = 0
    with gzip.open(tmp, "wt", compresslevel=GAMMA_GZIP_LEVEL, encoding="utf-8") as f:
        for record in records:
            f.write(json.dumps(record) + "\n")
            n += 1
    tmp.rename(path)
    return n


def download_markets(
    paths: DataPaths,
    session: requests.Session,
    now: datetime,
    end_date_min: date | None = None,
    end_date_max: date | None = None,
    connections: int = GAMMA_CONNECTIONS,
) -> dict[str, Path]:
    """Download events and markets (all on the first run, else those updated since the last
    run) and all tags; return the files written.

    `end_date_min` and `end_date_max` restrict events and markets to those ending in that window,
    a small universe for development. Use a separate data folder for such runs: the next run's
    cutoff comes from the file names and does not know about the window. `connections` threads
    fetch the id blocks of the first download, and size the session's pool. The rate limiter
    spaces first requests only: retries bypass it, so more connections can mean larger retry
    bursts, and the default is right for Gamma.
    """
    session.mount("https://", gamma_adapter(connections))
    window: Params = {
        param: f"{d.isoformat()}T00:00:00Z"
        for param, d in (("end_date_min", end_date_min), ("end_date_max", end_date_max))
        if d is not None
    }
    out_dir = paths.raw_markets_dir
    out_dir.mkdir(parents=True, exist_ok=True)
    stamp = now.astimezone(UTC).strftime(STAMP_FORMAT)
    files: dict[str, Path] = {}
    for name in ("events", "markets"):
        last = last_download(out_dir, name)
        files[name] = out_dir / f"{name}_{stamp}.jsonl.gz"
        if last is None and not window:
            top = max_id(session, name)
            log.info("%s: first download, every id up to %d", name, top)
            n = write_jsonl_gz(scan_ids(session, name, top, connections), files[name])
        else:
            cutoff = None if last is None else last - GAMMA_REFRESH_OVERLAP
            log.info("%s: fetching %s", name, "all" if cutoff is None else f"since {cutoff}")
            records = fetch_updated(session, name, cutoff, window)
            with ui.progress(None, f"{name} records") as advance:
                n = write_jsonl_gz(ui.counting(records, advance), files[name])
        log.info("%s: %d records written to %s", name, n, files[name])
    files["tags"] = out_dir / f"tags_{stamp}.jsonl.gz"
    n = write_jsonl_gz(fetch_offset(session, "tags"), files["tags"])
    log.info("tags: %d records written to %s", n, files["tags"])
    return files
