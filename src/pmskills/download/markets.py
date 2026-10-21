"""Events, markets and tags from the Gamma API, as jsonl.gz files in data/raw/markets/.

Events and markets come from the keyset endpoints, newest update first; offset paging on
/events and /markets is capped at a few thousand records. A later run stops paging at the first
record not updated since the previous run, so it fetches only what changed. Tags are few and
fetched in full on every run. Each run writes new files named by its start time; existing files
are never touched, so a record can appear in several files and the latest `updatedAt` wins.
"""

import gzip
import json
import logging
import time
from collections.abc import Iterable, Iterator
from datetime import UTC, date, datetime
from itertools import chain, takewhile
from pathlib import Path
from typing import Any

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from pmskills.config import (
    GAMMA_API_URL,
    GAMMA_BACKOFF,
    GAMMA_PAGE_SIZE,
    GAMMA_REFRESH_OVERLAP,
    GAMMA_RETRIES,
    GAMMA_SLEEP,
    GAMMA_TIMEOUT,
)
from pmskills.paths import DataPaths

log = logging.getLogger(__name__)

STAMP_FORMAT = "%Y%m%dT%H%M%SZ"


def make_session() -> requests.Session:
    """A session that retries rate-limited and failed requests with exponential backoff."""
    retry = Retry(
        total=GAMMA_RETRIES,
        backoff_factor=GAMMA_BACKOFF,
        status_forcelist=(429, 500, 502, 503, 504),
        respect_retry_after_header=True,
    )
    session = requests.Session()
    session.mount("https://", HTTPAdapter(max_retries=retry))
    return session


def fetch_keyset(
    session: requests.Session, url: str, key: str, params: dict[str, str]
) -> Iterator[dict[str, Any]]:
    """Yield every record of a keyset endpoint, following `next_cursor` page by page."""
    params = {**params, "limit": str(GAMMA_PAGE_SIZE)}
    while True:
        resp = session.get(url, params=params, timeout=GAMMA_TIMEOUT)
        resp.raise_for_status()
        body = resp.json()
        records = body.get(key) or []
        yield from records
        cursor = body.get("next_cursor")
        if not records or not cursor:
            return
        params = {**params, "after_cursor": cursor}
        time.sleep(GAMMA_SLEEP)


def fetch_offset(session: requests.Session, url: str) -> Iterator[dict[str, Any]]:
    """Yield every record of a limit/offset endpoint, until a page comes back short."""
    offset = 0
    while True:
        params = {"limit": GAMMA_PAGE_SIZE, "offset": offset}
        resp = session.get(url, params=params, timeout=GAMMA_TIMEOUT)
        resp.raise_for_status()
        records = resp.json()
        yield from records
        if len(records) < GAMMA_PAGE_SIZE:
            return
        offset += GAMMA_PAGE_SIZE
        time.sleep(GAMMA_SLEEP)


def updated_since(
    records: Iterable[dict[str, Any]], cutoff: datetime | None
) -> Iterable[dict[str, Any]]:
    """The leading records updated at or after `cutoff`, for records sorted newest update first.

    Lazy: the pages behind the first older record are never requested. No cutoff keeps all.
    """
    if cutoff is None:
        return records
    return takewhile(lambda r: datetime.fromisoformat(r["updatedAt"]) >= cutoff, records)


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
    with gzip.open(tmp, "wt", encoding="utf-8") as f:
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
) -> dict[str, Path]:
    """Download events and markets updated since the last run, and all tags; return the files.

    `end_date_min` and `end_date_max` restrict events and markets to those ending in that window,
    a small universe for development. Use a separate data folder for such runs: the next run's
    cutoff comes from the file names and does not know about the window.
    """
    window = {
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
        cutoff = None if last is None else last - GAMMA_REFRESH_OVERLAP
        log.info("%s: fetching %s", name, "all" if cutoff is None else f"updated since {cutoff}")
        # /markets/keyset hides closed markets by default, so ask for both explicitly. Each
        # stream is sorted by update time on its own, so the cutoff applies per stream.
        streams = (
            updated_since(
                fetch_keyset(
                    session,
                    f"{GAMMA_API_URL}/{name}/keyset",
                    name,
                    {"order": "updatedAt", "ascending": "false", "closed": closed, **window},
                ),
                cutoff,
            )
            for closed in ("true", "false")
        )
        files[name] = out_dir / f"{name}_{stamp}.jsonl.gz"
        n = write_jsonl_gz(chain.from_iterable(streams), files[name])
        log.info("%s: %d records written to %s", name, n, files[name])
    files["tags"] = out_dir / f"tags_{stamp}.jsonl.gz"
    n = write_jsonl_gz(fetch_offset(session, f"{GAMMA_API_URL}/tags"), files["tags"])
    log.info("tags: %d records written to %s", n, files["tags"])
    return files
