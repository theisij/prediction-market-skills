"""Tests for pmskills.download.markets, against a fake Gamma API."""

import gzip
import json
import threading
import time
from collections.abc import Callable
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from pmskills import config
from pmskills.download import markets
from pmskills.paths import DataPaths

T0 = datetime(2026, 1, 1, tzinfo=UTC)
REAL_SLEEP = time.sleep  # captured before the autouse fixture stubs it out


class FakeResponse:
    """A response with a fixed JSON body."""

    def __init__(self, body: Any) -> None:
        self.body = body

    def raise_for_status(self) -> None:
        """Never fails."""

    def json(self) -> Any:
        """The fixed body."""
        return self.body


class FakeSession:
    """Answers each GET with `route(url, params)` and records the calls."""

    def __init__(self, route: Callable[[str, dict[str, Any]], Any]) -> None:
        self.route = route
        self.calls: list[tuple[str, dict[str, Any]]] = []

    def get(self, url: str, params: dict[str, Any], timeout: float) -> FakeResponse:
        """Record the call and return the routed body."""
        self.calls.append((url, dict(params)))
        return FakeResponse(self.route(url, params))

    def mount(self, prefix: str, adapter: Any) -> None:
        """Ignore the adapter: there is no HTTP here."""


def gamma(db: dict[str, list[dict[str, Any]]]) -> Callable[[str, dict[str, Any]], Any]:
    """A fake Gamma API serving `db`: offset tags; keyset events/markets by id list, or open or
    closed sorted newest first by `order` (update time or id)."""

    def route(url: str, params: dict[str, Any]) -> Any:
        """The body the live API would send for `url` and `params`."""
        limit = int(params["limit"])
        if url.endswith("/tags"):
            return db["tags"][params["offset"] : params["offset"] + limit]
        name = url.split("/")[-2]
        if "id" in params:
            # Like the live API: a cursor after a full page, then an empty page.
            rows = (
                [] if "after_cursor" in params else [r for r in db[name] if r["id"] in params["id"]]
            )
            return {name: rows, **({"next_cursor": "end"} if len(rows) == limit else {})}
        rows = sorted(
            (r for r in db[name] if str(r["closed"]).lower() == params["closed"]),
            key=lambda r: int(r["id"]) if params["order"] == "id" else r["updatedAt"],
            reverse=True,
        )
        start = int(params.get("after_cursor", 0))
        end = start + limit
        return {name: rows[start:end], **({"next_cursor": str(end)} if end < len(rows) else {})}

    return route


def record(id_: int, updated: datetime, closed: bool = True) -> dict[str, Any]:
    """A Gamma record with an id, an update time and a closed flag."""
    return {"id": str(id_), "updatedAt": updated.isoformat(), "closed": closed}


def read_ids(path: Path) -> set[str]:
    """The record ids in a jsonl.gz file."""
    with gzip.open(path, "rt", encoding="utf-8") as f:
        return {json.loads(line)["id"] for line in f}


@pytest.fixture(autouse=True)
def small_pages(monkeypatch: pytest.MonkeyPatch) -> None:
    """Two records per page so a few records span several pages; no sleeping."""
    monkeypatch.setattr(markets, "GAMMA_PAGE_SIZE", 2)
    monkeypatch.setattr(markets.time, "sleep", lambda _: None)


@pytest.mark.unit
def test_fetch_keyset_follows_cursor() -> None:
    """All pages are read in order, each request carrying the previous page's cursor."""
    rows = [record(i, T0 - timedelta(days=i)) for i in range(5)]
    session = FakeSession(gamma({"markets": rows}))
    params = {"closed": "true", "order": "updatedAt"}
    got = list(markets.fetch_keyset(session, "x/markets/keyset", "markets", params))  # type: ignore[arg-type]
    assert [r["id"] for r in got] == ["0", "1", "2", "3", "4"]
    assert [p.get("after_cursor") for _, p in session.calls] == [None, "2", "4"]
    # The API returns v1 records only, unless asked for every version.
    assert all(p["version"] == list(config.GAMMA_VERSIONS) for _, p in session.calls)


@pytest.mark.unit
def test_scan_ids_finds_every_record(caplog: pytest.LogCaptureFixture) -> None:
    """The id scan returns every record up to the highest id, open or closed, in id order,
    and logs its progress through to the last block."""
    ids = [0, 3, 4, 7]  # sparse, and the highest id is closed
    rows = [record(i, T0 - timedelta(days=i), closed=i != 7 and i % 2 == 0) for i in ids]
    session = FakeSession(gamma({"markets": rows}))
    top = markets.max_id(session, "markets")  # type: ignore[arg-type]
    assert top == 7
    with caplog.at_level("INFO"):
        got = list(markets.scan_ids(session, "markets", top))  # type: ignore[arg-type]
    assert [r["id"] for r in got] == ["0", "3", "4", "7"]
    blocks = [p for _, p in session.calls if "id" in p]  # in the order the threads sent them
    assert sorted(b["id"] for b in blocks) == [["0", "1"], ["2", "3"], ["4", "5"], ["6", "7"]]
    assert all(b["closed"] == "any" for b in blocks)
    assert "markets id blocks: 4/4 (100%), 4 records" in caplog.text


@pytest.mark.unit
def test_fetch_offset_stops_on_short_page() -> None:
    """Offsets advance by the page size and paging stops at the first short page."""
    session = FakeSession(gamma({"tags": [{"id": str(i)} for i in range(5)]}))
    got = list(markets.fetch_offset(session, "tags"))  # type: ignore[arg-type]
    assert len(got) == 5
    assert [p["offset"] for _, p in session.calls] == [0, 2, 4]


@pytest.mark.unit
def test_updated_since_stops_requesting_pages() -> None:
    """A cutoff inside the first page costs one request, not one per page."""
    rows = [record(i, T0 - timedelta(days=i)) for i in range(6)]
    session = FakeSession(gamma({"markets": rows}))
    stream = markets.fetch_keyset(
        session, "x/markets/keyset", "markets", {"closed": "true", "order": "updatedAt"}
    )  # type: ignore[arg-type]
    got = list(markets.updated_since(stream, T0 - timedelta(hours=12)))
    assert [r["id"] for r in got] == ["0"]
    assert len(session.calls) == 1


@pytest.mark.unit
@pytest.mark.parametrize(("passes", "missed"), [(1, {"4", "5"}), (config.GAMMA_PASSES, set())])
def test_records_changed_during_a_pass_are_fetched(
    monkeypatch: pytest.MonkeyPatch, passes: int, missed: set[str]
) -> None:
    """While the open stream pages, record 4 is updated, so it jumps behind the cursor, and record
    5 closes, so it moves to the closed stream already read. One pass misses both; the later
    passes fetch them, without paging through the rest again."""
    monkeypatch.setattr(markets, "GAMMA_PASSES", passes)
    old = datetime.now(UTC) - timedelta(hours=1)
    db: dict[str, list[dict[str, Any]]] = {
        "markets": [record(i, old - timedelta(minutes=i), closed=False) for i in range(6)]
    }
    serve = gamma(db)
    calls = 0

    def route(url: str, params: dict[str, Any]) -> Any:
        """Serve `db`, changing the two records before the open stream's second page."""
        nonlocal calls
        calls += 1
        if calls == 3:
            db["markets"][4] = record(4, datetime.now(UTC), closed=False)
            db["markets"][5] = record(5, datetime.now(UTC), closed=True)
        return serve(url, params)

    cutoff = old - timedelta(hours=1)
    got = list(markets.fetch_updated(FakeSession(route), "markets", cutoff, {}))  # type: ignore[arg-type]
    assert {r["id"] for r in got} == {"0", "1", "2", "3", "4", "5"} - missed
    if not missed:
        assert [r["closed"] for r in got if r["id"] == "5"][-1] is True
        assert {r["id"] for r in got[5:]} == {"4", "5"}  # the later passes read only these


@pytest.mark.unit
def test_each_pass_requests_new_urls() -> None:
    """Gamma's CDN answers a repeated URL from its cache for 5 minutes, so a pass that repeats the
    previous pass's URLs reads the same stale pages. Cursor pages keep their pass's value."""
    old = datetime.now(UTC) - timedelta(hours=1)
    db = {"markets": [record(i, old - timedelta(minutes=i), closed=False) for i in range(4)]}
    session = FakeSession(gamma(db))
    list(markets.fetch_updated(session, "markets", old - timedelta(hours=1), {}))  # type: ignore[arg-type]
    open_stream = [params for _, params in session.calls if params["closed"] == "false"]
    assert len({p["nocache"] for p in open_stream}) == config.GAMMA_PASSES
    assert open_stream[0]["nocache"] == open_stream[1]["nocache"]  # pages of the first pass


@pytest.mark.unit
def test_second_run_fetches_only_changes(tmp_path: Path) -> None:
    """A refresh writes new files with only the updated records and leaves earlier files intact."""
    old = T0 - timedelta(days=10)
    db = {
        "events": [record(i, old, closed=i % 2 == 0) for i in range(5)],
        "markets": [record(i, old, closed=i % 2 == 0) for i in range(5)],
        "tags": [{"id": str(i)} for i in range(3)],
    }
    paths = DataPaths(tmp_path)
    first = markets.download_markets(paths, FakeSession(gamma(db)), T0)  # type: ignore[arg-type]
    assert read_ids(first["markets"]) == {"0", "1", "2", "3", "4"}  # open and closed
    first_bytes = first["markets"].read_bytes()

    later = T0 + timedelta(days=1)
    for name in ("events", "markets"):
        db[name][1] = record(1, later, closed=True)  # an open record resolves
        db[name].append(record(9, later, closed=False))  # a new record
    second = markets.download_markets(paths, FakeSession(gamma(db)), T0 + timedelta(days=2))  # type: ignore[arg-type]

    assert read_ids(second["events"]) == read_ids(second["markets"]) == {"1", "9"}
    assert read_ids(second["tags"]) == {"0", "1", "2"}
    assert first["markets"].read_bytes() == first_bytes
    assert not list(paths.raw_markets_dir.glob("*.part"))


@pytest.mark.unit
def test_download_markets_passes_connections_to_scan_ids(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The first download scans ids over `connections` threads (scan_ids itself runs)."""
    seen: list[int] = []
    real = markets.scan_ids

    def spy(session: Any, name: str, top: int, connections: int) -> Any:
        """Record `connections`, then scan as usual."""
        seen.append(connections)
        return real(session, name, top, connections)

    monkeypatch.setattr(markets, "scan_ids", spy)
    rows = [record(1, T0), record(2, T0, closed=False)]
    db = {"events": rows, "markets": rows, "tags": []}
    markets.download_markets(DataPaths(tmp_path), FakeSession(gamma(db)), T0, connections=3)  # type: ignore[arg-type]
    assert seen == [3, 3]


@pytest.mark.unit
def test_session_retries_rate_limits() -> None:
    """HTTPS requests retry on 429 with the configured number of attempts."""
    retry = markets.make_session().get_adapter("https://").max_retries  # type: ignore[attr-defined]
    assert retry.total == config.GAMMA_RETRIES
    assert 429 in retry.status_forcelist


@pytest.mark.unit
def test_end_date_window_is_sent_to_events_and_markets(tmp_path: Path) -> None:
    """The window reaches every keyset request as Gamma's end_date filters, and no tags request."""
    db: dict[str, list[dict[str, Any]]] = {"events": [], "markets": [], "tags": []}
    session = FakeSession(gamma(db))
    markets.download_markets(
        DataPaths(tmp_path),
        session,  # type: ignore[arg-type]
        T0,
        end_date_min=date(2025, 1, 1),
        end_date_max=date(2025, 1, 8),
    )
    keyset = [p for url, p in session.calls if url.endswith("/keyset")]
    assert len(keyset) == 2 * 2 * config.GAMMA_PASSES  # two endpoints, closed and open
    assert all(p["end_date_min"] == "2025-01-01T00:00:00Z" for p in keyset)
    assert all(p["end_date_max"] == "2025-01-08T00:00:00Z" for p in keyset)
    assert all("end_date_min" not in p for url, p in session.calls if url.endswith("/tags"))


@pytest.mark.unit
def test_rate_limiter_caps_rate_across_threads(monkeypatch: pytest.MonkeyPatch) -> None:
    """Eight threads sharing one limiter together make no more calls than its rate allows."""
    monkeypatch.setattr(time, "sleep", REAL_SLEEP)
    limiter = markets.RateLimiter(rate=500)
    stamps: list[float] = []

    def worker() -> None:
        """Wait for the limiter ten times, recording each time it lets the call through."""
        for _ in range(10):
            limiter.wait()
            stamps.append(time.monotonic())

    threads = [threading.Thread(target=worker) for _ in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    stamps.sort()
    assert len(stamps) == 80
    # 80 calls at 500/s span at least 79 intervals of 2 ms (small allowance for clock jitter).
    assert stamps[-1] - stamps[0] >= 0.95 * 79 / 500


@pytest.mark.unit
def test_scan_ids_bounds_blocks_in_flight() -> None:
    """Blocks are fetched only a few ahead of the reader, so a slow writer cannot fill memory."""
    rows = [record(i, T0) for i in range(40)]
    session = FakeSession(gamma({"markets": rows}))
    stream = markets.scan_ids(session, "markets", 39, connections=2)  # type: ignore[arg-type]
    next(stream)
    assert len(session.calls) <= 2 * 2 + 1
    assert len(list(stream)) == 39
    # Every block is full, and still costs one request, not a second one for the empty page.
    assert len(session.calls) == 20
