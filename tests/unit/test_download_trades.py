"""Tests for pmskills.download.trades, against a fake subgraph."""

import gzip
import json
from collections.abc import Callable
from datetime import date
from pathlib import Path
from typing import Any

import pytest

from pmskills.download import trades
from pmskills.paths import DataPaths

DAY = date(2025, 1, 31)
T0, T1 = trades.day_bounds(DAY)


class FakeResponse:
    """A 200 response with a fixed JSON body."""

    def __init__(self, body: Any) -> None:
        """Hold the body."""
        self.status_code, self.body, self.text = 200, body, json.dumps(body)

    def json(self) -> Any:
        """The fixed body."""
        return self.body


class FakeSubgraph:
    """Serves `rows` like the subgraph: filtered by timestamp, ordered by (timestamp, id), each
    alias p<j> skipping $s<j> rows. `fail(n)` may return an error body for the n-th request."""

    def __init__(
        self, rows: list[dict[str, Any]], fail: Callable[[int], Any] = lambda n: None
    ) -> None:
        """Serve `rows`, failing request n with the message `fail(n)` unless it is None."""
        self.rows = sorted(rows, key=lambda r: (int(r["timestamp"]), r["id"]))
        self.fail = fail
        self.calls: list[dict[str, Any]] = []

    def post(self, url: str, json: dict[str, Any], timeout: float) -> FakeResponse:
        """Answer one request and record its variables; the key check is answered, not recorded."""
        if "variables" not in json:
            return FakeResponse({"data": {"_meta": {"block": {"number": 1}}}})
        v = json["variables"]
        self.calls.append(v)
        if (error := self.fail(len(self.calls))) is not None:
            return FakeResponse({"errors": [{"message": error}]})
        hits = [r for r in self.rows if int(v["ts"]) <= int(r["timestamp"]) < int(v["end"])]
        pages = sum(k.startswith("s") for k in v)
        size = trades.GRAPH_PAGE_SIZE
        return FakeResponse({"data": {f"p{j}": hits[v[f"s{j}"] :][:size] for j in range(pages)}})


def fill(ts: int, i: int) -> dict[str, Any]:
    """A fill at unix second `ts`."""
    return {"id": f"0x{ts}_{i:03d}", "timestamp": str(ts), "maker": {"id": "0xa"}}


# 20 fills in one day: seconds holding 4, 1, 7, 2, 6 fills, so ties cross page boundaries;
# plus one fill on each neighbouring day, which must stay out.
SECONDS = [(T0, 4), (T0 + 2, 1), (T0 + 4, 7), (T0 + 60, 2), (T1 - 1, 6)]
DAY_ROWS = [fill(ts, i) for ts, n in SECONDS for i in range(n)]
ROWS = [fill(T0 - 1, 0), *DAY_ROWS, fill(T1, 0)]


def read_ids(path: Path) -> list[str]:
    """The fill ids in a jsonl.gz file, in file order."""
    with gzip.open(path, "rt", encoding="utf-8") as f:
        return [json.loads(line)["id"] for line in f]


@pytest.fixture(autouse=True)
def small_pages(monkeypatch: pytest.MonkeyPatch) -> None:
    """Pages of 3 fills, 2 pages per request; no sleeping."""
    monkeypatch.setattr(trades, "GRAPH_PAGE_SIZE", 3)
    monkeypatch.setattr(trades, "GRAPH_PAGES_PER_QUERY", 2)
    monkeypatch.setattr(trades.time, "sleep", lambda _: None)


def run(tmp_path: Path, subgraph: FakeSubgraph, first: date = DAY, last: date = DAY) -> list[date]:
    """Download `first` to `last` from the fake subgraph."""
    return trades.download_trades(DataPaths(tmp_path), subgraph, first, last, connections=2)  # type: ignore[arg-type]


@pytest.mark.unit
def test_requests_never_overlap(tmp_path: Path) -> None:
    """Every fill of the day is stored once, in order, with one request per 6 fills."""
    subgraph = FakeSubgraph(ROWS)
    run(tmp_path, subgraph)
    out = trades.day_file(DataPaths(tmp_path).raw_trades_dir, DAY)
    assert read_ids(out) == [r["id"] for r in DAY_ROWS]
    assert len(subgraph.calls) == 4  # 6 + 6 + 6 + 2 fills
    assert out.parent.name == "2025-01"
    assert not list(out.parent.glob("*.part")) and not list(out.parent.glob("*.tmp"))


@pytest.mark.unit
def test_restart_resumes_from_part_file(tmp_path: Path) -> None:
    """A killed run's `.part` file, its last line cut short, resumes at the right fill."""
    out = trades.day_file(DataPaths(tmp_path).raw_trades_dir, DAY)
    out.parent.mkdir(parents=True)
    stored = "".join(json.dumps(r) + "\n" for r in DAY_ROWS[:7])  # 4 at T0, 1 at T0+2, 2 at T0+4
    trades.part_file(out).write_text(stored + json.dumps(DAY_ROWS[7])[:20])
    subgraph = FakeSubgraph(ROWS)
    run(tmp_path, subgraph)
    assert read_ids(out) == [r["id"] for r in DAY_ROWS]
    assert (int(subgraph.calls[0]["ts"]), subgraph.calls[0]["s0"]) == (T0 + 4, 2)


@pytest.mark.unit
def test_billing_error_stops_at_once(tmp_path: Path) -> None:
    """A spend-limit error is not retried, and the fills stored before it are kept."""
    subgraph = FakeSubgraph(
        ROWS, fail=lambda n: "spend limit exceeded for this API key" if n == 2 else None
    )
    with pytest.raises(trades.FatalError, match="spend limit"):
        run(tmp_path, subgraph)
    out = trades.day_file(DataPaths(tmp_path).raw_trades_dir, DAY)
    assert len(subgraph.calls) == 2
    assert not out.exists()
    assert len(trades.part_file(out).read_text().splitlines()) == 6


@pytest.mark.unit
def test_transient_error_is_retried_with_fewer_pages(tmp_path: Path) -> None:
    """An indexer error is retried with half the pages, and the day still completes."""
    subgraph = FakeSubgraph(ROWS, fail=lambda n: "bad indexers: timeout" if n == 1 else None)
    run(tmp_path, subgraph)
    assert [sum(k.startswith("s") for k in v) for v in subgraph.calls[:2]] == [2, 1]
    assert read_ids(trades.day_file(DataPaths(tmp_path).raw_trades_dir, DAY)) == [
        r["id"] for r in DAY_ROWS
    ]


@pytest.mark.unit
def test_finished_days_make_no_query(tmp_path: Path) -> None:
    """Days across a month end land in their month's folder; a second run queries nothing."""
    rows = [fill(T0 + 5, 0), fill(T1 + 5, 0)]  # 2025-01-31 and 2025-02-01
    assert run(tmp_path, FakeSubgraph(rows), DAY, date(2025, 2, 1)) == [date(2025, 2, 1), DAY]
    raw = DataPaths(tmp_path).raw_trades_dir
    assert read_ids(raw / "2025-02" / "trades_2025-02-01.jsonl.gz") == [rows[1]["id"]]
    again = FakeSubgraph(rows)
    assert run(tmp_path, again, DAY, date(2025, 2, 1)) == []
    assert again.calls == []


@pytest.mark.unit
def test_duplicate_rows_stop_the_run(tmp_path: Path) -> None:
    """A response repeating a fill is never written."""
    subgraph = FakeSubgraph(ROWS)
    subgraph.rows = [subgraph.rows[1], *subgraph.rows]  # the first fill of the day, twice
    with pytest.raises(trades.FatalError, match="order"):
        run(tmp_path, subgraph)
    assert (
        trades.part_file(trades.day_file(DataPaths(tmp_path).raw_trades_dir, DAY)).stat().st_size
        == 0
    )


@pytest.mark.unit
def test_tie_order_changing_between_requests_stops_the_run(tmp_path: Path) -> None:
    """If a later request orders a second's fills differently (another indexer), skipping by
    count would drop one fill and repeat another, so the run stops instead."""
    subgraph = FakeSubgraph(ROWS)
    post = subgraph.post

    def reorder(url: str, json: dict[str, Any], timeout: float) -> FakeResponse:
        """From the second request on, serve ties in descending id order."""
        if subgraph.calls:
            subgraph.rows.sort(key=lambda r: (int(r["timestamp"]), [-ord(c) for c in r["id"]]))
        return post(url, json, timeout)

    subgraph.post = reorder  # type: ignore[method-assign]
    with pytest.raises(trades.FatalError, match="order"):
        run(tmp_path, subgraph)
    assert (
        len(
            trades.part_file(trades.day_file(DataPaths(tmp_path).raw_trades_dir, DAY))
            .read_text()
            .splitlines()
        )
        == 6
    )


class KeyGateway:
    """Answers the key check with a fixed status and body."""

    def __init__(self, status: int, body: str) -> None:
        """Hold the answer."""
        self.status, self.body = status, body

    def post(self, url: str, json: dict[str, Any], timeout: float) -> Any:
        """The fixed answer."""
        resp = FakeResponse({})
        resp.status_code, resp.text = self.status, self.body
        return resp


@pytest.mark.unit
def test_no_key_no_session() -> None:
    """An empty key never makes a session, so no download can start without one."""
    with pytest.raises(trades.FatalError, match="no Graph API key"):
        trades.make_session("")


@pytest.mark.unit
@pytest.mark.parametrize(
    ("status", "body"),
    [(401, "unauthorized"), (402, "payment required"), (200, '{"errors": "invalid api key"}')],
)
def test_check_key_refuses_bad_keys(status: int, body: str) -> None:
    """A refused key or unpaid billing stops the run at the check; a good answer passes."""
    with pytest.raises(trades.FatalError, match="refused the key"):
        trades.check_key(KeyGateway(status, body), "url")  # type: ignore[arg-type]
    trades.check_key(KeyGateway(200, '{"data": {"_meta": {}}}'), "url")  # type: ignore[arg-type]


@pytest.mark.unit
def test_refused_key_downloads_no_day(tmp_path: Path) -> None:
    """With a refused key, download_trades raises before any day is requested or written."""
    with pytest.raises(trades.FatalError):
        run(tmp_path, KeyGateway(401, "unauthorized"))  # type: ignore[arg-type]
    assert not (tmp_path / "raw").exists() or not any((tmp_path / "raw").rglob("*.part"))
