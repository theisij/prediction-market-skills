"""Tests for pmskills.ui, off a terminal as under pytest."""

from pathlib import Path

import polars as pl
import pytest

from pmskills import ui


@pytest.mark.unit
def test_progress_logs_every_percent_and_at_the_end(caplog: pytest.LogCaptureFixture) -> None:
    """With a total, one line per percent and a last one at 100%, with the latest info."""
    with caplog.at_level("INFO"), ui.progress(200, "blocks") as advance:
        for i in range(200):
            advance(info=f"{i + 1} records")
    lines = [r.message for r in caplog.records if r.message.startswith("blocks:")]
    assert len(lines) == 100
    assert lines[0].startswith("blocks: 2/200 (1%), 2 records")
    assert lines[-1].startswith("blocks: 200/200 (100%), 200 records")


@pytest.mark.unit
def test_progress_without_total_logs_the_count(caplog: pytest.LogCaptureFixture) -> None:
    """Without a total, the final line has the count and no percentage."""
    with caplog.at_level("INFO"), ui.progress(None, "records") as advance:
        assert list(ui.counting("abc", advance)) == ["a", "b", "c"]
    assert caplog.records[-1].message.startswith("records: 3, ")
    assert "%" not in caplog.records[-1].message


@pytest.mark.unit
def test_stage_reports_outputs_and_reraises(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """A stage prints its outputs with their rows on success, and `✗` before re-raising."""
    out = tmp_path / "t.parquet"
    pl.DataFrame({"x": range(1234)}).write_parquet(out)
    with ui.stage("build", tmp_path) as run:
        run.outputs = [out]
    err = capsys.readouterr().err
    assert "t.parquet" in err and "1.2k rows" in err and "✓ build" in err
    with pytest.raises(ValueError), ui.stage("build", tmp_path):
        raise ValueError
    assert "✗ build" in capsys.readouterr().err


@pytest.mark.unit
def test_describe_counts_files_bytes_and_parquet_rows(tmp_path: Path) -> None:
    """Folders count their files; rows are given only when every file is parquet."""
    for i in range(2):
        pl.DataFrame({"x": range(10 * (i + 1))}).write_parquet(tmp_path / f"{i}.parquet")
    n, n_bytes, rows = ui.describe([tmp_path, tmp_path / "missing.parquet"])
    assert (n, rows) == (2, 30)
    assert n_bytes == sum(f.stat().st_size for f in tmp_path.iterdir())
    assert ui.counts_text([tmp_path]) == f"2 files · {ui.size(n_bytes)} · 30 rows"
    (tmp_path / "x.jsonl.gz").write_bytes(b"x")
    assert ui.describe([tmp_path])[2] is None
    assert ui.counts_text([tmp_path / "x.jsonl.gz"]) == "1 B"
    assert ui.counts_text([]) == "nothing new"
    assert ui.describe([tmp_path], rows=False) == (3, n_bytes + 1, None)


@pytest.mark.unit
def test_steps_prints_the_task_list_with_times(capsys: pytest.CaptureFixture[str]) -> None:
    """Off a terminal, the task list comes once at the end: done, failed and pending stages,
    each with its time, and the total."""
    with pytest.raises(RuntimeError), ui.steps(["a", "b", "c"]):
        with ui.stage("a", Path()):
            pass
        with ui.stage("b", Path()):
            raise RuntimeError
    lines = [line.split() for line in capsys.readouterr().err.splitlines()]
    # the task list is printed last, so its rows win over the stage lines naming the same stage
    table = {
        line[1]: line for line in lines if len(line) > 1 and line[1] in ("a", "b", "c", "total")
    }
    assert table["a"][0] == "●" and table["a"][3] == "s"
    assert table["b"][0] == "✗" and table["c"][0] == "○" and len(table["c"]) == 2
    assert any(line[:1] == ["total"] for line in lines)  # the total row has no icon


@pytest.mark.unit
def test_human() -> None:
    """Counts in k, M and B with one decimal."""
    assert [ui.human(n) for n in (987, 6669, 412_331_208, 1.2e9)] == [
        "987",
        "6.7k",
        "412.3M",
        "1.2B",
    ]
