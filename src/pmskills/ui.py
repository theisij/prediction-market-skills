"""Terminal display: logging, progress bars, and the inputs, outputs and time of each stage.

On a terminal, rich draws live progress bars and coloured logs. Off a terminal (Slurm jobs) the
same progress comes out as plain log lines, at every percent or once a minute, so batch logs stay
readable and free of control codes.
"""

import logging
import threading
import time
from collections.abc import Callable, Iterable, Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import timedelta
from pathlib import Path
from typing import TypeVar

import pyarrow.parquet as pq
from rich.console import Console
from rich.logging import RichHandler
from rich.progress import (
    BarColumn,
    MofNCompleteColumn,
    Progress,
    SpinnerColumn,
    TextColumn,
    TimeElapsedColumn,
    TimeRemainingColumn,
)
from rich.table import Table

log = logging.getLogger(__name__)

# soft_wrap: off a terminal rich assumes 80 columns, and a log line must not break mid-path.
console = Console(stderr=True, soft_wrap=True)

# Off a terminal, a progress bar without a total logs this often, in seconds.
LOG_EVERY = 60.0

Advance = Callable[..., None]
T = TypeVar("T")


def setup_logging(level: int = logging.INFO) -> None:
    """Send log records through rich on a terminal, as plain timestamped lines otherwise."""
    if console.is_terminal:
        handler: logging.Handler = RichHandler(
            console=console, show_path=False, log_time_format="%H:%M:%S"
        )
        fmt = "%(message)s"
    else:
        handler = logging.StreamHandler()
        fmt = "%(asctime)s %(name)s %(message)s"
    logging.basicConfig(level=level, format=fmt, handlers=[handler])


def duration(seconds: float) -> str:
    """A short duration: `0.4 s`, `41.2 s`, `3:05:12`."""
    return f"{seconds:.1f} s" if seconds < 60 else str(timedelta(seconds=round(seconds)))


@contextmanager
def progress(total: int | None, description: str) -> Iterator[Advance]:
    """Yield `advance(n=1, info="")`, which counts `n` more items done, with `info` the extra
    text shown after the count. Thread-safe.

    On a terminal a live bar shows the count, elapsed time and time left; `total=None` gives a
    spinner with a running count. Off a terminal the same line is logged at every percent of
    `total`, or every LOG_EVERY seconds without one, and once at the end.
    """
    if console.is_terminal:
        columns = (
            SpinnerColumn(),
            TextColumn("[bold]{task.description}"),
            BarColumn(),
            MofNCompleteColumn(),
            TextColumn("[dim]{task.fields[info]}"),
            TimeElapsedColumn(),
            TimeRemainingColumn(),
        )
        with Progress(*columns, console=console) as bar:
            task = bar.add_task(description, total=total, info="")

            def advance_bar(n: int = 1, info: str = "") -> None:
                bar.update(task, advance=n, info=info)

            yield advance_bar
        return

    lock = threading.Lock()
    t0 = last_log = time.monotonic()
    done, last_info = 0, ""
    step = max(1, (total or 0) // 100)

    def line() -> None:
        elapsed = time.monotonic() - t0
        text = f"{description}: {done}"
        text += f"/{total} ({100 * done / total:.0f}%)" if total else ""
        text += f", {last_info}" if last_info else ""
        text += f", {duration(elapsed)} elapsed"
        if total and done:
            text += f", {duration((total - done) * elapsed / done)} left"
        log.info(text)

    def advance_log(n: int = 1, info: str = "") -> None:
        nonlocal done, last_info, last_log
        with lock:
            before, done, last_info = done, done + n, info or last_info
            now = time.monotonic()
            if total:
                due = done // step > before // step and done < total
            else:
                due = now - last_log >= LOG_EVERY
            if due:
                line()
                last_log = now

    yield advance_log
    with lock:
        line()


def counting(items: Iterable[T], advance: Advance) -> Iterator[T]:
    """The items, advancing the progress by one for each."""
    for item in items:
        advance()
        yield item


def size(n_bytes: int) -> str:
    """A file size in B, kB, MB or GB."""
    if n_bytes < 1000:
        return f"{n_bytes} B"
    x = n_bytes / 1000
    for unit in ("kB", "MB"):
        if x < 1000:
            return f"{x:.1f} {unit}"
        x /= 1000
    return f"{x:.1f} GB"


def describe(paths: Sequence[Path]) -> tuple[int, int, int | None]:
    """Files, bytes and parquet rows (None if any file is not parquet) under these files and
    folders; missing paths count as nothing."""
    files = [
        f
        for p in paths
        for f in (sorted(p.rglob("*")) if p.is_dir() else [p] if p.exists() else [])
        if f.is_file() and not f.name.startswith(".")
    ]
    n_bytes = sum(f.stat().st_size for f in files)
    if files and all(f.suffix == ".parquet" for f in files):
        return len(files), n_bytes, sum(pq.ParquetFile(f).metadata.num_rows for f in files)
    return len(files), n_bytes, None


def summary_text(paths: Sequence[Path], base: Path) -> str:
    """One line for a list of files: the file, or the first and last of several, with their
    count, size and rows."""
    if not paths:
        return "nothing"
    names = sorted(p.relative_to(base) if p.is_relative_to(base) else p for p in paths)
    n, n_bytes, rows = describe(paths)
    what = str(names[0]) if len(names) == 1 else f"{names[0]} … {names[-1]} ({len(names)} files)"
    return f"{what}  {size(n_bytes)}" + (f"  {rows:,} rows" if rows is not None else "")


@dataclass
class Stage:
    """A stage run: its name, the files it wrote (set by the caller) and its time."""

    name: str
    outputs: list[Path] = field(default_factory=list)
    seconds: float = 0.0


@contextmanager
def stage(
    name: str, base: Path, inputs: Sequence[Path] = (), spinner: bool = False
) -> Iterator[Stage]:
    """Print the stage's name and inputs, time the block, then print the outputs the block put in
    the yielded `Stage` and the time, or the time to failure, re-raising the error.

    `spinner` shows a spinner while the block runs, for stages without a progress bar (rich shows
    one live display at a time).
    """
    run = Stage(name)
    console.rule(f"[bold cyan]{name}", align="left", style="cyan")
    for p in inputs:
        console.print(f"  [dim]in [/]  {summary_text([p], base)}", highlight=False)
    t0 = time.monotonic()
    try:
        if spinner and console.is_terminal:
            with console.status(f"{name}…"):
                yield run
        else:
            yield run
    except BaseException:
        run.seconds = time.monotonic() - t0
        console.print(f"[bold red]✗ {name}[/] failed after {duration(run.seconds)}")
        raise
    run.seconds = time.monotonic() - t0
    console.print(f"  [dim]out[/]  {summary_text(run.outputs, base)}", highlight=False)
    console.print(f"[bold green]✓ {name}[/]  {duration(run.seconds)}")


def summary(runs: Sequence[Stage], base: Path) -> None:
    """A table of stage runs: name, time and outputs, with the total time."""
    table = Table(title="pipeline", title_justify="left", box=None, header_style="bold")
    table.add_column("stage")
    table.add_column("time", justify="right")
    table.add_column("outputs")
    for r in runs:
        table.add_row(r.name, duration(r.seconds), summary_text(r.outputs, base))
    table.add_row("[bold]total", f"[bold]{duration(sum(r.seconds for r in runs))}", "")
    console.print(table)
