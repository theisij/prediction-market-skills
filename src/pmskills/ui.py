"""Terminal display: logging, progress bars, the task list of a command, and the inputs, outputs
and time of each stage.

On a terminal, one live area at the bottom of the screen holds the task list (`steps`) and the
bars of the running stage; finished stages leave a one-line summary above it. Off a terminal
(Slurm jobs) the same progress comes out as plain log lines, at every percent or once a minute,
and the task list is printed once at the end, so batch logs stay readable and free of control
codes.
"""

import logging
import os
import threading
import time
from collections.abc import Callable, Iterable, Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import timedelta
from pathlib import Path
from typing import TypeVar

import pyarrow.parquet as pq
from rich import box
from rich.console import Console, Group, RenderableType
from rich.live import Live
from rich.logging import RichHandler
from rich.panel import Panel
from rich.progress import (
    BarColumn,
    MofNCompleteColumn,
    Progress,
    SpinnerColumn,
    TaskProgressColumn,
    TextColumn,
    TimeElapsedColumn,
    TimeRemainingColumn,
)
from rich.spinner import Spinner
from rich.table import Table
from rich.text import Text
from rich.theme import Theme

log = logging.getLogger(__name__)

ACCENT = "cyan"
THEME = Theme(
    {
        "progress.percentage": f"bold {ACCENT}",
        "progress.download": "dim",
        "progress.elapsed": "dim",
        "progress.remaining": "dim",
        "bar.back": "grey23",
        "bar.complete": ACCENT,
        "bar.finished": "green",
        "bar.pulse": ACCENT,
        "logging.level.info": ACCENT,
    }
)

# soft_wrap: off a terminal rich assumes 80 columns, and a log line must not break mid-path.
console = Console(stderr=True, soft_wrap=True, highlight=False, theme=THEME)

# Off a terminal, a progress bar without a total logs this often, in seconds.
LOG_EVERY = 60.0

Advance = Callable[..., None]
T = TypeVar("T")


def setup_logging(verbose: bool = False) -> None:
    """Send log records through rich on a terminal, as plain timestamped lines otherwise.

    On a terminal the bars already show what the info records say, so only warnings and errors
    are shown unless `verbose`; off a terminal every info record is kept.
    """
    if console.is_terminal:
        handler: logging.Handler = RichHandler(
            console=console, show_path=False, log_time_format="%H:%M:%S"
        )
        fmt, level = "%(message)s", logging.INFO if verbose else logging.WARNING
    else:
        handler = logging.StreamHandler()
        fmt, level = "%(asctime)s %(name)s %(message)s", logging.INFO
    logging.basicConfig(level=level, format=fmt, handlers=[handler])


def duration(seconds: float) -> str:
    """A short duration: `0.4 s`, `41.2 s`, `3:05:12`."""
    return f"{seconds:.1f} s" if seconds < 60 else str(timedelta(seconds=round(seconds)))


def human(n: float) -> str:
    """A count in k, M or B: `987`, `6.7k`, `412.3M`."""
    for unit, scale in (("B", 1e9), ("M", 1e6), ("k", 1e3)):
        if abs(n) >= scale:
            return f"{n / scale:.1f}{unit}"
    return f"{n:.0f}"


@dataclass
class Stage:
    """A stage run: its name, the files it wrote (set by the caller), its time and its state:
    pending, running, done or failed."""

    name: str
    outputs: list[Path] = field(default_factory=list)
    seconds: float = 0.0
    state: str = "pending"
    started: float = 0.0


# The live area: the bars of the running stage, below the task list of the command if it has one.
bars = Progress(
    SpinnerColumn("dots", style=ACCENT),
    TextColumn("[bold]{task.description}"),
    BarColumn(bar_width=36),
    TaskProgressColumn(),
    MofNCompleteColumn(),
    TextColumn("[dim]{task.fields[info]}"),
    TextColumn("[dim]·"),
    TimeElapsedColumn(),
    TextColumn("[dim]‹"),
    TimeRemainingColumn(),
    console=console,
)
plan: list[Stage] = []
running = Spinner("dots", style=ACCENT)  # one shared spinner, so it animates across refreshes
live: Live | None = None
depth = 0


def checklist() -> Table:
    """The task list: one row per stage with its state, its time (running or final) and, once
    done, its outputs; then the total time."""
    table = Table.grid(padding=(0, 2))
    for justify in ("left", "left", "right", "left"):
        table.add_column(justify=justify)  # type: ignore[arg-type]
    now = time.monotonic()
    for s in plan:
        if s.state == "running":
            icon: RenderableType = running
            name, seconds = Text(s.name, style=f"bold {ACCENT}"), now - s.started
        else:
            icon = {"pending": Text("○", "dim"), "done": Text("●", "green")}.get(
                s.state, Text("✗", "bold red")
            )
            name, seconds = Text(s.name, style="dim" if s.state == "pending" else ""), s.seconds
        timing = Text(duration(seconds) if s.state != "pending" else "", style="dim")
        outputs = Text(counts_text(s.outputs) if s.state == "done" else "", "dim")
        table.add_row(icon, name, timing, outputs)
    total = sum(now - s.started if s.state == "running" else s.seconds for s in plan)
    table.add_row("", Text("total", style="bold"), Text(duration(total), style="bold"), "")
    return table


class Area:
    """The renderable of the live area, rebuilt on every refresh."""

    def __rich__(self) -> RenderableType:
        """The task list in a panel, if the command has one, above the bars."""
        if not plan:
            return bars
        panel = Panel(
            checklist(), box=box.ROUNDED, border_style="grey37", expand=False, padding=(0, 1)
        )
        return Group(panel, bars)


@contextmanager
def live_area() -> Iterator[None]:
    """Keep the live area on screen while any stage, bar or task list is open. Nests."""
    global live, depth
    if not console.is_terminal:
        yield
        return
    if depth == 0:
        live = Live(Area(), console=console, refresh_per_second=12)
        live.start()
    depth += 1
    try:
        yield
    finally:
        depth -= 1
        if depth == 0 and live is not None:
            live.stop()
            live = None


@contextmanager
def steps(names: Sequence[str]) -> Iterator[None]:
    """Show the task list of a command whose stages, run with `stage` under these names, come
    in this order. On a terminal it stays at the bottom of the screen and ends as the summary;
    off a terminal it is printed once at the end, as a table of stage times."""
    global plan
    plan = [Stage(n) for n in names]
    try:
        with live_area():
            yield
    finally:
        if not console.is_terminal:
            console.print(checklist())
        plan = []


@contextmanager
def progress(total: int | None, description: str) -> Iterator[Advance]:
    """Yield `advance(n=1, info="")`, which counts `n` more items done, with `info` the extra
    text shown after the count. Thread-safe.

    On a terminal a live bar shows the percentage, count, info, elapsed time and time left;
    `total=None` gives a pulsing bar with a running count. Off a terminal the same line is logged
    at every percent of `total`, or every LOG_EVERY seconds without one, and once at the end.
    """
    if console.is_terminal:
        with live_area():
            task = bars.add_task(description, total=total, info="")

            def advance_bar(n: int = 1, info: str = "") -> None:
                """Move the bar `n` items on and show `info` after the count."""
                bars.update(task, advance=n, info=f"· {info}" if info else "")

            try:
                yield advance_bar
            finally:
                bars.remove_task(task)
        return

    lock = threading.Lock()
    t0 = last_log = time.monotonic()
    done, last_info = 0, ""
    step = max(1, (total or 0) // 100)

    def line() -> None:
        """Log the count, `info` and the elapsed and remaining time."""
        elapsed = time.monotonic() - t0
        text = f"{description}: {done}"
        text += f"/{total} ({100 * done / total:.0f}%)" if total else ""
        text += f", {last_info}" if last_info else ""
        text += f", {duration(elapsed)} elapsed"
        if total and done:
            text += f", {duration((total - done) * elapsed / done)} left"
        log.info(text)

    def advance_log(n: int = 1, info: str = "") -> None:
        """Count `n` more items and log a line when a percent of `total`, or LOG_EVERY seconds
        without one, has passed."""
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


def describe(paths: Sequence[Path], rows: bool = True) -> tuple[int, int, int | None]:
    """Files, bytes and parquet rows (None if any file is not parquet, or without `rows`, which
    skips opening every file's footer) under these files and folders; missing paths count as
    nothing."""
    files = [
        f
        for p in paths
        for f in (sorted(p.rglob("*")) if p.is_dir() else [p] if p.exists() else [])
        if f.is_file() and not f.name.startswith(".")
    ]
    n_bytes = sum(f.stat().st_size for f in files)
    if rows and files and all(f.suffix == ".parquet" for f in files):
        return len(files), n_bytes, sum(pq.ParquetFile(f).metadata.num_rows for f in files)
    return len(files), n_bytes, None


def counts_text(paths: Sequence[Path]) -> str:
    """The count (if several), size and rows of a list of files: `31 files · 622.0 kB · 6.7k
    rows`, or `nothing new`."""
    n, n_bytes, rows = describe(paths)
    if not n:
        return "nothing new"
    parts = [f"{n} files"] if n > 1 else []
    parts.append(size(n_bytes))
    if rows is not None:
        parts.append(f"{human(rows)} rows")
    return " · ".join(parts)


def summary_text(paths: Sequence[Path], base: Path) -> str:
    """One line for a list of files: the file, or the folder of several, with their count, size
    and rows."""
    if not paths:
        return "nothing new"
    names = [p.relative_to(base) if p.is_relative_to(base) else p for p in paths]
    what = str(names[0]) if len(names) == 1 else f"{os.path.commonpath(names)}/"
    return f"{what} · {counts_text(paths)}"


@contextmanager
def stage(
    name: str, base: Path, inputs: Sequence[Path] = (), spinner: bool = False
) -> Iterator[Stage]:
    """Run a stage: print its name and inputs, time the block, then print one line with the time
    and the outputs the block put in the yielded `Stage`, or the time to failure, re-raising the
    error. A stage named in the current `steps` updates its row there.

    `spinner` shows a pulsing bar with the elapsed time while the block runs, for stages without
    a progress bar of their own.
    """
    run = next((s for s in plan if s.name == name), None) or Stage(name)
    if inputs or not console.is_terminal:  # on a terminal the bar and the task list name it
        console.print(f"[bold {ACCENT}]▍[/][bold]{name}[/]", highlight=False)
    for p in inputs:
        console.print(f"  [dim]← {summary_text([p], base)}[/]", highlight=False)
    run.state, run.started = "running", time.monotonic()
    with live_area():
        task = bars.add_task(name, total=None, info="") if spinner and console.is_terminal else None
        try:
            yield run
        except BaseException:
            run.state, run.seconds = "failed", time.monotonic() - run.started
            console.print(f"[bold red]✗ {name}[/] [dim]failed after {duration(run.seconds)}[/]")
            raise
        finally:
            if task is not None:
                bars.remove_task(task)
        run.state, run.seconds = "done", time.monotonic() - run.started
        console.print(
            f"[bold green]✓[/] [bold]{name}[/]  [{ACCENT}]{duration(run.seconds)}[/]  "
            f"[dim]→ {summary_text(run.outputs, base)}[/]",
            highlight=False,
        )
