"""Command line: `pmskills download | process | classify | run | status`.

Every command reads and writes under one data folder, `--data-dir` (default the repo's data/).
Each stage runs in a `ui.stage`, which prints its inputs, its outputs and its time.
"""

import math
import os
import sys
from collections.abc import Callable
from datetime import UTC, date, datetime
from importlib.metadata import version
from pathlib import Path
from typing import Annotated, TypeVar

import typer
from rich.table import Table
from typer.core import TyperGroup

from pmskills import ui
from pmskills.config import (
    BUILD_VERSIONS,
    EXCHANGE_V2_FIRST_MONTH,
    EXCHANGE_V2_UNIT,
    EXCHANGE_V2_WORKERS,
    GRAPH_CONNECTIONS,
    POLYGON_RPC_URL,
    SAMPLE_START,
    TRADES_LAST_DAY,
)
from pmskills.download import trades
from pmskills.download.markets import download_markets, make_session
from pmskills.exchange_v2.fetch import fetch_months, manifest_logs
from pmskills.monthly import month_end, write_classifications
from pmskills.paths import (
    DEFAULT_DATA_DIR,
    ENV_FILE,
    DataPaths,
    is_current,
    rebuilt_since,
    start_rebuild,
)
from pmskills.process.account_events import process_account_events
from pmskills.process.markets import process_markets
from pmskills.process.trades import month_inputs, month_sources, process_trades, stale

T = TypeVar("T")

SETUP, PIPELINE, INSPECT = "Setup", "Pipeline", "Inspect"
PROCESS_STEPS = ["process markets", "process trades", "process account-events"]
# The layers (config.BUILD_VERSIONS) that `process markets` and `process trades` build
MARKET_LAYERS = ["markets"]
TRADE_LAYERS = ["trades_exchange_v1", "trades_exchange_v2", "trades"]
FOOTERS = "footers"  # a status row counted from the Parquet footers of its files


class PipelineOrder(TyperGroup):
    """Lists the commands in pipeline order in `--help`, not commands before groups."""

    def list_commands(self, ctx: object) -> list[str]:
        """The command names, in pipeline order."""
        order = ["connect", "download", "process", "classify", "run", "status"]
        return sorted(self.commands, key=lambda c: order.index(c) if c in order else len(order))


app = typer.Typer(
    name="pmskills",
    cls=PipelineOrder,
    no_args_is_help=True,
    add_completion=False,
    rich_markup_mode="markdown",
    context_settings={"help_option_names": ["-h", "--help"]},
    # Never print frame locals in a traceback: a frame may hold the Graph API key.
    pretty_exceptions_show_locals=False,
)
download_app = typer.Typer(help="Download raw data into **raw/**.", no_args_is_help=True)
process_app = typer.Typer(
    help="Build the tables in **interim/** from **raw/**. "
    "Without a step, runs markets → trades → account-events."
)
app.add_typer(download_app, name="download", rich_help_panel=PIPELINE)
app.add_typer(process_app, name="process", rich_help_panel=PIPELINE)


def parse_day(value: str | date) -> date:
    """A YYYY-MM-DD date; typer also passes the default, already a date, through the parser."""
    return value if isinstance(value, date) else date.fromisoformat(value)


def day_option(help: str, *names: str) -> typer.models.OptionInfo:
    """An option holding a YYYY-MM-DD date."""
    return typer.Option(*names, help=help, parser=parse_day, metavar="YYYY-MM-DD")


def parse_month_end(value: str | date) -> date:
    """A YYYY-MM-DD date that is the last day of its month; any other day is a usage error."""
    day = parse_day(value)
    if month_end(day) != day:
        raise typer.BadParameter(f"{day} is not a month-end", param_hint="--last")
    return day


def month_end_option(help: str) -> typer.models.OptionInfo:
    """The `--last` option, holding a month-end."""
    return typer.Option("--last", help=help, parser=parse_month_end, metavar="YYYY-MM-DD")


WINDOW_HELP = (
    "Only events and markets ending after 00:00 UTC of this date (development; use a separate "
    "--data-dir, as the next run's cutoff does not know about the window)."
)
EndDateMin = Annotated[date | None, day_option(WINDOW_HELP)]
EndDateMax = Annotated[date | None, day_option(WINDOW_HELP.replace("after", "before"))]
ApiKey = Annotated[
    str | None,
    typer.Option(
        envvar="GRAPH_API_KEY",
        show_default=False,
        help="The Graph gateway key. Read from GRAPH_API_KEY or the repo's .env; asked for on a "
        "terminal when missing.",
    ),
]
Connections = Annotated[int, typer.Option(help="Days downloaded in parallel.")]
Force = Annotated[
    bool, typer.Option("--force", help="Rebuild every output, the converted raw files included.")
]
FirstDay = Annotated[date, day_option("First day of fills.")]
LastDay = Annotated[date, day_option("Last day of fills.")]
LastMonth = Annotated[
    date | None,
    month_end_option("Last month-end to write. Default: the last complete month of trades."),
]
SampleLast = Annotated[
    date | None,
    month_end_option(
        "Last month-end of a sample: markets closed and fills by then, written to "
        "interim/account_events_YYYY-MM-DD.parquet (2025-12-31 gives the paper's sample). "
        "Default: the full table."
    ),
]


def load_env(path: Path) -> None:
    """Set the variables of a .env file that are not set already; a missing file sets nothing."""
    if not path.exists():
        return
    for line in path.read_text().splitlines():
        name, sep, value = line.partition("=")
        name, value = name.strip(), value.strip().strip("'\"")
        if sep and value and name and not name.startswith("#"):
            os.environ.setdefault(name, value)


def save_key(path: Path, key: str) -> None:
    """Set GRAPH_API_KEY in the .env file at `path`, keeping its other lines, and make the file
    readable by its owner only."""
    lines = path.read_text().splitlines() if path.exists() else []
    lines = [line for line in lines if not line.startswith("GRAPH_API_KEY=")]
    lines.append(f"GRAPH_API_KEY={key}")
    with os.fdopen(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600), "w") as f:
        f.write("\n".join(lines) + "\n")
    path.chmod(0o600)


def remove_key(path: Path) -> str | None:
    """Remove GRAPH_API_KEY from the .env file at `path`, keeping its other lines; return the key
    removed, or None if there was none."""
    lines = path.read_text().splitlines() if path.exists() else []
    removed = [line for line in lines if line.startswith("GRAPH_API_KEY=")]
    if not removed:
        return None
    with os.fdopen(os.open(path, os.O_WRONLY | os.O_TRUNC), "w") as f:
        f.write("".join(line + "\n" for line in lines if line not in removed))
    return removed[-1].partition("=")[2].strip().strip("'\"")


def check_key(key: str) -> None:
    """Check the key with one query, with a spinner; a refused key exits with status 1."""
    with ui.console.status("checking the key…"):
        check(lambda: trades.check_key(trades.make_session(key), trades.V1_URL))
    ui.console.print("[green]✓[/] key accepted")


def interactive() -> bool:
    """Whether someone can answer a prompt: standard input is a terminal."""
    return sys.stdin.isatty()


def ask_key(confirm_save: bool = True) -> str:
    """Ask for the key with hidden input, check it with one query, and save it to .env, after
    asking if `confirm_save`. An empty answer returns an empty key."""
    ui.console.print(
        "GRAPH_API_KEY is not set. Create a key in Subgraph Studio "
        "(https://thegraph.com/studio/, API Keys); see docs/guide.md."
    )
    key = typer.prompt("Graph API key (hidden)", hide_input=True, default="", show_default=False)
    key = key.strip()
    if not key:
        return ""
    check_key(key)
    save = f"Save it to {ENV_FILE} (readable by you only)?"
    if not confirm_save or typer.confirm(save, default=True):
        save_key(ENV_FILE, key)
        ui.console.print(f"[green]✓[/] saved to {ENV_FILE}")
    return key


def check(call: Callable[[], T]) -> T:
    """The result of `call`; a FatalError (refused key or billing, malformed response) is printed
    as one line and exits with status 1, without a traceback."""
    try:
        return call()
    except trades.FatalError as e:
        ui.console.print(f"[bold red]✗ {e}[/]")
        raise typer.Exit(1) from e


def require_key(api_key: str | None) -> str:
    """The key from --api-key, the environment or .env; asked for on a terminal when missing.
    Without one, a usage error that says how to set it, before anything is downloaded."""
    if not api_key and interactive():
        api_key = ask_key()
    if not api_key:
        raise typer.BadParameter(
            f"GRAPH_API_KEY is not set: put GRAPH_API_KEY=... in {ENV_FILE} "
            "or run on a terminal to be asked for it (see docs/guide.md)",
            param_hint="--api-key",
        )
    return api_key


def run_download_markets(
    paths: DataPaths, end_date_min: date | None, end_date_max: date | None
) -> None:
    """Download events, markets and tags."""
    with ui.stage("download markets", paths.base_dir) as run:
        files = download_markets(
            paths,
            make_session(),
            datetime.now(UTC),
            end_date_min=end_date_min,
            end_date_max=end_date_max,
        )
        run.outputs = list(files.values())


def run_download_trades(
    paths: DataPaths, api_key: str, connections: int, first_day: date, last_day: date
) -> None:
    """Download the fills of every day not yet finished."""
    with ui.stage("download trades", paths.base_dir) as run:
        session = trades.make_session(api_key, connections)
        days = check(
            lambda: trades.download_trades(
                paths, session, first_day, last_day, connections=connections
            )
        )
        run.outputs = [trades.day_file(paths.raw_trades_dir, d) for d in days]


def run_download_trades_exchange_v2(paths: DataPaths, rpc: str, workers: int) -> None:
    """Download the exchange V2 fills of every block unit not yet finished."""
    with (
        ui.stage("download trades-exchange-v2", paths.base_dir) as run,
        ui.progress(None, "units") as advance,
    ):
        run.outputs = fetch_months(
            rpc,
            paths.raw_trades_exchange_v2_dir,
            EXCHANGE_V2_FIRST_MONTH,
            EXCHANGE_V2_UNIT,
            workers,
            lambda rec: advance(info=f"block {rec['last']:,}"),
        )


def run_download_trades_v1(paths: DataPaths, rpc: str, workers: int) -> None:
    """Download the exchange V1 fills of every block unit not yet finished."""
    with (
        ui.stage("download trades-v1", paths.base_dir) as run,
        ui.progress(None, "units") as advance,
    ):
        run.outputs = fetch_months(
            rpc,
            paths.raw_trades_v1_dir,
            SAMPLE_START,
            EXCHANGE_V2_UNIT,
            workers,
            lambda rec: advance(info=f"block {rec['last']:,}"),
            source="order_filled_v1",
            last_month=TRADES_LAST_DAY.replace(day=1),
        )


def refund_months(paths: DataPaths) -> tuple[date, date]:
    """The first and last month (their first days) of the downloaded exchange V1 days, whose fee
    refunds `process trades` needs; the sample's months when no day is downloaded."""
    months = [m for m, (files, _, _) in month_inputs(paths).items() if files]
    if not months:
        return SAMPLE_START, TRADES_LAST_DAY.replace(day=1)
    return date.fromisoformat(f"{months[0]}-01"), date.fromisoformat(f"{months[-1]}-01")


def run_download_fee_refunds(paths: DataPaths, rpc: str, workers: int) -> None:
    """Download the exchange V1 fee refunds of every block unit not yet finished, for the months
    of the downloaded exchange V1 days."""
    first, last = refund_months(paths)
    with (
        ui.stage("download fee-refunds", paths.base_dir) as run,
        ui.progress(None, "units") as advance,
    ):
        run.outputs = fetch_months(
            rpc,
            paths.raw_fee_refunds_dir,
            first,
            EXCHANGE_V2_UNIT,
            workers,
            lambda rec: advance(info=f"block {rec['last']:,}"),
            source="fee_refunded",
            last_month=last,
        )


def force_rebuild(paths: DataPaths, layers: list[str]) -> None:
    """Start a rebuild of every layer of `layers` (`start_rebuild`) before any step runs, so a
    forced run that stops early resumes on the next `process`."""
    for layer in layers:
        start_rebuild(paths, layer, force=True)


def run_process_markets(paths: DataPaths) -> None:
    """Build the market table."""
    with ui.stage("process markets", paths.base_dir, [paths.raw_markets_dir], spinner=True) as run:
        run.outputs = [process_markets(paths)]


def run_process_trades(paths: DataPaths) -> None:
    """Build the trade table."""
    inputs = [
        paths.raw_trades_dir,
        paths.raw_fee_refunds_dir,
        paths.raw_trades_exchange_v2_dir,
        paths.interim_markets_file,
    ]
    with ui.stage("process trades", paths.base_dir, inputs) as run:
        run.outputs = process_trades(paths)


def run_process_account_events(paths: DataPaths, last: date | None = None) -> None:
    """Build the account-event table, or that of the sample ending at month-end `last`."""
    inputs = [paths.interim_trades_dir, paths.interim_markets_file]
    with ui.stage("process account-events", paths.base_dir, inputs, spinner=True) as run:
        run.outputs = [process_account_events(paths, last)]


def run_process(paths: DataPaths) -> None:
    """Build the three interim tables, in order."""
    run_process_markets(paths)
    run_process_trades(paths)
    run_process_account_events(paths)


def run_classify(paths: DataPaths, last: date | None) -> None:
    """Write the monthly classification files."""
    inputs = [paths.interim_account_events_file]
    with ui.stage("classify", paths.base_dir, inputs) as run:
        run.outputs = write_classifications(paths, last)


def show_version(value: bool) -> None:
    """Print the version and exit, for `--version`."""
    if value:
        typer.echo(version("pmskills"))
        raise typer.Exit()


@app.callback()
def main(
    ctx: typer.Context,
    data_dir: Annotated[
        Path,
        typer.Option(
            envvar="PMSKILLS_DATA_DIR",
            help="Base folder holding raw/, interim/ and processed/.",
            show_default="data/ in the repo",
        ),
    ] = DEFAULT_DATA_DIR,
    _version: Annotated[
        bool,
        typer.Option(
            "--version", callback=show_version, is_eager=True, help="Show the version and exit."
        ),
    ] = False,
    verbose: Annotated[
        bool, typer.Option("--verbose", "-v", help="On a terminal, also show info log lines.")
    ] = False,
) -> None:
    """Monthly skill classification of Polymarket accounts.

    Run the stages in order: **download markets**, **download trades**,
    **process**, **classify** (or all of them with **run**). Every stage resumes
    where the last run stopped. See docs/guide.md.
    """
    ui.setup_logging(verbose)
    load_env(ENV_FILE)
    ctx.obj = DataPaths(data_dir)
    home = Path.home()
    shown = f"~/{data_dir.relative_to(home)}" if data_dir.is_relative_to(home) else data_dir
    ui.console.print(
        f"[bold {ui.ACCENT}]◆ pmskills[/] [dim]{version('pmskills')} · {shown}[/]", highlight=False
    )


@app.command("connect", rich_help_panel=SETUP)
def connect_command(
    reset: Annotated[
        bool, typer.Option("--reset", "-r", help="Remove the key saved in the repo's .env.")
    ] = False,
) -> None:
    """Check the Graph API key, or enter it, or reset it.

    With a key set (GRAPH_API_KEY or the repo's .env), checks it with one query. Without one,
    asks for it with hidden input, checks it and saves it to the repo's .env, readable by you
    only. **--reset** removes the saved key; run **connect** again to enter a new one.
    """
    if reset:
        removed = remove_key(ENV_FILE)
        if removed is None:
            ui.console.print(f"no key saved in {ENV_FILE}")
        else:
            ui.console.print(f"[green]✓[/] key removed from {ENV_FILE}")
        # .env was read at startup; a different value in the environment came from the shell
        shell = os.environ.get("GRAPH_API_KEY")
        if shell and shell != removed:
            ui.console.print(
                "[yellow]GRAPH_API_KEY is also set in your shell: `unset GRAPH_API_KEY`"
            )
        return
    key = os.environ.get("GRAPH_API_KEY")
    if key:
        check_key(key)
        return
    if not interactive() or not ask_key(confirm_save=False):
        raise typer.BadParameter(
            "no key: run `pmskills connect` on a terminal to enter it", param_hint="key"
        )


@download_app.command("markets")
def download_markets_command(
    ctx: typer.Context, end_date_min: EndDateMin = None, end_date_max: EndDateMax = None
) -> None:
    """Events, markets and tags from the Gamma API into **raw/markets/**. No key needed.

    The first run fetches every id; later runs fetch only what changed since the last run.
    """
    run_download_markets(ctx.obj, end_date_min, end_date_max)


@download_app.command("trades")
def download_trades_command(
    ctx: typer.Context,
    api_key: ApiKey = None,
    connections: Connections = GRAPH_CONNECTIONS,
    first_day: FirstDay = SAMPLE_START,
    last_day: LastDay = TRADES_LAST_DAY,
) -> None:
    """Exchange V1 fills from the Polymarket subgraph into **raw/trades/**, one file per day.

    Needs GRAPH_API_KEY; the gateway bills per query. Finished days are never requested again,
    and a stopped day resumes from its .part file.
    """
    run_download_trades(ctx.obj, require_key(api_key), connections, first_day, last_day)


@download_app.command("trades-v1")
def download_trades_v1_command(
    ctx: typer.Context,
    rpc: Annotated[str, typer.Option(help="JSON-RPC URL of a Polygon node.")] = POLYGON_RPC_URL,
    workers: Annotated[int, typer.Option(help="Block units fetched in parallel.")] = (
        EXCHANGE_V2_WORKERS
    ),
) -> None:
    """Exchange V1 fills (2023-01 to the 2026-04-28 cutover) from a Polygon node into
    **raw/trades_v1/**, one folder per month, one file per unit of blocks.

    Needs a node that serves eth_getLogs back to 2023 (see polygon_poc/). Finished units are never
    requested again.
    """
    run_download_trades_v1(ctx.obj, rpc, workers)


@download_app.command("trades-exchange-v2")
def download_trades_exchange_v2_command(
    ctx: typer.Context,
    rpc: Annotated[str, typer.Option(help="JSON-RPC URL of a Polygon node.")] = POLYGON_RPC_URL,
    workers: Annotated[int, typer.Option(help="Block units fetched in parallel.")] = (
        EXCHANGE_V2_WORKERS
    ),
) -> None:
    """Exchange V2 fills from a Polygon node into **raw/trades_exchange_v2/**, one folder per
    month, one file per unit of blocks, up to the node's finalized block.

    Needs a node that serves eth_getLogs over the whole range (see polygon_poc/); public
    endpoints cap it. Finished units are never requested again.
    """
    run_download_trades_exchange_v2(ctx.obj, rpc, workers)


@download_app.command("fee-refunds")
def download_fee_refunds_command(
    ctx: typer.Context,
    rpc: Annotated[str, typer.Option(help="JSON-RPC URL of a Polygon node.")] = POLYGON_RPC_URL,
    workers: Annotated[int, typer.Option(help="Block units fetched in parallel.")] = (
        EXCHANGE_V2_WORKERS
    ),
) -> None:
    """Exchange V1 fee refunds (FeeRefunded logs) from a Polygon node into **raw/fee_refunds/**,
    one folder per month of exchange V1 fills, one file per unit of blocks. `process trades` nets
    them out of the exchange V1 fees.

    Needs a node that serves eth_getLogs back to 2023 (see polygon_poc/). Finished units are never
    requested again.
    """
    run_download_fee_refunds(ctx.obj, rpc, workers)


@process_app.callback(invoke_without_command=True)
def process_command(ctx: typer.Context, force: Force = False) -> None:
    """Without a step, build all three interim tables in order. Each output is kept while it is
    newer than its inputs and built by the current code; `--force` rebuilds them all, also when
    given before a step."""
    ctx.meta["force"] = force
    if ctx.invoked_subcommand is None:
        if force:
            force_rebuild(ctx.obj, [*MARKET_LAYERS, *TRADE_LAYERS])
        with ui.steps(PROCESS_STEPS):
            run_process(ctx.obj)


@process_app.command("markets")
def process_markets_command(ctx: typer.Context, force: Force = False) -> None:
    """The market table, **interim/markets.parquet**, from **raw/markets/**."""
    if force or ctx.meta["force"]:
        force_rebuild(ctx.obj, MARKET_LAYERS)
    run_process_markets(ctx.obj)


@process_app.command("trades")
def process_trades_command(ctx: typer.Context, force: Force = False) -> None:
    """The trade table, **interim/trades/YYYY-MM.parquet**, from **raw/trades/**,
    **raw/trades_exchange_v2/** and the market table. Days still downloading are left out; months
    whose file is newer than their inputs are kept."""
    if force or ctx.meta["force"]:
        force_rebuild(ctx.obj, TRADE_LAYERS)
    run_process_trades(ctx.obj)


@process_app.command("account-events")
def process_account_events_command(ctx: typer.Context, last: SampleLast = None) -> None:
    """The account-event table, **interim/account_events.parquet**, from the trade and market
    tables. With `--last`, that of the sample ending at that month-end instead."""
    run_process_account_events(ctx.obj, last)


@app.command("classify", rich_help_panel=PIPELINE)
def classify_command(ctx: typer.Context, last: LastMonth = None) -> None:
    """The monthly files **processed/classification_YYYY-MM-DD.parquet** from the
    account-event table: skill test and class of every account at every month-end."""
    run_classify(ctx.obj, last)


@app.command("run", rich_help_panel=PIPELINE)
def run_command(
    ctx: typer.Context,
    api_key: ApiKey = None,
    connections: Connections = GRAPH_CONNECTIONS,
    end_date_min: EndDateMin = None,
    end_date_max: EndDateMax = None,
    first_day: FirstDay = SAMPLE_START,
    last_day: LastDay = TRADES_LAST_DAY,
    last: LastMonth = None,
) -> None:
    """The whole pipeline but the node downloads: download markets and trades, process, classify,
    with a task list of every stage and its time. Run `download fee-refunds` and
    `download trades-exchange-v2` in a node job first; `process` stops without the refunds."""
    paths: DataPaths = ctx.obj
    key = require_key(api_key)  # before any download, so a missing key stops nothing midway
    names = ["download markets", "download trades", *PROCESS_STEPS, "classify"]
    with ui.steps(names):
        run_download_markets(paths, end_date_min, end_date_max)
        run_download_trades(paths, key, connections, first_day, last_day)
        run_process(paths)
        run_classify(paths, last)


def latest(files: list[Path]) -> str:
    """The date in the newest file name: the part after the last `_` and before the suffix."""
    return max(f.name.split(".")[0].split("_")[-1] for f in files) if files else ""


def modified(files: list[Path]) -> str:
    """The latest modification time of the files, to the minute."""
    if not files:
        return ""
    stamp = max(f.stat().st_mtime for f in files)
    return datetime.fromtimestamp(stamp).strftime("%Y-%m-%d %H:%M")


def state(files: list[Path], inputs: list[Path], since: float = 0.0) -> str:
    """`missing`, `stale` (an input changed after the oldest file, or the oldest file is not newer
    than `since`, the start of a rebuild: `paths.rebuilt_since`), or `ok`."""
    if not files:
        return "[red]missing"
    oldest = min(f.stat().st_mtime for f in files)
    if since >= oldest or max((f.stat().st_mtime for f in inputs), default=0.0) > oldest:
        return "[yellow]stale"
    return "[green]ok"


def after(flag: str, *upstream: str) -> str:
    """`flag`, or stale when it is ok but a layer it is built from is stale or missing, since the
    next `process` builds that layer and then this one."""
    return "[yellow]stale" if flag == "[green]ok" and set(upstream) - {"[green]ok"} else flag


def converted_state(pairs: list[tuple[Path, Path]], since: float = 0.0) -> str:
    """`state` of a folder of converted raw files, file by file as `process trades` converts them:
    stale when a (raw, converted) pair's converted file is missing or older than its raw file or
    `since`."""
    if not any(out.exists() for _, out in pairs):
        return "[red]missing"
    return "[yellow]stale" if stale(pairs, since) else "[green]ok"


def trade_table_state(paths: DataPaths, month_files: list[Path], since: float) -> str:
    """`state` of the trade table, month by month: each file against the files its build reads
    (`month_sources`), the market table and `since`, the start of a rebuild, as `process trades`
    decides what to rebuild."""
    if not month_files:
        return "[red]missing"
    if since == math.inf:
        return "[yellow]stale"
    market_table = [paths.interim_markets_file] if paths.interim_markets_file.exists() else []
    for month, (files, refund_dir, v2_dir) in month_inputs(paths).items():
        v2_units = sorted(v2_dir.glob("*.parquet")) if v2_dir else []
        days, refund_files, units = month_sources(paths, files, refund_dir, v2_units)
        inputs = [*market_table, *days, *refund_files, *units]
        out = paths.interim_trades_dir / f"{month}.parquet"
        if not all(f.exists() for f in inputs) or not is_current(out, inputs, since):
            return "[yellow]stale"
    return "[green]ok"


def unit_rows(files: list[Path]) -> int | None:
    """The rows of the unit files of a raw unit layer, from the manifests of their month folders
    (`manifest_logs`)."""
    months: dict[Path, set[str]] = {}
    for f in files:
        months.setdefault(f.parent, set()).add(f.name)
    return sum(manifest_logs(d, names) for d, names in months.items()) if files else None


@app.command("status", rich_help_panel=INSPECT)
def status_command(ctx: typer.Context) -> None:
    """What the data folder holds: files, size, rows and latest date of each table, and whether
    an output is missing or older than its inputs. Reads file listings, the download manifests
    (rows of the raw unit folders) and the footers of the table files; converted folders show no
    rows, which would mean opening thousands of footers."""
    paths: DataPaths = ctx.obj
    raw_markets = sorted(paths.raw_markets_dir.glob("*.jsonl.gz"))
    raw_trades = sorted(paths.raw_trades_dir.glob("*/trades_*.jsonl.gz"))
    parts = list(paths.raw_trades_dir.glob("*/trades_*.jsonl.part"))
    raw_v2 = sorted(paths.raw_trades_exchange_v2_dir.glob("*/*.parquet"))
    raw_refunds = sorted(paths.raw_fee_refunds_dir.glob("*/*.parquet"))
    markets = [f for f in [paths.interim_markets_file] if f.exists()]
    v1_days = sorted(paths.interim_trades_exchange_v1_dir.glob("*/trades_*.parquet"))
    v2_units = sorted(paths.interim_trades_exchange_v2_dir.glob("*/*.parquet"))
    month_files = sorted(paths.interim_trades_dir.glob("*.parquet"))
    account_events = [f for f in [paths.interim_account_events_file] if f.exists()]
    classifications = sorted(paths.processed_dir.glob("classification_*.parquet"))
    n_days = (TRADES_LAST_DAY - SAMPLE_START).days + 1
    trades_state = state(raw_trades, [])
    if parts:
        trades_state = f"[yellow]{len(parts)} days in progress"
    elif raw_trades and len(raw_trades) < n_days:
        trades_state = f"[yellow]{len(raw_trades)}/{n_days} days"
    since = {layer: rebuilt_since(paths, layer) for layer in BUILD_VERSIONS}
    markets_state = state(markets, raw_markets, since["markets"])
    v1_state = converted_state(
        [(f, paths.exchange_v1_day_file(f)) for f in raw_trades], since["trades_exchange_v1"]
    )
    v2_state = converted_state(
        [(f, paths.exchange_v2_unit_file(f)) for f in raw_v2], since["trades_exchange_v2"]
    )
    built_from = [markets_state]  # a converted layer counts when it has raw files to convert
    if raw_trades:
        built_from.append(v1_state)
    if raw_v2:
        built_from.append(v2_state)
    month_state = after(trade_table_state(paths, month_files, since["trades"]), *built_from)
    events_state = after(state(account_events, month_files + markets), markets_state, month_state)
    # rows: FOOTERS counts them in the Parquet footers, None shows none (thousands of footers)
    layers = [
        ("raw/markets", raw_markets, latest(raw_markets), state(raw_markets, []), FOOTERS),
        ("raw/trades", raw_trades, latest(raw_trades), trades_state, FOOTERS),
        ("raw/trades_exchange_v2", raw_v2, modified(raw_v2), state(raw_v2, []),
         unit_rows(raw_v2)),
        ("raw/fee_refunds", raw_refunds, modified(raw_refunds), state(raw_refunds, []),
         unit_rows(raw_refunds)),
        ("interim/markets", markets, modified(markets), markets_state, FOOTERS),
        ("interim/trades_exchange_v1", v1_days, latest(v1_days), v1_state, None),
        ("interim/trades_exchange_v2", v2_units, modified(v2_units), v2_state, None),
        ("interim/trades", month_files, latest(month_files), month_state, FOOTERS),
        ("interim/account_events", account_events, modified(account_events), events_state, FOOTERS),
        ("processed", classifications, latest(classifications),
         after(state(classifications, account_events), events_state), FOOTERS),
    ]  # fmt: skip
    table = Table(box=None, header_style="bold", pad_edge=False)
    for column in ("layer", "files", "size", "rows", "latest", "state"):
        table.add_column(column, justify="right" if column in ("files", "size", "rows") else "left")
    for name, files, newest, flag, rows in layers:
        n, n_bytes, footer_rows = ui.describe(files, rows=rows == FOOTERS)
        if rows == FOOTERS:
            rows = footer_rows
        rows_text = f"{rows:,}" if rows is not None else ""
        table.add_row(name, str(n), ui.size(n_bytes), rows_text, newest, flag)
    ui.console.print(table)
    if os.environ.get("GRAPH_API_KEY"):
        ui.console.print("GRAPH_API_KEY  [green]set")
    else:
        ui.console.print("GRAPH_API_KEY  [red]not set[/] (needed by download trades)")
