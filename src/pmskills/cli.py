"""Command line: `pmskills download | process | classify | validate | publish | run | status`.

Every command reads and writes under one data folder, `--data-dir` (default the repo's data/).
Each stage runs in a `ui.stage`, which prints its inputs, its outputs and its time.
"""

import json
import math
from datetime import UTC, date, datetime
from importlib.metadata import version
from importlib.util import find_spec
from pathlib import Path
from typing import Annotated

import typer
from rich.table import Table
from typer.core import TyperGroup

from pmskills import ui
from pmskills.config import (
    BUILD_VERSIONS,
    GAMMA_CONNECTIONS,
    NODE_UNIT,
    NODE_WORKERS,
    POLYGON_RPC_URL,
    SAMPLE_START,
    TRADES_V1_LAST_DAY,
    TRADES_V2_FIRST_MONTH,
)
from pmskills.download.logs import fetch_months, manifest_logs
from pmskills.download.markets import download_markets, make_session
from pmskills.monthly import month_end, write_classifications
from pmskills.paths import DEFAULT_DATA_DIR, DataPaths, is_current, rebuilt_since, start_rebuild
from pmskills.process.account_events import process_account_events
from pmskills.process.markets import process_markets
from pmskills.process.trades import (
    month_inputs,
    month_sources,
    month_units,
    process_trades,
    stale,
)
from pmskills.validate import CHECKS, raw
from pmskills.validate.core import Result, run_checks
from pmskills.validate.deep import DEEP_CHECKS, lacking

PIPELINE, INSPECT = "Pipeline", "Inspect"
PROCESS_STEPS = ["process markets", "process trades", "process account-events"]
# The layers (config.BUILD_VERSIONS) that `process markets` and `process trades` build
MARKET_LAYERS = ["markets"]
TRADE_LAYERS = ["trades_v1", "trades_v2", "trades"]
FOOTERS = "footers"  # a status row counted from the Parquet footers of its files


class PipelineOrder(TyperGroup):
    """Lists the commands in pipeline order in `--help`, not commands before groups."""

    def list_commands(self, ctx: object) -> list[str]:
        """The command names, in pipeline order."""
        order = ["download", "process", "classify", "validate", "publish", "run", "status"]
        return sorted(self.commands, key=lambda c: order.index(c) if c in order else len(order))


app = typer.Typer(
    name="pmskills",
    cls=PipelineOrder,
    no_args_is_help=True,
    add_completion=False,
    rich_markup_mode="markdown",
    context_settings={"help_option_names": ["-h", "--help"]},
    # Never print frame locals in a traceback: frames hold whole tables.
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
Force = Annotated[
    bool, typer.Option("--force", help="Rebuild every output, the converted raw files included.")
]
LastMonth = Annotated[
    date | None,
    month_end_option("Last month-end to write. Default: the last complete month of trades."),
]
Rpc = Annotated[str, typer.Option(help="JSON-RPC URL of a Polygon node.")]
Workers = Annotated[int, typer.Option(min=1, help="Block units fetched in parallel.")]
Connections = Annotated[
    int,
    typer.Option(
        min=1,
        help="Parallel Gamma requests (threads) in the first, full download. More can mean "
        "larger retry bursts, which the rate limiter does not space: the default suits Gamma.",
    ),
]
V1LastMonth = Annotated[
    date,
    day_option(
        "Last month to fetch, given by any day in it. Applies to trades-v1 and fee-refunds only: "
        "trades-v2 always runs from 2026-04 to the node's finalized block.",
        "--last-month",
    ),
]
SampleLast = Annotated[
    date | None,
    month_end_option(
        "Last month-end of a sample: markets closed and fills by then, written to "
        "interim/account_events_YYYY-MM-DD.parquet (2025-12-31 gives the paper's sample). "
        "Default: the full table."
    ),
]

DOWNLOAD_STEPS = [
    "download trades-v1",
    "download fee-refunds",
    "download trades-v2",
    "download markets",
]


def run_download_markets(
    paths: DataPaths,
    end_date_min: date | None,
    end_date_max: date | None,
    connections: int = GAMMA_CONNECTIONS,
) -> None:
    """Download events, markets and tags."""
    with ui.stage("download markets", paths.base_dir) as run:
        files = download_markets(
            paths,
            make_session(),
            datetime.now(UTC),
            end_date_min=end_date_min,
            end_date_max=end_date_max,
            connections=connections,
        )
        run.outputs = list(files.values())


def run_download_trades_v2(paths: DataPaths, rpc: str, workers: int) -> None:
    """Download the exchange V2 fills of every block unit not yet finished."""
    with (
        ui.stage("download trades-v2", paths.base_dir) as run,
        ui.progress(None, "units") as advance,
    ):
        run.outputs = fetch_months(
            rpc,
            paths.raw_trades_v2_dir,
            TRADES_V2_FIRST_MONTH,
            NODE_UNIT,
            workers,
            lambda rec: advance(info=f"block {rec['last']:,}"),
        )


def run_download_trades_v1(paths: DataPaths, rpc: str, workers: int, last_month: date) -> None:
    """Download the exchange V1 fills of every block unit not yet finished, to the month of
    `last_month`."""
    with (
        ui.stage("download trades-v1", paths.base_dir) as run,
        ui.progress(None, "units") as advance,
    ):
        run.outputs = fetch_months(
            rpc,
            paths.raw_trades_v1_dir,
            SAMPLE_START,
            NODE_UNIT,
            workers,
            lambda rec: advance(info=f"block {rec['last']:,}"),
            source="order_filled_v1",
            last_month=last_month.replace(day=1),
        )


def run_download_fee_refunds(paths: DataPaths, rpc: str, workers: int, last_month: date) -> None:
    """Download the exchange V1 fee refunds of every block unit not yet finished, for the months
    of exchange V1 fills to the month of `last_month`."""
    with (
        ui.stage("download fee-refunds", paths.base_dir) as run,
        ui.progress(None, "units") as advance,
    ):
        run.outputs = fetch_months(
            rpc,
            paths.raw_fee_refunds_dir,
            SAMPLE_START,
            NODE_UNIT,
            workers,
            lambda rec: advance(info=f"block {rec['last']:,}"),
            source="fee_refunded",
            last_month=last_month.replace(day=1),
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
        paths.raw_trades_v1_dir,
        paths.raw_fee_refunds_dir,
        paths.raw_trades_v2_dir,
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

    Run the stages in order: **download all-data** (the node downloads **trades-v1**,
    **fee-refunds** and **trades-v2**, then **markets**; each also runs alone), **process**,
    **classify** (or markets, process and classify with **run**). Every stage resumes where the last run stopped. See docs/guide.md.
    """
    ui.setup_logging(verbose)
    ctx.obj = DataPaths(data_dir)
    home = Path.home()
    shown = f"~/{data_dir.relative_to(home)}" if data_dir.is_relative_to(home) else data_dir
    ui.console.print(
        f"[bold {ui.ACCENT}]◆ pmskills[/] [dim]{version('pmskills')} · {shown}[/]", highlight=False
    )


@download_app.command("markets")
def download_markets_command(
    ctx: typer.Context,
    end_date_min: EndDateMin = None,
    end_date_max: EndDateMax = None,
    connections: Connections = GAMMA_CONNECTIONS,
) -> None:
    """Events, markets and tags from the Gamma API into **raw/markets/**. No key needed.

    The first run fetches every id; later runs fetch only what changed since the last run.
    """
    run_download_markets(ctx.obj, end_date_min, end_date_max, connections)


@download_app.command("trades-v1")
def download_trades_v1_command(
    ctx: typer.Context,
    rpc: Rpc = POLYGON_RPC_URL,
    workers: Workers = NODE_WORKERS,
    last_month: V1LastMonth = TRADES_V1_LAST_DAY,
) -> None:
    """Exchange V1 fills (2023-01 to the 2026-04-28 cutover) from a Polygon node into
    **raw/trades_v1/**, one folder per month, one file per unit of blocks.

    Needs a node that serves eth_getLogs back to 2023 (see polygon_node/). Finished units are never
    requested again.
    """
    run_download_trades_v1(ctx.obj, rpc, workers, last_month)


@download_app.command("trades-v2")
def download_trades_v2_command(
    ctx: typer.Context,
    rpc: Rpc = POLYGON_RPC_URL,
    workers: Workers = NODE_WORKERS,
) -> None:
    """Exchange V2 fills (from 2026-04) from a Polygon node into **raw/trades_v2/**, one folder
    per month, one file per unit of blocks, up to the node's finalized block.

    Needs a node that serves eth_getLogs over the whole range (see polygon_node/); public
    endpoints cap it. Finished units are never requested again.
    """
    run_download_trades_v2(ctx.obj, rpc, workers)


@download_app.command("fee-refunds")
def download_fee_refunds_command(
    ctx: typer.Context,
    rpc: Rpc = POLYGON_RPC_URL,
    workers: Workers = NODE_WORKERS,
    last_month: V1LastMonth = TRADES_V1_LAST_DAY,
) -> None:
    """Exchange V1 fee refunds (FeeRefunded logs) from a Polygon node into **raw/fee_refunds/**,
    one folder per month of exchange V1 fills, one file per unit of blocks. `process trades` nets
    them out of the exchange V1 fees.

    Needs a node that serves eth_getLogs back to 2023 (see polygon_node/). Finished units are never
    requested again.
    """
    run_download_fee_refunds(ctx.obj, rpc, workers, last_month)


@download_app.command("all-data")
def download_all_data_command(
    ctx: typer.Context,
    rpc: Rpc = POLYGON_RPC_URL,
    workers: Workers = NODE_WORKERS,
    connections: Connections = GAMMA_CONNECTIONS,
    last_month: V1LastMonth = TRADES_V1_LAST_DAY,
    end_date_min: EndDateMin = None,
    end_date_max: EndDateMax = None,
) -> None:
    """Every download, in order: trades-v1, fee-refunds, trades-v2, then markets, with a task
    list of every stage and its time. Markets come last, so the market table is newer than the
    fills. Each stage resumes where it stopped, so a monthly run adds only what is new.

    Needs the Polygon node: run it inside the node's Slurm job (see polygon_node/ and slurm/).
    `--workers` applies to the three node downloads, `--connections` to markets. `--last-month`
    applies to trades-v1 and fee-refunds only: trades-v2 always runs from 2026-04 to the node's
    finalized block. The single `download <source>` commands remain.
    """
    paths: DataPaths = ctx.obj
    with ui.steps(DOWNLOAD_STEPS):
        run_download_trades_v1(paths, rpc, workers, last_month)
        run_download_fee_refunds(paths, rpc, workers, last_month)
        run_download_trades_v2(paths, rpc, workers)
        run_download_markets(paths, end_date_min, end_date_max, connections)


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
    """The trade table, **interim/trades/YYYY-MM.parquet**, from **raw/trades_v1/**,
    **raw/fee_refunds/**, **raw/trades_v2/** and the market table; months whose file is newer than
    their inputs are kept."""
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
    end_date_min: EndDateMin = None,
    end_date_max: EndDateMax = None,
    connections: Connections = GAMMA_CONNECTIONS,
    last: LastMonth = None,
) -> None:
    """The whole pipeline but the node downloads: download markets, process, classify, with a
    task list of every stage and its time. Run `download all-data` (or `trades-v1`, `trades-v2`
    and `fee-refunds`) in a node job first; `process` stops at a month with missing units."""
    paths: DataPaths = ctx.obj
    names = ["download markets", *PROCESS_STEPS, "classify"]
    with ui.steps(names):
        run_download_markets(paths, end_date_min, end_date_max, connections)
        run_process(paths)
        run_classify(paths, last)


def print_results(report: dict, results: list[Result]) -> None:
    """One row per check (scopes passed, failed, kept from the last run), then every failure with
    its detail and first examples, then the run's status."""
    table = Table(box=None, header_style="bold", pad_edge=False)
    for column in ("check", "severity", "scopes", "pass", "fail", "kept"):
        table.add_column(column, justify="left" if column in ("check", "severity") else "right")
    for check in dict.fromkeys(r.check for r in results):
        rs = [r for r in results if r.check == check]
        fails = sum(r.status == "FAIL" for r in rs)
        table.add_row(
            check, rs[0].severity, str(len(rs)), str(len(rs) - fails),
            f"[red]{fails}" if fails else "0", str(sum(r.cached for r in rs)),
        )  # fmt: skip
    ui.console.print(table)
    for r in results:
        if r.status == "FAIL":
            tag = "accepted" if r.accepted else ("FAIL" if r.severity == "error" else "WARN")
            ui.console.print(f"[bold red]{tag}[/] {r.check} {r.scope}: {r.detail}", highlight=False)
            for example in r.examples[:3]:
                ui.console.print(f"  [dim]{example}[/]", highlight=False)
    color = "green" if report["status"] == "PASS" else "red"
    ui.console.print(
        f"[bold {color}]{report['status']}[/] {report['counts']['PASS']} passed, "
        f"{report['counts']['FAIL']} failed; report validation/{report['run_id']}.json",
        highlight=False,
    )


Accept = Annotated[
    list[str] | None,
    typer.Option(
        "--accept",
        help="CHECK, or CHECK:SCOPE for one scope, whose failures do not stop the run (recorded in "
        "the report; a later run that finds the same failure keeps it accepted).",
    ),
]


@app.command("validate", rich_help_panel=PIPELINE)
def validate_command(
    ctx: typer.Context,
    rerun: Annotated[
        bool,
        typer.Option("--all", help="Check every scope again, even those passed and unchanged."),
    ] = False,
    accept: Accept = None,
    deep: Annotated[
        bool,
        typer.Option(
            "--deep",
            help="Instead, the chain checks of the raw log downloads against the Polygon node "
            "(run inside its allocation), month by month, a report each; needs the deep extra "
            "(uv sync --extra deep).",
        ),
    ] = False,
    month: Annotated[
        str | None, typer.Option("--month", help="With --deep: only this month, YYYY-MM.")
    ] = None,
) -> None:
    """Check every layer: raw downloads, trade table and classification files, each rule PASS or
    FAIL with its numbers, into **validation/<run id>.json**. Exits 1 on a failed error check, so
    the pipeline and the publication stop there; that includes a raw month folder without a PASS
    of the deep checks (`--deep`)."""
    paths: DataPaths = ctx.obj
    if month is not None and not deep:
        raise typer.BadParameter("--month needs --deep")
    if deep and any(find_spec(m) is None for m in ("Crypto", "rlp", "trie")):
        raise typer.BadParameter("--deep needs the deep extra: uv sync --extra deep")
    known = sorted({s[-7:] for s in raw.month_scopes(paths)}) if deep else []
    if month is not None and month not in known:
        raise typer.BadParameter(f"--month {month}: no raw month folder")
    with ui.stage("validate", paths.base_dir) as run:
        if not deep:
            report, results = run_checks(paths, CHECKS, rerun, accept or [])
            run.outputs = [paths.validation_dir / f"{report['run_id']}.json"]
            print_results(report, results)
            if report["status"] != "PASS":
                raise typer.Exit(1)
            return
        failed = []
        for m in [month] if month else known:
            # one scope at a time: deep.blocks takes every CPU, deep.canonical calls public RPCs
            report, results = run_checks(
                paths, DEEP_CHECKS, rerun, accept or [], m, latest=False, workers=1
            )
            out = paths.validation_dir / f"{report['run_id']}.json"
            run.outputs += [out] if out.exists() else []  # none when every result was kept
            print_results(report, results)
            if report["status"] != "PASS":
                failed.append(m)
        if failed:
            ui.console.print(f"[bold red]FAIL[/] months {', '.join(failed)}", highlight=False)
            raise typer.Exit(1)


@app.command("publish", rich_help_panel=PIPELINE)
def publish_command(
    ctx: typer.Context,
    dry_run: Annotated[
        bool, typer.Option("--dry-run", help="List what would be uploaded; send nothing.")
    ] = False,
    repo: Annotated[
        str, typer.Option("--repo", help="The Hugging Face dataset to publish to.")
    ] = "FFRDLL/prediction-market-skills",
) -> None:
    """Upload the classification files that are new or changed to the Hugging Face dataset, and
    bring its card up to date. Refuses unless the last `validate` is a PASS that recorded each
    file's SHA-256. The token is the Hugging Face login or `HF_TOKEN`. A rerun with nothing new
    uploads nothing."""
    from huggingface_hub import HfApi  # slow to import: only this command needs it

    from pmskills.publish import PublishError, publish

    paths: DataPaths = ctx.obj
    with ui.stage("publish", paths.base_dir) as run:
        try:
            sent, card = publish(paths, HfApi(), repo, dry_run)
        except PublishError as e:
            ui.console.print(f"[bold red]refused:[/] {e}")
            raise typer.Exit(1) from e
        run.outputs = [paths.processed_dir / n for n in sent]
        verb = "would upload" if dry_run else "uploaded"
        ui.console.print(f"{verb} {len(sent)} file(s); card {'changes' if card else 'unchanged'}")


def validation_line(paths: DataPaths) -> str:
    """The last validation's status, time and failures, or that none has run; stale when a
    classification file was added, removed or changed (size or modification time) since."""
    try:
        report = json.loads((paths.validation_dir / "latest.json").read_text())
        done = datetime.fromisoformat(report["finished"])
        checked = {k: (v["size"], v["mtime_ns"]) for k, v in report["outputs"].items()}
        failed = report["counts"]["FAIL"]
    except (OSError, ValueError, KeyError, TypeError):
        return "validation: [yellow]never run[/] (pmskills validate)"
    now = {
        f.name: (f.stat().st_size, f.stat().st_mtime_ns)
        for f in paths.processed_dir.glob("classification_*.parquet")
    }
    changed = now != checked
    color = "yellow" if changed else ("green" if report["status"] == "PASS" else "red")
    flag = "stale: a classification file changed since" if changed else report["status"]
    when = done.astimezone().strftime("%Y-%m-%d %H:%M")
    return f"validation: [{color}]{flag}[/] at {when}, {failed} failed"


def deep_line(paths: DataPaths) -> str:
    """How many raw months lack a PASS of the deep checks on their current files, which fails the
    next `validate`."""
    try:
        months = lacking(paths)
    except OSError:  # a file vanished, as when a download runs at the same time
        return "deep checks: [yellow]unknown[/], a raw file changed while reading: run status again"
    if not months:
        return "deep checks: none, no raw month folders"
    missing = [m for m, why in months.items() if why]
    if not missing:
        return f"deep checks: [green]PASS[/] on all {len(months)} raw months"
    return (
        f"deep checks: [red]{len(missing)} of {len(months)} raw months lack a PASS[/] "
        f"(pmskills validate --deep): {', '.join(missing[:3])}{', ...' if len(missing) > 3 else ''}"
    )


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
    months = month_inputs(paths)
    units = month_units(months)
    for month, (_, refund_dir, _) in months.items():
        v1_files, refund_files, v2_files = month_sources(
            paths, units[month][0], refund_dir, units[month][1]
        )
        inputs = [*market_table, *v1_files, *refund_files, *v2_files]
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
    raw_v1 = sorted(paths.raw_trades_v1_dir.glob("*/*.parquet"))
    raw_v2 = sorted(paths.raw_trades_v2_dir.glob("*/*.parquet"))
    raw_refunds = sorted(paths.raw_fee_refunds_dir.glob("*/*.parquet"))
    markets = [f for f in [paths.interim_markets_file] if f.exists()]
    v1_units = sorted(paths.interim_trades_v1_dir.glob("*/*.parquet"))
    v2_units = sorted(paths.interim_trades_v2_dir.glob("*/*.parquet"))
    month_files = sorted(paths.interim_trades_dir.glob("*.parquet"))
    account_events = [f for f in [paths.interim_account_events_file] if f.exists()]
    classifications = sorted(paths.processed_dir.glob("classification_*.parquet"))
    since = {layer: rebuilt_since(paths, layer) for layer in BUILD_VERSIONS}
    markets_state = state(markets, raw_markets, since["markets"])
    v1_state = converted_state([(f, paths.unit_file(f)) for f in raw_v1], since["trades_v1"])
    v2_state = converted_state([(f, paths.unit_file(f)) for f in raw_v2], since["trades_v2"])
    built_from = [markets_state]  # a converted layer counts when it has raw files to convert
    if raw_v1:
        built_from.append(v1_state)
    if raw_v2:
        built_from.append(v2_state)
    month_state = after(trade_table_state(paths, month_files, since["trades"]), *built_from)
    events_state = after(state(account_events, month_files + markets), markets_state, month_state)
    # rows: FOOTERS counts them in the Parquet footers, None shows none (thousands of footers)
    layers = [
        ("raw/markets", raw_markets, latest(raw_markets), state(raw_markets, []), FOOTERS),
        ("raw/trades_v1", raw_v1, modified(raw_v1), state(raw_v1, []), unit_rows(raw_v1)),
        ("raw/trades_v2", raw_v2, modified(raw_v2), state(raw_v2, []), unit_rows(raw_v2)),
        ("raw/fee_refunds", raw_refunds, modified(raw_refunds), state(raw_refunds, []),
         unit_rows(raw_refunds)),
        ("interim/markets", markets, modified(markets), markets_state, FOOTERS),
        ("interim/trades_v1", v1_units, modified(v1_units), v1_state, None),
        ("interim/trades_v2", v2_units, modified(v2_units), v2_state, None),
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
    ui.console.print(validation_line(paths), highlight=False)
    ui.console.print(deep_line(paths), highlight=False)
