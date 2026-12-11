"""Publication: upload the new or changed classification files to the Hugging Face dataset and
bring its card up to date.

The gate is the last `pmskills validate`: its report must be PASS and record, for every file
uploaded, the SHA-256 the file has now. What is new or changed is decided against the hub, from
the SHA-256 it keeps for each file, so a rerun with nothing new uploads nothing. The card is the
one on the hub: only its configurations (one per month-end), the example dates, the end of the
period and the accounts table change. The token is the Hugging Face login or `HF_TOKEN`.
"""

import calendar
import re
from pathlib import Path

import polars as pl
from huggingface_hub import CommitOperationAdd, HfApi

from pmskills import ui
from pmskills.download.logs import sha256
from pmskills.paths import DataPaths
from pmskills.validate.core import read_report

DEFAULT_REPO = "theisij-data/prediction-market-skills"
FILE = re.compile(r"classification_(\d{4}-\d\d-\d\d)\.parquet")
CONFIGS = re.compile(r"configs:\n(?:(?:- |  ).*\n)*")
DEFAULT = re.compile(r"- config_name: '(\S+)'\n  data_files: \S+\n  default: true")
PERIOD = re.compile(r"(January 2023 through )[A-Z][a-z]+ \d{4}")
TABLE = re.compile(r"(\| Month-end \| Accounts \|\n\|---\|---:\|\n)((?:\| .*\n?)+)")


class PublishError(Exception):
    """The publication is refused: the validation is not a PASS, or a file is not the one it
    checked."""


def configs_block(ends: list[str]) -> str:
    """The YAML `configs:` block, one entry per month-end, the latest first and the default."""
    entries = [
        f"- config_name: '{d}'\n  data_files: classification_{d}.parquet"
        + ("\n  default: true" if i == 0 else "")
        for i, d in enumerate(sorted(ends, reverse=True))
    ]
    return "configs:\n" + "\n".join(entries) + "\n"


def table_dates(ends: list[str]) -> list[str]:
    """The month-ends of the accounts table: the first, each December and the latest."""
    return [d for d in sorted(ends) if d in (min(ends), max(ends)) or d[5:7] == "12"]


def update_card(card: str, ends: list[str], counts: dict[str, int]) -> str:
    """The card with its configurations, example dates, end of period and accounts table brought
    up to date for the month-ends `ends`; `counts` gives the accounts of a file by its date, and a
    date it lacks keeps the row the card has. Raises when the card lacks one of these parts."""
    close = card.find("\n---\n", 4)
    if not card.startswith("---\n") or close < 0:
        raise PublishError("the card on the hub lacks its configs, default, table or period")
    head, body = card[: close + 5], card[close + 5 :]
    old, table = DEFAULT.search(head), TABLE.search(body)
    if not (CONFIGS.search(head) and old and table and PERIOD.search(body)):
        raise PublishError("the card on the hub lacks its configs, default, table or period")
    latest = max(ends)
    head = CONFIGS.sub(lambda _: configs_block(ends), head)
    body = body.replace(f"classification_{old[1]}.parquet", f"classification_{latest}.parquet")
    body = body.replace(f'"{old[1]}",', f'"{latest}",')
    month = calendar.month_name[int(latest[5:7])]
    body = PERIOD.sub(lambda m: f"{m[1]}{month} {latest[:4]}", body)
    kept = {r[2:12]: r for r in table[2].splitlines()}
    rows = [
        f"| {d} | {counts[d]:,} |" if d in counts else kept[d]
        for d in table_dates(ends)
        if d in counts or d in kept
    ]
    body = TABLE.sub(lambda m: m[1] + "\n".join(rows) + "\n", body)
    return head + body


def hub_hashes(api: HfApi, repo: str, revision: str | None = None) -> dict[str, str]:
    """The SHA-256 the hub keeps for each classification file of the dataset at `revision`."""
    out = {}
    for f in api.list_repo_tree(repo, repo_type="dataset", revision=revision):
        lfs = getattr(f, "lfs", None)  # a folder has none
        if FILE.fullmatch(f.path) and lfs:
            out[f.path] = lfs.sha256
    return out


def accounts(file: Path) -> int:
    """The number of rows of a classification file, from its footer."""
    return pl.scan_parquet(file).select(pl.len()).collect().item()


def publish(
    paths: DataPaths, api: HfApi, repo: str = DEFAULT_REPO, dry_run: bool = False
) -> tuple[list[str], bool]:
    """Upload the classification files the hub lacks or holds in another version, with the
    updated card, in one commit to `repo`; return the names to upload and whether the card
    changes (none and no change: nothing is sent; with `dry_run` nothing is sent either). The
    commit is made on the revision read, so an edit made on the hub meanwhile fails it. Raises
    PublishError unless the last validation is a PASS that recorded every local file with its
    current SHA-256, so the card never describes a file other than the validated one."""
    report = read_report(paths.validation_dir / "latest.json")
    if not report or report.get("status") != "PASS":
        raise PublishError("the last validation is not a PASS: run pmskills validate")
    recorded = {k: v.get("sha256") for k, v in report.get("outputs", {}).items()}
    local = {f.name: f for f in sorted(paths.processed_dir.glob("classification_*.parquet"))}
    with ui.progress(len(local), "verify files against the validation") as advance:
        for name, file in local.items():
            if recorded.get(name, "") != sha256(str(file)):
                raise PublishError(f"{name} is not the file validated: run pmskills validate")
            advance(1, name)
    revision = api.repo_info(repo, repo_type="dataset").sha
    remote = hub_hashes(api, repo, revision)
    todo = [n for n in local if remote.get(n) != recorded[n]]
    ends = sorted({m[1] for n in [*local, *remote] if (m := FILE.fullmatch(n))})
    path = api.hf_hub_download(repo, "README.md", repo_type="dataset", revision=revision)
    old = Path(path).read_text()
    counts = {m[1]: accounts(f) for n, f in local.items() if (m := FILE.fullmatch(n))}
    card = update_card(old, ends, counts)
    if dry_run or (not todo and card == old):
        return todo, card != old
    ops = [CommitOperationAdd(n, str(local[n])) for n in todo]
    ops.append(CommitOperationAdd("README.md", card.encode()))
    what = ", ".join(n[15:25] for n in todo) or "card"
    api.create_commit(
        repo,
        ops,
        repo_type="dataset",
        commit_message=f"Classification {what}",
        parent_commit=revision,
    )
    return todo, card != old
