# Contributing

This document explains what each part of the repository is, and how a change goes from an issue to `main`.
What the project does, the data and the skill test are in [README.md](README.md); how to run the
pipeline is in [docs/guide.md](docs/guide.md). Open work is tracked in the GitHub issues.

## What is where

### Files at the top

| File | What it is |
|---|---|
| `README.md` | What the project does, the data and its columns, the skill test, a quickstart and links to the code. Read it first. |
| `CONTRIBUTING.md` | This file: the repository map and the development process. |
| `LICENSE` | The MIT license of the code. |
| `DATA_LICENSE` | The CC BY-NC 4.0 license of the classification files. |
| `CITATION.cff` | How to cite the project (the paper); GitHub's "Cite this repository" button reads it. |
| `CLAUDE.md` | The conventions for Claude Code sessions: commands, pipeline, settled decisions, details of the paper's code worth keeping. Also the most complete list of the project's rules, so worth reading by hand. |
| `CHANGELOG.md` | Changes to the code, by semantic version (below). |
| `CHANGELOG_DATA.md` | Changes to the classification files: coverage, columns, and anything that changes existing files. |
| `pyproject.toml`, `uv.lock`, `.python-version` | The package, its pinned environment, and the ruff, pytest, coverage and pyright settings. |
| `SECURITY.md` | How to report a vulnerability privately. |
| `.github/workflows/ci.yml` | The checks run on every push and pull request to `main`, on Python 3.11 and 3.12. |
| `.github/dependabot.yml` | Weekly pull requests that bump the pinned actions and the locked dependencies. |

### Folders

| Folder | What it is |
|---|---|
| `src/pmskills/` | The package, one module per pipeline stage (below). |
| `tests/` | The tests, mirroring the package: `unit/` (fast, synthetic data) and `regression/` (the paper's classification, on the full data). |
| `docs/guide.md` | The user guide: install, every command, the output columns, the full run on a Slurm cluster, troubleshooting. |
| `docs/architecture.md` | For changing the code: where each behaviour lives and which tests cover it, what must change together, how to add a check or a column. |
| `polygon_node/` | The Polygon node the fills come from: its setup, and tests of its scripts that run with the package's. |
| `slurm/` | Sample Slurm jobs for the node and the pipeline; site-specific settings go in `slurm/site.sh` (git-ignored). |
| `documentation/figures/` | Figures used by the README. |
| `data/raw/`, `data/interim/`, `data/processed/` | Written by the pipeline, never committed. |

### The package

The pipeline has four stages; each reads only the previous stage's folder. [docs/architecture.md](docs/architecture.md)
maps each behaviour to its function and tests.

| Module | Stage |
|---|---|
| `paths.py`, `config.py` | One `DataPaths` object for every path, and the constants (sample start, node settings, draws, cutoffs, ten-event rule). |
| `contracts.py` | Polymarket's contracts on Polygon: exchange addresses, the layouts of their logs, the log sources downloaded. |
| `download/markets.py` | Markets and events from the Gamma API → `data/raw/markets/`. |
| `download/logs.py`, `download/rpc.py` | Logs from a Polygon node's `eth_getLogs` → `data/raw/trades_v1/`, `trades_v2/`, `fee_refunds/`, one folder per month, one file per 1000-block unit, resumable. |
| `process/fills.py` | Raw log units decoded into typed fills, once per unit → `data/interim/trades_v1/`, `trades_v2/`. |
| `process/markets.py`, `process/trades.py`, `process/account_events.py` | The market, trade and account-event tables → `data/interim/`. |
| `skill.py`, `classify.py` | The skill test and the four classes: pure functions on the account-event table. |
| `monthly.py` | One classification file per month-end → `data/processed/`. |
| `validate/` | The checks of every layer (`pmskills validate`), which gate the upload; `--deep` checks the raw months against the chain. |
| `publish.py` | The upload of the classification files and the dataset card to Hugging Face. |
| `cli.py`, `ui.py` | The `pmskills` command and its display (progress bars on a terminal, plain log lines in batch jobs). |

## Setup

```bash
git clone https://github.com/theisij/prediction-market-skills.git
cd prediction-market-skills
uv sync --extra deep        # the package, the test and lint groups, and the deep checks' libraries
```

Run everything through `uv run`, so the project's environment is used rather than whatever Python is active.
Without `--extra deep` (as CI installs), pyright reports the deep checks' imports as missing and their tests skip.

## How to make a change

1. **Start from an issue.** Every code change has a GitHub issue that states the goal, what to build and
   when it is done (see #13 for the shape). If there is none, open one first. Small fixes can skip this.
2. **Branch from `main`**, one branch per issue, named `issue-<n>-<topic>` (e.g. `issue-11-reproduce`).
3. **Write the code** to the conventions below.
4. **Run the checks locally**; CI runs the same ones and all must pass before merging:
   ```bash
   uv lock --check
   uv run ruff check src/ tests/ polygon_node/
   uv run ruff format --check src/ tests/ polygon_node/
   uv run pyright src/
   uv run vulture
   uv run pytest
   ```
   While working, run the tests of one module: `uv run pytest tests/unit/test_skill.py --no-cov`.
5. **Run it on real data** when the change touches the output. Full-data runs (the trades download, the
   processing, the monthly files and the regression test) run as batch jobs on a Slurm cluster
   (`slurm/`), not on a laptop. For a quick check, use a small window into a scratch folder:
   `uv run pmskills --data-dir <scratch> download markets --end-date-min ... --end-date-max ...`.
6. **Update the docs in the same pull request**: update `docs/guide.md` for a
   user-facing change, `CLAUDE.md` for a new convention or decision, and the changelogs (see "Where to record a change").
7. **Open a pull request** to `main` that says what changed and how it was checked, with `Closes #<n>`
   when it finishes the issue.
8. **After the merge**, leave a short comment on the issue: what was done, the files touched, and the
   results of any check on real data.

## Code conventions

- **Speed first.** Polars (lazy by default), DuckDB or numba, whichever is fastest for the job. No pandas.
- **Type hints and a docstring** on every function.
- **Paths come from `DataPaths`**: no relative path strings, no `os.chdir`. A path goes into DuckDB SQL
  through `paths.sql_path`, never quoted by hand.
- **Secrets come from environment variables only.** Nothing in the repo, a job script or a
  log ever holds a key.
- **Every new function comes with a unit test**, and tests should catch a real error in the output rather
  than restate the code.
- **Small and modular.** One module per stage, small functions with one job. Before adding code, check
  whether existing code already does it.
- **Settled decisions stay settled.** The decisions that differ from the paper's code (`CLAUDE.md`,
  "Decisions that differ from the legacy code") are not reopened in a pull request; open an issue to discuss them.
- **Stage code reports progress through `ui.progress`**, never by printing.

## Where to record a change

Each record has one reader, and a change goes in every record whose reader it affects, in the same pull request.

| Record | Reader | What goes in it |
|---|---|---|
| `CHANGELOG.md` | Someone who runs or imports the code | Every change to what the code does: new commands or options, changed behaviour, fixes. Not refactors, tests or docs that change nothing for a user. |
| `CHANGELOG_DATA.md` | Someone who uses the classification files | Every change to what the files contain, other than a new month-end: new data sources, new or changed columns, a change to the test or the classes, a fix that changes existing files. |
| `README.md` | Someone deciding whether to use the project | The data, the output columns, the test and the quickstart, when they change. |
| `docs/guide.md` | Someone running the pipeline | Any change to a command, option, output column or required setup. |
| `CLAUDE.md` | Anyone writing code here (and Claude Code) | A new convention, a settled decision, or a fact about a data source that cost time to find. |
| The issue | The project's history | The closing comment: what was done, the files touched, the results of any check on real data. |

### Code or data changelog?

Ask whether the published files would change if the pipeline were rerun with the new code.

- **Code only** (`CHANGELOG.md`): the files would be identical. Examples: a new `status` column, a faster
  download, a fix to `status`.
- **Data only** (`CHANGELOG_DATA.md`): the code is unchanged but the input is, e.g. a re-download of the
  market history that adds markets the earlier download missed.
- **Both**: the code changes the files. Examples: adding exchange V2 fills (#13), a new output column, a fix
  to the PnL. The code entry says what changed in the code; the data entry says what changed in the files
  and from which file date on.
- **Neither**: tests, refactors with identical output, comments, CI, and the monthly run that only adds the
  new month-end.

### How to write an entry

- `CHANGELOG.md` follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/). Add the entry under
  `[Unreleased]`, in the section that fits (`Added`, `Changed`, `Fixed`, `Removed`), one line per change
  with the issue or pull request number.
- `CHANGELOG_DATA.md` follows jkp-data: a `## DD-MM-YYYY` heading for the date the changed files are
  published, then `__Changes__:` and one bullet per change. Say what changed in the files and how much
  (e.g. how many accounts change class), so a user can tell whether their results are affected.
  Until the files are published, entries go under `## Unreleased`.

### Versions

The code version follows [Semantic Versioning](https://semver.org/spec/v2.0.0.html) and lives in
`pyproject.toml`. The bump is decided by the largest change since the last release:

- **major** (`1.0.0` → `2.0.0`): changes the classes in existing files or their columns, or breaks a
  command or option. Every major release has a `CHANGELOG_DATA.md` entry.
- **minor** (`1.0.0` → `1.1.0`): adds a command, option or output, and leaves existing files unchanged.
- **patch** (`1.0.0` → `1.0.1`): a fix that leaves the files unchanged.

While the version is below `1.0.0`, breaking changes bump the minor version instead.

To release: move the `[Unreleased]` entries under `## [X.Y.Z] - YYYY-MM-DD`, set the version in
`pyproject.toml` and `CITATION.cff`, run `uv lock`, merge, and tag the merge commit `vX.Y.Z`. The data
files are versioned by their date, not by the code version; a data release names the code version that
built it in its `CHANGELOG_DATA.md` entry.

## Questions

If you are unsure about something, open an issue to discuss it before investing significant effort.
