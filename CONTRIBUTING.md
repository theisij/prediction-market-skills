# Contributing

The [README](README.md) explains the data and method; the [guide](docs/guide.md) covers commands and operations; [architecture](docs/architecture.md) maps behavior to code and tests. Open work is tracked in GitHub issues.

## Repository map

| Path | Purpose |
| --- | --- |
| `src/pmskills/` | CLI, downloads, processing, skill test, validation, and publishing |
| `tests/unit/`, `tests/regression/` | Synthetic tests and paper-reference checks |
| `docs/guide.md`, `docs/architecture.md` | Operations and contributor architecture |
| `polygon_node/`, `slurm/` | Self-hosted node setup and example cluster jobs |
| `data/raw/`, `data/interim/`, `data/processed/` | Generated data; never committed |
| `CHANGELOG.md`, `CHANGELOG_DATA.md` | Code and published-data changes |
| `CLAUDE.md` | General working guidance for Claude Code |
| `CITATION.cff`, `LICENSE`, `DATA_LICENSE`, `SECURITY.md` | Citation, terms, and private vulnerability reporting |

The pipeline stages are in `download/`, `process/`, `skill.py` and `classify.py`, and `monthly.py`. `paths.py` defines data paths; `config.py` holds constants; `contracts.py` defines log sources and contract addresses. `validate/` gates publication, `publish.py` uploads the dataset, and `cli.py` and `ui.py` provide the command line and progress display. The [architecture](docs/architecture.md) lists specific functions, tests, and cross-module changes.

## Set up and check a change

```bash
git clone https://github.com/theisij/prediction-market-skills.git
cd prediction-market-skills
uv sync --extra deep
uv lock --check
uv run ruff check src/ tests/ polygon_node/
uv run ruff format --check src/ tests/ polygon_node/
uv run pyright src/
uv run vulture
uv run pytest
```

The `deep` extra installs dependencies for chain validation. Without it, pyright cannot resolve those imports and deep tests skip. Use `uv run` so commands use the project environment. During development, run a focused test such as `uv run pytest tests/unit/test_skill.py --no-cov`.

For work with a defined scope, start from an issue, branch from `main` as `issue-<n>-<topic>`, and open a pull request describing the change and its checks. Use `Closes #<n>` when it resolves the issue. Small fixes may proceed without a prior issue. After merging, record any full-data check results on the issue.

If a change affects outputs, check it on real data through the Slurm jobs. Use a separate data directory for a small local market window:

```bash
uv run pmskills --data-dir <scratch> download markets --end-date-min ... --end-date-max ...
```

## Code conventions

- Use Polars, DuckDB, or numba where appropriate for large data; avoid pandas in pipeline code.
- Add type hints and a docstring to functions. Keep modules and functions focused.
- Get paths from `DataPaths`; do not change the working directory. Pass paths to DuckDB SQL through `paths.sql_path`.
- Keep credentials in environment variables, never in the repository or logs.
- Add tests that detect meaningful errors in the result. Report stage progress through `ui.progress`.
- Preserve the documented month-end, PnL, fee, and classification rules. Discuss proposed changes to published behavior in an issue and document their effect.

## Document and release changes

Update the records used by the people affected by a change:

| Record | Update when |
| --- | --- |
| `CHANGELOG.md` | A command, option, or code behavior changes; omit refactors with identical behavior. |
| `CHANGELOG_DATA.md` | Existing classification files would change because of code or input data, or their schema or coverage changes. Routine new month-ends need no entry. |
| `README.md` | The project's data, method, output columns, or quickstart changes. |
| `docs/guide.md` | A command, option, data column, or required setup changes. |
| `docs/architecture.md` and `CLAUDE.md` | Contributor-facing structure or durable project guidance changes. |

If code changes published data, update **both** changelogs: describe the code behavior in `CHANGELOG.md` and the affected files and user-visible effect in `CHANGELOG_DATA.md`. Keep unreleased entries under `Unreleased`; date data entries when published. Quantify material data changes when measured, without adding incidental run statistics.

The version is in `pyproject.toml`. Follow semantic versioning: a change to the classes or columns of existing files, or a broken command or option, is major; a new command, option, or output that leaves existing files unchanged is minor; a fix that leaves published files unchanged is patch. Before `1.0.0`, breaking changes bump the minor version. To release, move unreleased entries under `## [X.Y.Z] - YYYY-MM-DD`, update `pyproject.toml` and `CITATION.cff`, run `uv lock`, merge, and tag the merge commit `vX.Y.Z`. Published data is identified by snapshot date, and its changelog should name the code version that built it.
