# Project guidance for Claude Code

`pmskills` reconstructs Polymarket trades from Gamma market metadata and Polygon contract logs, applies an event-level skill test, and publishes monthly account classifications. Start with the [README](README.md) for the method, [command guide](docs/guide.md) for operations, and [architecture](docs/architecture.md) for module ownership and changes that span modules.

## Work in this repository

- Keep changes focused. Follow existing code patterns and update the relevant documentation in the same change.
- Treat the CLI and generated data formats as public interfaces. There is no stable Python API. Record user-visible code changes in [CHANGELOG.md](CHANGELOG.md) and changes to published data in [CHANGELOG_DATA.md](CHANGELOG_DATA.md).
- Use `uv run` for project commands. Run small checks locally; use the Slurm jobs in `slurm/` for full data runs and node operations. Keep site-specific settings in ignored `slurm/site.sh`.
- Keep secrets in environment variables. Do not add credentials to code, scripts, logs, or generated files.
- Use `paths.DataPaths` for data paths and `paths.sql_path` when inserting a path into DuckDB SQL. Stage code reports progress through `ui.progress`.
- Prefer Polars, DuckDB, or numba for data processing. Add type hints, docstrings, and tests that would catch a real output error. See [CONTRIBUTING.md](CONTRIBUTING.md) for the full workflow.

## Common commands

```bash
uv sync --extra deep
uv lock --check
uv run ruff check src/ tests/ polygon_node/
uv run ruff format --check src/ tests/ polygon_node/
uv run pyright src/
uv run vulture
uv run pytest
uv run pytest tests/unit/test_skill.py --no-cov
uv run pmskills --help
```

The regression tests require the paper's reference files:

```bash
PMSKILLS_REFERENCE_DIR=<reference directory> uv run pytest -m regression --no-cov
```

The `deep` extra supplies dependencies for `validate --deep`. CI runs the lock, lint, format, type, dead-code, and test checks. See the [guide](docs/guide.md) for pipeline commands and Slurm order.

## Data and correctness rules

- Node downloads populate `raw/trades_v1/`, `raw/trades_v2/`, and `raw/fee_refunds/`. `pmskills run` downloads markets, processes data, and classifies accounts; it does not fetch node logs. Validation gates publication, and deep validation checks raw months against the chain.
- A classification file includes an event on the markets resolved by that file's month-end. Still-open markets are excluded. `n_events` counts distinct events.
- Accounts are proxy wallet addresses. The four labels are `skilled`, `lucky`, `unlucky`, and `anti-skilled`; there is no separate market-maker label.
- PnL and the skill test are gross of fees. Fees are reported separately. PnL is summed in integer nano-dollars, and deterministic sign draws are keyed by account, event, and draw number. The p-value is the mid-p of exact counts, ties included; the 0.05 and 0.95 class cutoffs are strict and compared on integer counts.
- Exchange V1 fees are net of fee-module refunds. Exchange V2 fees are recorded as charged. ExchangeV3 parlay fills are excluded from the trade table; migrated markets can join by `positionIds`.
- Rebuilding a cached layer after a change to its output requires a `config.BUILD_VERSIONS` bump. Keep the trade-month rebuild rule in `process/trades.py` and `cli.trade_table_state` aligned. Update `monthly.COLUMNS`, `validate/outputs.SCHEMA`, the README and guide when changing output columns.

Use [architecture](docs/architecture.md) for the source and test map. Check the actual implementation and tests before changing numerical rules or data-source handling; historical research notes belong in issues and changelogs, not in this file.
