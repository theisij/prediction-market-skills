# Architecture

`pmskills` is a batch pipeline with four stages: download, process, skill test, and monthly output. Each stage reads the preceding layer under one data directory. `validate` checks the layers before `publish` uploads classification files. This page maps the code and its change points for contributors. See [guide.md](guide.md) for commands and the [README](../README.md) for the method.

## Data flow and rebuilds

```mermaid
flowchart LR
  G[Gamma API] --> RM[raw/markets/]
  N[Polygon node] --> RL[raw/trades_v1/, trades_v2/, fee_refunds/]
  RM --> IM[interim/markets.parquet]
  RL --> U[interim/trades_v1/, trades_v2/]
  U --> T[interim/trades/YYYY-MM.parquet]
  IM --> T
  T --> A[interim/account_events.parquet]
  IM --> A
  A --> C[processed/classification_YYYY-MM-DD.parquet]
  C --> V[validate]
  V --> P[Hugging Face dataset]
```

`paths.DataPaths` defines every path. Raw node downloads are divided into months and 1,000-block units, with `_manifest.jsonl` and `_range.json` for completeness and recovery. V1 and V2 raw units are decoded once; trade months combine the converted units, refunds, and market table. Account-events and classification outputs are always rebuilt. Other layers are reused while `paths.is_current` finds their inputs older and their `config.BUILD_VERSIONS` entry has not changed. `paths.start_rebuild` records a version-triggered rebuild before work begins so it can resume.

## Interfaces and source map

The supported interface is the `pmskills` CLI (`pmskills.cli:app`) and its files: raw unit layout and manifests, interim tables, classification schema (`monthly.COLUMNS`, checked by `validate/outputs.SCHEMA`), validation reports, and dataset card. There is no stable Python API; tests import internal functions as needed. Treat a change to a published column or its meaning as a breaking data change and record it in `CHANGELOG_DATA.md`.

Tests mirror the source modules: `src/pmskills/X.py` usually maps to `tests/unit/test_X.py`, including `validate/raw.py` → `test_validate_raw.py` and `process/trades.py` → `test_process_trades.py`. Run one test file with `uv run pytest tests/unit/test_skill.py --no-cov`.

| Concern | Implementation | Configuration | Tests |
| --- | --- | --- | --- |
| Gamma ID scan, then `updatedAt` passes | `download/markets.py`: `scan_ids`, `fetch_updated` | `config.GAMMA_*` | `test_download_markets.py` |
| Node month grid, units, resume, manifest | `download/logs.py`: `month_range`, `fetch_range`, `fetch_unit` | `config.NODE_*`, `contracts.LOG_SOURCES` | `test_download_logs.py` |
| Market tokens, payoffs (`outcomePrices` scaled to sum to 1), closing time, topics | `process/markets.py`: `build_markets`, `market_tokens` | `config.SAMPLE_START`, `TAGS_MAIN` | `test_process_markets.py` |
| V1/V2 log decoding; parlay exclusion | `process/fills.py`: `convert_v1_unit`, `convert_v2_unit`, `v2_fills` | `contracts.py` | `test_process_fills.py` |
| Maker direction, price, taker flag, V1 fee refunds, market join | `process/trades.py`: `v1_fills_sql`, `build_month`; `process/fills.py`: `refunds_sql` | `contracts.EXCHANGES_V1/V2` | `test_process_trades.py` |
| Fill PnL: `direction × shares × (payoff − price)` in nano-dollars, aggregated by account and event | `process/account_events.py`: `account_events_sql` | `config.PNL_SCALE` | `test_process_account_events.py` |
| Events eligible at month-end (#32); paper sample | `monthly.account_months`; `process/account_events.py`: `sample` | — | `test_monthly.py`, `test_process_account_events.py` |
| Sign-flip draws, splitmix64 keys, exact sums, greater/equal counts, mid-p clipping | `skill.py`: `with_draw_key`, `with_draw_bits`, `_counts`, `skill_test`, `pvalue` | `config.N_DRAWS`, `SEED` | `test_skill.py` |
| Integer 0.05/0.95 cutoffs, ten-event rule, four classes | `classify.py`: `p_below`, `classify` | `config.P_SKILLED`, `P_ANTI_SKILLED`, `MIN_EVENTS` | `test_classify.py` |
| Month-end output, columns, final complete month | `monthly.write_classifications`, `last_complete_month` | `monthly.COLUMNS` | `test_monthly.py` |
| Validation scopes, cached passes, `--accept` | `validate/core.py`: `run_checks`, `fingerprint`, `accepted_before` | `config` thresholds | `test_validate_core.py` |
| Code dependencies of a cached check | `validate/source.py`: `closure` | — | `test_validate_source.py` |
| Layer checks and registry | `validate/raw.py`, `markets.py`, `trades.py`, `outputs.py`; `validate/__init__.py`: `CHECKS` | — | `test_validate_<layer>.py` |
| Chain checks and `raw.deep` gate | `validate/chain.py`, `canonical.py`, `freezer.py`, `deep.py` | — | `test_validate_chain.py`, `_canonical`, `_freezer`, `_deep` |
| Upload gate and dataset card | `publish.py`: `publish` | `publish.DEFAULT_REPO` | `test_publish.py` |
| Commands, options, status | `cli.py` | — | `test_cli.py` |

## Changes that cross modules

- **Output of a cached layer:** bump that layer's `config.BUILD_VERSIONS` entry. No automatic check enforces a version bump, so old files would otherwise remain.
- **Trade-month rebuilds:** keep `process/trades.py` (`process_trades`) and `cli.trade_table_state` aligned; `status` uses the latter.
- **Published columns:** update `monthly.COLUMNS`, `validate/outputs.SCHEMA`, the README and guide column tables, and `CHANGELOG_DATA.md`.
- **Classification or parlay rules:** keep `classify.classify` and independent `validate/outputs.class_rule` consistent (integer versus float implementations). Likewise update both `fills.v2_fills` and `validate/trades.PARLAY`.
- **New log source:** extend `contracts.LOG_SOURCES`, a `DataPaths` property, `validate/raw.LAYERS`, the CLI download command, and `process/trades.month_inputs`.
- **Validation code:** `validate/source.py` hashes the definitions each check uses; editing a dependency reruns affected scopes, potentially every deep-checked month. Use package imports of the form `from pmskills... import`, which dependency tracking requires and a test enforces.

## Extending the pipeline

For a new check, define a scopes function (`DataPaths -> {scope: input files}`) and a check function (`(DataPaths, scope) -> Outcome`) in its layer module. Register `Check(id, "error"|"warn", scopes, fn)` in `validate.CHECKS`, add it to the guide's checks table, and test a case that must fail.

For a new output column, calculate it in `monthly.account_months`, add it to `monthly.COLUMNS` and `validate/outputs.SCHEMA`, document it, and update `CHANGELOG_DATA.md`. Put general constants in `config.py`. Keep site-specific Slurm partitions, accounts, and module setup in ignored `slurm/site.sh`.

## Correctness and performance

The highest-risk paths are the exact draw sums in `skill.py`, cutoff comparisons in `classify.p_below`, V1 fee netting and the token-to-market join in `process/trades.v1_fills_sql` (`build_month` asserts the month's row count), rebuild clocks in `paths.is_current`, `start_rebuild`, and `fs_now`, and dependency tracking in `validate/source.closure`. A clock error can silently retain stale data; a missed dependency can retain a stale validation PASS. Run the full suite after changing these paths. The end-to-end paper regression in `tests/regression/` needs its reference files.

The main cost centers are DuckDB trade-month builds and the numba skill-test kernel over account-event rows. The latter's peak memory grows approximately linearly; synthetic runs from 1M to 10M rows measured about 830 bytes per row. Review memory and query plans when changing either path.
