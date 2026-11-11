# Architecture and where things are

`pmskills` is a four-stage batch pipeline behind one command line: download, process, skill
test, monthly output. Each stage reads only the previous stage's folder under one data
directory, and `validate` checks every layer before `publish` uploads the output. This page is
for changing the code: where each behaviour lives, what must change together, and which tests
cover it. How to run the pipeline is in [guide.md](guide.md); the method is in the
[README](../README.md).

## Data flow

```mermaid
flowchart LR
  G[Gamma API] -->|download markets| RM[raw/markets/]
  N[Polygon node] -->|download trades-v1, trades-v2, fee-refunds| RL[raw/trades_v1, trades_v2, fee_refunds/<br/>month folders of 1000-block units]
  RM -->|process markets| IM[interim/markets.parquet]
  RL -->|process trades: decode each unit once| IU[interim/trades_v1, trades_v2/]
  IU --> IT[interim/trades/YYYY-MM.parquet]
  IM --> IT
  IT -->|process account-events| IA[interim/account_events.parquet]
  IM --> IA
  IA -->|classify: skill test + classes| P[processed/classification_YYYY-MM-DD.parquet]
  P -->|validate, then publish| HF[Hugging Face dataset]
```

Every path comes from one `paths.DataPaths` object. A layer is rebuilt only when an input file is
newer than it (`paths.is_current`), or when its code version in `config.BUILD_VERSIONS` changed
(`paths.start_rebuild`); the account-event table and the classification files are always rebuilt.

## Interfaces

- **Public:** the `pmskills` command line (`pmskills.cli:app`) and its files: the raw layout (unit
  grid, `_manifest.jsonl`, `_range.json`), the interim tables, the classification schema
  (`monthly.COLUMNS`, checked by `validate/outputs.SCHEMA`; columns in the README), the validation
  reports and the Hugging Face card.
- **Internal:** every Python function. There is no stable Python API: the modules are organized
  for the pipeline, and tests import them freely. Treat a change to a published file's columns or
  meaning as a breaking change (record it in `CHANGELOG_DATA.md`).

## Where to find a behaviour

Tests mirror the modules: `src/pmskills/X.py` is tested in `tests/unit/test_X.py`
(`validate/raw.py` in `test_validate_raw.py`, `process/trades.py` in `test_process_trades.py`).
Run one file with `uv run pytest tests/unit/test_skill.py --no-cov`.

| Behaviour | Code | Settings | Tests |
|---|---|---|---|
| Market table: tokens, payoffs (`outcomePrices` as is), closing time, topics | `process/markets.py` `build_markets`, `market_tokens` | `config.SAMPLE_START`, `TAGS_MAIN` | `test_process_markets.py` |
| Gamma download: id blocks first, then `updatedAt` passes | `download/markets.py` `scan_ids`, `fetch_updated` | `config.GAMMA_*` | `test_download_markets.py` |
| Node download: month grid, units, resume, manifest | `download/logs.py` `month_range`, `fetch_range`, `fetch_unit` | `config.NODE_*`, `contracts.LOG_SOURCES` | `test_download_logs.py` |
| Decoding exchange V1 and V2 logs into fills; parlays dropped | `process/fills.py` `convert_v1_unit`, `convert_v2_unit`, `v2_fills` | `contracts.py` | `test_process_fills.py` |
| Maker direction, price, taker flag; V1 fees net of refunds; join to markets | `process/trades.py` `v1_fills_sql`, `build_month`; refunds `process/fills.py` `refunds_sql` | `contracts.EXCHANGES_V1/V2` | `test_process_trades.py` |
| Fill PnL `direction × shares × (payoff − price)` in nano-dollars, summed per account and event | `process/account_events.py` `account_events_sql` | `config.PNL_SCALE` | `test_process_account_events.py` |
| Which events count at a month-end (#32) | `monthly.account_months`; paper's sample `process/account_events.py` `sample` | | `test_monthly.py`, `test_process_account_events.py` |
| Sign-flip draws (splitmix64 keys), exact sums, gt/eq counts | `skill.py` `with_draw_key`, `with_draw_bits`, `_counts`, `skill_test` | `config.N_DRAWS`, `SEED` | `test_skill.py` |
| Mid-p value and its clip | `skill.pvalue` | | `test_skill.py` |
| 0.05 / 0.95 cutoffs (integer counts), ten-event rule, four classes | `classify.py` `p_below`, `classify` | `config.P_SKILLED`, `P_ANTI_SKILLED`, `MIN_EVENTS` | `test_classify.py` |
| One file per month-end, its columns | `monthly.write_classifications`, `last_complete_month` | `monthly.COLUMNS` | `test_monthly.py` |
| Production checks, cached passes, `--accept` | `validate/core.py` `run_checks`, `fingerprint`, `accepted_before` | `config` thresholds | `test_validate_core.py` |
| Which code a check's pass depends on | `validate/source.py` `closure` | | `test_validate_source.py` |
| Each layer's rules | `validate/raw.py`, `trades.py`, `outputs.py`; registry `validate/__init__.py` `CHECKS` | | `test_validate_<layer>.py` |
| Chain checks (`validate --deep`) and their gate `raw.deep` | `validate/chain.py`, `canonical.py`, `freezer.py`, `deep.py` | | `test_validate_chain.py`, `_canonical`, `_freezer`, `_deep` |
| Upload gate and card | `publish.py` `publish` | `publish.DEFAULT_REPO` | `test_publish.py` |
| Commands, options, `status` | `cli.py` | | `test_cli.py` |

## What must change together

- **A change to a layer's output** (markets, converted units, trade table): bump that layer in
  `config.BUILD_VERSIONS`, or existing files are kept. Nothing enforces this.
- **The trade-month rebuild rule** is in `process/trades.py` (`process_trades`) and copied in
  `cli.trade_table_state`, which `status` uses.
- **Output columns:** `monthly.COLUMNS`, `validate/outputs.SCHEMA`, the column tables in the README
  and `guide.md`, `CHANGELOG_DATA.md`.
- **The class rule** is written twice on purpose: `classify.classify` (integers) and
  `validate/outputs.class_rule` (floats), so the check is independent of the code it checks. The
  parlay rule likewise: `fills.v2_fills` and `validate/trades.PARLAY`.
- **A new log source:** `contracts.LOG_SOURCES`, a `DataPaths` property, `validate/raw.LAYERS`, a
  download command in `cli.py`, `process/trades.month_inputs`.
- **Check code** needs nothing by hand: `validate/source.py` hashes the code each check uses, so
  editing it re-runs that check's scopes (for the deep checks, every month, on the node). Keep
  package imports in the form `from pmskills... import`, which it relies on (a test enforces it).

## Extending

- **A new check:** a scopes function (`DataPaths -> {scope: input files}`) and a check function
  (`(DataPaths, scope) -> Outcome`) in the layer's module, one `Check(id, "error"|"warn", scopes,
  fn)` in `validate.CHECKS`, a row in the guide's table of checks, and a test that breaks the rule
  (a check that never fails is worse than none).
- **A new output column:** compute it in `monthly.account_months`, add it to `monthly.COLUMNS` and
  `validate/outputs.SCHEMA`, document it, and record it in `CHANGELOG_DATA.md`.
- **A setting:** constants live in `config.py`; settings that differ by site (Slurm partitions,
  accounts) go in the git-ignored `slurm/site.sh`, never in the repo.

## Sensitive parts

- **Correctness:** the draws and exact sums (`skill.py`), the cutoffs (`classify.p_below`), fee
  netting and the market join (`process/trades.v1_fills_sql`; a row-count assertion guards the
  join), the rebuild clock (`paths.is_current`, `start_rebuild`, `fs_now`: a wrong answer keeps
  stale data without error), and `validate/source.closure` (a missed dependency keeps a stale PASS).
  Run the full suite after touching any of them; the paper regression test
  (`tests/regression/`, needs the reference files) is the end-to-end check.
- **Performance:** the trade-table month builds (DuckDB) and the skill test (a numba kernel over
  every account-event row; its peak memory, measured on 1M to 10M synthetic rows, grows linearly at
  about 830 bytes per row) dominate a run. Production timings are in the guide's sections on
  `process` and `validate`.
