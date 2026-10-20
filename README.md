# prediction-market-skills

Skill classification of Polymarket accounts, based on the sign-randomization skill test of
Gomez, Guo, Jensen and Kung.

## Goal

A clean version of the research code, built on Polars and DuckDB, following the same best
practices as `jkp-data`, that we can update on a regular basis.

## To do

Draft plan, to be refined. Phases in order; each phase ends with something that runs and is
checked against the legacy code where a comparison exists.

**Target output.** One file per month-end `t` from 2023-01-31 to today,
`data/processed/classification/classification_YYYY-MM-DD.parquet`, with one row per account that has
traded on Polymarket up to `t` and the columns

| Column | Definition |
|---|---|
| `account_id` | wallet address of the account (the `maker` field of the trade records) |
| `n` | number of trades up to `t` |
| `n_events` | number of distinct events traded up to `t` |
| `taker_share` | share of the account's orders that are taker orders |
| `pnl` | profit and loss up to `t`, in USDC |
| `p` | p-value of the skill test |
| `class` | `skilled`, `lucky`, `unlucky` or `anti-skilled` |

### 0. Repository scaffold

- [ ] `uv` project with a `src/pms/` package and a `pms` command-line entry point (typer), as `jkp` in jkp-data.
- [ ] `ruff`, `pyright`, `pytest` with coverage, configured in `pyproject.toml` as in jkp-data.
- [ ] `CLAUDE.md`, `CONTRIBUTING.md`, `LICENSE` (MIT for code), `DATA_LICENSE`, `CITATION.cff`, `CHANGELOG_DATA.md`.
- [ ] Data layout `data/raw/`, `data/interim/`, `data/processed/`, built from one `DataPaths` object; no relative paths, no `os.chdir`.
- [ ] Secrets only through environment variables or `.env` (`.env.example` lists them). Nothing in the repo ever holds a key.

### 1. Methodology note

- [ ] Write `documentation/methodology.md`: the skill test as in the paper (PnL per trade, sign randomization at the event level, 1,000 draws, mid-p, clip to the attainable range, at least ten events for the skilled and anti-skilled labels, classification rule), and the definitions of every output column.
- [ ] Decide and write down what "data up to `t`" means for the test. Proposal: only events resolved by `t` enter the PnL and the test; open positions are excluded rather than marked to market.
- [ ] Decide and write down the event definition (Polymarket event id, as in the paper) and the taker definition (the taker of the fill is one of the two exchange contracts).
- [ ] Decide whether market makers get their own class or are classified by the test like everyone else (report 21 does the latter).

### 2. Download layer (`pms download`)

- [ ] Markets, events and tags from the Gamma API, paginated, with incremental refresh (only markets updated since the last run) and resolution status.
- [ ] Trades from the Polymarket subgraph (`orderFilledEvents`), in time windows with a checkpoint, resumable, incremental from the last stored timestamp.
- [ ] Raw files stored as they arrive (jsonl.gz, partitioned by month) under `data/raw/`; never modified afterwards.
- [ ] Check: for the overlap period, daily trade counts equal those of the legacy raw files.
- [ ] Optional, later: UMA oracle timestamps (`download_uma_events.py`).

### 3. Processing layer (`pms process`)

- [ ] Trades to a clean trade table (DuckDB for the large scans, Polars lazy for the rest): timestamp, maker, taker, token, market, event, direction, shares, USDC amount, price, maker/taker flag.
- [ ] Market table with outcome per token, null until resolved; trade PnL as `d x shares x (outcome - price)`, null until resolved.
- [ ] Account-event table (one row per account and event: PnL, trades, volume, resolution date), the input to the test.
- [ ] Check: on 2023-01-01 to 2025-12-31, trade counts, volume and account-level PnL match the legacy parquet (`polymarket_trades_20251231`) to rounding.

### 4. Skill test (`src/pms/skill.py`, `src/pms/classify.py`)

- [ ] Port `flip_test`, `pvalues` and the classification rules from `legacy_code/skill_test/pmlib/`.
- [ ] Make each draw a deterministic function of (account, event, draw number) rather than of the row order of a unit table, so that adding new units later never changes existing draws.
- [ ] Golden test: on the paper's sample, reproduce the paper's full-sample p-values and group counts (reference files to be copied from the project folder).
- [ ] Unit tests: mid-p and clipping arithmetic, symmetry (an account and its mirror get `p` and `1 - p`), the ten-event filter, the classification rule at the 0.05 and 0.95 boundaries.

### 5. Monthly classification (`pms classify`)

- [ ] For each month-end `t`: units are the account-events resolved by `t`; run the test; write the output file with the columns above.
- [ ] Incremental update: keep per-account state (counts per draw, actual PnL, number of events) and recompute only accounts with newly resolved events since the previous file. Verify against a full recomputation on a few dates.
- [ ] One command builds the whole history, one command extends it by one month.

### 6. Tests and continuous integration

- [ ] `tests/unit/`, `tests/golden/`, `tests/integration/` as in jkp-data; fixtures small enough to run in seconds.
- [ ] GitHub Actions: lint, type check and unit tests on every pull request.

### 7. Scheduling and publishing

- [ ] Monthly run: a Slurm script for the Yale cluster as in jkp-data, or a scheduled job where the data fits.
- [ ] Decide where the classification files are published and how versions are announced (`CHANGELOG_DATA.md`).

### 8. Documentation

- [ ] README usage section: install, set keys, `pms download`, `pms process`, `pms classify`.
- [ ] Methodology note finished and linked from the README.

## Legacy code

`legacy_code/` holds the research code as it stands, copied on 2026-10-20 from the project folder.
It is the reference for what the clean version has to reproduce. Nothing in it has been adapted.

`legacy_code/download/`, getting the data from Polymarket:

- `polymarket_download.ipynb`: raw extraction. Events, markets and tags from the Gamma API
  (section 2); the account list from The Graph subgraph and account profiles from the Data API
  (section 5); all trades, the subgraph's `orderFilledEvents`, in daily windows with checkpoint and
  resume (section 7).
- `polymarket_process.ipynb`: raw jsonl to parquet. The trades file (about 100 GB of jsonl) becomes a
  parquet with integer id mappings for accounts, markets and tokens (section 1); tags and markets
  follow (sections 2 and 3).
- `download_uma_events.py`: UMA oracle proposal, dispute and settle timestamps per market from the
  Etherscan API. Only needed for the pre-proposal robustness.

`legacy_code/skill_test/`, the skill measure (Yunhan Guo's rewrite of the classification pipeline,
October 2026, checked against the paper's numbers):

- `pmlib/config.py`: input file names, sample dates, split seed, exchange contract addresses that
  mark taker orders.
- `pmlib/data.py`: markets, trades, maker PnL per trade as d x shares x (outcome - price), account
  statistics, the 50/50 random event split, and the account-event PnL table the test runs on.
- `pmlib/skill.py`: the sign-randomization test. `make_flips` draws 1,000 packed sign vectors,
  `flip_test` counts simulated PnLs above and equal to the realized one, `pvalues` applies the mid-p
  rule and the clip to the attainable range.
- `pmlib/classify.py`: the market-maker rule, the skilled and anti-skilled flags with the ten-event
  filter and optional Benjamini-Hochberg, and the group labels.
- `pmlib/groups.py`, `pmlib/checks.py`: persistence tables and comparison helpers used by the notebooks.
- `01_sample.ipynb`, `03_skill_test.ipynb`, `04_classification.ipynb`: driver notebooks in call order.
  Their check sections compare against stored outputs of the project folder and do not run here.

Sanitization: the Graph API keys hard-coded in `polymarket_download.ipynb` were replaced by
`os.environ["GRAPH_API_KEY"]`, `download_uma_events.py` reads `ETHERSCAN_API_KEY` from the
environment (see `.env.example`), and all notebook outputs were cleared.
