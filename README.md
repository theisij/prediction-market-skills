# prediction-market-skills

Skill classification of Polymarket accounts, based on the skill test of
[Gómez-Cram, Guo, Jensen and Kung (2026), "Prediction Market Accuracy: Crowd Wisdom or Informed Minority?"](https://papers.ssrn.com/sol3/papers.cfm?abstract_id=6617059)

If you use the data or the code, please cite the paper. The "Cite this repository" button on GitHub gives
this citation, from [`CITATION.cff`](CITATION.cff):

```bibtex
@article{gomezcram2026prediction,
  title   = {Prediction Market Accuracy: Crowd Wisdom or Informed Minority?},
  author  = {G{\'o}mez-Cram, Roberto and Guo, Yunhan and Jensen, Theis Ingerslev and Kung, Howard},
  journal = {SSRN Working Paper},
  year    = {2026},
  url     = {https://papers.ssrn.com/sol3/papers.cfm?abstract_id=6617059}
}
```

## Goal

A clean version of the research code, built on Polars and DuckDB, following the same best
practices as [jkp-data](https://github.com/bkelly-lab/jkp-data), that we can update on a regular basis.

**Target output.** One classification file per month-end, from 2023-01-31 to today. Each file
covers every account that has traded on Polymarket up to its date, applies the skill test to the
data up to that date, and has one row per account with the columns

| Column | Definition |
|---|---|
| `account_id` | the account, probably the wallet address |
| `n` | number of trades |
| `n_events` | number of distinct events traded |
| `taker_share` | share of the account's orders that are taker orders |
| `pnl` | profit and loss, gross of fees |
| `fees` | trading fees the account paid, in USD: 0 before 2026 but for $23k in 2023-05 to 2023-09 and $121 in 2024; exchange V1 fees net of the fee modules' refunds, so negative ($2.90 in all) for 18 exchange V1 taker sells in 2026-02 to 2026-04 whose refund exceeds the fee charged (#40) |
| `p` | p-value of the skill test |
| `class` | `skilled`, `lucky`, `unlucky` or `anti-skilled` |

More columns can be added if necessary. We should be smart about avoiding needless computation,
for example by not re-running the skill test for an account that has not traded since the previous
file. That optimisation can come later.

## The skill test

An account's actual PnL reflects both skill and luck. Summing over events $e$ and the trades $k$ in
each event, with $q_k$ the number of shares, $d_k = +1$ for a buy and $-1$ for a sell,
$Y_k \in \{0, 1\}$ the outcome and $p_k$ the price,

$$\text{Actual PnL} = \sum_{e} \sum_{k \in e} q_k d_k (Y_k - p_k)$$

The idea is to compare the actual PnL to a no-skill null distribution, to extract the skill
component. The no-skill null distribution is generated as follows:

1. Draw a random sign for each event, $\varepsilon_e^{(b)} = \pm 1$ with equal probability.
2. Calculate the random PnL

$$\text{Random PnL}^{(b)} = \sum_{e} \varepsilon_e^{(b)} \sum_{k \in e} q_k d_k (Y_k - p_k)$$

3. Repeat for $b = 1, \dots, 1{,}000$.

The sign is drawn per event, not per trade: all of an account's trades in an event flip together,
so the null treats them as one decision. This keeps the correlation between trades in the same
market (a position built up or reversed over several trades) and between markets in the same event
(betting on "Trump wins" and against "Harris wins" is one bet).

The $p$-value is the fraction of random PnLs above the actual PnL, with ties counting half. With
$n_{>}$ the number of draws whose random PnL exceeds the actual PnL and $n_{=}$ the number that
equal it,

$$p = \frac{n_{>} + \tfrac{1}{2} n_{=}}{1000}$$

With $E$ events there are at most $2^E$ distinct random PnLs, so the $p$-value is clipped to
$[2^{-(E+1)}, 1 - 2^{-(E+1)}]$.

An account is skilled if $p < 0.05$, anti-skilled if $p > 0.95$, and otherwise lucky or unlucky
according to the sign of its PnL. The skilled and anti-skilled labels require at least ten events;
with fewer, the test has too little resolution, and the account is lucky or unlucky by the sign of
its PnL.

![Applying the skill test](documentation/figures/skill_test.png)

## Usage

```bash
uv sync
uv run pmskills download markets
uv run pmskills download trades-v1      # these three read our Polygon node, inside its
uv run pmskills download fee-refunds    # Slurm job (docs/guide.md); trades-v1 and fee-refunds
uv run pmskills download trades-v2      # once, trades-v2 every month
uv run pmskills process
uv run pmskills classify      # data/processed/classification_YYYY-MM-DD.parquet
uv run pmskills status        # what is built, what is stale
```

Each stage shows its inputs, a progress bar, its outputs and its time, and resumes where the last
run stopped; `pmskills run` runs them all but the three node downloads. No source needs a key.
[`docs/guide.md`](docs/guide.md) covers every command, a small trial run and the full run on Yale
HPC.

## To do

### Setup (now)

1. [x] **Folder structure.** `data/` with `raw/`, `interim/` and `processed/` (generated, not committed), and the code as an installable package in `src/pmskills/`, following the src layout of jkp-data and the data layout of [cookiecutter data science](https://cookiecutter-data-science.drivendata.org/).
2. [x] **Environment pinned with uv.** `pyproject.toml`, `.python-version` and `uv.lock`; install with `uv sync` (the `test` and `lint` groups are installed by default).
3. [x] **Lint and test configuration.** `ruff`, `pytest` with coverage and `pyright` configured in `pyproject.toml` as in jkp-data; tests live in `tests/` (markers `unit`, `integration`, `regression`). Run `uv run ruff check src/ tests/`, `uv run ruff format --check src/ tests/`, `uv run pyright src/`, `uv run pytest`.
4. [x] **`CLAUDE.md`.** The conventions of this repo for Claude Code sessions.
5. [x] **Continuous integration.** `.github/workflows/ci.yml` runs lint, format check, lockfile check, type check and tests on every push and pull request to `main`, as in jkp-data.

### Setup (later, when the code is ready to go public)

- [x] **Release files.** `LICENSE` (MIT for the code, #26), `DATA_LICENSE` (#27) and `CITATION.cff` (#29), as in jkp-data. `CHANGELOG_DATA.md` (data) and `CHANGELOG.md` (code, semantic versions) are in place.
- [ ] **Publishing and scheduling.** Decide where the monthly classification files are published and which machine runs the monthly job.

### Code

Each item is a GitHub issue with the details, the relevant legacy code and the definition of done; the
number in parentheses links to it. Items are in dependency order.

Decisions taken: an event enters a file's PnL and skill test on its markets resolved by the file's
date, as in the paper's sample, and markets still open are left out (#32); the account id is the `maker` address of the fill records, the user's proxy wallet;
market makers are classified by the test like every other account, so there is no market-maker class;
the PnL and the test are gross of fees, which form a column of their own, and parlay fills are left out (#40).

Foundations

1. [x] **Paths and constants** (#1) (`paths.py`, `config.py`). One `DataPaths` object for the raw, interim and processed folders, and the constants in one place: sample start, the two exchange contract addresses that mark taker orders, the number of draws, the 0.05 and 0.95 cutoffs, the ten-event rule.

Download: raw data as it arrives, never modified

2. [x] **Markets and events from the Gamma API.** (#2) Paginated, with resolution status and token ids per market, refreshed incrementally by last update time. Writes jsonl.gz to `data/raw/markets/`.
3. [x] **Exchange V1 trades.** (#3, #44) `OrderFilled` logs of the two exchange V1 contracts from our own Polygon node, whose fills end at the 2026-04-28 cutover to exchange V2 (#13), so a one-time download from 2023-01-01: one folder per month of 1000-block units in `data/raw/trades_v1/` (`pmskills download trades-v1`). They replaced the first source, the Polymarket subgraph through The Graph's gateway (#3), which needed a paid key: the node's 1,201,577,829 fills match its 1,201,575,016 field for field, plus 2,813 fills ($43k) in 13 blocks of 2026-04-03 (85,059,618 to 85,059,631 but for 85,059,630) that the subgraph lacks and two public RPCs return.

Process: raw to analysis tables in `data/interim/`

4. [x] **Market table.** (#4) One row per market: event id, the two token ids, the outcome of each token once resolved, creation and resolution times.
5. [x] **Trade table.** (#5) One row per fill: timestamp, account (`maker`), counterparty (`taker`), token, direction, shares, USDC, price, taker flag, market and event ids from the market table. One parquet per month in `data/interim/trades/`, built in DuckDB (1.20B fills, 33 GB, 5 min on Yale).
6. [x] **Account-event table.** (#6) One row per account, event and month in which some of the event's markets resolved (#32), plus one for its open markets: PnL (null for open markets), number of trades and of taker trades, volume, resolution date. The input to the test and the source of every column of the output file. `data/interim/account_events.parquet`, built in DuckDB (154M rows, 3.4 GB, about 30 s on Yale).

Skill test: pure functions on the account-event table

7. [x] **The test** (#7) (`skill.py`). The draws, the counts of random PnLs above and equal to the actual one, the mid-p value and the clip. Ported from `legacy_code`, with two changes: each draw is a deterministic function of (account, event, draw number) rather than of the row order of a table, so that adding account-events later never changes existing draws; and PnLs are summed as integer multiples of 1e-9 dollars, so the counts do not depend on summation order. The draws are hashed in Polars and summed and counted in a numba kernel.
8. [x] **Classification** (#8) (`classify.py`). The four classes from the p-value, the sign of the PnL and the ten-event rule.

Output

9. [x] **Monthly classification.** (#9) For each month-end from 2023-01-31: take the account-events resolved by that date, compute the account statistics, run the test, label, and write `data/processed/classification_YYYY-MM-DD.parquet`. The test runs once, with running sums over each account's months of resolution, which gives the same files as testing every month-end from scratch: all 39 files through 2026-03-31 (2.44M accounts) in 29 s and 53 GB on Yale.
10. [x] **Command line** (#10) (`cli.py`, `ui.py`, `docs/guide.md`). `pmskills download markets | trades-v1 | trades-v2 | fee-refunds`, `process [markets | trades | account-events]`, `classify`, `run` and `status`, built with typer and rich: progress bars, and the inputs, outputs and time of every stage. `process account-events --last YYYY-MM-DD` writes the account-event table of the sample ending at a month-end, such as the paper's (#30).

Validation

11. [x] **Reproduce the paper.** (#11) On the paper's sample, the pipeline's p-values and class counts match the paper's stored classification (`tests/regression/test_reproduce_paper.py`, run with `PMSKILLS_REFERENCE_DIR` set to the folder of the reference files). The sample is 1% larger, from a later markets download. Class counts are within 1.2% of the paper's (55,261 skilled against 54,782, 105,944 anti-skilled against 106,219, the paper's market makers counted by their own p-value and PnL). Accounts are matched without the legacy id mapping, by first and last trade second or by counts and PnL: 93% of those with at least 10 events. On the 95% of those with the same data, p-values correlate at 0.998 (mean |Δp| 0.012, the noise of new draws) and 98.4% keep their class; 94% of the switches sit within 2 standard errors of a cutoff.

Exchange V2, once the V1 pipeline is done and tested

12. [x] **Exchange V2 trades.** (#13) `OrderFilled` logs of the two exchange V2 contracts from our own Polygon node (`download/logs.py`, `polygon_poc/`), one folder per month of 1000-block units in `data/raw/trades_v2/` (`pmskills download trades-v2`), mapped to the same trade-table columns and joined with the V1 fills in 2026-04. Through 2026-10-24: 903M fills, 70 GB, in 65 min with 16 workers; the trade table of the seven new months in 10 min. Every unit passes the POC file checks, and the fills match the Hugging Face dataset `wzsg/polymarket-orderfilled-v2` to its last block (2026-08-03), except 354 blocks of 2026-05-03 that it lacks (two public RPCs confirm our counts). Classification files now run to 2026-09-30; the old files gain a few accounts (6 in 2023-08-31, 20 in 2026-03-31) from later fills on events already resolved.
13. [x] **Fees column.** (#40) The fee of every fill in the trade table, its sum per account-event (`fee_nano`) and the `fees` column of the classification files. Exchange V1 fees are net of the refunds of Polymarket's fee modules, whose `FeeRefunded` logs come from our node (`pmskills download fee-refunds`, `data/raw/fee_refunds/`); exchange V2 fees are set at match time.
14. [ ] **Parlays.** (#41) ExchangeV3 fills of combinatorial positions (token module 03), $463M from June to October 2026, are left out of the trade table: they belong to no Gamma market. Decide whether and how they enter the test.
15. [ ] **First fill on a migrated market.** (#52) No fill is on a market migrated to Protocol V2 up to 2026-11-04, though 2.76M conditions are registered for migration. `pmskills process` reports the count, and the first such fills are checked on-chain as in #38.
16. [ ] **Older fills with no market.** (#53) 224,756 fills from before 2026-10, about $29.2M, match no market and the cause is unknown. Find which markets they belong to and link those that should be.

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

## License

The code is released under the MIT license ([LICENSE](LICENSE)). The classification files
(`classification_YYYY-MM-DD.parquet` in `data/processed/` and any published copies) are released under
CC BY-NC 4.0 ([DATA_LICENSE](DATA_LICENSE)); cite the paper as at the top of this file.

The `class` column is the outcome of a statistical test on trading records, not an assessment of a person,
and the data come with no warranty. The license covers only the rights we hold: Polymarket's
[Terms of Use](https://polymarket.com/tos) separately restrict the use of derived data by Capital Market
Clients and market data distributors.
