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

This repository holds the code that builds the classification from public data: Polymarket's
Gamma API for markets, and the logs of Polymarket's exchange contracts on Polygon for the trades.
For every month-end since January 2023, it classifies every account that traded a market resolved
by that date as skilled, lucky, unlucky or anti-skilled.

## Data

The classification files are published, with a new file every month, on
[Hugging Face](TODO-huggingface-url) and, as citable releases with a DOI, on
[Zenodo](TODO-zenodo-url). There is one file per month-end from 2023-01-31; the 2026-10-31 file
covers 3.2 million accounts. [`CHANGELOG_DATA.md`](CHANGELOG_DATA.md) lists every change to the
files other than a new month.

```python
import polars as pl

df = pl.read_parquet("hf://datasets/TODO-owner/TODO-name/classification_2026-10-31.parquet")
df.group_by("class").len()
```

The files are licensed under CC BY-NC 4.0 ([`DATA_LICENSE`](DATA_LICENSE)).

## Outputs

Each file, `classification_YYYY-MM-DD.parquet`, has one row per account that traded a market
resolved by its date. Each event counts on its markets resolved by that date; markets still open
are left out.

| Column | Definition |
|---|---|
| `account_id` | the account's proxy wallet address |
| `n` | number of fills, on resolved events |
| `n_events` | number of resolved events traded |
| `taker_share` | share of the fills that are taker orders |
| `pnl` | profit and loss in dollars, on resolved events, gross of fees |
| `fees` | fees paid in dollars on the same fills, net of Polymarket's fee refunds; can be negative where a refund exceeds the fee |
| `p` | p-value of the skill test (1,000 sign draws) |
| `class` | `skilled`, `lucky`, `unlucky` or `anti-skilled` (below) |

In the 2026-10-31 file, 100,954 accounts are skilled, 831,362 lucky, 2,027,750 unlucky and
242,838 anti-skilled.

The pipeline also leaves its intermediate tables in `data/interim/`, which can be useful in their
own right: the market table (one row per market, with its event, tokens and outcomes), the trade
table (one row per fill since 2023, one file per month) and the account-event table (PnL, fills
and fees per account and event). [`docs/guide.md`](docs/guide.md) describes every layer.

```
data/            sizes in November 2026; raw and interim grow every month
├── raw/         markets and events (Gamma API); fills and fee refunds (Polygon logs)   ~200 GB
├── interim/     market, trade and account-event tables                                  ~150 GB
└── processed/   classification_YYYY-MM-DD.parquet                                       ~1.5 GB
```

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

On the paper's sample (markets resolved by 2025-12-31), the pipeline reproduces the paper's
classification: class counts are within 1.2% of the paper's, and the p-values of matched accounts
with the same trades correlate at 0.998
([`tests/regression/test_reproduce_paper.py`](tests/regression/test_reproduce_paper.py)).

## Quickstart

### Prerequisites

- **Software.** Linux or macOS, `git`, and [uv](https://docs.astral.sh/uv/getting-started/installation/),
  which installs Python 3.12 and every pinned dependency (`uv sync`): Polars, DuckDB, numba, typer
  and rich, among others. Nothing needs root or conda, and no data source needs a key.
- **The fills.** A Polygon RPC endpoint that serves `eth_getLogs` over the whole range. Public
  endpoints cap that call, so we run our own node on a Slurm cluster. [`polygon_node/`](polygon_node)
  explains how: a Linux x86-64 node with 64 cores and 200 GB of memory, about 7 TB of disk (11 TB
  during the monthly snapshot refresh, which holds two copies of the 3.8 TB part), and the standard
  Linux tools `curl`, `tar`, `ar` and coreutils.
- **The full run.** A node with up to 400 GB of memory (what our jobs request) and about 400 GB of
  disk for the data, growing each month. The sample jobs in [`slurm/`](slurm) need Slurm; the code itself runs anywhere.

### A small trial run

January 2023, the first and quietest month, in a scratch folder. It takes a few minutes and checks
that the commands work; with only the markets ending in January, most accounts have too few
events for the test. `RPC` is an endpoint reachable from where you run the commands. With our
node, whose RPC listens on its own host only, run the two RPC downloads inside the node job
(`srun --jobid=<node job id> --overlap -n1 -c32 uv run pmskills ...`, as in
[`slurm/node_downloads.sh`](slurm/node_downloads.sh)) and keep `D` on a file system that the
node and the login host share.

```bash
git clone https://github.com/theisij/prediction-market-skills.git
cd prediction-market-skills
uv sync

D=$HOME/pmskills-trial        # shared with the node's host, if you use our node
RPC=http://127.0.0.1:8545     # your Polygon RPC endpoint
uv run pmskills --data-dir $D download markets --end-date-min 2023-01-01 --end-date-max 2023-02-01
uv run pmskills --data-dir $D download trades-v1 --rpc $RPC --last-month 2023-01-01
uv run pmskills --data-dir $D download fee-refunds --rpc $RPC --last-month 2023-01-01
uv run pmskills --data-dir $D process
uv run pmskills --data-dir $D classify --last 2023-01-31
uv run pmskills --data-dir $D status
```

## Usage

```bash
uv sync
uv run pmskills download markets
uv run pmskills download trades-v1      # these three read a Polygon node (polygon_node/), inside
uv run pmskills download fee-refunds    # its Slurm job (slurm/); trades-v1 and fee-refunds
uv run pmskills download trades-v2      # once, trades-v2 every month
uv run pmskills process
uv run pmskills classify      # data/processed/classification_YYYY-MM-DD.parquet
uv run pmskills status        # what is built, what is stale
```

Each stage shows its inputs, a progress bar, its outputs and its time, and resumes where the last
run stopped; `pmskills run` runs them all but the three node downloads. No source needs a key.
[`docs/guide.md`](docs/guide.md) covers every command, a small trial run and the full run on a
Slurm cluster.

### Running on a Slurm cluster

We provide sample Slurm scripts in [`slurm/`](slurm) for the whole run on your own cluster: the
node's snapshot, the node, the node downloads and the pipeline. They carry their cores, memory
and time but no partition or paths of ours; add your partition and account on the `sbatch` line,
and put module loads in `slurm/site.sh`. From the repo root:

```bash
sbatch slurm/snapshot.sbatch polygon-bor-part-75817089-<head>   # the chain, from PublicNode's snapshot
sbatch slurm/node.sbatch                                         # the node, RPC on its host
bash slurm/node_downloads.sh <node job id>                       # trades-v1, fee-refunds, trades-v2
sbatch slurm/pipeline.sbatch                                     # download markets, process, classify
```

On our cluster, the snapshot took about 3 hours, the full `trades-v1` download 2.5 hours and
`fee-refunds` 30 minutes; a monthly update takes about four hours, most of it the new snapshot.

## Documentation and code

| Where | What |
|---|---|
| [`docs/guide.md`](docs/guide.md) | Every command and its options, the data sources, a trial run, the full run on a Slurm cluster, troubleshooting |
| [`polygon_node/`](polygon_node) | The Polygon node: hardware, setup, and the checks of the data it serves, with an [integrity report](polygon_node/DATA_INTEGRITY_REPORT.md) |
| [`slurm/`](slurm) | Sample Slurm jobs for the node and the pipeline |
| [`src/pmskills/skill.py`](src/pmskills/skill.py) | The skill test: the sign draws, the counts and the p-values |
| [`src/pmskills/classify.py`](src/pmskills/classify.py) | The four classes |
| [`src/pmskills/monthly.py`](src/pmskills/monthly.py) | The monthly classification files |
| [`src/pmskills/process/`](src/pmskills/process) | The market, trade and account-event tables |
| [`src/pmskills/download/`](src/pmskills/download) | The Gamma API and node downloads |
| [`src/pmskills/cli.py`](src/pmskills/cli.py) | The `pmskills` command line |
| [`CHANGELOG_DATA.md`](CHANGELOG_DATA.md), [`CHANGELOG.md`](CHANGELOG.md) | Changes to the files and to the code |
| [`CONTRIBUTING.md`](CONTRIBUTING.md) | The repository map and how to contribute |

## License

The code is released under the MIT license ([LICENSE](LICENSE)). The classification files
(`classification_YYYY-MM-DD.parquet` in `data/processed/` and any published copies) are released under
CC BY-NC 4.0 ([DATA_LICENSE](DATA_LICENSE)); cite the paper as at the top of this file.

The `class` column is the outcome of a statistical test on trading records, not an assessment of a person,
and the data come with no warranty. The license covers only the rights we hold: Polymarket's
[Terms of Use](https://polymarket.com/tos) separately restrict the use of derived data by Capital Market
Clients and market data distributors.
