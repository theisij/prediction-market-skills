# Prediction Market Skills

**Reproducible skill classification of Polymarket trading accounts.**

This repository implements the skill test in [Gómez-Cram, Guo, Jensen, and Kung (2026), *Prediction Market Accuracy: Crowd Wisdom or Informed Minority?*](https://papers.ssrn.com/sol3/papers.cfm?abstract_id=6617059). It reconstructs trading activity from public Polymarket market metadata and Polygon exchange logs, then classifies accounts as **skilled**, **lucky**, **unlucky**, or **anti-skilled**.

A classification is produced for each month-end beginning **January 31, 2023**. Each snapshot includes accounts that traded at least one market resolved by that date; unresolved markets are excluded.

**Resources:** [Classification data (Hugging Face)](TODO-huggingface-url) · [Citable data releases (Zenodo)](TODO-zenodo-url) · [User guide](docs/guide.md) · [Data changelog](CHANGELOG_DATA.md) · [Paper](https://papers.ssrn.com/sol3/papers.cfm?abstract_id=6617059)

> **Research use:** These labels are statistical classifications of trading records, not assessments of individual people. See [Licenses and terms](#licenses-and-terms) before redistributing or using the data.

## At a glance

| | |
| --- | --- |
| **Coverage** | Monthly snapshots from January 2023 onward |
| **Latest snapshot described here** | October 31, 2026 — approximately 3.2 million accounts |
| **Output** | One Parquet file per month-end, `classification_YYYY-MM-DD.parquet` |
| **Sources** | Polymarket Gamma API (markets and events); Polygon exchange contract logs (trades and fee refunds) |
| **Method** | Event-level sign-randomization test with 1,000 draws |
| **Code license** | [MIT](LICENSE) |
| **Data license** | [CC BY-NC 4.0](DATA_LICENSE) |

## Get the classification data

Monthly classification files are published on [Hugging Face](TODO-huggingface-url), with DOI-backed releases on [Zenodo](TODO-zenodo-url). Files are named `classification_YYYY-MM-DD.parquet`; the series begins with `classification_2023-01-31.parquet`.

Read a snapshot directly with [Polars](https://pola.rs/):

```python
import polars as pl

df = pl.read_parquet(
    "hf://datasets/TODO-owner/TODO-name/classification_2026-10-31.parquet"
)
df.group_by("class").len()
```

The October 2026 snapshot contains the following classifications:

| Classification | Accounts |
| --- | ---: |
| Skilled | 100,954 |
| Lucky | 831,362 |
| Unlucky | 2,027,750 |
| Anti-skilled | 242,838 |

See [the data changelog](CHANGELOG_DATA.md) for revisions other than the addition of a new monthly snapshot.

### Data dictionary

Each monthly file has **one row per account** that traded at least one market resolved by the snapshot date. Only trading activity associated with markets resolved by that date enters the calculations; positions in markets that remain open are excluded.

| Column | Description |
| --- | --- |
| `account_id` | Account proxy-wallet address |
| `n` | Number of fills associated with resolved events |
| `n_events` | Number of resolved events traded |
| `taker_share` | Fraction of fills executed as taker orders |
| `pnl` | Profit and loss, in USD, on resolved events, before fees |
| `fees` | Fees paid on the same fills, in USD, net of Polymarket fee refunds; may be negative when refunds exceed fees |
| `p` | Skill-test p-value based on 1,000 event-level sign draws |
| `class` | `skilled`, `lucky`, `unlucky`, or `anti-skilled` |

### Data pipeline and intermediate tables

The repository also builds intermediate datasets that can be used independently:

- **Markets:** One row per market, including event membership, tokens, and outcomes.
- **Trades:** One row per fill since 2023, partitioned into monthly files.
- **Account–event summaries:** PnL, fill counts, and fees per account and event.

```text
data/                Approximate sizes as of November 2026
├── raw/             Gamma markets/events; Polygon fills/refunds       ~200 GB
├── interim/         Market, trade, and account–event tables          ~150 GB
└── processed/       Monthly classification Parquet files             ~1.5 GB
```

Raw and interim storage requirements increase with each monthly update. See the [data and command guide](docs/guide.md) for the full description of each layer.

## Methodology

The procedure separates an account's realized trading performance from what could arise under a no-skill benchmark. For each account, let $e$ index events and $k$ index trades within an event. Write $q_k$ for shares, $d_k = +1$ for a buy and $-1$ for a sell, $Y_k \in \{0,1\}$ for the realized outcome, and $p_k$ for the trade price. Actual PnL is

$$
\text{Actual PnL} = \sum_e \sum_{k \in e} q_k d_k (Y_k - p_k).
$$

### Event-level randomization

For each of **1,000 draws**, independently assign each event a random sign, $\varepsilon_e^{(b)} \in \{-1,+1\}$ with equal probability, and calculate

$$
\text{Random PnL}^{(b)} = \sum_e \varepsilon_e^{(b)} \sum_{k \in e} q_k d_k (Y_k - p_k),
\qquad b = 1,\ldots,1000.
$$

Signs are drawn **at the event level, not for individual trades**. All trades by an account within the same event therefore flip together. This retains the dependence arising from positions built or reversed through multiple trades, as well as bets across related markets in the same event (for example, buying “Trump wins” while betting against “Harris wins”).

### P-values and labels

The p-value is the share of randomized PnLs above actual PnL, with ties counted as one-half. If $n_>$ is the number of draws strictly exceeding actual PnL and $n_=$ is the number equal to it, then

$$
p = \frac{n_> + \tfrac12 n_=}{1000}.
$$

With $E$ events, at most $2^E$ distinct randomized PnLs are possible. The p-value is therefore clipped to $[2^{-(E+1)},\,1-2^{-(E+1)}]$.

| Label | Rule |
| --- | --- |
| **Skilled** | $p < 0.05$ and at least 10 resolved events |
| **Anti-skilled** | $p > 0.95$ and at least 10 resolved events |
| **Lucky** | Not classified as skilled or anti-skilled, and PnL is positive |
| **Unlucky** | Not classified as skilled or anti-skilled, and PnL is zero or negative |

Accounts with fewer than ten resolved events are assigned lucky or unlucky according to the sign of PnL because the test has insufficient resolution for the skill labels.

![Applying the skill test](documentation/figures/skill_test.png)

### Reproducing the paper

For the paper's sample of markets resolved by **December 31, 2025**, this implementation reproduces the original classifications closely: class counts differ by no more than **1.2%**, and p-values correlate at **0.998** for matched accounts with identical trades. The regression check is in [`tests/regression/test_reproduce_paper.py`](tests/regression/test_reproduce_paper.py).

The underlying test is implemented in [`src/pmskills/skill.py`](src/pmskills/skill.py); assignment of the four labels is in [`src/pmskills/classify.py`](src/pmskills/classify.py).

## Installation and quickstart

### Requirements

- **Environment:** Linux or macOS, `git`, and [`uv`](https://docs.astral.sh/uv/getting-started/installation/). Running `uv sync` installs Python 3.12 and pinned dependencies, including Polars, DuckDB, Numba, Typer, and Rich. Neither root access nor Conda is required.
- **Trade data:** A Polygon RPC endpoint that supports `eth_getLogs` across the full historical range. Public endpoints generally impose restrictive limits. Our setup uses a self-hosted Polygon node; see [`polygon_node/`](polygon_node).
- **Full reconstruction:** A processing machine with up to **400 GB of RAM** (as requested by our jobs) and approximately **400 GB of data storage**, increasing over time. The pipeline can run outside Slurm; the provided cluster scripts require it.

The Polygon node documented here runs on Linux x86-64 with **64 cores**, **200 GB RAM**, and approximately **7 TB of disk**. Snapshot refreshes need approximately **11 TB** because they temporarily retain two copies of the 3.8 TB snapshot component. The setup uses standard tools: `curl`, `tar`, `ar`, and coreutils. No data source requires an API key.

### Small trial: January 2023

This example runs the earliest, least active month in a separate scratch directory. It takes a few minutes and verifies the pipeline commands. Because few events had resolved by then, most accounts cannot qualify for a skilled or anti-skilled label.

```bash
git clone https://github.com/theisij/prediction-market-skills.git
cd prediction-market-skills
uv sync

D=$HOME/pmskills-trial         # shared storage if using the cluster node
RPC=http://127.0.0.1:8545     # replace with your reachable Polygon RPC endpoint

uv run pmskills --data-dir $D download markets --end-date-min 2023-01-01 --end-date-max 2023-02-01
uv run pmskills --data-dir $D download trades-v1 --rpc $RPC --last-month 2023-01-01
uv run pmskills --data-dir $D download fee-refunds --rpc $RPC --last-month 2023-01-01
uv run pmskills --data-dir $D process
uv run pmskills --data-dir $D classify --last 2023-01-31
uv run pmskills --data-dir $D status
```

**Self-hosted node note:** In our Slurm setup, the RPC listens only on the node host. Run the two RPC download commands inside that job, for example with `srun --jobid=<node job id> --overlap -n1 -c32 uv run pmskills ...`, as illustrated in [`slurm/node_downloads.sh`](slurm/node_downloads.sh). Keep `D` on storage visible to both the node and login host.

## Running the full pipeline

From the repository root, the processing stages are:

```bash
uv sync
uv run pmskills download markets
uv run pmskills download trades-v1
uv run pmskills download fee-refunds
uv run pmskills download trades-v2
uv run pmskills process
uv run pmskills classify
uv run pmskills validate
uv run pmskills status
```

The three trade and refund download commands require the Polygon node and run inside its Slurm job in our setup. Run `trades-v1` and `fee-refunds` for the initial historical download, then `trades-v2` for monthly updates.

Each stage reports its inputs, progress, outputs, and execution time; repeated runs resume from where processing stopped. `pmskills run` executes the stages **except** the three node-based downloads. Classification output is written to `data/processed/classification_YYYY-MM-DD.parquet`; `pmskills validate` checks every layer and exits non-zero on a failure ([guide](docs/guide.md#validate)); `pmskills status` reports completed and stale work and the last validation.

See [`docs/guide.md`](docs/guide.md) for all CLI options, data sources, a trial run, a complete Slurm workflow, and troubleshooting.

### Slurm deployment

The [`slurm/`](slurm) directory contains example scripts for snapshot acquisition, node startup, node-based downloads, and the remaining pipeline. They specify CPU, memory, and runtime requests but not site-specific partitions or paths. Supply your partition and account to `sbatch`, and place module loads in `slurm/site.sh`.

```bash
# Fetch the Polygon chain snapshot.
J=$(sbatch --parsable slurm/snapshot.sbatch polygon-bor-part-75817089-<head>)

# Start the node after the snapshot job succeeds.
sbatch --dependency=afterok:$J slurm/node.sbatch

# Run the node downloads once the node job is running.
bash slurm/node_downloads.sh <node job id>

# Download markets, process data, classify accounts, and validate.
sbatch slurm/pipeline.sbatch
```

**Observed runtimes on our cluster:** Snapshot acquisition took approximately **3 hours**; the full `trades-v1` download, **2.5 hours**; and `fee-refunds`, **30 minutes**. A monthly refresh takes approximately **4 hours**, mostly for the new snapshot. These are observed timings, not hardware-independent guarantees.

## Repository guide

| Path | Contents |
| --- | --- |
| [`docs/guide.md`](docs/guide.md) | CLI reference, sources, small and full runs, Slurm instructions, and troubleshooting |
| [`polygon_node/`](polygon_node) | Self-hosted Polygon node setup, hardware requirements, and chain checks |
| [`slurm/`](slurm) | Example Slurm jobs for the Polygon node and processing pipeline |
| [`src/pmskills/cli.py`](src/pmskills/cli.py) | `pmskills` command-line interface |
| [`src/pmskills/download/`](src/pmskills/download) | Gamma API and Polygon log downloads |
| [`src/pmskills/process/`](src/pmskills/process) | Market, trade, and account–event datasets |
| [`src/pmskills/skill.py`](src/pmskills/skill.py) | Randomization test and p-value computation |
| [`src/pmskills/classify.py`](src/pmskills/classify.py) | Account-label assignment |
| [`src/pmskills/monthly.py`](src/pmskills/monthly.py) | Monthly classification snapshots |
| [`CHANGELOG.md`](CHANGELOG.md) | Code changes |
| [`CHANGELOG_DATA.md`](CHANGELOG_DATA.md) | Changes to published datasets |
| [`CONTRIBUTING.md`](CONTRIBUTING.md) | Repository structure and contribution guidance |

## Citation

If you use the data or code, please cite the underlying paper. GitHub's **Cite this repository** feature reads [`CITATION.cff`](CITATION.cff).

```bibtex
@article{gomezcram2026prediction,
  title   = {Prediction Market Accuracy: Crowd Wisdom or Informed Minority?},
  author  = {G{\'o}mez-Cram, Roberto and Guo, Yunhan and Jensen, Theis Ingerslev and Kung, Howard},
  journal = {SSRN Working Paper},
  year    = {2026},
  url     = {https://papers.ssrn.com/sol3/papers.cfm?abstract_id=6617059}
}
```

## Licenses and terms

- **Code:** [MIT License](LICENSE).
- **Classification datasets:** [CC BY-NC 4.0](DATA_LICENSE), covering `classification_YYYY-MM-DD.parquet` files in `data/processed/` and published copies.
- **Third-party terms:** These licenses cover only rights held by the repository authors. Polymarket's [Terms of Use](https://polymarket.com/tos) separately restrict use of derived data by Capital Market Clients and market-data distributors.

The data are provided without warranty. Classifications describe statistical evidence in trading histories; they should not be interpreted as assessments of individuals.
