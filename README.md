# Prediction Market Skills

This repository reconstructs Polymarket trading activity from public Gamma market metadata and Polygon exchange logs. It applies the event-level skill test in [Gómez-Cram, Guo, Jensen, and Kung (2026), *Prediction Market Accuracy: Crowd Wisdom or Informed Minority?*](https://papers.ssrn.com/sol3/papers.cfm?abstract_id=6617059) and classifies accounts as `skilled`, `lucky`, `unlucky`, or `anti-skilled`.

The pipeline produces one Parquet file per month-end from 2023-01-31. A snapshot includes accounts that traded a market resolved by that date and excludes activity in markets still open. These are statistical labels for trading records, not assessments of people.

**Start here:** [Command guide](docs/guide.md) · [Architecture](docs/architecture.md) · [Data changelog](CHANGELOG_DATA.md) · [Citation](#citation)

## Outputs

The default Hugging Face publication target is [`theisij-data/prediction-market-skills`](https://huggingface.co/datasets/theisij-data/prediction-market-skills). Locally, snapshots are written to `data/processed/classification_YYYY-MM-DD.parquet`. The [data changelog](CHANGELOG_DATA.md) records revisions to existing snapshots; routine new month-ends are not listed.

Each file has one row per account with a resolved market by its snapshot date. Only fills on markets resolved by then contribute to its values.

| Column | Meaning |
| --- | --- |
| `account_id` | Proxy wallet address |
| `n` | Number of fills on resolved events |
| `n_events` | Number of distinct resolved events traded |
| `taker_share` | Share of fills executed as taker orders |
| `pnl` | PnL in USD on resolved events, before fees |
| `fees` | Fees in USD on the same fills, net of refunds; may be negative |
| `p` | Skill-test p-value from 1,000 event-level sign draws |
| `class` | `skilled`, `lucky`, `unlucky`, or `anti-skilled` |

To read a snapshot directly from Hugging Face, without cloning the repository or running the pipeline:

```python
import polars as pl

df = pl.read_parquet(
    "hf://datasets/theisij-data/prediction-market-skills/classification_2026-10-31.parquet"
)
print(df.group_by("class").len())
```

The `hf://` path needs the `huggingface_hub` package. For a local snapshot:

```python
import polars as pl

df = pl.read_parquet("data/processed/classification_2026-10-31.parquet")
print(df.group_by("class").len())
```

The intermediate data can also be used independently: `data/raw/` contains Gamma and Polygon downloads, `data/interim/` contains the market table, monthly trade files, and account-event summaries, and `data/validation/` contains validation reports. Storage grows with each update; see the [guide](docs/guide.md) for the layouts.

## Method

For each account, let $e$ index events and $k$ index fills in an event. Let $q_k$ be shares, $d_k$ be $+1$ for a buy or $-1$ for a sell, $Y_k$ be the token payoff, and $p_k$ be the fill price. A token pays its market's resolved price from Gamma's `outcomePrices`: 1 or 0, or a split such as 0.5 when a market resolves 50–50. The two payoffs are scaled to sum to 1, as the chain pays: Gamma reports 14 markets resolved 50–50 as 1 for both outcomes, and their tokens pay 0.5 each. The paper used Gamma's value; see [#76](https://github.com/theisij/prediction-market-skills/issues/76). Realized PnL is

$$
\text{Actual PnL} = \sum_e \sum_{k \in e} q_k d_k (Y_k-p_k).
$$

For each of 1,000 draws, the test assigns every event an independent random sign $\varepsilon_e^{(b)} \in \{-1,+1\}$ and computes

$$
\text{Random PnL}^{(b)} = \sum_e \varepsilon_e^{(b)} \sum_{k \in e} q_k d_k (Y_k-p_k).
$$

All fills by an account within one event flip together, retaining dependence among related positions. Draws are deterministic for each account, event, and draw number. PnL is summed in integer nano-dollars so exact ties are reproducible. The mid-p value counts draws above actual PnL and half of equal draws:

$$
p = \frac{n_> + \tfrac12 n_=}{1000}.
$$

With $E$ resolved events, it is clipped to $[2^{-(E+1)},\,1-2^{-(E+1)}]$.

| Class | Rule |
| --- | --- |
| `skilled` | $p < 0.05$ and at least 10 resolved events |
| `anti-skilled` | $p > 0.95$ and at least 10 resolved events |
| `lucky` | Neither skill label and positive PnL |
| `unlucky` | Neither skill label and zero or negative PnL |

The paper's sample ends on 2025-12-31. This implementation's [regression test](tests/regression/test_reproduce_paper.py) compares classifications on that sample with the paper's reference files. The test lives in [`skill.py`](src/pmskills/skill.py), and label assignment in [`classify.py`](src/pmskills/classify.py).

## Install and run

The package supports Linux and macOS and uses [`uv`](https://docs.astral.sh/uv/getting-started/installation/) to install Python and pinned dependencies. A full reconstruction needs a Polygon RPC endpoint that serves historical `eth_getLogs`; the sample processing jobs request up to 400 GB of RAM, and local data used about 360 GB in November 2026, growing each month. Slurm is optional for the pipeline. The [node guide](polygon_node/README.md) describes the separate node setup and capacity requirements. Data sources need no API key; publication needs a Hugging Face login or `HF_TOKEN`.

```bash
git clone https://github.com/theisij/prediction-market-skills.git
cd prediction-market-skills
uv sync
uv run pmskills --help
```

From the repository root, a full run follows this order:

```bash
uv run pmskills download all-data  # Polygon node required
uv run pmskills process
uv run pmskills classify
uv run pmskills validate
uv run pmskills publish
uv run pmskills status
```

The node downloads must run where the node RPC is reachable. For recurring work, `pmskills run` combines the markets download, processing, and classification but leaves out node downloads. `validate` checks each layer and returns a nonzero status on failure; a passing validation is required for `publish`. The sample Slurm jobs in [`slurm/`](slurm) handle the snapshot, node, downloads, deep validation, and pipeline. See the [command guide](docs/guide.md) for options, recovery, and the monthly sequence.

## Repository map

| Path | Purpose |
| --- | --- |
| [`docs/guide.md`](docs/guide.md) | Commands, data sources, Slurm workflow, and troubleshooting |
| [`docs/architecture.md`](docs/architecture.md) | Code and test map; changes that span modules |
| [`polygon_node/`](polygon_node) | Self-hosted Polygon node and snapshot tools |
| [`slurm/`](slurm) | Example cluster jobs |
| [`src/pmskills/`](src/pmskills) | Pipeline package and CLI |
| [`CONTRIBUTING.md`](CONTRIBUTING.md) | Contribution and release process |
| [`CHANGELOG.md`](CHANGELOG.md) | Code changes |
| [`CHANGELOG_DATA.md`](CHANGELOG_DATA.md) | Published-data changes |

## Citation

If you use the code or data, cite the paper. GitHub's **Cite this repository** feature reads [`CITATION.cff`](CITATION.cff).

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

Code is [MIT licensed](LICENSE). Classification datasets in `data/processed/` and published copies are [CC BY-NC 4.0](DATA_LICENSE). These licenses cover only rights held by the repository authors; Polymarket's [Terms of Use](https://polymarket.com/tos) separately restrict derived-data use by Capital Market Clients and market-data distributors. The data are provided without warranty.
