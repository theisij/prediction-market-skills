# prediction-market-skills

Real-time skill classification of Polymarket accounts, based on the sign-randomization skill test of Gomez, Guo, Jensen and Kung.


Copied on 2026-10-20 from the Polymarket project folder (Dropbox, `GomezGuoJensenKung/Insider/Code`)
as a starting point for a separate public repository that classifies accounts by skill in real time.
The skill measure is the sign-randomization test of the paper (main text, Section "Identifying the
Skilled"). Nothing here has been adapted yet; it is the research code as it stands.

## What is here

### `download/` — getting the data from Polymarket

| File | What it does |
|---|---|
| `polymarket_download.ipynb` | Raw extraction. Section 2: all events, markets and tags from the Gamma API. Section 5: account list from The Graph subgraph and account profiles from the Data API. **Section 7: all trades (`orderFilledEvents`) from the Polymarket subgraph**, in daily windows with checkpoint and resume. Section 4 is marked "don't use" (API limits). |
| `polymarket_process.ipynb` | Raw jsonl to parquet. Section 1 converts the trades file (about 100 GB of jsonl) into a parquet with integer id mappings for accounts, markets and tokens; Sections 2 and 3 do tags and markets. |
| `download_uma_events.py` | Standalone script: UMA oracle proposal, dispute and settle timestamps per market from the Etherscan API (Polygon). Only needed for the pre-proposal robustness. |

### `skill_test/` — the skill measure

Yunhan's clean rewrite (October 2026) of the classification pipeline, checked against the paper's numbers.

| File | What it does |
|---|---|
| `pmlib/config.py` | Input file names, sample dates, split seed, exchange contract addresses that mark taker orders. |
| `pmlib/data.py` | Markets, trades, maker PnL per trade as d x shares x (outcome - price), account statistics, the 50/50 random event split, and `account_event_table`, the one-row-per-account-event PnL table the test runs on. |
| `pmlib/skill.py` | The sign-randomization test: `make_flips` draws 1,000 packed sign vectors, `flip_test` counts simulated PnLs above and equal to the realized one, `pvalues` applies the mid-p rule and the clip to the attainable range. |
| `pmlib/classify.py` | Market-maker rule (100 markets, 70% maker volume, two-sided in 70% of markets), skilled and anti-skilled flags with the ten-event filter and optional Benjamini-Hochberg, group labels. |
| `pmlib/groups.py`, `pmlib/checks.py` | Persistence tables and comparison helpers used by the notebooks. |
| `01_sample.ipynb`, `03_skill_test.ipynb`, `04_classification.ipynb` | Driver notebooks in call order. Their check sections compare against the paper's stored outputs and will not run without those files. |

## Sanitization

- The two hard-coded Graph API keys in `polymarket_download.ipynb` (cells 63 and 95) were replaced by
  `os.environ["GRAPH_API_KEY"]`. `download_uma_events.py` already reads `ETHERSCAN_API_KEY` from the
  environment. See `.env.example`.
- All notebook outputs were cleared. They held downloaded account data and large payloads.
- Wallet and contract addresses, subgraph ids and API URLs are public and were left in place.

## Before building on it

- `pmlib/config.py` pins input files by name under a Dropbox layout and expects pickle mapping files
  and a Float32 trades parquet. For a real-time version the data layer is the part to redesign.
- `pmlib/skill.py` and `pmlib/classify.py` are self-contained numpy and polars and can be lifted as is.
- The notebooks keep Windows-style paths in places (`..\Data\polymarket\...`).
