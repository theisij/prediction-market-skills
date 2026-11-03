# Guide to the `pmskills` command line

`pmskills` runs the pipeline from the terminal. It has four stages, each reading only the previous
stage's folder:

```
download markets ───────────┐
download trades ────────────┤
download trades-exchange-v2 ┼─► raw/ ──► process ──► interim/ ──► classify ──► processed/
download fee-refunds ───────┘
```

Every stage resumes where the last run stopped, so a run that dies (network, Slurm time limit,
Ctrl-C) is restarted with the same command. `pmskills status` shows what has been built at any
time.

## 1. Install

```bash
git clone git@github.com:theisij/prediction-market-skills.git
cd prediction-market-skills
uv sync
uv run pmskills --help
```

Run every command through `uv run`, so the project's environment is used rather than whatever
Python is first on the `PATH`.

## 2. API keys

| Source | Used by | Key |
|---|---|---|
| Gamma API (`gamma-api.polymarket.com`) | `download markets` | none |
| Polymarket subgraph, through The Graph gateway | `download trades` | `GRAPH_API_KEY` |
| A Polygon node's JSON-RPC (`polygon_poc/`) | `download trades-exchange-v2`, `download fee-refunds` | none |

### Get a Graph key

1. Sign in to [Subgraph Studio](https://thegraph.com/studio/).
2. Open **API Keys** and create a key.
3. Set up billing under **Billing**; current prices and the free quota are listed there. The
   gateway bills per query, not per row. For scale: the full exchange V1 download
   (2023-01-01 to 2026-04-28, 1.2 billion fills) took about 122,000 queries; a quiet day takes a
   few, a busy one a few hundred.
4. Recommended: in the key's settings, restrict it to the Polymarket subgraph
   (`V1_SUBGRAPH_ID` in `src/pmskills/config.py`) and set a monthly budget, so a leaked key
   cannot be used for anything else or run up a bill.

### Give the key to `pmskills`

`download trades` (and `run`) cannot start without a key. They look for it in this order:

1. `--api-key ...` on the command line (stays in the shell history; avoid);
2. the `GRAPH_API_KEY` environment variable (`export GRAPH_API_KEY=...`);
3. `GRAPH_API_KEY=...` in the `.env` file in the repo root, which `pmskills` reads itself on
   every run (git-ignored; a variable already set in the shell wins);
4. on a terminal, a prompt.

The simplest way is `pmskills connect`, as `jkp connect` in jkp-data:

```bash
uv run pmskills connect           # no key yet: asks for it, checks it, saves it to .env (600)
uv run pmskills connect           # key set: checks it with one query
uv run pmskills connect --reset   # removes the saved key; run connect again to enter a new one
```

`download trades` and `run` also ask on their own when no key is set:

```
$ uv run pmskills download trades
GRAPH_API_KEY is not set. Create a key in Subgraph Studio (https://thegraph.com/studio/, API Keys); see docs/guide.md.
Graph API key (hidden):
✓ key accepted
Save it to /…/prediction-market-skills/.env (readable by you only)? [Y/n]:
```

The input is not echoed. The key is checked with one small query before anything else, and
saved only if the gateway accepts it; `.env` is written with mode `600`, keeping its other lines.
Answer `n` to use the key for this run only. To set it by hand instead:
`cp .env.example .env`, fill in `GRAPH_API_KEY=`, `chmod 600 .env`.

Off a terminal (a Slurm job) nobody can answer a prompt, so a missing key stops the command at
once with a usage error, before any download. Every run with a key starts by checking it with
that one query, so a wrong or unfunded key also stops before the first day.

Check that a key is set (the value is never printed):

```bash
uv run pmskills status     # last line: GRAPH_API_KEY  set
```

Rules for keys:

- Keys live only in environment variables or `.env`. Never put them in the code, in a job
  script, in a commit or in an issue. `.env` is in `.gitignore`; `.env.example` holds only the
  names.
- On a shared machine (Yale HPC), run `pmskills connect` once on the login node (or create
  `.env` by hand with mode `600`); jobs from that checkout then read it.
- To change the key: `pmskills connect --reset`, then `pmskills connect`.
- If a key leaks, delete it in Subgraph Studio and create a new one.

### What a key error looks like

| Message | Cause | Fix |
|---|---|---|
| `Invalid value for --api-key: GRAPH_API_KEY is not set` | no key, and no terminal to ask on | `pmskills connect` on a terminal, or add it to `.env` |
| `✗ the gateway refused the key: HTTP 401 ...`, or a message with `api key` or `not authorized` | wrong key, or the key is restricted to other subgraphs | copy the key again from Studio, check its subgraph restriction |
| `✗ the gateway refused the key: HTTP 402 ...`, or `payment required` or `spend limit` | no billing set up, or the budget is used up | add funds or raise the budget in Studio |

These stop the command with status 1 and leave every finished day in place; rerun the same
command once the key is fixed.

## 3. The commands

All commands take `--data-dir DIR` (before the command name), the base folder holding `raw/`,
`interim/` and `processed/`. It defaults to `data/` in the repo, or to `$PMSKILLS_DATA_DIR` if
set. `-h` on any command shows its options.

| Command | Reads | Writes |
|---|---|---|
| `pmskills connect [--reset]` | `GRAPH_API_KEY`, `.env` | `.env` (the key) |
| `pmskills download markets` | Gamma API | `raw/markets/{events,markets,tags}_<stamp>.jsonl.gz` |
| `pmskills download trades` | subgraph | `raw/trades/YYYY-MM/trades_YYYY-MM-DD.jsonl.gz` |
| `pmskills download trades-exchange-v2` | Polygon node | `raw/trades_exchange_v2/YYYY-MM/<first>_<last>.parquet` |
| `pmskills download fee-refunds` | Polygon node | `raw/fee_refunds/YYYY-MM/<first>_<last>.parquet` |
| `pmskills process markets` | `raw/markets/` | `interim/markets.parquet` |
| `pmskills process trades` | `raw/trades/`, `raw/fee_refunds/`, `raw/trades_exchange_v2/`, market table | `interim/trades_exchange_v1/`, `interim/trades_exchange_v2/`, `interim/trades/YYYY-MM.parquet` |
| `pmskills process account-events` | trade and market tables | `interim/account_events.parquet` |
| `pmskills process account-events --last YYYY-MM-DD` | trade and market tables | `interim/account_events_YYYY-MM-DD.parquet` |
| `pmskills process` | | the three above, in order |
| `pmskills classify` | `interim/account_events.parquet` | `processed/classification_YYYY-MM-DD.parquet` |
| `pmskills run` | | the API downloads, `process` and `classify`, then a summary; not the node downloads |
| `pmskills status` | file listings only | nothing |

What each prints, on a terminal:

- a line per stage with its inputs (`← raw/trades · 31 files · 622.0 kB`), a progress bar while it
  runs (percentage, count, live numbers such as rows and retries, elapsed ‹ time left), and when
  it ends one line with its time and outputs:
  `✓ process trades  0.1 s  → interim/trades/2023-01.parquet · 175.4 kB · 6.7k rows`;
- for `run` and `process`, a task list at the bottom of the screen: every stage with ○ pending,
  a spinner while running, ● done or ✗ failed, its time (ticking while it runs) and the total.
  It stays on screen at the end as the summary of the run.

Routine log lines are hidden on a terminal, since the bars show the same; `-v` (`pmskills -v
process`) shows them. Warnings and errors always show. Off a terminal (a Slurm log) there are no
bars: every log line is kept, progress comes as a line per percent or once a minute, and the
task list is printed once at the end.

### `download markets`

The first run asks for every event and market id, 100 per request over 32 connections.
Later runs fetch only the records updated since the previous run, and
always all tags. Each run writes new files named by its start time and never touches old ones.

`--end-date-min` and `--end-date-max` restrict the download to events and markets ending in that
window, a small universe for development. Use them only with a separate `--data-dir`: the next
run's cutoff is read from the file names and does not know about the window.

### `download trades`

Exchange V1 fills, one file per UTC day, newest day first, `--connections` days in parallel
(default 32). The V1 history ended at the cutover to exchange V2 on 2026-04-28, so this is a
one-time download: finished days are never requested again, and a day cut off mid-way resumes
from its `.part` file. `--first-day` and `--last-day` (default 2023-01-01 and 2026-04-28)
limit the days, which is how to try it out cheaply.

### `download trades-exchange-v2`

Exchange V2 fills (from 2026-04-28), the `OrderFilled` logs of the exchange-V2 contracts, read
with `eth_getLogs` from a Polygon node: one folder per month from 2026-04, one Parquet file per
unit of 1000 blocks counted from the month's first block, with a `_manifest.jsonl` of every unit
(event count, SHA-256, retries). `--workers` units are fetched in parallel (default 16). The
current month stops at the last whole unit below the node's finalized block, so later runs only add units.
A unit whose calls keep failing is recorded as failed, never as empty, and the run exits
non-zero; rerun it. Until then `process trades` refuses that month. The folder's `_range.json`,
written before any unit, holds the range the run set out to fetch, so the units an interrupted
run never reached count as failed too.

Public RPC endpoints cap `eth_getLogs`, so this needs our own node, which runs on Yale
(`polygon_poc/node/`, 6.8 TB). Run the command inside the node's allocation:

```bash
cd ~/prediction-market-skills/polygon_poc/node    # the offline node: serves the stored chain, no peers
HEIMDALL_URL=https://polygon-heimdall-rest.publicnode.com \
  BOR_ARGS="--maxpeers 0 --nodiscover --history.logs.disable" sbatch --export=ALL run_node.sbatch
srun --jobid=<node job> --overlap -n1 -c32 ~/.local/bin/uv run pmskills download trades-exchange-v2
```

ExchangeV3 (`0xe333…`, Polymarket's "Protocol V2" exchange, where new markets move from
2026-11-02) is fetched with them. Its parlay fills (token module 03), which belong to no market,
are left out of the trade table.

### `download fee-refunds`

Exchange V1 fee refunds: the `FeeRefunded` logs of Polymarket's fee modules (one to 2025, one
from 2026), which charge an order's fee at its signed rate and refund the part above the
operator's fee in the same transaction. The subgraph's fills hold the charged fee only, so `process trades` needs the refunds
of every month of exchange V1 fills and stops at a month without them. It fetches the months of
the downloaded exchange V1 days (2023-01 to 2026-04 for the full sample, about 30 minutes). Same
node, same layout (units of 1000 blocks) and same retry rules as `download trades-exchange-v2`;
run it inside the node's allocation:

```bash
srun --jobid=<node job> --overlap -n1 -c32 ~/.local/bin/uv run pmskills download fee-refunds
```

### `process`

Builds the market table, then the trade table (one file per month, exchange V1 and V2 fills
together; days still downloading are left out until the next run), then the account-event table
(one row per account, event and month in which some of the event's markets resolved). The market
table is kept while it is newer than its raw files, and a trade-table month while its file is newer
than its raw files and the market table, so a new markets download rebuilds every month and new
exchange V2 units only their own. The raw files are parsed once: each exchange V1 day into
`interim/trades_exchange_v1/YYYY-MM/trades_YYYY-MM-DD.parquet` (its fields typed) and each
exchange V2 unit into `interim/trades_exchange_v2/YYYY-MM/` (its fills), each kept while newer than
its raw file. Month builds read these and the raw fee refunds as Parquet, so DuckDB streams a month
through its joins and sort instead of holding it, and a new markets download rebuilds the months
without parsing the 130 GB of gzipped JSON again. A month with failed exchange V2 or fee refund units, or with exchange
V1 fills and no fee refunds, stops the step; run the download first. The account-event table is always rebuilt. A code version that builds a
table differently rebuilds it whole on the next run, and `status` shows it, and the tables built
from it, as stale; `--force` (`uv run pmskills process --force`) rebuilds every table regardless.
Such a rebuild is dated in `interim/_versions/` before it starts, so after an interruption the next
run resumes it instead of starting over. `process markets`, `process trades` and
`process account-events` run one step, for example after a new markets download only:

```bash
uv run pmskills process markets && uv run pmskills process account-events
```

`process account-events --last YYYY-MM-DD` builds the account-event table of a sample ending at a
month-end and writes it to its own file, leaving the full table as it is. `--last 2025-12-31` gives
the paper's sample:

```bash
uv run pmskills process account-events --last 2025-12-31   # → interim/account_events_2025-12-31.parquet
```

The sample is defined as in the paper: markets closed by that date, fills up to it, and the events
of those markets only. An event's markets that close later are left out, so the event counts on
the rest. Every classification file applies the same rule at its own month-end, so the sample of a
month-end holds the full table's rows resolved by then.

Both tables have one row per account, event and month in which some of the event's markets
resolved; the full table has one more row per account and event for fills in markets still open:

| Column | Definition |
|---|---|
| `account` | the account's proxy wallet address |
| `event_id` | the Gamma event id |
| `pnl_nano` | profit and loss on the event's markets resolved that month, in units of 1e-9 dollars (divide by 1e9 for dollars); null for open markets |
| `n_trades`, `n_taker` | number of fills, and of fills that are taker orders |
| `volume` | USDC traded |
| `fee_nano` | fees paid on those fills, in units of 1e-9 dollars, open markets included |
| `resolved_at` | when the last of those markets closed; null for open markets |

### `classify`

Runs the skill test and writes one file per month-end, from 2023-01-31 to `--last` (default: the
last complete month of trades: the month-end before the latest month of the trade table, so a
month that has just ended waits for the next month's first fills, about 30 minutes in). `--last` must be a month-end, here, in `run` and in
`process account-events`; any other day is refused. Each file has one row per account with a market resolved by that
date, each event counted on its markets resolved by then:

| Column | Definition |
|---|---|
| `account_id` | the account's proxy wallet address |
| `n` | number of fills |
| `n_events` | number of resolved events traded |
| `taker_share` | share of the fills that are taker orders |
| `pnl` | profit and loss in dollars, on resolved events, gross of fees |
| `fees` | fees paid in dollars on the same fills: an exchange V1 fee (in tokens on a buy, valued at the fill price) net of its refund, an exchange V2 fee as charged; 0 before 2026 but for $23k in 2023-05 to 2023-09 and $121 in 2024. A refund can exceed the fee charged: 18 exchange V1 taker sells in 2026-02 to 2026-04 have a negative fee, $2.90 in all, the cash the account received |
| `p` | p-value of the skill test (1000 sign draws) |
| `class` | `skilled` (p < 0.05), `anti-skilled` (p > 0.95), both only with at least 10 events; otherwise `lucky` (PnL > 0) or `unlucky` |

### `run`

The whole pipeline in one command, with the options of the downloads and of `classify`. It
checks for the key before downloading anything. It is meant for a data folder that is already
up to date with the trades history; for the first full trades download, use
`download trades` in its own job (below).

### `status`

A table of every layer: files, size, rows (for parquet), the latest date in the file names, and
a state: `ok`, `missing`, `stale` (an input changed after the output was built: rerun the
stage), or for raw trades the number of days done or in progress. The trade table is judged month
by month, each file against its own raw files and the market table, as `process trades` decides
what to rebuild. Its last line says whether
`GRAPH_API_KEY` is set.

## 4. A small trial run

January 2023, the first and quietest month, with the markets ending in it, in a scratch folder:
about a minute and a few dozen queries, plus the fee refunds, which `process` needs for every
month of exchange V1 fills and which come from the Polygon node (`download fee-refunds` fetches
the months of the downloaded days, here January 2023).

```bash
D=/tmp/pmskills-trial
uv run pmskills --data-dir $D download markets --end-date-min 2023-01-01 --end-date-max 2023-02-01
uv run pmskills --data-dir $D download trades --first-day 2023-01-01 --last-day 2023-01-31
srun --jobid=<node job> --overlap -n1 -c32 ~/.local/bin/uv run pmskills --data-dir $D download fee-refunds
uv run pmskills --data-dir $D process
uv run pmskills --data-dir $D classify --last 2023-01-31
uv run pmskills --data-dir $D status
```

Only markets ending in the window are in the market table, so most fills match no market and
most accounts have fewer than 10 events, which makes them `lucky` or `unlucky`. The trial checks
that the commands work, not the classification.

## 5. The full run on Yale HPC

Run nothing heavy on the login node; submit a job. The trades download took 12 hours on 32
connections (2026-10-21); `classify` takes about 20 seconds. Job script, kept outside
the repo (for example `~/pmskills_jobs/trades.sbatch`):

```bash
#!/bin/bash
#SBATCH --job-name=pmskills-trades
#SBATCH -p build,cpunormal,default_queue,gpunormal,h100
#SBATCH --time=2-00:00:00
#SBATCH --cpus-per-task=8
#SBATCH --mem=16G
#SBATCH --output=%x_%j.log
cd ~/prediction-market-skills
export PYTHONUNBUFFERED=1
~/.local/bin/uv run -q pmskills download trades   # reads ~/prediction-market-skills/.env
```

`sbatch trades.sbatch`, then follow it with `tail -f pmskills-trades_<jobid>.log`. If the job
hits its time limit, submit it again: it resumes. For the monthly update, first run `download trades-exchange-v2` in a node job for the new
exchange V2 fills; then one job runs
`pmskills download markets && pmskills process && pmskills classify`; give it 32 CPUs and
memory to spare (building the market table peaked at 25 GB).

## 6. Troubleshooting

- **A stage stopped half-way.** Run the same command again. Downloads resume from their
  checkpoints, and process and classify write to a temporary file renamed at the end, so no
  partial table is ever left in place.
- **`.part` files in `raw/trades/`.** Days in progress; the next `download trades` finishes them.
  `status` counts them.
- **Gamma API errors (HTTP 429 or 5xx).** Requests are retried with backoff and spaced below the
  rate limits; if a run still fails, rerun it later.
- **`status` says `stale`.** An input is newer than the output: rerun that stage and the ones
  after it.
- **`process trades` stops at a month with failed exchange V2 units.** Some units of that month
  could not be fetched; rerun `download trades-exchange-v2`, which retries them, then `process`.
- **`process trades` says a month has no fee refunds or failed fee refund units.** Run
  `download fee-refunds` in the node's allocation (it skips finished units), then `process`.
