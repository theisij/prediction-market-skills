# Guide to the `pmskills` command line

`pmskills` runs the pipeline from the terminal. It has four stages, each reading only the previous
stage's folder:

```
download markets ─┐
                  ├─► raw/ ──► process ──► interim/ ──► classify ──► processed/
download trades ──┘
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

The key is read from the `GRAPH_API_KEY` environment variable. There are three ways to set it,
best first:

```bash
# a. A .env file in the repo root, git-ignored, loaded by uv for one command
cp .env.example .env            # then fill in GRAPH_API_KEY=...
chmod 600 .env                  # readable by you only
uv run --env-file .env pmskills download trades

# b. An environment variable for the shell session
export GRAPH_API_KEY=...
uv run pmskills download trades

# c. An option, for a one-off (stays in the shell history, so prefer a or b)
uv run pmskills download trades --api-key ...
```

Check that it is set (the value is never printed):

```bash
uv run --env-file .env pmskills status     # last line: GRAPH_API_KEY  set
```

Rules for keys:

- Keys live only in environment variables or `.env`. Never put them in the code, in a job
  script, in a commit or in an issue. `.env` is in `.gitignore`; `.env.example` holds only the
  names.
- On a shared machine (Yale HPC), keep `.env` with mode `600` in your own checkout and load it in
  the job with `--env-file`, as in the job script below.
- If a key leaks, delete it in Subgraph Studio and create a new one.

### What a key error looks like

| Message | Cause | Fix |
|---|---|---|
| `Invalid value for --api-key: GRAPH_API_KEY is not set` | no key in the environment | use `--env-file .env` or `export` |
| `FatalError: HTTP 401 ...`, or a message with `api key` or `not authorized` | wrong key, or the key is restricted to other subgraphs | copy the key again from Studio, check its subgraph restriction |
| `FatalError: HTTP 402 ...`, or a message with `payment required` or `spend limit` | no billing set up, or the budget is used up | add funds or raise the budget in Studio |

These stop the run at once and leave every finished day in place; rerun the same command once
the key is fixed.

## 3. The commands

All commands take `--data-dir DIR` (before the command name), the base folder holding `raw/`,
`interim/` and `processed/`. It defaults to `data/` in the repo, or to `$PMSKILLS_DATA_DIR` if
set. `-h` on any command shows its options.

| Command | Reads | Writes |
|---|---|---|
| `pmskills download markets` | Gamma API | `raw/markets/{events,markets,tags}_<stamp>.jsonl.gz` |
| `pmskills download trades` | subgraph | `raw/trades/YYYY-MM/trades_YYYY-MM-DD.jsonl.gz` |
| `pmskills process markets` | `raw/markets/` | `interim/markets.parquet` |
| `pmskills process trades` | `raw/trades/`, market table | `interim/trades/YYYY-MM.parquet` |
| `pmskills process account-events` | trade and market tables | `interim/account_events.parquet` |
| `pmskills process` | | the three above, in order |
| `pmskills classify` | `interim/account_events.parquet` | `processed/classification_YYYY-MM-DD.parquet` |
| `pmskills run` | | every stage above, then a summary |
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

### `process`

Builds the market table, then the trade table (one file per month; days still downloading are
left out until the next run), then the account-event table (one row per account and event). Each
step rewrites its output from scratch; `process markets`, `process trades` and
`process account-events` run one step, for example after a new markets download only:

```bash
uv run pmskills process markets && uv run pmskills process account-events
```

### `classify`

Runs the skill test and writes one file per month-end, from 2023-01-31 to `--last` (default: the
last complete month of trades). Each file has one row per account with an event resolved by that
date:

| Column | Definition |
|---|---|
| `account_id` | the account's proxy wallet address |
| `n` | number of fills |
| `n_events` | number of resolved events traded |
| `taker_share` | share of the fills that are taker orders |
| `pnl` | profit and loss in dollars, on resolved events |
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
stage), or for raw trades the number of days done or in progress. Its last line says whether
`GRAPH_API_KEY` is set.

## 4. A small trial run

January 2023, the first and quietest month, with the markets ending in it, in a scratch folder:
about a minute and a few dozen queries.

```bash
D=/tmp/pmskills-trial
uv run pmskills --data-dir $D download markets --end-date-min 2023-01-01 --end-date-max 2023-02-01
uv run --env-file .env pmskills --data-dir $D download trades --first-day 2023-01-01 --last-day 2023-01-31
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
~/.local/bin/uv run -q --env-file .env pmskills download trades
```

`sbatch trades.sbatch`, then follow it with `tail -f pmskills-trades_<jobid>.log`. If the job
hits its time limit, submit it again: it resumes. For the monthly update, once the trades are downloaded, one job runs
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
