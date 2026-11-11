# Guide to the `pmskills` command line

`pmskills` runs the pipeline from the terminal. It has four stages, each reading only the previous
stage's folder:

```
download markets ─────┐
download trades-v1 ───┤
download trades-v2 ───┼─► raw/ ──► process ──► interim/ ──► classify ──► processed/
download fee-refunds ─┘
```

Every stage resumes where the last run stopped, so a run that dies (network, Slurm time limit,
Ctrl-C) is restarted with the same command. The one exception is the first, full `download markets`,
which starts over. `pmskills status` shows what has been built at any
time.

## 1. Install

```bash
git clone https://github.com/theisij/prediction-market-skills.git
cd prediction-market-skills
uv sync
uv run pmskills --help
```

`uv sync --extra deep` also installs the libraries of `validate --deep` (Keccak-256, RLP, the
Merkle-Patricia trie and snappy: pycryptodome, rlp, trie, cramjam).

Run every command through `uv run`, so the project's environment is used rather than whatever
Python is first on the `PATH`.

## 2. Data sources

| Source | Used by | Key |
|---|---|---|
| Gamma API (`gamma-api.polymarket.com`) | `download markets` | none |
| A Polygon node's JSON-RPC ([`polygon_node/`](../polygon_node)) | `download trades-v1`, `download trades-v2`, `download fee-refunds` | none |

No source needs a key. The fills and fee refunds are logs of Polymarket's contracts on Polygon,
read from our own node, as public RPC endpoints cap `eth_getLogs`; any endpoint that serves the
whole range works too (`--rpc URL`).

## 3. The commands

All commands take `--data-dir DIR` (before the command name), the base folder holding `raw/`,
`interim/` and `processed/`. It defaults to `data/` in the repo (`data/` in the current folder
when the package is installed rather than run from a checkout), or to `$PMSKILLS_DATA_DIR` if
set. `-h` on any command shows its options.

| Command | Reads | Writes |
|---|---|---|
| `pmskills download all-data` | Polygon node, Gamma API | the four below, in the order trades-v1, fee-refunds, trades-v2, markets |
| `pmskills download markets` | Gamma API | `raw/markets/{events,markets,tags}_<stamp>.jsonl.gz` |
| `pmskills download trades-v1` | Polygon node | `raw/trades_v1/YYYY-MM/<first>_<last>.parquet` |
| `pmskills download trades-v2` | Polygon node | `raw/trades_v2/YYYY-MM/<first>_<last>.parquet` |
| `pmskills download fee-refunds` | Polygon node | `raw/fee_refunds/YYYY-MM/<first>_<last>.parquet` |
| `pmskills process markets` | `raw/markets/` | `interim/markets.parquet` |
| `pmskills process trades` | `raw/trades_v1/`, `raw/fee_refunds/`, `raw/trades_v2/`, market table | `interim/trades_v1/`, `interim/trades_v2/`, `interim/trades/YYYY-MM.parquet` |
| `pmskills process account-events` | trade and market tables | `interim/account_events.parquet` |
| `pmskills process account-events --last YYYY-MM-DD` | trade and market tables | `interim/account_events_YYYY-MM-DD.parquet` |
| `pmskills process` | | the three above, in order |
| `pmskills classify` | `interim/account_events.parquet` | `processed/classification_YYYY-MM-DD.parquet` |
| `pmskills run` | | `download markets`, `process` and `classify`, then a summary; not the node downloads |
| `pmskills validate` | every layer | `validation/<run id>.json`, `validation/latest.json` |
| `pmskills validate --deep` | raw node downloads, the Polygon node, public RPCs | `validation/<run id>.json`, one a month |
| `pmskills publish` | `processed/`, `validation/latest.json` | the Hugging Face dataset: new or changed files and its card |
| `pmskills status` | file listings only | nothing |

What each prints, on a terminal:

- a line per stage with its inputs (`← raw/markets · 3 files · 622.0 kB`), a progress bar while it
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

### `download all-data`

Runs `download trades-v1`, `fee-refunds`, `trades-v2` and then `markets`, with a task list of
the four. Markets come last so the market table is newer than the fills: a market created while
the node downloads ran would otherwise leave its fills without a market. Each layer resumes and adds only what is new, so the same command serves the
first download and every monthly update. It needs the Polygon node, so run it inside the node
job's allocation (see "The full run on a Slurm cluster"); the single `download <source>` commands
remain for one source.
Options: `--rpc` (node URL), `--workers` (block units fetched in parallel for the three node
downloads, default 16), `--connections` (Gamma threads for markets, default 32), `--last-month`
(for `trades-v1` and `fee-refunds` only: `trades-v2` always runs from 2026-04 to the node's
finalized block), and the markets window `--end-date-min` and `--end-date-max`. `pmskills run`
takes `--connections` too. The monthly flow below stays `node_downloads.sh` and `pipeline.sbatch`;
`all-data` is the one-command alternative when the markets download should run in the node's job.

```bash
srun --jobid=<node job> --overlap -n1 -c32 uv run --no-sync pmskills download all-data --workers 32
```

### `download markets`

The first run asks for every event and market id, 100 per request over `--connections` threads
(default 32, at least 1). The per-endpoint rate cap spaces the requests, but the retries of the
HTTP layer bypass it, so more connections can mean larger retry bursts; the default is right for
Gamma.
Later runs fetch only the records updated since the previous run, and
always all tags. They make three passes, because a record updated while a pass pages jumps behind
its cursor: the first pass takes minutes, the others about a minute each. Each run writes new files named by its start time and never touches old ones.

`--end-date-min` and `--end-date-max` restrict the download to events and markets ending in that
window, a small universe for development. Use them only with a separate `--data-dir`: the next
run's cutoff is read from the file names and does not know about the window.

### `download trades-v1` and `download trades-v2`

Exchange fills: the `OrderFilled` logs of the exchange contracts, read with `eth_getLogs` from a
Polygon node. `trades-v1` fetches the two exchange V1 contracts (CTF and NegRisk) from 2023-01 to
the cutover to exchange V2 on 2026-04-28, a one-time download (1.2 billion fills); `--last-month`
stops it earlier, which is how to try it out cheaply. `trades-v2` fetches the exchange V2
contracts from 2026-04 to the node's finalized block, and each run extends it.

Both write one folder per month, one Parquet file per unit of 1000 blocks counted from the
month's first block, with a `_manifest.jsonl` of every unit (event count, SHA-256, retries).
`--workers` units are fetched in parallel (default 16). The current month stops at the last whole
unit below the node's finalized block, so later runs only add units. A unit whose calls keep
failing is recorded as failed, never as empty, and the run exits non-zero; rerun it. Until then
`process trades` refuses that month. The folder's `_range.json`, written before any unit, holds
the range the run set out to fetch, so the units an interrupted run never reached count as
failed too.

The node ([`polygon_node/`](../polygon_node), about 7 TB) runs as a Slurm job and its RPC listens
on its host only, so the downloads run inside the node job's allocation ("The full run on a Slurm cluster"):

```bash
sbatch slurm/node.sbatch
srun --jobid=<node job> --overlap -n1 -c32 uv run --no-sync pmskills download trades-v2
```

ExchangeV3 (`0xe333…`, Polymarket's "Protocol V2" exchange, where new markets move from
2026-11-02) is fetched with exchange V2. Its parlay fills (token module 03), which belong to no
market, are left out of the trade table.

### `download fee-refunds`

Exchange V1 fee refunds: the `FeeRefunded` logs of Polymarket's fee modules (one to 2025, one
from 2026), which charge an order's fee at its signed rate and refund the part above the
operator's fee in the same transaction. An exchange V1 fill holds the charged fee only, so
`process trades` needs the refunds of every month of exchange V1 fills and stops at a month
without them. It fetches the months of exchange V1 fills, 2023-01 to 2026-04 (about 30 minutes),
or to `--last-month`. Same node, same layout (units of 1000 blocks) and same retry rules as the
trades downloads; run it inside the node's allocation:

```bash
srun --jobid=<node job> --overlap -n1 -c32 uv run --no-sync pmskills download fee-refunds
```

### `process`

Builds the market table, then the trade table (one file per month, exchange V1 and V2 fills
together), then the account-event table
(one row per account, event and month in which some of the event's markets resolved). The market
table is kept while it is newer than its raw files, and a trade-table month while its file is newer
than its raw files and the market table, so a new markets download rebuilds every month and new
units only their own. The raw units are decoded once: each exchange V1 unit into
`interim/trades_v1/YYYY-MM/` and each exchange V2 unit into `interim/trades_v2/YYYY-MM/` (its
fills, typed), each kept while newer than its raw file. Month builds read these and the raw fee
refunds as Parquet, so DuckDB streams a month through its joins and sort instead of holding it,
and a new markets download rebuilds the months without decoding the raw logs again. A month with
failed or missing exchange V1, exchange V2 or fee refund units, or with exchange V1 fills and no
fee refunds, stops the step; run the download first, and wait for a running one to finish. The account-event table is always rebuilt. A code version that builds a
table differently rebuilds it whole on the next run, and `status` shows it, and the tables built
from it, as stale; `--force` (`uv run pmskills process --force`) rebuilds every table regardless.
Such a rebuild is dated in `interim/_versions/` before it starts, so after an interruption the next
run resumes it instead of starting over. `process markets`, `process trades` and
`process account-events` run one step, for example after a new markets download only:

A fill links to its market by token id. An outcome can have two ids: its `clobTokenIds` entry and,
where different, its `positionIds` entry, its id in Protocol V2's PositionManager. A market that
migrates to Protocol V2 trades on ExchangeV3 under the second, so its fills stay on the market; no
fill up to 2026-11-01 uses one. A fill whose token is in no market keeps a null `market_id` and
`event_id` in the trade table and enters no classification file.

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

The files are licensed under CC BY-NC 4.0 ([`DATA_LICENSE`](../DATA_LICENSE)); if you use them, cite the paper
(see the [README](../README.md)). `class` is the outcome of a statistical test on trading records, not an
assessment of a person.

### `run`

The whole pipeline but the node downloads in one command: `download markets`, `process` and
`classify`, with their options. Run the node downloads first, in the node's allocation ("The full run on a Slurm cluster").

### `validate`

Checks every layer and gives PASS or FAIL; it exits with 1 on a failure, so a job that runs it
after `run` fails instead of leaving bad files to publish. Each check tests one rule on one scope
(a month folder, a trade month, a classification file or a pair of consecutive files):

| Check | Fails when |
|---|---|
| `raw.units` | a unit is missing, off its month's grid, failed, or differs from its manifest record (rows, SHA-256) |
| `raw.logs` | a log is of another event or contract, malformed, outside its unit, removed, or repeated; a null field counts as breaking the rule |
| `raw.months` | a month is missing or extra (exchange V2 fills are due up to the current month, counted from a day ago, so a node download that stopped fails), a month does not start where the last ended, or the layers cover different blocks |
| `raw.deep` | a raw month lacks a PASS of a deep check (below) on its current files |
| `trades.reconcile` | the converted units do not hold every raw fill but the parlays, by the log's key (block number, log index), so a fill dropped and another repeated fails too; the trade table month has another number of rows; or a unit is not converted |
| `trades.rows` | a fill has a null key, a bad direction, amount, price or address, or a time outside its month; a maker fill's price is at most 1, and at most `TAKER_ABOVE_ONE_MAX` (100) taker-order records a month may be above it (23 in all now, whose USDC is what the account got) |
| `trades.unmatched` | more than `UNMATCHED_MAX_SHARE` (0.05%) of all fills match no market (0.011% now; up to 58% in a month of 2023) |
| `trades.unmatched_rise` | a month's share of fills of no market rises more than `UNMATCHED_MAX_RISE` (0.1 pp) over its newest accepted run, else its first passing one, so small rises add up |
| `outputs.files` | a complete month-end has no file, a file is not of a complete month-end, or a file's columns differ |
| `outputs.rows` | a row breaks a rule of the test: repeated account, counts, p outside its bounds, a class its numbers do not give |
| `outputs.monotone` | an account of a file is not in the next, or has fewer fills or events there |
| `outputs.drift` | a class share moves by more than `DRIFT_MAX_CHANGE` between consecutive files |

Every check is an `error` check; a `warn` check would be reported without failing the run. A check
that raises, or whose inputs cannot be listed or read, fails. A PASS is kept while the scope's
input files (names, sizes and modification times; the content of files under 64 KiB, such as a
folder's `_range.json`) and the code the check runs are unchanged: its function and every
definition of the package it uses, directly or through others (`validate/source.py`, which reads
the source, not the running code), so a change to the runner, to another check or to a constant it
does not read keeps its passes. A monthly run checks the new raw months again, and the trade table
and classification files, which the pipeline rebuilds (a few minutes); a first run, or one after a
change to the raw checks' code, takes about 15.
`--all` checks everything again. `--accept CHECK` or `--accept CHECK:SCOPE` (repeatable) passes a
run despite those failures, after you have looked at them; the report records it, and a later run
that finds the same failure (same detail, numbers and examples, the examples in any order) keeps it
accepted. An accepted `raw.deep` covers the months it lists whatever their files hold later
(`raw.units` still checks each file against its manifest record). A classification file that
changes while the checks run fails the run (`run.outputs`).

#### `validate --deep`

The checks above compare the raw files with the manifest the downloader wrote, so a unit written
from an `eth_getLogs` answer with too few logs passes them. The deep checks compare each raw month
with the chain. They need the node, so they run inside the node's allocation
(`slurm/node_validate.sh <node job>`), four months at a time, newest first, each month in its own
report; `--month YYYY-MM` checks one. `deep.blocks` reads every block of the month, and the
receipts of each block whose bloom may hold a source's log (in 2026, nearly all of them), from Bor's
freezer: the files where the node keeps finalized blocks (`config.POLYGON_FREEZER`, under `$NODE`),
read directly by one process per CPU of the step, as the RPC serves only about 365 blocks a second.
Only the newest blocks, not frozen yet, come from the RPC. With 32 CPUs, 2023-06 took 17 seconds
and 2026-03, with 563 million logs, 134 seconds (2026-11). `deep.blocks` and `deep.canonical` check a month (all its layers'
folders at once, so each block and public call is read once); `deep.receipts` checks each folder. A scope
whose files and check code (as above) are unchanged keeps its PASS, so a monthly run checks the new
exchange V2 month only (a change to the code a deep check uses, such as the freezer reader, checks
every month again), and a run that keeps every PASS writes no report. Until every month has its passes, `validate` fails (`raw.deep`) and `publish` refuses.

| Check | Fails when |
|---|---|
| `deep.blocks` | a header of the month's range (the union of its folders') is missing or its `parentHash` is not the previous block's hash; a stored log's block hash or timestamp is not its header's; or a block's receipts hold more or fewer logs of a source's topic and contract (an exchange's `OrderFilled`, `FeeRefunded` of any contract) than are stored. Only the receipts of blocks whose `logsBloom` may hold a source's log are read; a bloom never misses a log, so the others have none, and a stored log in one fails. Frozen blocks come from Bor's freezer, whose first block of the month must have the node's hash; newer ones from the RPC (`debug_getRawReceipts`). A block whose bloom shows a source's log but that has no receipts, as in a node that lacks them, fails |
| `deep.receipts` | on 250 sampled blocks (seeded random ones, the 50 with the most logs, the first and the last), the receipts do not give the header's `receiptsRoot`, or their logs of the source differ from the stored ones |
| `deep.canonical` | the block hash and `receiptsRoot` of 10 sampled blocks (first and last included) differ from those of two public Polygon RPCs, or 4 checkpoints of the range (those of the first and last blocks included), read from two Ethereum RPCs, differ from the roots of the node's headers; a source that does not answer leaves it not verified, a failure the next run checks again. Blocks past Ethereum's newest checkpoint (the tail of the month being downloaded) are verified by the public RPCs and the parent links only: the check passes, names them, and is run again by the next deep run instead of being kept, so the current month does not block the pipeline and gets its checkpoints later. Public endpoints get one call at a time, a quarter second apart, about 60 a month |

What they prove: every stored log sits in a block of the node's chain with its header's hash and
time; that chain, linked block to block, has the hashes the public RPCs and Polygon's validators
(through the Ethereum checkpoints) give, so the node is on the canonical chain; and every block
holds as many logs of each source's topic and contract as are stored, so no log was lost or added.
What they leave to sampling: a stored log with the right count but a field that differs from the
chain's is caught only among the receipts sample. They trust the node's receipts in the freezer
to be those its headers' `receiptsRoot` commits to, which the receipts sample checks. That the converted fills are the raw logs is
`trades.reconcile`'s.

Each run writes `validation/<run id>.json` and, but for `--deep`, `validation/latest.json`: the status, the commit
(and whether the checkout had changes), the hash of the code that ran, every result with its
numbers and up to ten examples, and the SHA-256, size and modification time of every
classification file. `status` shows the last run, and `stale` once a classification file changed.

### `publish`

Uploads the classification files that are new or changed to the Hugging Face dataset
`FFRDLL/prediction-market-skills`, with its card, in one commit. The token is the Hugging Face login
(`hf auth login`) or `HF_TOKEN`; nothing else holds a key. `--repo OWNER/NAME` is the dataset
(default `FFRDLL/prediction-market-skills`; use your own when you run the pipeline yourself, with a
card of the same layout already there). `--dry-run` lists what would go up, says whether the card
changes, and sends nothing. The commit is made on the hub revision the card was read at, so an edit
made on the hub meanwhile makes it fail instead of being overwritten.

It refuses (exit 1) unless the last `validate` is a PASS that recorded each file to upload with the
SHA-256 the file has now, for every classification file in `processed/` (the card counts their
accounts), not only the ones uploaded: a file changed, or added, after the checks has to be validated first.
New or changed is decided against the hub, from the SHA-256 it keeps for each file, not from local
state, so a rerun with nothing new uploads nothing. The card is the one on the hub; only its
configurations (one per month-end, the latest the default), the example dates, the end of the
period ("through <Month YYYY>") and the accounts table (the first month-end, each December and the
latest) change, so edit the rest of the text on the hub or in a commit of your own. The dataset's
visibility is never touched.

### `status`

A table of every layer: files, size, rows (for parquet), the latest date in the file names, and
a state: `ok`, `missing`, `stale` (an input changed after the output was built: rerun the
stage). Rows of the raw node layers come from their manifests. The trade table is judged month
by month, each file against its own raw files and the market table, as `process trades` decides
what to rebuild. A line gives the last `validate` run: PASS or FAIL, when, and `stale`
when a classification file is newer; the last line, the raw months that lack a PASS of the deep
checks.

## 4. The full run on a Slurm cluster

[`slurm/`](../slurm) holds sample jobs; submit them from the repo root. They carry their cores,
memory and time but no partition or account: add `-p` and `-A` on the `sbatch` line, or
`#SBATCH` lines. [`slurm/env.sh`](../slurm/env.sh) sets the node's folder (`NODE`, default
`~/polygon_node`) and puts uv on the `PATH`; put module loads and other site-specific lines in
`slurm/site.sh`, which is git-ignored. Run nothing heavy on a login node.

| Job | What it does |
|---|---|
| `sbatch slurm/snapshot.sbatch <part>` | Streams PublicNode's Bor snapshot into `$NODE/bor`: the base once, the newest part every month |
| `sbatch --dependency=afterok:<snapshot job> slurm/node.sbatch` | Installs Bor and Heimdall-v2 on first start, then serves RPC on `127.0.0.1:8545`; it refuses to start while a snapshot job runs |
| `bash slurm/node_downloads.sh <node job>` | `download trades-v1`, `fee-refunds` and `trades-v2` inside the node's allocation (from a login node, in tmux) |
| `bash slurm/node_validate.sh <node job>` | `validate --deep` inside the node's allocation, four months at a time, each step 12 CPUs and 16 GB (from a login node, in tmux) |
| `sbatch slurm/pipeline.sbatch` | `pmskills run`, `pmskills validate`, then `pmskills publish`; the job fails, and Slurm mails you, when a check fails, and nothing is uploaded then |

The first full run: the snapshot (about 3 hours for each of its two files), the node, then
`node_downloads.sh`. The full `download trades-v1` took about 2.5 hours with `--workers 32`
(91 GB; 64 workers were slower, as the node is bound by its disk reads), `download fee-refunds`
about 30 minutes, and a month of `download trades-v2` a few minutes.
Then `pipeline.sbatch`, which fetches the markets: the first full `download markets` took 82 minutes (1 CPU), a
later run with 12 days of updates 26 minutes, and one a day after the previous run about 8 minutes.
Follow a job with `tail -f <name>_<jobid>.log`. If a job hits its time limit, submit it again:
it resumes. A node queued behind a snapshot job that failed never starts: `scancel` it and submit
both again.

Each month: stop the node (`scancel`), fetch the new part with `snapshot.sbatch`, start the node once that job has finished,
run `node_downloads.sh <node job> trades-v2` and `node_validate.sh <node job>`, stop the node, then `pipeline.sbatch`, whose `run`
downloads the markets incrementally (a few minutes), after the fills. (`download all-data` inside
the node job, then `pipeline.sbatch`, does the same and fetches the markets twice.) A full
rebuild of the trade table, the account-event table and the classification files takes about
12 minutes; building the market table peaked at 25 GB.

## 5. Troubleshooting

- **A stage stopped half-way.** Run the same command again. Downloads resume from their
  checkpoints, and process and classify write to a temporary file renamed at the end, so no
  partial table is ever left in place.
- **Gamma API errors (HTTP 429 or 5xx).** Requests are retried with backoff and spaced below the
  rate limits; if a run still fails, rerun it later.
- **`status` says `stale`.** An input is newer than the output: rerun that stage and the ones
  after it.
- **`process trades` stops at a month with failed or missing units.** Some units of that month
  could not be fetched, or a download is still running; rerun `download trades-v1` or
  `download trades-v2` (it retries them, and skips finished units), then `process`.
- **`process trades` says a month has no fee refunds or failed fee refund units.** Run
  `download fee-refunds` in the node's allocation (it skips finished units), then `process`.
