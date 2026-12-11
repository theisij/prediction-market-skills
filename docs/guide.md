# `pmskills` command-line guide

`pmskills` downloads Polymarket market data and Polygon logs, builds trade and account-event tables, classifies accounts, validates the results, and publishes monthly files. Its data directory contains `raw/`, `interim/`, `processed/`, and `validation/`.

Most work can be resumed with the same command after an interruption. The initial full `download markets` is the exception: it starts over. Use `pmskills status` to see what is available or stale.

## Install

```bash
git clone https://github.com/theisij/prediction-market-skills.git
cd prediction-market-skills
uv sync
uv run pmskills --help
```

Run commands with `uv run` to use the project's environment. For `validate --deep`, install its optional dependencies with `uv sync --extra deep` (`pycryptodome`, `rlp`, `trie`, and `cramjam`).

## Data sources

| Source | Commands | Credentials |
| --- | --- | --- |
| Gamma API (`gamma-api.polymarket.com`) | `download markets` | None |
| Polygon node JSON-RPC ([`polygon_node/`](../polygon_node)) | `download trades-v1`, `download trades-v2`, `download fee-refunds` | None |

The Polygon downloads read public contract logs. Public RPC services often cap `eth_getLogs`; use a node that serves the full range, or supply another endpoint with `--rpc URL`.

## Commands and data layout

All commands accept `--data-dir DIR` **before** the command name. It defaults to `$PMSKILLS_DATA_DIR` when set; otherwise to `data/` in a checkout, or `data/` in the current directory for an installed package. Use `-h` on a command for its options.

| Command | Reads | Writes or does |
| --- | --- | --- |
| `pmskills download all-data` | Polygon node, Gamma API | Runs `trades-v1`, `fee-refunds`, `trades-v2`, then `markets` |
| `pmskills download markets` | Gamma API | `raw/markets/{events,markets,tags}_<stamp>.jsonl.gz` |
| `pmskills download trades-v1` | Polygon node | `raw/trades_v1/YYYY-MM/<first>_<last>.parquet` |
| `pmskills download trades-v2` | Polygon node | `raw/trades_v2/YYYY-MM/<first>_<last>.parquet` |
| `pmskills download fee-refunds` | Polygon node | `raw/fee_refunds/YYYY-MM/<first>_<last>.parquet` |
| `pmskills process markets` | Raw markets | `interim/markets.parquet` |
| `pmskills process trades` | Raw logs, market table | `interim/trades_v1/`, `interim/trades_v2/`, `interim/trades/YYYY-MM.parquet` |
| `pmskills process account-events` | Trade and market tables | `interim/account_events.parquet` |
| `pmskills process account-events --last YYYY-MM-DD` | Trade and market tables | `interim/account_events_YYYY-MM-DD.parquet` |
| `pmskills process` | Raw data | Runs the three processing steps in order |
| `pmskills classify` | Account-event table | `processed/classification_YYYY-MM-DD.parquet` |
| `pmskills run` | Raw node logs, Gamma API | Downloads markets, processes, then classifies; **does not download node logs** |
| `pmskills validate` | Every local data layer | `validation/<run id>.json`, `validation/latest.json` |
| `pmskills validate --deep` | Raw node logs, Polygon node, public RPCs | `validation/<run id>.json` per checked month |
| `pmskills publish` | Processed files, latest validation report | New or changed Hugging Face dataset files and card |
| `pmskills status` | Local file listings | Prints layer and validation status; writes nothing |

On a terminal, stages show progress and a final summary; `run` and `process` also show a task list. Routine logs are hidden unless `-v` is set (for example, `uv run pmskills -v process`); warnings and errors remain visible. In noninteractive logs, progress and log messages are written as lines and the task list appears once at the end.

### Download data

`download all-data` runs the three node downloads before the Gamma download. This order lets a market created during the node download enter the market table. It is suitable for an initial download or a monthly update, and must run inside the node job's allocation. Individual `download` commands are available when only one source needs updating.

Options for `all-data` include `--rpc`, `--workers` (parallel block units; default 16), `--connections` (Gamma threads; default 32), `--last-month`, and the markets window `--end-date-min`/`--end-date-max`. `--last-month` limits `trades-v1` and `fee-refunds`; `trades-v2` always extends from 2026-04 through the node's finalized block. `run` also accepts `--connections`.

```bash
srun --jobid=<node job> --overlap -n1 -c32 uv run --no-sync pmskills download all-data --workers 32
```

`download markets` first fetches all event and market IDs in batches of 100. Subsequent runs fetch updated records and all tags. It makes three update passes so records changed during pagination are not missed, and writes new timestamped files without changing previous downloads. `--connections` must be at least 1; high values can cause larger bursts of HTTP retries despite the per-endpoint rate cap. The default is 32.

`--end-date-min` and `--end-date-max` restrict markets and events by closing date for development. **Use a separate `--data-dir` for a restricted download:** the next incremental cutoff comes from file names and does not record the date window.

`download trades-v1` reads `OrderFilled` logs from the two exchange V1 contracts (CTF and NegRisk), from 2023-01 through the 2026-04-28 exchange V2 cutover. Use `--last-month` to stop earlier. `download trades-v2` reads exchange V2 logs from 2026-04 through the finalized block and extends them on later runs. It also fetches ExchangeV3 (`0xe333…`, Polymarket's “Protocol V2” exchange), to which Polymarket announced new markets would move from 2026-11-02. ExchangeV3 parlay fills (token module 03) have no market and are omitted from the trade table.

`download fee-refunds` reads exchange V1 `FeeRefunded` logs from the fee modules used through 2025 and from 2026, for the months of V1 fills (2023-01 through 2026-04, or `--last-month`). The fill's charged fee must be netted against its refund. Processing stops if a month with V1 fills has no corresponding fee refunds.

All three node downloads use the same month layout: one Parquet file per 1,000-block unit, measured from the month's first block. `_manifest.jsonl` records each unit's status, event count, `eth_getLogs` calls, and SHA-256; `_range.json` records the intended range before fetching starts. The current month stops at the last complete unit below the finalized block. A month with failed units makes the download exit nonzero after that month, so later months wait for a rerun. Failed or missing units, including those an interrupted run never reached, also stop `process trades`. Rerun the command to retry them; completed units are skipped. `--workers` controls parallel units (default 16).

The repository's [Polygon node](../polygon_node) listens only on its host, so run node downloads in its Slurm allocation:

```bash
sbatch slurm/node.sbatch
srun --jobid=<node job> --overlap -n1 -c32 uv run --no-sync pmskills download trades-v2
srun --jobid=<node job> --overlap -n1 -c32 uv run --no-sync pmskills download fee-refunds
```

### Process and classify

`process` builds markets, monthly trades, then account-events. A market table is reused while newer than its raw inputs; a trade month is reused while newer than its raw inputs and the market table. New market data therefore rebuilds trade months, while new log units affect their own months. Raw V1 and V2 units are decoded once into `interim/trades_v1/YYYY-MM/` and `interim/trades_v2/YYYY-MM/`; monthly builds reuse those files and read fee refunds as Parquet. The account-event table is always rebuilt. A missing or failed V1, V2, or refund unit in any month, or a month of V1 fills without fee refunds, stops `process trades` before it builds anything; wait for any running download or rerun it first.

Code changes that alter a table's build version trigger its rebuild and make it and downstream tables appear stale in `status`. The rebuild is recorded in `interim/_versions/` before work starts so an interrupted run resumes. `--force` rebuilds all tables regardless. You can also run individual steps:

```bash
uv run pmskills process --force
uv run pmskills process markets && uv run pmskills process account-events
```

Trades join markets by token ID. Both a market's `clobTokenIds` and, when different, its PositionManager `positionIds` are recognized; ExchangeV3 uses the latter after migration. No fill through 2026-11-01 uses a `positionIds` ID. An unmatched fill stays in the trade table with null `market_id` and `event_id`, but enters no classification.

`process account-events --last YYYY-MM-DD` writes a separate sample table and leaves the full table intact. The paper sample ends on 2025-12-31:

```bash
uv run pmskills process account-events --last 2025-12-31
```

That sample includes fills through the cutoff in markets closed by then, and the events of those markets. Markets within those events that close later are excluded. Each classification month-end uses the same rule. The full account-event table also has a row per account and event for fills in still-open markets.

| Account-event column | Meaning |
| --- | --- |
| `account` | Proxy wallet address |
| `event_id` | Gamma event ID |
| `pnl_nano` | PnL for the event's markets resolved that month, in 10⁻⁹ dollars; null for open markets |
| `n_trades`, `n_taker` | Fill count and taker-fill count |
| `volume` | USDC traded |
| `fee_nano` | Fees on those fills, in 10⁻⁹ dollars, including open markets |
| `resolved_at` | Latest close among those markets; null for open markets |

`classify` writes one file per month-end from 2023-01-31 through `--last`. By default, it stops at the last complete trade month: the month-end before the latest month present in the trade table. A newly ended month therefore waits until the next month's first fills are available. `--last` must be a month-end for `classify`, `run`, and `process account-events`.

Each classification file has one row per account with a market resolved by that date, counting only the event's markets resolved by then.

| Classification column | Meaning |
| --- | --- |
| `account_id` | Proxy wallet address |
| `n` | Number of fills |
| `n_events` | Number of resolved events traded |
| `taker_share` | Share of fills that are taker orders |
| `pnl` | PnL in dollars on resolved events, gross of fees |
| `fees` | Fees in dollars on the same fills: V1 fees valued at fill price and net of refunds; V2 fees as charged. A V1 refund can exceed its charged fee, producing a negative fee. |
| `p` | Skill-test p-value from 1,000 sign draws |
| `class` | `skilled` if `p < 0.05`, `anti-skilled` if `p > 0.95`, each requiring at least 10 events; otherwise `lucky` for positive PnL or `unlucky` |

The output is licensed [CC BY-NC 4.0](../DATA_LICENSE); cite the paper as described in the [README](../README.md). A `class` describes a statistical test on trading records, not a person.

`run` combines `download markets`, `process`, and `classify`. Run the node downloads first.

## Validate

`validate` checks local data layers and exits with status 1 on a failed error check. Checks run per month, output file, or adjacent file pair. A warning-level check is reported without failing the run; `markets.payoffs` is the only one.

| Check | Rule |
| --- | --- |
| `raw.units` | Units must match the month grid and their manifest row counts and SHA-256; none may be missing or failed. |
| `raw.logs` | Logs must have the expected event and contract, valid non-null fields, a block inside their unit, and no removed or duplicate records. |
| `raw.months` | Required months must be present without extras or gaps, and layers must cover matching block ranges. V2 is expected through the current month, counted from one day ago. |
| `raw.deep` | Each raw month needs current passes from the deep checks below. |
| `markets.payoffs` | Warning: the number of resolved markets that pay other than 1/0, 0/1, or 0.5/0.5 after payoffs are scaled to sum to 1 may not rise over its newest accepted run, or its first passing run. Every run lists such markets, at 0/0 or in between and probably closed but not resolved on chain, by volume. |
| `trades.reconcile` | Converted units must match raw fills by block number and log index, excluding parlays; each trade month must have the expected row count. |
| `trades.rows` | Required keys, direction, amount, price, address, and month timestamp must be valid. Maker prices must be at most 1; at most `TAKER_ABOVE_ONE_MAX` (100) taker records per month may exceed 1. |
| `trades.unmatched` | At most `UNMATCHED_MAX_SHARE` (0.05%) of all fills may have no market. |
| `trades.unmatched_rise` | A month's unmatched share may not rise more than `UNMATCHED_MAX_RISE` (0.1 percentage point) over its newest accepted run, or its first passing run. |
| `outputs.files` | Every complete month-end must have a file; no other dates or schema differences are allowed. |
| `outputs.rows` | Account IDs must be unique and counts, p-values, and classes must follow their rules. |
| `outputs.monotone` | Accounts cannot disappear, and their fill and event counts cannot decrease in the next file. |
| `outputs.drift` | Between consecutive files of at least `DRIFT_MIN_ACCOUNTS` (100,000) accounts each, no class's share of accounts may move by more than `DRIFT_MAX_CHANGE` (5 percentage points). |

An exception or unreadable input fails a check. Passing scopes are cached while their inputs and the relevant check code remain unchanged: an input counts by its name, size, and modification time, or by its name and contents when smaller than 64 KiB (such as `_range.json` and `_manifest.jsonl`), so rewriting a small file unchanged keeps the pass. Use `--all` to recheck everything. `--accept CHECK` or repeatable `--accept CHECK:SCOPE` lets a reviewed failure pass; the report records it and later identical failures remain accepted, including identical details, numbers, and examples in any order. An accepted `raw.deep` covers its listed months even if their files later change; `raw.units` still checks those files. If a classification file changes during validation, `run.outputs` fails.

### Deep chain validation

The ordinary raw checks compare downloaded logs with downloader manifests. `validate --deep` checks them against the chain, inside the node allocation. `slurm/node_validate.sh <node job>` checks four months at a time, newest first, with a separate report per month; `--month YYYY-MM` checks one. The deep dependencies are installed with `uv sync --extra deep`.

| Check | Rule |
| --- | --- |
| `deep.blocks` | Headers must form a complete parent-linked chain; stored log hashes and timestamps must match headers; each source's stored log count must match the block receipts. It reads finalized blocks and receipts from Bor's freezer (`config.POLYGON_FREEZER` under `$NODE`) and newer blocks via RPC (`debug_getRawReceipts`). Receipt reads are limited to blocks whose bloom may contain source logs; a missing receipt or stored log in a bloom-negative block fails. The first frozen block must have the node's hash. |
| `deep.receipts` | On up to 252 sampled blocks—200 seeded random blocks, the 50 with most logs, and the first and last—receipt roots must match headers and source logs must match stored logs. |
| `deep.canonical` | Ten sampled block hashes and receipt roots, including endpoints, must match two public Polygon RPCs. Four range checkpoints, including endpoints, must match roots from two Ethereum RPCs. An unavailable source remains unverified and is retried. Blocks newer than Ethereum's checkpoints can pass using public RPCs and parent links, but are rechecked later. Public endpoint calls are serialized and spaced apart. |

Together these checks establish chain continuity, canonical-chain agreement, and complete source-log counts. Exact log fields and receipt-root agreement are sampled rather than checked for every receipt; `trades.reconcile` separately checks conversion from raw logs. Deep passes are cached by scope, inputs, and relevant code. A run with all passes retained writes no report. Until all raw months have deep passes, `raw.deep` makes ordinary validation fail and publication is blocked.

Each ordinary run writes `validation/<run id>.json` and `validation/latest.json`; deep runs write only their per-month reports. Reports include status, commit and dirty-checkout flag, code hash, results with counts and examples, and each classification file's SHA-256, size, and modification time. `status` reports the last run and marks it stale if classification files change.

## Publish

`publish` sends new or changed classification files and the dataset card to the Hugging Face dataset `theisij-data/prediction-market-skills` in one commit. Authenticate with `hf auth login` or `HF_TOKEN`. Use `--repo OWNER/NAME` for another dataset; it must already have a card with the same layout. `--dry-run` lists planned file and card changes without uploading.

Publication requires the latest ordinary validation to be a PASS and to record the current SHA-256 of **every** classification file in `processed/`, including files that need no upload. Revalidate after adding or changing a file. Changed files are identified against hashes on the hub, so an unchanged rerun uploads nothing. A concurrent hub edit causes the commit to fail instead of overwriting it.

The publisher updates the card's per-month configurations, latest default, example dates, period end, and account table (first month-end, each December, latest). Edit other card text on the hub or in your own commit. Publication never changes dataset visibility.

## Status and Slurm operations

`status` lists each layer's files, size, Parquet row count, latest file-name date, and state (`ok`, `missing`, or `stale`). Node-layer row counts come from manifests. It checks trade months against their own inputs and the market table, and reports the latest validation state and raw months lacking deep passes.

The sample jobs in [`slurm/`](../slurm) are run from the repository root. Supply site partition and account through `sbatch -p`/`-A` or job directives. [`slurm/env.sh`](../slurm/env.sh) sets `$NODE` (default `~/polygon_node`) and adds `uv` to `PATH`; put local module loads and other site settings in ignored `slurm/site.sh`. Keep heavy work off login nodes.

| Job | Purpose |
| --- | --- |
| `sbatch slurm/snapshot.sbatch <part>` | Stream a PublicNode Bor snapshot to `$NODE/bor`: base initially, newest part monthly |
| `sbatch --dependency=afterok:<snapshot job> slurm/node.sbatch` | Install Bor and Heimdall-v2 on first start, then run Bor offline against PublicNode's Heimdall and serve RPC at `127.0.0.1:8545`; refuses to start while a snapshot job runs |
| `bash slurm/node_downloads.sh <node job>` | Run V1, refunds, and V2 downloads inside the node allocation; launch from a login node in tmux |
| `bash slurm/node_validate.sh <node job>` | Run deep validation inside the node allocation, four months at a time; each step requests 12 CPUs and 16 GB; launch in tmux |
| `sbatch slurm/pipeline.sbatch` | Run `pmskills run`, `validate`, then `publish`; failed validation fails the job and prevents upload |

For the first run, fetch the snapshot, start the node, run `node_downloads.sh`, then submit `pipeline.sbatch`. For a monthly update, stop the node (`scancel`), fetch the new snapshot part, restart the node after the snapshot finishes, run `node_downloads.sh <node job> trades-v2` and `node_validate.sh <node job>`, stop the node, then submit `pipeline.sbatch`. Its `run` fetches markets after the fills. `download all-data` inside the node allocation is an alternative, though following it with `pipeline.sbatch` fetches markets again. Follow jobs with `tail -f <name>_<jobid>.log`. Resubmit a time-limited job to resume it. If a snapshot job fails, cancel the dependent node job and submit both again.

## Troubleshooting

- **A stage was interrupted:** rerun its command. Downloads resume from checkpoints; processing and classification replace temporary output files only when complete.
- **Gamma returns HTTP 429 or 5xx:** requests are retried with backoff. If the run still fails, try again later.
- **`status` shows `stale`:** rerun that stage and downstream stages.
- **`process trades` finds failed or missing units:** finish or rerun the relevant `download trades-v1`, `download trades-v2`, or `download fee-refunds` in the node allocation, then rerun `process`. V1 fills also require that month's fee-refund download.
