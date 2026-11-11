# Changelog

Changes to the `pmskills` code. Changes to the classification files are in [CHANGELOG_DATA.md](CHANGELOG_DATA.md).

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow
[Semantic Versioning](https://semver.org/spec/v2.0.0.html): a major version for a change that alters the
classification of existing files or their columns, or breaks a command; a minor version for a new command,
option or output; a patch version for a fix that leaves the files unchanged. The version is in `pyproject.toml`,
and each release is tagged `vX.Y.Z`.

## [Unreleased]
### Added
- `pmskills validate --deep` (#66): the chain checks of each raw month, run month by month inside the
  node's allocation (`slurm/node_validate.sh`): `deep.blocks` (headers linked, every log in its block's header, and in
  every block whose bloom may hold a source's log, as many logs per topic and contract in its receipts as stored;
  read from Bor's freezer files by a process per CPU, the newest blocks from the RPC), `deep.receipts` (sampled receipts give
  `receiptsRoot` and hold the stored logs) and `deep.canonical` (sampled block hashes against two public Polygon
  RPCs, sampled checkpoint roots against Ethereum). They replace `polygon_node/validation/`; their libraries are
  the `deep` extra (`uv sync --extra deep`), installed in CI. `validate` fails (`raw.deep`) while a month lacks
  their PASS. `--month YYYY-MM` checks one month. `status` lists the months without one. Blocks past Ethereum's
  newest checkpoint pass on the public RPCs and are checked again by the next deep run.
- `pmskills publish`: uploads the new or changed classification files to the Hugging Face dataset and updates its
  card (configs, example dates, period, accounts table); it refuses unless the last `validate` is a PASS that
  recorded each file's SHA-256, compares with the hub so a rerun uploads nothing, and `slurm/pipeline.sbatch`
  runs it after `validate` (#64).
- `pmskills download all-data`: `download trades-v1`, `fee-refunds`, `trades-v2` and then `markets`, with `--rpc`,
  `--workers`, `--connections`, `--last-month` (trades-v1 and fee-refunds only) and the markets window; it needs
  the Polygon node.
- `pmskills download markets --connections` and `pmskills run --connections`: the Gamma threads of the first
  download (default 32).
- `pmskills process account-events --last YYYY-MM-DD`: the account-event table of the sample ending at a
  month-end, in its own file; `--last 2025-12-31` gives the paper's sample (#30).
- `pmskills download trades-v1` and `trades-v2`: exchange V1 fills (2023-01 to the 2026-04-28 cutover, #44)
  and exchange V2 fills (from 2026-04, #13) from a Polygon node's `eth_getLogs`, one folder per month in
  `raw/trades_v1/` and `raw/trades_v2/` (`pmskills.download.logs`), with the node's setup and checks in
  `polygon_node/`. `trades-v1` and `fee-refunds` take `--last-month`.
- `pmskills download fee-refunds`: the fee modules' `FeeRefunded` logs, 2023-01 to 2026-04, from the same node,
  in `raw/fee_refunds/` (#40).
- `process trades` decodes each raw exchange V1 and V2 unit once, into `interim/trades_v1/` and
  `interim/trades_v2/`; month builds read those Parquet files, so a new market table no longer decodes the raw
  logs again and DuckDB streams a month instead of holding it. `status` lists both folders.
- A `fee` column in the trade table (exchange V1 fees net of refunds, exchange V2 fees as charged), `fee_nano` in
  the account-event table and `fees` in the classification files (#40).
- `process --force` (also on `process markets` and `process trades`) rebuilds every output; a code change to a
  table bumps its number in `config.BUILD_VERSIONS`, and `process` rebuilds that table whole. An interrupted
  rebuild resumes; `status` shows the rebuilt table and those built from it as stale.
- Fills on a market's Protocol V2 `positionIds` link to the market, so a migrated market keeps its fills (#39).
- `pmskills validate`: PASS or FAIL checks of every layer (raw units and logs against their manifests, the trade
  table reconciled with the raw fills, the rules of the classification files, month-to-month consistency), with
  a JSON report in `validation/`; it exits with 1 on a failure, and `slurm/pipeline.sbatch` runs it after `run`.
  `status` shows the last run (#55).
- The node downloads leave a month's `_range.json` untouched when its range is unchanged, so `validate` keeps
  the checks of the months already downloaded.

### Changed
- `slurm/snapshot.sbatch` pins `lz4` (4.4.5); the package's metadata gains its classifiers and project URLs.
- `pmskills validate` is faster: a full run took 15 minutes, down from 31. `raw.units` reads a folder's row counts
  from the Parquet footers in one DuckDB query instead of a Polars query per file (20 minutes to 2.5), and
  fingerprints stat a scope's files 32 at a time, with one stat a file instead of two (a run that keeps every
  PASS: 5 minutes to 1.5).
- A check's passes depend on the code it uses only: its function and every definition of the package it reaches,
  read from the source (`validate/source.py`). A change to the runner, another check or an unrelated constant no
  longer checks every raw month (15 minutes) or every deep month (45 minutes on the node) again; this change
  itself does, once.
- `trades.reconcile` matches the raw and converted fills by the log's key (block number, log index), not by
  count, so a fill dropped in conversion and another repeated fails it (#66). The converted units gain
  `block_number` and `log_index`; `BUILD_VERSIONS` `trades_v1` and `trades_v2` go to 2, so the next `process`
  rebuilds them whole (the trade table's rows are unchanged).
- `polygon_poc/` is now `polygon_node/` (the node's setup and the checks of its data) and `slurm/`, sample
  Slurm jobs with no site-specific paths: the node snapshot, the node, the node downloads, the pipeline and
  the checks (#55). The node job runs offline by default. The proof of concept's benchmark and the
  `setoffset` tool of the abandoned pruned snapshot are gone.
- The account-event table has one row per account, event and month in which some of the event's markets
  resolved, and each classification file counts an event on its markets resolved by its date, as the paper's
  sample does (#32). Before, an event was left out until every one of its markets had resolved. The skill
  test counts distinct events.
- The trade table holds exchange V1 and V2 fills; April 2026 has both. `process trades` rebuilds only the
  months whose file is missing or older than their raw files or the market table, and stops at an exchange V2
  month with failed units; `process markets` keeps a market table newer than its raw files; `status` judges
  the trade table month by month (#13).
- `classify` without `--last` writes up to the month-end before the latest month of the trade table, no longer
  up to 2026-03-31 (#13).
- ExchangeV3 parlay fills (token module 03) are left out of the trade table; `process trades` stops at a month of
  exchange V1 fills without fee refunds (#40).
- `status` reads the row counts of the node downloads from their manifests and shows none for the converted
  folders, instead of opening ~70k Parquet footers.
- `process trades` reads exchange V1 fills from the node's log units instead of the subgraph's daily files, and
  stops at a month with failed or missing exchange V1 units, as for exchange V2 (#44). `run` is
  `download markets`, `process` and `classify`; the node downloads run in the node's job.

### Removed
- `pmskills download trades` (the Polymarket subgraph through The Graph gateway), `pmskills connect` and the
  `GRAPH_API_KEY` setting: no source needs a key (#44).
- The one-week data integrity report of `polygon_node/` and its scripts (`run_validation.sh`, the comparisons
  with the subgraph and the wzsg dataset, `validate_months.sbatch`, `extract_week.sbatch`); `pmskills validate`
  replaces them (#55).

### Fixed
- `validate --accept` carries an accepted failure over only to the same failure (detail, numbers and examples,
  the examples in any order), and never a failure of the runner itself; before, a new failure with the same
  counts passed as accepted. `raw.deep` lists the months that lack their deep PASS, so accepting it covers only
  those months. An accepted `raw.deep` from before this change needs `--accept` once more (its numbers now
  list the months), as may a failure of `outputs.monotone` or `trades.unmatched`, whose examples came in no fixed
  order.
- Each validation report is named by its start time and process id: two `validate --deep --month` runs that
  `slurm/node_validate.sh` started in the same microsecond wrote one file, so one month's deep results were lost
  and `raw.deep` failed on it until that month ran again.
- `raw.months` accepts the current month's `trades_v2` folder on the first day of a month, when the download may
  already have made it.
- `deep.receipts` compares the stored logs with the receipts the header commits to: when the root matches with the
  last receipt left out, a log in that receipt no longer passes. The check's code changed, so the next deep run
  checks every month's receipts again; until it does, `validate` fails on `raw.deep`.
- Installed from a wheel rather than run from a checkout, `pmskills` defaults to `data/` in the current folder,
  not a folder next to `site-packages`.
- The node downloads stop with an error once twice as many units in a row as there are workers have failed and
  the node does not answer; before, each unit spent minutes failing (about 2 when the node refuses connections) and the run
  went on to the end of the month. A rerun fetches the failed units.
- A manifest line cut off by a killed download no longer stops the next run, which ends that line before it
  appends its own records.
- `outputs.monotone` and `trades.unmatched` pick their examples in a fixed order, so an accepted failure stays
  accepted from run to run.
- A node response in which some logs carry their block's timestamp and others do not no longer fails the unit.
- The market table is dated by the start of its build, like the trade-table months, so a market download that
  lands during the build rebuilds it next run.
- `download markets`: later runs make three passes, since a record updated during a pass jumped behind the
  cursor and was missed; the 2026-11-02 run missed 12,138 open markets. Each pass uses new URLs, since Gamma's
  CDN answers a repeated URL from its cache for 5 minutes (#39).
- A fill of no shares no longer stops `process account-events`: its price is null and its PnL 0.
- `process account-events --last` before the first month of fills stops with a clear error.
- `classify --last` and `run --last` refuse a day that is not a month-end, as `process account-events --last`
  does, instead of quietly stopping at the month-end before it.
- A data folder with a quote in its name no longer breaks the DuckDB queries of `process`.
- The Polygon node and POC job scripts, and the node command in `docs/guide.md`, run from the main checkout
  (`~/prediction-market-skills`) instead of the removed `~/pm-polygon-poc` worktree.

## [0.1.0]
### Added
- `pmskills download markets`: markets and events from the Gamma API, refreshed by last update time (#2).
- `pmskills download trades`: exchange V1 fills from the Polymarket subgraph, one file per UTC day, resumable (#3).
- `pmskills process`: the market table, the trade table (one parquet per month) and the account-event
  table (#4, #5, #6).
- The skill test, with draws fixed per (account, event, draw) and exact nano-dollar PnL sums (#7), and the four
  classes (#8).
- `pmskills classify`: one classification file per month-end from 2023-01-31 (#9).
- `pmskills run`, `status` and `connect`, with progress bars and stage reports (#10).
- A regression test against the paper's classification (#11).
