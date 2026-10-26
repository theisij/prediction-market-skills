# Changelog

Changes to the `pmskills` code. Changes to the classification files are in [CHANGELOG_DATA.md](CHANGELOG_DATA.md).

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow
[Semantic Versioning](https://semver.org/spec/v2.0.0.html): a major version for a change that alters the
classification of existing files or their columns, or breaks a command; a minor version for a new command,
option or output; a patch version for a fix that leaves the files unchanged. The version is in `pyproject.toml`,
and each release is tagged `vX.Y.Z`.

## [Unreleased]
### Added
- `pmskills process account-events --last YYYY-MM-DD`: the account-event table of the sample ending at a
  month-end, in its own file; `--last 2025-12-31` gives the paper's sample (#30).
- `pmskills download trades-exchange-v2`: exchange V2 fills (from 2026-04-28) from a Polygon node's
  `eth_getLogs`, one folder per month in `raw/trades_exchange_v2/`, with the collector and checks of the
  Polygon POC (`pmskills.exchange_v2`, `polygon_poc/`) (#13).

### Changed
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

### Fixed
- A fill of no shares no longer stops `process account-events`: its price is null and its PnL 0.
- `process account-events --last` before the first month of fills stops with a clear error.
- `classify --last` and `run --last` refuse a day that is not a month-end, as `process account-events --last`
  does, instead of quietly stopping at the month-end before it.
- A data folder with a quote in its name no longer breaks the DuckDB queries of `process`.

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
