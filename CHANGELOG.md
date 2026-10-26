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

### Changed
- The account-event table has one row per account, event and month in which some of the event's markets
  resolved, and each classification file counts an event on its markets resolved by its date, as the paper's
  sample does (#32). Before, an event was left out until every one of its markets had resolved. The skill
  test counts distinct events.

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
