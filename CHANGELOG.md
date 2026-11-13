# Changelog

User-visible code changes are recorded here; changes to classification data are in [CHANGELOG_DATA.md](CHANGELOG_DATA.md). This file follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/). Versions in `pyproject.toml` follow [Semantic Versioning](https://semver.org/spec/v2.0.0.html), and releases are tagged `vX.Y.Z`.

## [Unreleased]

### Added

- `pmskills validate --deep` checks raw months against Polygon headers and receipts, public Polygon RPCs, and Ethereum checkpoints. It runs within the node allocation, supports `--month YYYY-MM`, and requires the `deep` extra. `validate` and `publish` are gated by current deep passes (`raw.deep`); `status` lists months without them. Blocks newer than Ethereum's latest checkpoint are checked again later. (#66)
- `pmskills publish` uploads new or changed classification files and updates the Hugging Face card. It requires a passing validation that recorded the current SHA-256 of every file; an unchanged rerun uploads nothing. `slurm/pipeline.sbatch` runs it after validation. (#64)
- `pmskills download all-data` runs `trades-v1`, `fee-refunds`, `trades-v2`, then `markets` inside the node allocation. It accepts `--rpc`, `--workers`, `--connections`, `--last-month` for V1 and refunds, and the market date window. `download markets` and `run` also accept `--connections`. (#68)
- `process account-events --last YYYY-MM-DD` writes a separate month-end sample table; `--last 2025-12-31` gives the paper sample. (#30)
- Node-based `download trades-v1`, `download trades-v2`, and `download fee-refunds` write monthly raw units and resume incomplete downloads. V1 fills extend from 2023-01 to the 2026-04-28 cutover; V2 begins in 2026-04; refunds cover V1 months. The node setup and checks are in `polygon_node/`. (#13, #40, #44)
- Trade processing decodes each raw V1 and V2 unit once and reuses the converted Parquet files for monthly builds. The trade, account-event, and classification tables now include fee data: V1 fees net of refunds and V2 fees as charged. (#40)
- `process --force` and its market and trade subcommands rebuild outputs regardless of freshness. `config.BUILD_VERSIONS` triggers whole-layer rebuilds after output-changing code edits; interrupted rebuilds resume, and `status` marks affected tables stale.
- Trade fills can join migrated markets through `positionIds`. (#39)
- `pmskills validate` checks raw, trade, and classification layers, writes JSON reports, and exits nonzero on failed error checks. `status` shows the latest result, and `slurm/pipeline.sbatch` validates before publishing. (#55)
- The `markets.payoffs` warning lists resolved markets that pay other than 1/0, 0/1 or 0.5/0.5, such as 0/0, and warns when their number rises; it never fails the run. (#76)

### Changed

- Classification files count an event on markets resolved by each file's month-end. The account-event table records resolution months, and the skill test counts distinct events. Previously an event waited until all its markets had resolved. (#32)
- The trade table combines V1 and V2 fills, including both in April 2026. Market and trade tables rebuild only when inputs or build versions require it; a trade month is rebuilt when its file is older than its raw files or the market table, and `process trades` stops before building when a month has failed or missing V1, V2, or fee-refund units (#44). `classify` defaults to the month-end before the latest trade-table month. (#13)
- ExchangeV3 parlay fills are excluded from the trade table. Processing stops when a month with V1 fills lacks fee refunds. (#40)
- `trades.reconcile` compares raw and converted fills by block number and log index, as well as month row counts. Converted V1/V2 units are rebuilt under their new build versions. (#66)
- Validation caches a passing check while its scope's inputs and relevant source definitions are unchanged. The raw-unit check reads Parquet footer counts in batches; fingerprints avoid redundant file metadata reads. Existing `_range.json` files remain untouched when their range is unchanged.
- `status` reads raw-unit row counts from manifests and does not open converted-unit footers.
- The former `polygon_poc/` material is now organized under `polygon_node/` and site-neutral `slurm/` jobs. The node runs offline by default. (#55)

### Fixed

- Market payoffs are scaled to sum to 1, as the chain pays. Gamma reports 14 markets resolved 50–50 as 1/1, but the CTF contract pays them 0.5 per token (payout numerators 1 and 1 over 2), so Gamma's value overstated every buy in them and understated every sell by 0.5 × shares; their tokens now pay 0.5 each instead of 1. The market table is rebuilt under its new build version. This departs from the paper, which used Gamma's values. (#76)
- `validate --accept` carries an accepted failure only when its detail, numbers, and examples match, regardless of example order; a failure of the runner itself is never carried over. `raw.deep` identifies the covered months. Previously accepted failures may need acceptance once more after this change.
- Validation reports include the process id in their names, so concurrent `validate --deep --month` runs, as `slurm/node_validate.sh` starts them, no longer overwrite each other's reports.
- `deep.receipts` compares all stored logs with receipts committed by the header, including logs in the final receipt. Its changed check code requires deep receipt checks to run again.
- `raw.months` accepts a new current-month V2 folder on the month's first day.
- Installed packages default to `data/` in the current directory rather than next to `site-packages`.
- Node downloads stop with an error once twice as many units in a row as there are workers have failed and the node does not answer `eth_blockNumber`; before, a down node cost minutes per unit to the end of the month. They also recover a manifest line cut off by a kill, and accept a node response in which only some logs carry a timestamp. Reruns retry failed units.
- The market table is dated by the start of its build, as the trade-table months are, so a market download that lands during the build rebuilds it next run.
- `download markets` makes three update passes with fresh URLs, so records updated during a pass and pages cached by Gamma's CDN are no longer missed. (#39)
- A zero-share fill no longer stops account-event processing; its PnL is zero. Month-end options reject non-month-end dates, and a sample date before the first fill reports an error. DuckDB paths containing quotes are handled correctly.
- Node jobs and documented commands run from the main checkout rather than the removed proof-of-concept worktree.

### Removed

- Subgraph-based `download trades`, `pmskills connect`, and `GRAPH_API_KEY`; the Polygon node supplies logs without an API key. (#44)
- The former one-week `polygon_node/` integrity report and scripts; production `pmskills validate` replaces them. (#55)

## [0.1.0]

### Added

- Gamma markets and events download, and resumable exchange V1 fills from the Polymarket subgraph.
- Market, monthly trade, and account-event tables; a skill test with deterministic event draws and exact nano-dollar PnL; four account classes; and monthly classification files from 2023-01-31.
- The `run`, `status`, and `connect` commands and a regression test against the paper's classifications.
