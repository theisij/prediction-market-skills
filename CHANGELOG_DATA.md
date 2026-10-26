# Data Changelog

This change log keeps track of changes to the monthly classification files
(`classification_YYYY-MM-DD.parquet`): the accounts and fills they cover, their columns, and any change to the
test or the classes that changes existing files. Monthly additions of a new month-end are not listed unless
something else changed. Code changes are in [CHANGELOG.md](CHANGELOG.md).

## Unreleased
__First data set__ (not yet published):
- One file per month-end from 2023-01-31 to 2026-09-30, one row per account with an event resolved by that date:
  `account_id`, `n`, `n_events`, `taker_share`, `pnl`, `p`, `class` (definitions in [docs/guide.md](docs/guide.md)).
- Fills from the exchange V1 contracts to the 2026-04-28 cutover and from the two exchange V2 contracts after it
  ([#13](https://github.com/theisij/prediction-market-skills/issues/13)), including 7,769 exchange V2 fills from
  2026-04-03 on, before the cutover. Fills on the Protocol V2 proxy (0.4-0.6% of fills from June 2026) match no
  market in the market table and are left out. Since a file takes all fills on its events, including later ones,
  the exchange V2 fills on events resolved earlier add 6 accounts to every file from 2023-08-31 and 20 to
  2026-03-31, and change 37 of its rows.
- Differences from the paper's classification ([#11](https://github.com/theisij/prediction-market-skills/issues/11)):
  an event enters a file on its markets resolved by that date, the paper's rule applied at every month-end
  ([#32](https://github.com/theisij/prediction-market-skills/issues/32)). Against the earlier rule (an event
  left out until all its markets resolved), each file gains up to 15% more accounts (Jan-May 2025, while
  multi-month events were partly resolved; 0.8% in 2026-03-31) and 0-3% of accounts change class; 2026-03-31 has
  85,032 skilled accounts instead of 86,258; accounts are wallet addresses; no market-maker class; new
  random draws, fixed per (account, event, draw); PnLs summed exactly in nano-dollars, so exact ties are counted.
  On the paper's sample, class counts are within 1.2% of the paper's.
