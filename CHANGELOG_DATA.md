# Data Changelog

This change log keeps track of changes to the monthly classification files
(`classification_YYYY-MM-DD.parquet`): the accounts and fills they cover, their columns, and any change to the
test or the classes that changes existing files. Monthly additions of a new month-end are not listed unless
something else changed. Code changes are in [CHANGELOG.md](CHANGELOG.md).

## Unreleased
__First data set__ (not yet published):
- One file per month-end from 2023-01-31 to 2026-10-31, one row per account with an event resolved by that date:
  `account_id`, `n`, `n_events`, `taker_share`, `pnl`, `fees`, `p`, `class` (definitions in [docs/guide.md](docs/guide.md)).
  `pnl` and the test are gross of fees; `fees` is what the account paid on the same fills, 0 before 2026 but for $23k in 2023-05 to 2023-09 and $121 in 2024,
  exchange V1 fees net of the fee modules' refunds, so negative ($2.90 in all) for 18 exchange V1 taker sells in 2026-02 to 2026-04 whose refund exceeds the fee charged
  ([#40](https://github.com/theisij/prediction-market-skills/issues/40)).
- Licensed under CC BY-NC 4.0 ([DATA_LICENSE](DATA_LICENSE),
  [#27](https://github.com/theisij/prediction-market-skills/issues/27)).
- Fills from the exchange V1 contracts to the 2026-04-28 cutover and from the two exchange V2 contracts after it
  ([#13](https://github.com/theisij/prediction-market-skills/issues/13)), including 7,769 exchange V2 fills from
  2026-04-03 on, before the cutover, and the ExchangeV3 contract of Polymarket's "Protocol V2". Its parlay fills
  (3.9M from May to 2026-10-24, $463M) belong to no market and are left out
  ([#40](https://github.com/theisij/prediction-market-skills/issues/40)); its fills in ordinary markets are kept.
  Since a file takes all fills on its events, including later ones,
  the exchange V2 fills on events resolved earlier add 6 accounts to every file from 2023-08-31 and 20 to
  2026-03-31, and change 37 of its rows.
- 243,887 of 2,131,852,110 fills (0.011%), worth $29.7M of $98.4B (0.030%), match no market and are in no file
  ([#39](https://github.com/theisij/prediction-market-skills/issues/39)). Of these, 224,756 (92%) are from before
  2026-10 ([#53](https://github.com/theisij/prediction-market-skills/issues/53)), 19,131 are in 2026-10 (0.016% of its 116,627,409 fills; $485k of $5.31B), nearly all from 1 to 14
  October, and none are in 2026-11. Of those 19,131, 18,993 ($481k, $427k of it on two tokens) are on 1,044 of the
  888,863 tokens traded in October, which Gamma's list endpoints do not return, probably inactive markets, though
  that is not confirmed. 13,763 of the 19,131 ($34k) are ExchangeV3 binary fills that look like test trading
  ([#38](https://github.com/theisij/prediction-market-skills/issues/38)). The market download used to skip markets updated while it paged, which left another
  37,304 fills without a market, 0.031% of the 119,919,970 in 2026-10 and 2026-11 ($1.83M of $5.50B). They link now
  and change no file, because those markets were still open or closed after 2026-10-31. Fills on a market migrated
  to Protocol V2 link through its `positionIds`;
  there is no such fill up to 2026-11-01, so this changes no file either.
- Exchange V1 fills come from our Polygon node's `OrderFilled` logs instead of the Polymarket subgraph
  ([#44](https://github.com/theisij/prediction-market-skills/issues/44)). They match the subgraph's 1.20B fills
  field for field, plus 2,813 fills ($43k, 917 accounts) in 13 blocks of 2026-04-03 the subgraph lacks. These
  change 796 to 873 rows of each file from 2026-04-30 (4 to 8 of them in class) and add one account to
  2026-04-30 to 2026-06-30; the files to 2026-03-31 are unchanged.
- Differences from the paper's classification ([#11](https://github.com/theisij/prediction-market-skills/issues/11)):
  an event enters a file on its markets resolved by that date, the paper's rule applied at every month-end
  ([#32](https://github.com/theisij/prediction-market-skills/issues/32)). Against the earlier rule (an event
  left out until all its markets resolved), each file gains up to 15% more accounts (Jan-May 2025, while
  multi-month events were partly resolved; 0.8% in 2026-03-31) and 0-3% of accounts change class; 2026-03-31 has
  85,032 skilled accounts instead of 86,258; accounts are wallet addresses; no market-maker class; new
  random draws, fixed per (account, event, draw); PnLs summed exactly in nano-dollars, so exact ties are counted.
  On the paper's sample, class counts are within 1.2% of the paper's.
