"""Constants of the pipeline. No other module hard-codes a number; contract addresses and event
layouts are in contracts.py."""

import os
from datetime import date, timedelta
from fractions import Fraction
from pathlib import Path

# First day of trades in the sample; the first classification file is for 2023-01-31.
SAMPLE_START: date = date(2023, 1, 1)

# Number of random sign draws in the skill test.
N_DRAWS: int = 1000
# Seed of the draws' hash (legacy SEED).
SEED: int = 0
# Each fill's PnL is rounded to an integer multiple of 1 / PNL_SCALE dollars; the account-event
# table holds event PnLs as such integers (`pnl_nano`) and the skill test sums them, so every sum
# is exact and independent of summation order. The largest gross PnL of an account, $217M (2026-10-22),
# is 2.2e17 units, 43x below the Int64 limit.
PNL_SCALE: int = 10**9

# p-value cutoffs, both strict: skilled if p < P_SKILLED, anti-skilled if p > P_ANTI_SKILLED.
# Exact fractions, so the classification compares them with the draw counts in integers.
P_SKILLED: Fraction = Fraction(1, 20)
P_ANTI_SKILLED: Fraction = Fraction(19, 20)

# Minimum number of events for the skilled and anti-skilled labels.
MIN_EVENTS: int = 10


# Main event tags. A market's topic is the last of them, in this order, that its event carries;
# "Others" if none.
TAGS_MAIN: tuple[str, ...] = (
    "Sports",
    "Politics",
    "Crypto",
    "Culture",
    "Economy",
    "Finance",
    "Tech",
)

# Gamma API (markets, events, tags). Keyset pages hold at most 100 records.
GAMMA_API_URL: str = "https://gamma-api.polymarket.com"
GAMMA_PAGE_SIZE: int = 100
GAMMA_CONNECTIONS: int = 32  # parallel requests in the first, full download
# Requests per second per endpoint, 90% of the documented per-IP limits
# (https://docs.polymarket.com/api-reference/rate-limits: /events 500, /markets 300, /tags 200
# per 10 s). Above them requests are delayed, not refused, so a stale limit only slows a run.
GAMMA_RATE: dict[str, float] = {"events": 45.0, "markets": 27.0, "tags": 18.0}
# gzip level of the raw files. Level 1 writes ~3x faster than the default 9 (7,200 vs 2,200
# events/s, measured) for files ~1.35x larger; at 9 the writer, not the API, set the pace.
GAMMA_GZIP_LEVEL: int = 1
# Protocol versions to request; the API returns only v1 unless asked for both.
GAMMA_VERSIONS: tuple[str, ...] = ("v1", "v2")
GAMMA_TIMEOUT: float = 30.0  # seconds per request
GAMMA_RETRIES: int = 5
GAMMA_BACKOFF: float = 1.0  # retry waits: 0, then GAMMA_BACKOFF * 2, 4, 8, 16 s (urllib3 2.x)

# A refresh fetches records updated since the previous run's start minus this overlap, so a clock
# difference with the server cannot drop records.
GAMMA_REFRESH_OVERLAP: timedelta = timedelta(hours=1)
# A refresh pages newest update first, so a record updated during a pass jumps behind the cursor
# and that pass misses it. Each later pass fetches what changed since the previous pass began,
# less a margin for the clock difference. Gamma rewrites `updatedAt` on tens of thousands of
# markets every couple of minutes, so later passes stay large (measured: 185 s, then 74 s and
# 61 s). Of 1,795 markets an earlier run skipped, the first pass found 1,737, the second the rest.
GAMMA_PASSES: int = 3
GAMMA_PASS_OVERLAP: timedelta = timedelta(seconds=60)

# Fills, fee refunds and their logs from the JSON-RPC of a Polygon node, which serves eth_getLogs
# over any range for free (download/logs.py). Each source has one folder per month; a month's raw
# files are units of NODE_UNIT blocks from its first block, the unit and worker count of the
# validated week of polygon_node/ (extraction A: 38.1M events in 228 s). Exchange V1
# fills and their fee refunds run from SAMPLE_START to TRADES_V1_LAST_DAY, the day of the cutover
# to exchange V2 (last V1 fill 2026-04-28 11:00:40 UTC); exchange V2 fills from
# TRADES_V2_FIRST_MONTH, the month of the cutover (its first fills are of 2026-04-03).
POLYGON_RPC_URL: str = "http://127.0.0.1:8545"
# Bor's freezer of finalized blocks, which deep.blocks reads directly (validate/freezer.py), under
# the node's folder (NODE in slurm/env.sh).
POLYGON_FREEZER: Path = (
    Path(os.environ.get("NODE", Path.home() / "polygon_node")) / "bor/bor/chaindata/ancient/chain"
)
TRADES_V1_LAST_DAY: date = date(2026, 4, 28)
TRADES_V2_FIRST_MONTH: date = date(2026, 4, 1)
NODE_UNIT: int = 1000
NODE_WORKERS: int = 16

# Thresholds of the data checks (validate/). The trade table fails when more than
# UNMATCHED_MAX_SHARE of its fills are of no market (0.011% on 2026-11-09), and a month fails when
# its share rises by more than UNMATCHED_MAX_RISE over its last passing result. Between consecutive
# classification files of at least DRIFT_MIN_ACCOUNTS accounts each, no class's share of the
# accounts may move by more than DRIFT_MAX_CHANGE.
UNMATCHED_MAX_SHARE: float = 0.0005
UNMATCHED_MAX_RISE: float = 0.001
# A month may have this many taker-order records priced above 1 (at most 10 a month to 2026-11).
TAKER_ABOVE_ONE_MAX: int = 100
DRIFT_MIN_ACCOUNTS: int = 100_000
DRIFT_MAX_CHANGE: float = 0.05
# Scopes `pmskills validate` checks at once (the deep checks: one at a time).
VALIDATE_WORKERS: int = 8

# Version of the code that builds each interim layer, recorded in interim/_versions/<layer> when
# a rebuild of the layer starts (`paths.start_rebuild`). A code change that alters a layer's output bumps its number here, and `process`
# rebuilds that layer whole; later layers follow because their inputs are then newer.
BUILD_VERSIONS: dict[str, int] = {
    "markets": 2,
    "trades_v1": 2,
    "trades_v2": 2,
    "trades": 1,
}
