"""Constants of the pipeline. No other module hard-codes a number or an address."""

from datetime import date, timedelta
from fractions import Fraction

# First day of trades in the sample; the first classification file is for 2023-01-31.
SAMPLE_START: date = date(2023, 1, 1)

# Exchange contracts. A fill whose taker is one of them is a taker order. Lowercase, as the subgraph
# returns addresses.
CTF_EXCHANGE: str = "0x4bfb41d5b3570defd03c39a9a4d8de6bd8b8982e"
NEGRISK_EXCHANGE: str = "0xc5d563a36ae78145c45a50134d48a1215220f80a"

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

# Exchange V1 fills from the Polymarket subgraph on The Graph, one file per UTC day from
# SAMPLE_START to TRADES_LAST_DAY, the day of the cutover to exchange V2 (last V1 fill
# 2026-04-28 11:00:40 UTC). Billing is per query, whatever its size.
GRAPH_GATEWAY_URL: str = "https://gateway.thegraph.com/api/subgraphs/id"
V1_SUBGRAPH_ID: str = "81Dm16JjuFSrqz813HysXoUPvzTwE7fsfPk2RTf66nyC"
TRADES_LAST_DAY: date = date(2026, 4, 28)
GRAPH_PAGE_SIZE: int = 1000  # the subgraph's maximum `first`
# Billing is per request, so each request asks for this many pages as aliased fields. Measured
# 2026-10-21 at 32 connections: 10 pages take 11 s (max 12 s), as fast per page as single pages;
# 15 failed 6 of 64 requests (the gateway gives an indexer 20 s).
GRAPH_PAGES_PER_QUERY: int = 10
# Parallel days. Measured 2026-10-21 from Yale with single pages: 24.6 pages/s at 32 with flat
# latency (1.1 s); 36 at 64 and 41 at 128 with latency up to 2.5 s, as the V1 indexers saturate.
GRAPH_CONNECTIONS: int = 32
GRAPH_TIMEOUT: float = 120.0  # seconds; the gateway itself tries indexers for up to 60 s
GRAPH_RETRIES: int = 8  # attempts per request on transient errors before the run stops
GRAPH_BACKOFF: float = 2.0  # retry waits: 2, 4, 8, ... s, capped at GRAPH_BACKOFF_MAX
GRAPH_BACKOFF_MAX: float = 60.0
TRADES_GZIP_LEVEL: int = 6

# Exchange V2 fills (pmskills.exchange_v2) from the JSON-RPC of a Polygon node, which serves
# eth_getLogs over any range for free; one folder per month from EXCHANGE_V2_FIRST_MONTH, the
# month of the cutover. Each month's raw files are units of EXCHANGE_V2_UNIT blocks from its first
# block, the unit and worker count of the Polygon POC's validated week (polygon_poc/, extraction A:
# 38.1M events in 228 s).
POLYGON_RPC_URL: str = "http://127.0.0.1:8545"
EXCHANGE_V2_FIRST_MONTH: date = date(2026, 4, 1)
EXCHANGE_V2_UNIT: int = 1000
EXCHANGE_V2_WORKERS: int = 16

# Version of the code that builds each interim layer, recorded in interim/_versions/<layer> when
# a rebuild of the layer starts (`paths.start_rebuild`). A code change that alters a layer's output bumps its number here, and `process`
# rebuilds that layer whole; later layers follow because their inputs are then newer.
BUILD_VERSIONS: dict[str, int] = {
    "markets": 1,
    "trades_exchange_v1": 1,
    "trades_exchange_v2": 1,
    "trades": 1,
}
