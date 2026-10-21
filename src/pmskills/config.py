"""Constants of the pipeline. No other module hard-codes a number or an address."""

from datetime import date, timedelta

# First day of trades in the sample; the first classification file is for 2023-01-31.
SAMPLE_START: date = date(2023, 1, 1)

# Exchange contracts. A fill whose taker is one of them is a taker order. Lowercase, as the subgraph
# returns addresses.
CTF_EXCHANGE: str = "0x4bfb41d5b3570defd03c39a9a4d8de6bd8b8982e"
NEGRISK_EXCHANGE: str = "0xc5d563a36ae78145c45a50134d48a1215220f80a"

# Number of random sign draws in the skill test.
N_DRAWS: int = 1000

# p-value cutoffs, both strict: skilled if p < P_SKILLED, anti-skilled if p > P_ANTI_SKILLED.
P_SKILLED: float = 0.05
P_ANTI_SKILLED: float = 0.95

# Minimum number of events for the skilled and anti-skilled labels.
MIN_EVENTS: int = 10

# A summed PnL with |PnL| below this ($) is set to exactly 0, so its sign does not depend on
# summation order.
PNL_ZERO_TOL: float = 1e-9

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
