# =============================================================================
# UMA oracle events for Polymarket markets (Polygon) -> market-level proposal / dispute / settle times
#
#   python download_uma_events.py <markets.jsonl.gz> <out_dir> [--end YYYY-MM-DD] [--start-block N]
#
# Source : Etherscan V2 API (chainid=137), free key in env var / Windows user registry ETHERSCAN_API_KEY
# Oracles and requesters (UMA CTF adapters):
#   OOv1   0xBb1A...Da49 : v1 adapter 0xCB18...5130 (markets created 2022-01..2022-11)
#   OOv2   0xee3a...7c24 : v2 0x6A9D, v3 0x157C, NegRisk 0x2F5e (throughout), Sports Oracle 0xb211
#   MOOv2  0x2C03...58B1 : v4 0x6507 (from 2025-08-01, block 74,677,419)
# Link (keccak256 of the request's ancillaryData = "anc_hash"):
#   v2 / v3 / v4  : anc_hash == Gamma questionID
#   NegRisk       : anc_hash == Gamma negRiskRequestID  ('' rather than null for non-negRisk markets)
#   Sports Oracle : anc_hash == Gamma gameId (one request per game, shared by all its markets)
#   v1            : questionID = topics[3] of the adapter event in the same tx as the OO RequestPrice;
#                   events are linked by (anc_hash, request timestamp)
# Timing facts (verified on samples):
#   - proposal -> settle ~ liveness (2h; 1h for some v3/v4 markets)
#   - Gamma closedTime = CTF ConditionResolution (payout report), not OO Settle. NegRisk adds a 1h delay.
#   - after a dispute the adapter re-requests (new request timestamp); the disputed round later settles
#     via the DVM (price int256.min) and is ignored -> resolution comes from the FINAL round.
# =============================================================================
import os, sys, gzip, json, glob, time, argparse
import pandas as pd
import requests
from eth_utils import keccak

URL = 'https://api.etherscan.io/v2/api'
SPORTS = '0xb21182d0494521cf45dbbeebb5a3acaab6d22093'
V1 = '0xcb1822859cef82cd2eb4e6276c7916e692995130'
ORACLES = {   # name: (address, first block to scan, last-block cap or None)
    'OOv1':  ('0xbb1a8db2d4350976a11cdfa60a1d43f97710da49', 22_531_719, 65_491_436),   # 2021-12-15 .. 2024-12-15
    'OOv2':  ('0xee3afe347d5c74317041e2618c49534daf887c24', 29_786_052, None),
    'MOOv2': ('0x2c0367a9db231ddebd88a94b4f6461a6e47c58b1', 74_677_419, None),
}
TOPIC0 = {
    '0xf1679315ff325c257a944e0ca1bfe7b26616039e9511f9610d4ba3eca851027b': 'RequestPrice',
    '0x6e51dd00371aabffa82cd401592f76ed51e98a9ea4b58751c70463a2c78b5ca1': 'ProposePrice',
    '0x5165909c3d1c01c5d1e121ac6f6d01dda1ba24bc9e1f975b5a375339c15be7f3': 'DisputePrice',
    '0x3f384afb4bd9f0aef0298c80399950011420eb33b0e1a750b20966270247b9a0': 'Settle',
}
V1_REQUEST_TOPIC0 = '0x6010c537'   # v1 adapter event emitted with each OO request; topics[3] = questionID


def read_key():
    k = os.environ.get('ETHERSCAN_API_KEY')
    if not k and os.name == 'nt':
        import winreg
        with winreg.OpenKey(winreg.HKEY_CURRENT_USER, 'Environment') as h:
            k = winreg.QueryValueEx(h, 'ETHERSCAN_API_KEY')[0]
    return k

KEY = read_key()


# ---------------------------------------------------------------- etherscan ---
def api(params):
    params = dict(params, chainid=137, apikey=KEY)
    for attempt in range(30):
        try:
            r = requests.get(URL, params=params, timeout=60).json()
        except Exception:
            time.sleep(min(60, 2 * (attempt + 1))); continue
        if r.get('status') == '1' or params.get('module') == 'proxy':
            return r['result']
        if r.get('message') == 'No records found':
            return []
        time.sleep(min(60, 2 * (attempt + 1)))       # rate limit / transient error
    raise RuntimeError(f'Etherscan call failed: {params.get("action")} {r}')


def block_at(ts):
    return int(api(dict(module='block', action='getblocknobytime', timestamp=int(ts), closest='before')))


def get_logs(address, a, b, page=1):
    return api(dict(module='logs', action='getLogs', address=address, fromBlock=a, toBlock=b, page=page, offset=1000))


def download(address, name, start_block, end_block, parts_dir, decode, step=20_000, part_size=50_000):
    """Resumable download: adaptive block windows (halved when a call hits the 1000-log cap), rows decoded
    on the fly, a parquet part written every `part_size` rows, `state.json` stores the next block."""
    os.makedirs(parts_dir, exist_ok=True)
    state = os.path.join(parts_dir, 'state.json')
    a = json.load(open(state))['next_block'] if os.path.exists(state) else start_block
    part = len(glob.glob(os.path.join(parts_dir, 'part_*.parquet')))
    rows, w = [], step

    def flush(next_block):
        nonlocal rows, part
        if rows:
            pd.DataFrame(rows).to_parquet(os.path.join(parts_dir, f'part_{part:05d}.parquet'), index=False)
            part += 1; rows = []
        json.dump({'next_block': next_block}, open(state, 'w'))

    while a <= end_block:
        b = min(a + w - 1, end_block)
        logs = get_logs(address, a, b)
        if len(logs) >= 1000 and b > a:                # truncated -> shrink window
            w = max(1, w // 2); continue
        if len(logs) >= 1000:                           # one block with >1000 logs: page through it
            page = 2
            while True:
                more = get_logs(address, a, a, page); logs += more
                if len(more) < 1000: break
                page += 1
        rows += [r for r in map(decode, logs) if r is not None]
        a = b + 1
        if len(logs) < 250: w = min(w * 2, 2_000_000)  # sparse -> widen
        time.sleep(0.22)                                # free tier: 5 calls/s
        if len(rows) >= part_size:
            flush(a); print(f'{name}: next block {a:,}, parts {part}', flush=True)
    flush(a)


def read_parts(parts_dir):
    files = sorted(glob.glob(os.path.join(parts_dir, 'part_*.parquet')))
    return pd.concat([pd.read_parquet(f) for f in files], ignore_index=True) if files else pd.DataFrame()


# ------------------------------------------------------------------ decode ---
def _uint(d, i): return int.from_bytes(d[32 * i:32 * (i + 1)], 'big')
def _int(d, i):  return int.from_bytes(d[32 * i:32 * (i + 1)], 'big', signed=True)
def _addr(w):    return '0x' + w[-20:].hex()


def oo_decoder(oracle):
    """RequestPrice(requester*, identifier, timestamp, ancillaryData, currency, reward, finalFee)
       ProposePrice(requester*, proposer*, identifier, timestamp, ancillaryData, proposedPrice, expirationTimestamp, currency)
       DisputePrice(requester*, proposer*, disputer*, identifier, timestamp, ancillaryData, proposedPrice)
       Settle      (requester*, proposer*, disputer*, identifier, timestamp, ancillaryData, price, payout)"""
    def decode(lg):
        ev = TOPIC0.get(lg['topics'][0].lower())
        if ev is None:
            return None                                 # other events (MOOv2 admin, etc.)
        t = [bytes.fromhex(x[2:]) for x in lg['topics']]
        d = bytes.fromhex(lg['data'][2:])
        off = _uint(d, 2)                               # ancillaryData = 3rd data slot in all four events
        anc = d[off + 32: off + 32 + int.from_bytes(d[off:off + 32], 'big')]
        row = dict(oracle=oracle, event=ev, requester=_addr(t[1]),
                   proposer=_addr(t[2]) if len(t) > 2 else None, disputer=_addr(t[3]) if len(t) > 3 else None,
                   request_ts=_uint(d, 1), anc_hash='0x' + keccak(anc).hex(), price=None, expiration_ts=None,
                   block=int(lg['blockNumber'], 16), block_ts=int(lg['timeStamp'], 16),
                   tx_hash=lg['transactionHash'].lower(),
                   log_index=int(lg['logIndex'], 16) if lg['logIndex'] not in ('0x', '') else 0)
        if ev != 'RequestPrice':
            row['price'] = _int(d, 3) / 1e18            # 1 = p2 (first outcome), 0 = p1, 0.5 = 50-50; int256.min = ignore
        if ev == 'ProposePrice':
            row['expiration_ts'] = _uint(d, 4)          # proposal time + liveness
        return row
    return decode


def v1_adapter_decoder(lg):
    if lg['topics'][0].lower().startswith(V1_REQUEST_TOPIC0) and len(lg['topics']) > 3:
        return dict(tx_hash=lg['transactionHash'].lower(), questionID=lg['topics'][3].lower())
    return None


# --------------------------------------------------------------- aggregate ---
def market_level(ev, mk):
    """ev: decoded OO events keyed by `anc_hash`; mk: markets with `uma_key`."""
    ev = ev[ev['anc_hash'].isin(set(mk['uma_key'].dropna()))].copy()
    for c in ['block_ts', 'expiration_ts']:     # to_numeric: concatenated parts can leave object dtype
        ev[c.replace('_ts', '_time')] = pd.to_datetime(pd.to_numeric(ev[c], errors='coerce'), unit='s', utc=True)
    ev = ev.sort_values(['anc_hash', 'block', 'log_index'])
    ev['final_round'] = ev['request_ts'] == ev.groupby('anc_hash')['request_ts'].transform('max')
    req, pro, dis = (ev[ev.event == e] for e in ['RequestPrice', 'ProposePrice', 'DisputePrice'])
    fpro = pro[pro.final_round]
    stl = ev[(ev.event == 'Settle') & ev.final_round]
    g = lambda df, col, how: getattr(df.groupby('anc_hash')[col], how)()
    out = pd.DataFrame({
        'n_rounds':             ev.groupby('anc_hash')['request_ts'].nunique(),
        'n_requests':           req.groupby('anc_hash').size(),
        'request_time':         pd.to_datetime(pd.to_numeric(g(pro, 'request_ts', 'first')), unit='s', utc=True),
        'n_proposals':          pro.groupby('anc_hash').size(),
        'first_proposal_time':  g(pro, 'block_time', 'first'),
        'first_proposer':       g(pro, 'proposer', 'first'),
        'first_proposed_price': g(pro, 'price', 'first'),
        'first_liveness_end':   g(pro, 'expiration_time', 'first'),
        'final_proposal_time':  g(fpro, 'block_time', 'last'),
        'final_proposed_price': g(fpro, 'price', 'last'),
        'final_liveness_end':   g(fpro, 'expiration_time', 'last'),     # outcome effectively known (if undisputed)
        'n_disputes':           dis.groupby('anc_hash').size(),
        'first_dispute_time':   g(dis, 'block_time', 'first'),
        'last_dispute_time':    g(dis, 'block_time', 'last'),
        'settle_time':          g(stl, 'block_time', 'last'),          # final-round OO settlement
        'settled_price':        g(stl, 'price', 'last'),               # sports oracle: packed scores, not 0/1
    })
    out['n_disputes'] = out['n_disputes'].fillna(0)
    out['disputed'] = out['n_disputes'] > 0
    um = mk.merge(out, left_on='uma_key', right_index=True, how='left')
    um['disputed'] = um['disputed'].astype('boolean')                  # <NA>: no UMA events
    um['n_disputes'] = um['n_disputes'].astype('Int64')
    return um


def market_keys(path_jsonl):
    keep = ['id', 'conditionId', 'question', 'questionID', 'negRiskRequestID', 'gameId', 'negRisk',
            'resolvedBy', 'closedTime', 'outcomePrices', 'umaResolutionStatuses']
    rows = []
    with gzip.open(path_jsonl, 'rt', encoding='utf-8') as f:
        for line in f:
            d = json.loads(line); rows.append({k: d.get(k) for k in keep})
    mk = pd.DataFrame(rows)
    nrr = mk['negRiskRequestID'].replace('', None)
    mk['uma_key'] = nrr.where(nrr.notna(), mk['questionID']).str.lower()
    sp = mk['resolvedBy'].str.lower().eq(SPORTS)
    mk.loc[sp, 'uma_key'] = mk.loc[sp, 'gameId'].astype(str).str.lower()
    mk['closedTime'] = pd.to_datetime(mk['closedTime'], utc=True, format='mixed')
    return mk


# --------------------------------------------------------------------- run ---
if __name__ == '__main__':
    ap = argparse.ArgumentParser()
    ap.add_argument('jsonl'); ap.add_argument('out_dir')
    ap.add_argument('--end', help='last date to download (YYYY-MM-DD), default: today')
    ap.add_argument('--start-block', type=int, help='override first block (testing)')
    args = ap.parse_args()
    os.makedirs(args.out_dir, exist_ok=True)

    # 1) market keys first (small; read before large frames are in memory)
    mk = market_keys(args.jsonl)
    print('markets:', len(mk), flush=True)

    # 2) download: OO events for all three oracles, plus v1-adapter link events
    end_block = block_at(pd.Timestamp(args.end, tz='UTC').timestamp()) if args.end \
        else int(api(dict(module='proxy', action='eth_blockNumber')), 16)
    for name, (addr, b0, cap) in ORACLES.items():
        b0 = max(b0, args.start_block or 0)
        b1 = min(end_block, cap) if cap else end_block
        if b0 <= b1:
            download(addr, name, b0, b1, os.path.join(args.out_dir, f'parts_{name}'), oo_decoder(name))
    b0, cap = max(ORACLES['OOv1'][1], args.start_block or 0), ORACLES['OOv1'][2]
    if b0 <= min(end_block, cap):
        download(V1, 'v1link', b0, min(end_block, cap), os.path.join(args.out_dir, 'parts_v1link'), v1_adapter_decoder)

    # 3) events table; v1 events re-keyed to questionID via (anc_hash, request_ts) of the request tx
    ev = pd.concat([read_parts(os.path.join(args.out_dir, f'parts_{n}')) for n in ORACLES], ignore_index=True)
    ev = ev.drop_duplicates(['oracle', 'tx_hash', 'log_index'])
    ev['link_key'] = ev['anc_hash']
    v1m = (ev['oracle'] == 'OOv1') & (ev['requester'] == V1)
    link = read_parts(os.path.join(args.out_dir, 'parts_v1link'))
    if v1m.any() and len(link):
        req = ev[v1m & (ev.event == 'RequestPrice')][['tx_hash', 'anc_hash', 'request_ts']]
        k = req.merge(link.drop_duplicates(), on='tx_hash')[['anc_hash', 'request_ts', 'questionID']].drop_duplicates()
        v1ev = ev[v1m].drop(columns='link_key').merge(k, on=['anc_hash', 'request_ts'], how='left')
        ev = pd.concat([ev[~v1m], v1ev.rename(columns={'questionID': 'link_key'})], ignore_index=True)
    ev = ev[(ev.oracle != 'OOv1') | (ev.requester == V1)]          # OOv1: keep Polymarket v1 requests only
    ev.to_parquet(os.path.join(args.out_dir, 'uma_oracle_events.parquet'), index=False)
    print(ev.groupby(['oracle', 'event']).size().unstack(), flush=True)

    # 4) market-level table
    um = market_level(ev.drop(columns='anc_hash').rename(columns={'link_key': 'anc_hash'}), mk)
    tag = os.path.basename(args.jsonl).replace('polymarket_markets_', '').split('.')[0]
    um.to_parquet(os.path.join(args.out_dir, f'polymarket_markets_uma_{tag}.parquet'), index=False)
    um['has_uma'] = um['first_proposal_time'].notna()
    print(um.groupby(um['resolvedBy'].fillna('None (Chainlink)'))['has_uma']
            .agg(['size', 'sum', 'mean']).sort_values('size', ascending=False), flush=True)
