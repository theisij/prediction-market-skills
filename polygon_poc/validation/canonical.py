"""Canonical-chain checks against sources other than the local node and the snapshot provider.

    python canonical.py --headers DIR/headers.parquet --start-block A --end-block B > canonical.json

Needs pycryptodome. Two checks, each PASS, FAIL or NOT VERIFIED (source unreachable):
- external_rpc: for a seeded sample of blocks (first and last included), block hash and
  receiptsRoot from two independent public Polygon RPCs (not PublicNode) equal the local headers.
- ethereum_checkpoints: Polygon validators commit every block range to Ethereum in checkpoints;
  the RootChain contract stores each checkpoint's start, end and Merkle root of
  keccak(number, timestamp, transactionsRoot, receiptsRoot) over its blocks (Bor
  consensus/bor/api.go GetRootHash). Every checkpoint overlapping [A, B] is read from two Ethereum
  RPCs, and its root is recomputed from the local headers, both here and with the node's
  bor_getRootHash. A match proves the local headers of the whole week, receiptsRoot included,
  are the ones the validator set signed, independently of the snapshot.
"""

import argparse
import json
import os
import random
import sys
import time
from concurrent.futures import ThreadPoolExecutor

import polars as pl
from chain import keccak256

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "collector"))
from rpc import RPC  # noqa: E402

POLYGON_RPCS = ["https://polygon.drpc.org", "https://polygon.gateway.tenderly.co"]
# tried in order until two serve every checkpoint (1rpc.io hit its free-tier cap mid-run)
ETH_RPCS = [
    "https://eth.drpc.org",
    "https://eth-mainnet.public.blastapi.io",
    "https://1rpc.io/eth",
    "https://ethereum.publicnode.com",
]
# RootChainProxy on Ethereum mainnet (docs.polygon.technology, "Contract addresses").
ROOT_CHAIN = "0x86E4Dc95c7FBdBf52e33D563BbDB00823894C287"
CHECKPOINT_STEP = 10_000  # header block ids advance by 10,000 per checkpoint


def retry_call(rpc: RPC, method: str, params: list, tries: int = 6) -> object:
    """Call with exponential backoff (public endpoints rate-limit)."""
    for i in range(tries):
        try:
            return rpc.call(method, params)
        except Exception:  # noqa: BLE001 - rate limits and transport errors are retried
            if i == tries - 1:
                raise
            time.sleep(2**i)
    raise AssertionError


def external_rpc(heads: pl.DataFrame, a: int, b: int, n: int, seed: int) -> dict:
    """Compare block hash and receiptsRoot of sampled blocks with two public Polygon RPCs."""
    local = {r[0]: (r[1], r[2]) for r in heads.select("number", "hash", "receiptsRoot").iter_rows()}
    blocks = sorted(set(random.Random(seed).sample(range(a + 1, b), n - 2)) | {a, b})
    out: dict = {"blocks_sampled": len(blocks), "seed": seed, "sources": {}}
    for url in POLYGON_RPCS:
        rpc = RPC(url, timeout=30)

        def one(k: int, rpc: RPC = rpc) -> tuple[int, object]:
            """Header of block k from the remote, or the error."""
            try:
                h = retry_call(rpc, "eth_getBlockByNumber", [hex(k), False])
                return k, (h["hash"], h["receiptsRoot"])
            except Exception as e:  # noqa: BLE001
                return k, repr(e)

        with ThreadPoolExecutor(4) as ex:
            res = dict(ex.map(one, blocks))
        errors = [k for k, v in res.items() if isinstance(v, str)]
        diff = [k for k, v in res.items() if not isinstance(v, str) and v != local[k]]
        out["sources"][url] = {
            "compared": len(blocks) - len(errors),
            "mismatches": diff[:50],
            "errors": len(errors),
        }
    srcs = out["sources"].values()
    if any(s["mismatches"] for s in srcs):
        out["status"] = "FAIL"
    elif all(s["compared"] == len(blocks) for s in srcs):
        out["status"] = "PASS"
    else:
        out["status"] = "NOT VERIFIED"
    out["pass"] = out["status"] == "PASS"
    return out


def selector(sig: str) -> str:
    """4-byte function selector."""
    return "0x" + keccak256(sig.encode()).hex()[:8]


def header_block(rpc: RPC, cid: int) -> tuple[str, int, int]:
    """(root, start, end) of RootChain.headerBlocks(cid)."""
    data = selector("headerBlocks(uint256)") + f"{cid:064x}"
    r = retry_call(rpc, "eth_call", [{"to": ROOT_CHAIN, "data": data}, "latest"])
    w = [r[2 + 64 * i : 2 + 64 * (i + 1)] for i in range(3)]
    return "0x" + w[0], int(w[1], 16), int(w[2], 16)


def merkle_root(heads: pl.DataFrame) -> str:
    """Bor's checkpoint root: keccak leaves of (number, time, txRoot, receiptsRoot), zero-padded
    to a power of two, paired with keccak(left || right) and no sorting."""
    leaves = [
        keccak256(
            n.to_bytes(32, "big") + t.to_bytes(32, "big")
            + bytes.fromhex(tx[2:]) + bytes.fromhex(rc[2:])
        )
        for n, t, tx, rc in heads.select(
            "number", "timestamp", "transactionsRoot", "receiptsRoot"
        ).iter_rows()
    ]  # fmt: skip
    size = 1 << (len(leaves) - 1).bit_length()
    level = leaves + [bytes(32)] * (size - len(leaves))
    while len(level) > 1:
        level = [keccak256(level[i] + level[i + 1]) for i in range(0, len(level), 2)]
    return "0x" + level[0].hex()


def local_headers(local: RPC, a: int, b: int) -> pl.DataFrame:
    """Headers [a, b] from the local node (for checkpoint parts outside the stored week)."""
    rows = []
    for s in range(a, b + 1, 100):
        heads = local.batch(
            [("eth_getBlockByNumber", [hex(n), False]) for n in range(s, min(s + 99, b) + 1)]
        )
        rows += [
            {k: h[k] for k in ["number", "timestamp", "transactionsRoot", "receiptsRoot"]}
            for h in heads
        ]
    return pl.DataFrame(rows).with_columns(
        pl.col("number", "timestamp").str.slice(2).str.to_integer(base=16)
    )


def first_answering(eths: list[RPC]) -> tuple[RPC, int]:
    """The first Ethereum RPC that answers RootChain.currentHeaderBlock(), and its answer."""
    call = [{"to": ROOT_CHAIN, "data": selector("currentHeaderBlock()")}, "latest"]
    for e in eths:
        try:
            return e, int(retry_call(e, "eth_call", call, tries=3), 16)
        except Exception as err:  # noqa: BLE001 - try the next source
            print(f"{e.url}: {err!r}", file=sys.stderr)
    raise RuntimeError("no Ethereum RPC answered")


def ethereum_checkpoints(heads: pl.DataFrame, a: int, b: int, local_url: str) -> dict:
    """Verify every checkpoint overlapping [a, b] against roots recomputed from local headers."""
    eths = [RPC(u, timeout=30) for u in ETH_RPCS]
    local = RPC(local_url, timeout=600)
    first, cur = first_answering(eths)

    def first_ending_at(block: int) -> int:
        """Smallest checkpoint id whose end block is >= block."""
        lo, hi = 1, cur // CHECKPOINT_STEP
        while lo < hi:
            mid = (lo + hi) // 2
            if header_block(first, mid * CHECKPOINT_STEP)[2] >= block:
                hi = mid
            else:
                lo = mid + 1
        return lo

    ids = list(range(first_ending_at(a), first_ending_at(b) + 1))
    got, used = [], []  # every checkpoint from the first two Ethereum RPCs that serve them all
    with ThreadPoolExecutor(4) as ex:
        for e in eths:
            try:
                got.append(list(ex.map(lambda i, e=e: header_block(e, i * CHECKPOINT_STEP), ids)))
                used.append(e.url)
            except Exception as err:  # noqa: BLE001 - free tiers run out; try the next source
                print(f"{e.url}: {err!r}", file=sys.stderr)
            if len(got) == 2:
                break
    if len(got) < 2:
        return {
            "pass": False,
            "status": "NOT VERIFIED",
            "ethereum_rpcs": used,
            "checkpoints": len(ids),
        }
    cps = [
        {"id": i, "start": s, "end": e, "root": r} for i, (r, s, e) in zip(ids, got[0], strict=True)
    ]
    second = dict(zip(ids, got[1], strict=True))
    lo_b, hi_b = cps[0]["start"], cps[-1]["end"]
    extra = [local_headers(local, x, y) for x, y in [(lo_b, a - 1), (b + 1, hi_b)] if x <= y]
    allh = pl.concat(
        [*extra, heads.select("number", "timestamp", "transactionsRoot", "receiptsRoot")]
    ).sort("number")
    fails, sources_disagree, contiguous = [], [], True
    for i, c in enumerate(cps):
        if second[c["id"]] != (c["root"], c["start"], c["end"]):
            sources_disagree.append(c["id"])
        if i and c["start"] != cps[i - 1]["end"] + 1:
            contiguous = False
        mine = merkle_root(allh.filter(pl.col("number").is_between(c["start"], c["end"])))
        bor = "0x" + retry_call(local, "bor_getRootHash", [c["start"], c["end"]])
        c["python_root_match"], c["bor_root_match"] = mine == c["root"], bor == c["root"]
        if not (c["python_root_match"] and c["bor_root_match"]):
            fails.append(c["id"])
    covered = cps[0]["start"] <= a and cps[-1]["end"] >= b and contiguous
    ok = covered and not fails and not sources_disagree
    return {
        "pass": ok,
        "status": "PASS" if ok else "FAIL",
        "root_chain": ROOT_CHAIN,
        "ethereum_rpcs": used,
        "checkpoints": len(cps),
        "first": cps[0],
        "last": cps[-1],
        "blocks_committed": cps[-1]["end"] - cps[0]["start"] + 1,
        "week_fully_covered": covered,
        "root_mismatches": fails,
        "ethereum_sources_disagree": sources_disagree,
    }


def main() -> None:
    """Run the canonical-chain checks and print them as JSON."""
    p = argparse.ArgumentParser()
    p.add_argument("--headers", required=True)
    p.add_argument("--start-block", type=int, required=True)
    p.add_argument("--end-block", type=int, required=True)
    p.add_argument("--rpc", default="http://127.0.0.1:8545")
    p.add_argument("--samples", type=int, default=1000)
    p.add_argument("--seed", type=int, default=20260713)
    a = p.parse_args()
    heads = pl.read_parquet(a.headers)
    checks = {
        "external_rpc": lambda: external_rpc(heads, a.start_block, a.end_block, a.samples, a.seed),
        "ethereum_checkpoints": lambda: ethereum_checkpoints(
            heads, a.start_block, a.end_block, a.rpc
        ),
    }
    out = {}
    for name, check in checks.items():
        try:
            out[name] = check()
        except Exception as e:  # noqa: BLE001 - a source failing must not lose the other check
            out[name] = {"pass": False, "status": "NOT VERIFIED", "error": repr(e)}
    out["all_pass"] = all(v["pass"] for v in out.values())
    print(json.dumps(out, indent=1))


if __name__ == "__main__":
    main()
