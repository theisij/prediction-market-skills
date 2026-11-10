"""deep.canonical: a raw month's blocks (the union of its folders' ranges, `chain.month_grid`) are
on the canonical chain, checked against sources other than the node and its snapshot provider
(`pmskills validate --deep`).

- External RPCs: for EXTERNAL_BLOCKS blocks of the month's range (seeded by the scope; the first
  and last included), the block hash and receiptsRoot from two public Polygon RPCs equal the
  node's. With deep.blocks' parent links, the last block's hash fixes every header of the month.
- Ethereum checkpoints: Polygon's validators commit every block range to Ethereum; the RootChain
  contract stores each checkpoint's start, end and the Merkle root of keccak(number, timestamp,
  transactionsRoot, receiptsRoot) over its blocks (Bor consensus/bor/api.go GetRootHash). The
  checkpoints of the first and last blocks and CHECKPOINTS - 2 more of the range, read from two
  Ethereum RPCs, must equal the roots recomputed from the node's headers, here and with the node's
  bor_getRootHash. Blocks past Ethereum's newest checkpoint (the tail of the month being
  downloaded, or of a month that ended less than a checkpoint ago) are not checkpointed yet: the
  checkpoints verify the blocks up to it (PENDING when the whole range is past it), the external
  RPCs and the parent links the tail, and the PASS is marked `recheck`, so the next deep run checks
  the month again rather than keeping it; the gate (raw.deep) accepts it meanwhile, so the current
  month does not block the pipeline.

Public endpoints are called one at a time, PUBLIC_INTERVAL apart, about 60 calls a month. A
source that cannot be reached makes the check fail as not verified, so a later run tries again.
"""

import random
import time
from collections.abc import Callable
from typing import Any

import polars as pl

from pmskills.download.rpc import RPC
from pmskills.paths import DataPaths
from pmskills.validate.chain import SEED, header_map, headers, keccak256, month_grid, node
from pmskills.validate.core import Outcome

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
EXTERNAL_BLOCKS = 10
CHECKPOINTS = 4
PUBLIC_INTERVAL = 0.25  # seconds between two calls to public endpoints


def retry_call(rpc: RPC, method: str, params: list, tries: int = 6) -> Any:
    """Call a public endpoint PUBLIC_INTERVAL after the last, with exponential backoff, as public
    endpoints rate-limit."""
    for i in range(tries):
        time.sleep(PUBLIC_INTERVAL)
        try:
            return rpc.call(method, params)
        except Exception:  # noqa: BLE001 - rate limits and transport errors are retried
            if i == tries - 1:
                raise
            time.sleep(2**i)
    raise AssertionError


def external_rpc(local: dict[int, tuple[str, str]], urls: list[str]) -> dict:
    """Compare the block hash and receiptsRoot of the blocks in `local` with each RPC of `urls`:
    status PASS, FAIL (a mismatch) or NOT VERIFIED (a source did not answer every block)."""
    out: dict = {"blocks": len(local), "sources": {}}
    for url in urls:
        rpc, diff, errors = RPC(url, timeout=30), [], 0
        for n, mine in local.items():
            try:
                h = retry_call(rpc, "eth_getBlockByNumber", [hex(n), False])
            except Exception:  # noqa: BLE001 - counted; the check is then not verified
                errors += 1
                continue
            if (h["hash"], h["receiptsRoot"]) != mine:
                diff.append(n)
        out["sources"][url] = {"mismatches": diff, "errors": errors}
    sources = out["sources"].values()
    if any(s["mismatches"] for s in sources):
        out["status"] = "FAIL"
    else:
        out["status"] = "NOT VERIFIED" if any(s["errors"] for s in sources) else "PASS"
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


def first_answering(eths: list[RPC]) -> tuple[RPC, int]:
    """The first Ethereum RPC that answers RootChain.currentHeaderBlock(), and its answer."""
    call = [{"to": ROOT_CHAIN, "data": selector("currentHeaderBlock()")}, "latest"]
    for e in eths:
        try:
            return e, int(retry_call(e, "eth_call", call, tries=3), 16)
        except Exception:  # noqa: BLE001 - try the next source
            continue
    raise RuntimeError("no Ethereum RPC answered")


def first_ending_at(
    block_of: Callable[[int], tuple[str, int, int]], current: int, n: int
) -> int | None:
    """The smallest checkpoint id whose end block is at least n, by binary search over the ids up
    to `current`, or None when the newest ends before n (n is not checkpointed yet);
    `block_of(id)` reads a checkpoint."""
    lo, hi = 1, current // CHECKPOINT_STEP
    if block_of(hi * CHECKPOINT_STEP)[2] < n:
        return None
    while lo < hi:
        mid = (lo + hi) // 2
        if block_of(mid * CHECKPOINT_STEP)[2] >= n:
            hi = mid
        else:
            lo = mid + 1
    return lo


def local_root_rows(rpc: RPC, a: int, b: int) -> pl.DataFrame:
    """Number, timestamp, transactionsRoot and receiptsRoot of the node's blocks [a, b]."""
    rows = [
        {k: h[k] for k in ("number", "timestamp", "transactionsRoot", "receiptsRoot")}
        for h in headers(rpc, a, b)
    ]
    return pl.DataFrame(rows).with_columns(
        pl.col("number", "timestamp").str.slice(2).str.to_integer(base=16)
    )


def ethereum_checkpoints(a: int, b: int, rng: random.Random) -> dict:
    """Read the checkpoints of blocks a and b and CHECKPOINTS - 2 between them from two Ethereum
    RPCs, and compare their roots with those of the node's headers: status PASS, FAIL, NOT
    VERIFIED (fewer than two sources served them) or PENDING (no block of [a, b] is checkpointed
    yet). Blocks past the newest checkpoint are left out, as `not_checkpointed` [from, to]."""
    eths = [RPC(u, timeout=30) for u in ETH_RPCS]
    first, current = first_answering(eths)
    lo = first_ending_at(lambda i: header_block(first, i), current, a)
    if lo is None:
        return {"status": "PENDING", "not_checkpointed": [a, b]}
    hi = first_ending_at(lambda i: header_block(first, i), current, b)
    tail = {}
    if hi is None:
        hi = current // CHECKPOINT_STEP
        tail = {"not_checkpointed": [header_block(first, current)[2] + 1, b]}
    middle = list(range(lo + 1, hi))
    ids = sorted({lo, hi, *rng.sample(middle, min(len(middle), CHECKPOINTS - 2))})
    got, used = [], []
    for e in eths:
        try:
            got.append([header_block(e, i * CHECKPOINT_STEP) for i in ids])
            used.append(e.url)
        except Exception:  # noqa: BLE001 - free tiers run out; try the next source
            continue
        if len(got) == 2:
            break
    if len(got) < 2:
        return {"status": "NOT VERIFIED", "ethereum_rpcs": used, "checkpoints": ids}
    local = node()
    disagree, fails = [], []
    for i, one, two in zip(ids, *got, strict=True):
        root, start, end = one
        if one != two:
            disagree.append(i)
        mine = merkle_root(local_root_rows(local, start, end))
        bor = "0x" + local.call("bor_getRootHash", [start, end])
        if not mine == bor == root:
            fails.append(i)
    return {
        "status": "FAIL" if disagree or fails else "PASS",
        "ethereum_rpcs": used,
        "checkpoints": ids,
        "root_mismatches": fails,
        "sources_disagree": disagree,
        **tail,
    }


def check_canonical(paths: DataPaths, scope: str) -> Outcome:
    """deep.canonical on one month (`YYYY-MM`)."""
    r, _ = month_grid(paths, scope)
    a, b = r["first"], r["last"]
    rng = random.Random(f"{SEED} {scope}")
    blocks = sorted({a, b, *rng.sample(range(a, b + 1), min(EXTERNAL_BLOCKS - 2, b - a + 1))})
    local = {n: (h["hash"], h["receiptsRoot"]) for n, h in header_map(node(), blocks).items()}
    parts: dict[str, Callable[[], dict]] = {
        "external_rpc": lambda: external_rpc(local, POLYGON_RPCS),
        "ethereum_checkpoints": lambda: ethereum_checkpoints(a, b, rng),
    }
    observed = {}
    for name, part in parts.items():
        try:
            observed[name] = part()
        except Exception as e:  # noqa: BLE001 - a source failing must not lose the other part
            observed[name] = {"status": "NOT VERIFIED", "error": repr(e)}
    status = {name: o["status"] for name, o in observed.items()}
    detail = ", ".join(f"{name} {s}" for name, s in status.items())
    tail = observed["ethereum_checkpoints"].get("not_checkpointed")
    if status["external_rpc"] == "PASS" and status["ethereum_checkpoints"] in ("PASS", "PENDING"):
        if tail:
            observed["recheck"] = True
            detail += f"; blocks {tail[0]:,}-{tail[1]:,} not checkpointed yet, checked next run"
        return Outcome(True, f"blocks {a:,}-{b:,}: {detail}", observed)
    return Outcome(False, f"blocks {a:,}-{b:,}: {detail}", observed)
