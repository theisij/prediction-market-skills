"""Tests of deep.canonical: checkpoint roots of real headers, and the check against fake public
Polygon and Ethereum RPCs and a fake node."""

import json
from pathlib import Path
from typing import Any

import polars as pl
import pytest

from pmskills.paths import DataPaths
from pmskills.validate import canonical
from tests.unit.test_validate_raw import unit

FIXTURES = Path(__file__).parents[1] / "fixtures"
# Root that RootChain on Ethereum stores for checkpoint 106,560 (blocks 90,130,342 to 90,130,597).
CHECKPOINT_ROOT = "0x6522f9b5dc234c597e50b665f6090615010159e835f4bb2e9df778d01a6b7a3a"
MONTH = "2026-05"
SCOPE = f"trades_v2/{MONTH}"
STEP = canonical.CHECKPOINT_STEP


def header(n: int) -> dict:
    """The fake chain's header of block n."""
    return {"number": hex(n), "hash": f"0x{n:064x}", "timestamp": hex(1000 + n),
            "transactionsRoot": f"0x{n + 1:064x}", "receiptsRoot": f"0x{n + 2:064x}"}  # fmt: skip


def span(k: int) -> tuple[int, int]:
    """The blocks of the fake chain's checkpoint k (id k * CHECKPOINT_STEP): 10 from 10 (k - 1)."""
    return 10 * (k - 1), 10 * k - 1


def root(k: int) -> str:
    """The checkpoint root of the fake chain's checkpoint k."""
    a, b = span(k)
    return canonical.merkle_root(canonical.local_root_rows(Node(), a, b))


class Node:
    """The local node: headers and bor_getRootHash."""

    def call(self, method: str, params: list) -> Any:
        """Serve a header or a checkpoint root."""
        if method == "bor_getRootHash":
            return root((params[0] // 10) + 1)[2:]
        return header(int(params[0], 16))

    def batch(self, calls: list[tuple[str, list]]) -> list[Any]:
        """Serve several calls."""
        return [self.call(m, p) for m, p in calls]


class Public:
    """A public RPC: Polygon blocks (with `wrong` blocks of another hash) and RootChain's
    checkpoints up to `current` (`current` * CHECKPOINT_STEP, the newest); `down` fails every
    call."""

    current = 30

    def __init__(self, url: str, wrong: tuple[int, ...] = (), down: bool = False) -> None:
        """A source at `url`."""
        self.url, self.wrong, self.down = url, wrong, down

    def call(self, method: str, params: list) -> Any:
        """Serve eth_getBlockByNumber or eth_call."""
        if self.down:
            raise RuntimeError("rate limited")
        if method == "eth_getBlockByNumber":
            n = int(params[0], 16)
            return header(n) | ({"hash": "0x" + "ee" * 32} if n in self.wrong else {})
        data = params[0]["data"]
        if data == canonical.selector("currentHeaderBlock()"):
            return hex(self.current * STEP)
        k = int(data[10:], 16) // STEP
        a, b = span(k)
        return "0x" + root(k)[2:] + f"{a:064x}{b:064x}"


@pytest.fixture
def world(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> tuple[DataPaths, dict]:
    """A month folder of blocks 100-159 and the sources, by URL, that the check reads."""
    pytest.importorskip("Crypto")  # the deep extra
    paths = DataPaths(tmp_path)
    unit(paths.raw_dir / SCOPE, 100, 159, [])
    sources = {u: Public(u) for u in canonical.POLYGON_RPCS + canonical.ETH_RPCS}
    monkeypatch.setattr(canonical, "RPC", lambda url, timeout=30: sources[url])
    monkeypatch.setattr(canonical, "node", Node)
    monkeypatch.setattr(canonical, "PUBLIC_INTERVAL", 0)
    monkeypatch.setattr(canonical.time, "sleep", lambda s: None)
    return paths, sources


@pytest.mark.unit
def test_merkle_root_matches_ethereum_checkpoint() -> None:
    """Real headers of a checkpoint give the root RootChain stores for it."""
    pytest.importorskip("Crypto")  # the deep extra
    heads = pl.DataFrame(json.loads((FIXTURES / "checkpoint_106560_headers.json").read_text()))
    assert heads.height == 90130597 - 90130342 + 1
    assert canonical.merkle_root(heads) == CHECKPOINT_ROOT


@pytest.mark.unit
def test_canonical_blocks_pass(world: tuple[DataPaths, dict]) -> None:
    """Blocks whose hashes the public RPCs and the checkpoints confirm pass; the checkpoints of
    the first and last blocks are among those read."""
    paths, _ = world
    out = canonical.check_canonical(paths, MONTH)
    assert out.ok, out.detail
    ids = out.observed["ethereum_checkpoints"]["checkpoints"]
    assert ids[0] == 11 and ids[-1] == 16 and len(ids) == canonical.CHECKPOINTS
    assert out.observed["external_rpc"]["blocks"] == canonical.EXTERNAL_BLOCKS


@pytest.mark.unit
def test_a_block_off_the_chain_fails_and_a_source_down_is_not_verified(
    world: tuple[DataPaths, dict],
) -> None:
    """A block hash a public RPC disagrees with fails; a public RPC that does not answer leaves the
    check not verified, a failure a later run checks again."""
    paths, sources = world
    sources[canonical.POLYGON_RPCS[0]].wrong = (100,)
    out = canonical.check_canonical(paths, MONTH)
    assert not out.ok and out.observed["external_rpc"]["status"] == "FAIL"
    sources[canonical.POLYGON_RPCS[0]].wrong = ()
    sources[canonical.POLYGON_RPCS[1]].down = True
    out = canonical.check_canonical(paths, MONTH)
    assert not out.ok and "external_rpc NOT VERIFIED" in out.detail


@pytest.mark.unit
def test_checkpoints_need_two_ethereum_sources(world: tuple[DataPaths, dict]) -> None:
    """Ethereum RPCs that fail are skipped for the next; with fewer than two answering, the
    checkpoints are not verified."""
    paths, sources = world
    for u in canonical.ETH_RPCS[:2]:
        sources[u].down = True
    rpc, current = canonical.first_answering([sources[u] for u in canonical.ETH_RPCS])
    assert (rpc.url, current) == (canonical.ETH_RPCS[2], 30 * STEP)
    assert canonical.check_canonical(paths, MONTH).ok
    sources[canonical.ETH_RPCS[2]].down = True
    out = canonical.check_canonical(paths, MONTH)
    assert out.observed["ethereum_checkpoints"]["status"] == "NOT VERIFIED"
    with pytest.raises(RuntimeError):
        canonical.first_answering([sources[canonical.ETH_RPCS[0]]])


@pytest.mark.unit
def test_blocks_past_the_newest_checkpoint_pass_to_be_checked_again(
    world: tuple[DataPaths, dict], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Blocks past Ethereum's newest checkpoint are verified by the public RPCs only: the check
    passes, names them, and marks itself to be run again; with the whole range past it, the
    checkpoints are pending."""
    paths, _ = world
    monkeypatch.setattr(Public, "current", 14)  # the newest checkpoint ends at block 139
    out = canonical.check_canonical(paths, MONTH)
    assert out.ok and out.observed["recheck"]
    cps = out.observed["ethereum_checkpoints"]
    assert cps["not_checkpointed"] == [140, 159] and cps["checkpoints"][-1] == 14
    assert "blocks 140-159 not checkpointed yet" in out.detail
    monkeypatch.setattr(Public, "current", 9)
    out = canonical.check_canonical(paths, MONTH)
    assert out.ok and out.observed["recheck"]
    assert out.observed["ethereum_checkpoints"]["status"] == "PENDING"


@pytest.mark.unit
def test_first_ending_at_finds_the_checkpoint_of_a_block() -> None:
    """The binary search gives the first checkpoint whose end is at or after the block, and None
    for a block past the newest checkpoint."""
    block_of = lambda cid: ("", *span(cid // STEP))  # noqa: E731
    assert [canonical.first_ending_at(block_of, 30 * STEP, n) for n in (0, 9, 10, 155)] == [
        1, 1, 2, 16,
    ]  # fmt: skip
    assert canonical.first_ending_at(block_of, 30 * STEP, 300) is None  # past the newest
