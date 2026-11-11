"""Tests of the chain checks: receipt roots, blooms and log counts on a real block, and deep.blocks
and deep.receipts on a month against a fake node and freezer. They need the deep extra (uv sync
--extra deep), which CI installs."""

import gzip
import json
from pathlib import Path
from typing import Any

import polars as pl
import pytest

from pmskills.contracts import EXCHANGES_V1, EXCHANGES_V2, FEE_REFUNDED, ORDER_FILLED_V2
from pmskills.download.logs import RAW_SCHEMA, unit_name
from pmskills.paths import DataPaths
from pmskills.validate import chain
from tests.unit.test_validate_freezer import write_table
from tests.unit.test_validate_raw import log_at, unit

for _lib in ("Crypto", "rlp", "trie", "cramjam"):
    pytest.importorskip(_lib)

FIXTURES = Path(__file__).parents[1] / "fixtures"
CTF, NEGRISK = list(EXCHANGES_V1)
MONTH = "2024-01"
SCOPE = f"trades_v1/{MONTH}"


def block_hash(n: int) -> str:
    """The fake chain's hash of block n."""
    return f"0x{n:064x}"


def bloom_of(logs: list[dict]) -> str:
    """The logsBloom of `logs`: the bits of each one's contract and topics."""
    b = bytearray(256)
    for lg in logs:
        for item in [lg["address"], *lg["topics"]]:
            for x in chain.bloom_bits(bytes.fromhex(item[2:])):
                b[255 - x // 8] |= 1 << (x % 8)
    return "0x" + b.hex()


class FakeNode:
    """A node whose blocks hold `logs`, one receipt a block; `broken` blocks have a wrong
    parentHash, `no_bloom` blocks an empty logsBloom and `bad_root` blocks a wrong receiptsRoot."""

    def __init__(self, logs: list[dict], broken=(), no_bloom=(), bad_root=()) -> None:
        """Index the logs by block; count the headers served."""
        self.headers = 0
        self.logs: dict[int, list[dict]] = {}
        for lg in logs:
            self.logs.setdefault(int(lg["blockNumber"], 16), []).append(lg)
        self.broken, self.no_bloom, self.bad_root = broken, no_bloom, bad_root

    def receipts(self, n: int) -> list[dict]:
        """The receipts of block n."""
        logs = self.logs.get(n, [])
        return [{"status": "0x1", "cumulativeGasUsed": "0x5208", "logsBloom": bloom_of(logs),
                 "logs": logs, "type": "0x2"}]  # fmt: skip

    def call(self, method: str, params: list) -> Any:
        """Serve a header or a block's receipts."""
        n = int(params[0], 16)
        if method == "eth_getBlockReceipts":
            return self.receipts(n)
        if method == "debug_getRawReceipts":
            return ["0x" + chain.encode_receipt(r).hex() for r in self.receipts(n)]
        assert method == "eth_getHeaderByNumber"
        self.headers += 1
        return {
            "number": hex(n), "hash": block_hash(n), "timestamp": hex(n),
            "parentHash": block_hash(n - (2 if n in self.broken else 1)),
            "logsBloom": bloom_of([] if n in self.no_bloom else self.logs.get(n, [])),
            "receiptsRoot": "0x" + "00" * 32 if n in self.bad_root
            else chain.receipts_root(self.receipts(n)),
            "transactionsRoot": "0x" + "00" * 32,
        }  # fmt: skip

    def batch(self, calls: list[tuple[str, list]]) -> list[Any]:
        """Serve several calls."""
        return [self.call(m, p) for m, p in calls]


class ChainNode(FakeNode):
    """A FakeNode whose blocks first..last are a chain of RLP headers, each block's hash the
    Keccak of its header, as in the freezer (`items`)."""

    def __init__(self, logs: list[dict], first: int, last: int) -> None:
        """Build the headers of the blocks holding `logs`."""
        import rlp

        super().__init__(logs)
        self.items: dict[int, bytes] = {}
        self.hashes: dict[int, str] = {}
        parent = bytes(32)
        for n in range(first, last + 1):
            bloom = bytes.fromhex(bloom_of(self.logs.get(n, []))[2:])
            # parentHash, then logsBloom (6), number (8) and timestamp (11)
            self.items[n] = rlp.encode([parent, *[b""] * 5, bloom, b"", n, b"", b"", n])
            parent = chain.keccak256(self.items[n])
            self.hashes[n] = "0x" + parent.hex()

    def call(self, method: str, params: list) -> Any:
        """Serve a header of the chain, or a block's receipts."""
        n = int(params[0], 16)
        if method != "eth_getHeaderByNumber":
            return super().call(method, params)
        self.headers += 1
        return {"number": hex(n), "hash": self.hashes[n], "timestamp": hex(n),
                "parentHash": "0x" + self.items[n][4:36].hex(),
                "logsBloom": bloom_of(self.logs.get(n, []))}  # fmt: skip


def storage(receipts: list[dict]) -> bytes:
    """The freezer's encoding of a block's receipts: rlp([[status, cumulativeGas, logs], ...])."""
    import rlp

    return rlp.encode([
        [b"\x01", int(r["cumulativeGasUsed"], 16),
         [[bytes.fromhex(lg["address"][2:]), [bytes.fromhex(t[2:]) for t in lg["topics"]],
           bytes.fromhex(lg["data"][2:])] for lg in r["logs"]]]
        for r in receipts
    ])  # fmt: skip


def fill(n: int, i: int = 0) -> dict:
    """An exchange V1 fill of block n with log index i, every field hex as on chain."""
    lg = log_at(n, i)
    return lg | {
        "blockHash": block_hash(n),
        "topics": [lg["topics"][0], "0x" + "11" * 32, *lg["topics"][2:]],
    }


def fills() -> list[dict]:
    """Three exchange V1 fills: two in block 101, one in block 115."""
    return [fill(101), fill(101, 1), fill(115)]


@pytest.fixture
def paths(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> DataPaths:
    """A month folder of two 10-block units from block 100 holding `fills`, and a node with
    them."""
    paths = DataPaths(tmp_path)
    d = paths.raw_dir / SCOPE
    logs = fills()
    unit(d, 100, 109, logs[:2])
    unit(d, 110, 119, logs[2:])
    node = FakeNode(logs)
    monkeypatch.setattr(chain, "node", lambda: node)
    monkeypatch.setattr(chain, "POLYGON_FREEZER", tmp_path / "no-freezer")
    return paths


@pytest.fixture(scope="module")
def block() -> dict:
    """One real block of 2026-07: its receipts (typed and state-sync), receiptsRoot, logsBloom."""
    with gzip.open(FIXTURES / "block_receipts.json.gz", "rt") as f:
        return json.load(f)


@pytest.mark.unit
def test_receipts_root_matches_header(block: dict) -> None:
    """The receipts of a real block give its receiptsRoot; a changed log does not."""
    assert {r["type"] for r in block["receipts"]} >= {"0x2", "0x7f"}
    assert chain.receipts_root(block["receipts"]) == block["receiptsRoot"]
    rc = json.loads(json.dumps(block["receipts"]))
    lg = next(lg for r in rc for lg in r["logs"] if lg["address"] in EXCHANGES_V2)
    lg["data"] = lg["data"][:-1] + ("0" if lg["data"][-1] != "0" else "1")
    assert chain.receipts_root(rc) != block["receiptsRoot"]


@pytest.mark.unit
def test_bloom_has_the_block_exchange_logs(block: dict) -> None:
    """A real block's logsBloom has the key of each exchange with a fill in it; an empty bloom
    has none."""
    bloom = bytes.fromhex(block["logsBloom"][2:])
    present = {lg["address"] for r in block["receipts"] for lg in r["logs"]} & set(EXCHANGES_V2)
    assert present

    def bits(c: str) -> list[int]:
        return [b for x in (ORDER_FILLED_V2, c) for b in chain.bloom_bits(bytes.fromhex(x[2:]))]

    for c in present:
        assert chain.in_bloom(bloom, bits(c))
    assert not chain.in_bloom(bytes(256), bits(next(iter(present))))
    assert (
        chain.keccak256(b"").hex()
        == "c5d2460186f7233c927e7db2dcc703c0e500b653ca82273b7bfad8045d85a470"
    )


@pytest.mark.unit
def test_blocks_of_a_month_as_downloaded_pass(paths: DataPaths) -> None:
    """A month folder that holds every log of the chain passes; only the receipts of the blocks
    whose bloom shows an exchange are read."""
    out = chain.check_blocks(paths, MONTH)
    assert out.ok, out.examples
    assert out.observed["logs"] == 3 and out.observed["blocks_with_logs"] == 2
    assert out.observed["blocks_read"] == 2 and out.observed["frozen_blocks"] == 0


@pytest.mark.unit
def test_a_unit_emptied_fails(paths: DataPaths) -> None:
    """A unit written from an empty eth_getLogs answer, which matches its manifest, fails: its
    block's bloom shows the exchange and the receipts hold the fill; so does a unit that lost one
    of a block's two fills."""
    unit(paths.raw_dir / SCOPE, 110, 119, [])
    out = chain.check_blocks(paths, MONTH)
    assert not out.ok and out.observed["count_mismatches"] == 1
    assert out.examples[0].startswith("block 115: the receipts hold")
    unit(paths.raw_dir / SCOPE, 100, 109, fills()[:1])  # one of block 101's two fills lost
    out = chain.check_blocks(paths, MONTH)
    assert not out.ok and out.observed["count_mismatches"] == 2


@pytest.mark.unit
def test_a_month_reads_its_headers_once_for_every_layer(
    paths: DataPaths, monkeypatch: pytest.MonkeyPatch
) -> None:
    """deep.blocks on a month with exchange V1 fills and fee refunds reads each header once and
    checks both folders' logs: the refunds' unit emptied fails. Folders of a month that start
    apart are refused."""
    module, topic = "0xe3f18acc55091e2c48d883fc8c8413319d4ab7b0", FEE_REFUNDED
    refund = fill(112, 3) | {"address": module, "topics": [topic, "0x" + "22" * 32]}
    fees = paths.raw_dir / "fee_refunds" / MONTH
    unit(fees, 100, 109, [])
    unit(fees, 110, 119, [refund])
    node = FakeNode([*fills(), refund])
    monkeypatch.setattr(chain, "node", lambda: node)
    assert list(chain.months(paths)) == [MONTH] and len(chain.months(paths)[MONTH]) == 8
    out = chain.check_blocks(paths, MONTH)
    assert out.ok, out.examples
    assert out.observed["layers"] == ["fee_refunds", "trades_v1"] and out.observed["logs"] == 4
    assert node.headers == 20
    unit(fees, 110, 119, [])
    out = chain.check_blocks(paths, MONTH)
    assert not out.ok and out.examples[0].startswith("block 112: the receipts hold")
    (fees / "_range.json").write_text('{"first": 101, "last": 119, "unit": 10}')
    with pytest.raises(ValueError, match="do not share"):
        chain.month_grid(paths, MONTH)


@pytest.mark.unit
def test_logs_that_disagree_with_their_headers_fail(
    paths: DataPaths, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A broken parent link, a log of another block hash and a log in a block whose bloom shows
    none each fail."""
    node = FakeNode(fills(), broken=(112,), no_bloom=(115,))
    monkeypatch.setattr(chain, "node", lambda: node)
    other = [fill(101, i) | {"blockHash": block_hash(7)} for i in (0, 1)]
    pl.DataFrame(other, schema=RAW_SCHEMA).write_parquet(
        paths.raw_dir / SCOPE / unit_name(100, 109)
    )
    out = chain.check_blocks(paths, MONTH)
    assert not out.ok
    assert out.observed["parent_link_breaks"] == 1 and out.observed["header_mismatches"] == 1
    assert out.observed["count_mismatches"] == 1


@pytest.mark.unit
def test_sampled_receipts_give_their_roots_and_logs(
    paths: DataPaths, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The sampled blocks' receipts give their receiptsRoot and hold the stored logs; a block that
    lost one of its logs, and a header whose receiptsRoot the receipts do not give, fail."""
    files = sorted((paths.raw_dir / SCOPE).glob("*.parquet"))
    assert chain.sample_blocks(files, 100, 119, SCOPE) == list(range(100, 120))
    out = chain.check_receipts(paths, SCOPE)
    assert out.ok, out.examples
    assert out.observed["logs_compared"] == 3 and out.observed["root_matches"]["all"] == 20
    unit(paths.raw_dir / SCOPE, 100, 109, fills()[:1])
    node = FakeNode(fills(), bad_root=(103,))
    monkeypatch.setattr(chain, "node", lambda: node)
    out = chain.check_receipts(paths, SCOPE)
    assert not out.ok and (out.observed["root_mismatches"], out.observed["log_mismatches"]) == (
        1,
        1,
    )


@pytest.mark.unit
def test_a_log_in_an_uncommitted_last_receipt_fails(
    paths: DataPaths, monkeypatch: pytest.MonkeyPatch
) -> None:
    """When the receiptsRoot commits to all receipts but the last (Bor's state-sync receipt before
    the fork), a stored fill found only in that last receipt is not backed by the header: fail."""
    extra = fill(115, 7) | {"transactionHash": "0x" + "ee" * 32}

    class Uncommitted(FakeNode):
        """A node whose block 115 holds a receipt its header does not commit to."""

        def receipts(self, n: int) -> list[dict]:
            """The block's receipts, with one more in block 115."""
            out = super().receipts(n)
            if n != 115:
                return out
            last = {"status": "0x1", "cumulativeGasUsed": "0x5208", "type": "0x0",
                    "logsBloom": bloom_of([extra]), "logs": [extra]}  # fmt: skip
            return [*out, last]

        def call(self, method: str, params: list) -> Any:
            """The node's answer; block 115's header has the root of the receipts without it."""
            h = super().call(method, params)
            if method == "eth_getHeaderByNumber" and int(params[0], 16) == 115:
                h["receiptsRoot"] = chain.receipts_root(super().receipts(115))
            return h

    logs = fills()
    unit(paths.raw_dir / SCOPE, 110, 119, [*logs[2:], extra])
    node = Uncommitted(logs)
    monkeypatch.setattr(chain, "node", lambda: node)
    out = chain.check_receipts(paths, SCOPE)
    assert out.observed["root_matches"]["last_excluded"] == 1
    assert not out.ok and out.observed["log_mismatches"] == 1


@pytest.mark.unit
def test_sample_has_the_ends_the_busiest_blocks_and_a_seeded_spread(tmp_path: Path) -> None:
    """The sample holds the first and last blocks, the block with the most logs, and the same
    random blocks on every run of a scope."""
    f = unit(tmp_path / "u", 0, 99_999, [fill(5000, i) for i in range(3)] + [fill(7)])
    blocks = chain.sample_blocks([f], 0, 99_999, SCOPE)
    assert {0, 99_999, 5000, 7} <= set(blocks) and len(blocks) == chain.RANDOM_BLOCKS + 4
    assert blocks == chain.sample_blocks([f], 0, 99_999, SCOPE)
    assert blocks != chain.sample_blocks([f], 0, 99_999, "trades_v1/2024-02")


@pytest.mark.unit
def test_log_counts_of_a_real_block(block: dict) -> None:
    """The raw receipts of a real block (typed and state-sync), and their storage encoding, give
    its logs per key of the topics asked for, and none of another topic."""
    logs = [lg for r in block["receipts"] for lg in r["logs"] if lg["topics"]]
    want: dict[tuple[str, str], int] = {}
    for lg in logs:
        k = (lg["topics"][0], lg["address"])
        want[k] = want.get(k, 0) + 1
    topics = sorted({k[0] for k in want})
    raw = b"".join(chain.encode_receipt(r) for r in block["receipts"])
    assert len(want) > 3 and chain.log_counts(raw, topics) == want
    assert chain.log_counts(storage(block["receipts"]), topics) == want
    assert chain.log_counts(raw, ["0x" + "ab" * 32]) == {}


@pytest.mark.unit
def test_frozen_blocks_are_read_from_the_freezer(
    paths: DataPaths, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A month whose first 15 blocks are in the freezer passes, those read from it and the rest
    from the node; a unit that lost a frozen block's fill fails; a freezer whose blocks are not the
    node's fails."""
    node = ChainNode(fills(), 100, 119)
    logs = [lg | {"blockHash": node.hashes[int(lg["blockNumber"], 16)]} for lg in fills()]
    d = paths.raw_dir / SCOPE
    unit(d, 100, 109, logs[:2])
    unit(d, 110, 119, logs[2:])
    frozen = tmp_path / "ancient"
    write_table(frozen, "headers", 100, [node.items[n] for n in range(100, 115)], 4)
    write_table(frozen, "receipts", 100, [storage(node.receipts(n)) for n in range(100, 115)], 4)
    monkeypatch.setattr(chain, "node", lambda: node)
    monkeypatch.setattr(chain, "POLYGON_FREEZER", frozen)
    out = chain.check_blocks(paths, MONTH)
    assert out.ok, out.examples
    assert out.observed["frozen_blocks"] == 15 and out.observed["blocks_read"] == 2
    assert node.headers == 6  # blocks 115-119, and the check of block 100's hash
    unit(d, 100, 109, logs[:1])
    out = chain.check_blocks(paths, MONTH)
    key = (logs[0]["topics"][0], CTF)
    assert not out.ok and out.examples == [
        f"block 101: the receipts hold { ({key: 2}) } of the sources' logs, the files { ({key: 1}) }"
    ]
    monkeypatch.setattr(chain, "node", lambda: FakeNode(fills()))
    out = chain.check_blocks(paths, MONTH)
    assert not out.ok and out.examples[0] == "block 100: the freezer's hash is not the node's"


@pytest.mark.unit
def test_a_block_without_receipts_raises(paths: DataPaths, monkeypatch: pytest.MonkeyPatch) -> None:
    """A node that returns no receipts for a block whose bloom shows a source's log lacks them."""
    node = FakeNode(fills())
    monkeypatch.setattr(node, "receipts", lambda n: [])
    monkeypatch.setattr(chain, "node", lambda: node)
    with pytest.raises(ValueError, match="no receipts"):
        chain.check_blocks(paths, MONTH)
