"""Tests of the chain checks: receipt roots and blooms on a real block, and deep.blocks and
deep.receipts on a month against a fake node. They need the deep extra (uv sync --extra deep),
which CI installs."""

import gzip
import json
from pathlib import Path
from typing import Any

import polars as pl
import pytest

from pmskills.contracts import (
    EXCHANGES_V1,
    EXCHANGES_V2,
    FEE_MODULES,
    ORDER_FILLED_V1,
    ORDER_FILLED_V2,
)
from pmskills.download.logs import RAW_SCHEMA, unit_name
from pmskills.paths import DataPaths
from pmskills.validate import chain
from tests.unit.test_validate_raw import log_at, unit

for _lib in ("Crypto", "rlp", "trie"):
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
    for c in present:
        assert chain.in_bloom(bloom, chain.key_bits((ORDER_FILLED_V2, c)))
    assert not chain.in_bloom(bytes(256), chain.key_bits((ORDER_FILLED_V2, next(iter(present)))))
    assert (
        chain.keccak256(b"").hex()
        == "c5d2460186f7233c927e7db2dcc703c0e500b653ca82273b7bfad8045d85a470"
    )


@pytest.mark.unit
def test_blocks_of_a_month_as_downloaded_pass(paths: DataPaths) -> None:
    """A month folder that holds every log of the chain passes; the exchange with no fill is
    checked on a sample of its bloom matches."""
    out = chain.check_blocks(paths, MONTH)
    assert out.ok, out.examples
    assert out.observed["logs"] == 3 and out.observed["blocks_with_logs"] == 2
    assert out.observed["keys_without_logs"] == [f"{ORDER_FILLED_V1} {NEGRISK}"]
    assert chain.stored_keys(sorted((paths.raw_dir / SCOPE).glob("*.parquet"))) == {
        (ORDER_FILLED_V1, CTF)
    }
    both = {(ORDER_FILLED_V1, CTF), (ORDER_FILLED_V1, NEGRISK)}
    assert chain.block_keys(115, both) == {(ORDER_FILLED_V1, CTF)}
    assert chain.block_keys(116, both) == set()


@pytest.mark.unit
def test_a_unit_emptied_fails(paths: DataPaths) -> None:
    """A unit written from an empty eth_getLogs answer, which matches its manifest, fails: its
    block's bloom shows the exchange and the receipts hold the fill."""
    unit(paths.raw_dir / SCOPE, 110, 119, [])
    out = chain.check_blocks(paths, MONTH)
    assert not out.ok and out.observed["blocks_with_lost_logs"] == 1
    assert out.examples[0].startswith("block 115: the receipts hold")
    unit(
        paths.raw_dir / SCOPE, 100, 109, []
    )  # no fill left: the sample of bloom matches finds them
    out = chain.check_blocks(paths, MONTH)
    assert not out.ok and out.observed["blocks_with_lost_logs"] == 2


@pytest.mark.unit
def test_a_month_reads_its_headers_once_for_every_layer(
    paths: DataPaths, monkeypatch: pytest.MonkeyPatch
) -> None:
    """deep.blocks on a month with exchange V1 fills and fee refunds reads each header once and
    checks both folders' logs: the refunds' unit emptied fails. Folders of a month that start
    apart are refused."""
    module, topic = next(iter(FEE_MODULES.items()))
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
    """A broken parent link, a log of another block hash and a log missing from its bloom each
    fail."""
    node = FakeNode(fills(), broken=(112,), no_bloom=(115,))
    monkeypatch.setattr(chain, "node", lambda: node)
    other = [fill(101, i) | {"blockHash": block_hash(7)} for i in (0, 1)]
    pl.DataFrame(other, schema=RAW_SCHEMA).write_parquet(
        paths.raw_dir / SCOPE / unit_name(100, 109)
    )
    out = chain.check_blocks(paths, MONTH)
    assert not out.ok
    assert out.observed["parent_link_breaks"] == 1 and out.observed["header_mismatches"] == 1
    assert out.observed["logs_missing_from_bloom"] == 1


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
def test_sample_has_the_ends_the_busiest_blocks_and_a_seeded_spread(tmp_path: Path) -> None:
    """The sample holds the first and last blocks, the block with the most logs, and the same
    random blocks on every run of a scope."""
    f = unit(tmp_path / "u", 0, 99_999, [fill(5000, i) for i in range(3)] + [fill(7)])
    blocks = chain.sample_blocks([f], 0, 99_999, SCOPE)
    assert {0, 99_999, 5000, 7} <= set(blocks) and len(blocks) == chain.RANDOM_BLOCKS + 4
    assert blocks == chain.sample_blocks([f], 0, 99_999, SCOPE)
    assert blocks != chain.sample_blocks([f], 0, 99_999, "trades_v1/2024-02")


@pytest.mark.unit
def test_raw_receipts_give_the_keys_of_their_logs(block: dict) -> None:
    """The raw receipts of a real block (typed and state-sync) give the same keys as its JSON
    receipts; a key of a contract with no log in the block, or of another topic, is not found."""
    raw = ["0x" + chain.encode_receipt(r).hex() for r in block["receipts"]]
    logs = [lg for r in block["receipts"] for lg in r["logs"] if lg["topics"]]
    keys = {(lg["topics"][0], lg["address"]) for lg in logs}
    other = {(ORDER_FILLED_V1, CTF), ("0x" + "ab" * 32, logs[0]["address"])} - keys
    assert other and chain.receipt_keys(raw, keys | other) == keys


@pytest.mark.unit
def test_a_block_without_receipts_raises(monkeypatch: pytest.MonkeyPatch) -> None:
    """A node that returns no receipts for a block whose bloom shows a key lacks them."""
    monkeypatch.setattr(chain, "node", lambda: type("N", (), {"call": lambda *_: []})())
    with pytest.raises(chain.RPCError):
        chain.block_keys(5, {(ORDER_FILLED_V1, CTF)})
