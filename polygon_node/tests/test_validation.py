"""Validation: receipt and checkpoint roots on real chain data, the snapshot stream tools."""

import gzip
import json
import os
import subprocess
import sys

import canonical
import polars as pl
import pytest
from chain import bloom_bits, in_bloom, keccak256, receipts_root
from conftest import FIXTURES, NODE_DIR

from pmskills.contracts import EXCHANGES_V2, ORDER_FILLED_V2

# Root that RootChain on Ethereum stores for checkpoint 106,560 (blocks 90,130,342 to 90,130,597).
CHECKPOINT_ROOT = "0x6522f9b5dc234c597e50b665f6090615010159e835f4bb2e9df778d01a6b7a3a"


@pytest.fixture(scope="module")
def block() -> dict:
    """One real block of the week: its receipts (typed and state-sync), receiptsRoot, logsBloom."""
    with gzip.open(os.path.join(FIXTURES, "block_receipts.json.gz"), "rt") as f:
        return json.load(f)


def test_receipts_root_matches_header(block):
    assert {r["type"] for r in block["receipts"]} >= {"0x2", "0x7f"}
    assert receipts_root(block["receipts"]) == block["receiptsRoot"]


def test_receipts_root_detects_a_changed_log(block):
    rc = json.loads(json.dumps(block["receipts"]))
    lg = next(lg for r in rc for lg in r["logs"] if lg["address"] in EXCHANGES_V2)
    lg["data"] = lg["data"][:-1] + ("0" if lg["data"][-1] != "0" else "1")
    assert receipts_root(rc) != block["receiptsRoot"]


def test_bloom_has_the_block_exchange_logs(block):
    bloom = bytes.fromhex(block["logsBloom"][2:])
    present = {lg["address"] for r in block["receipts"] for lg in r["logs"]} & set(EXCHANGES_V2)
    assert present
    assert in_bloom(bloom, bloom_bits(bytes.fromhex(ORDER_FILLED_V2[2:])))
    for c in present:
        assert in_bloom(bloom, bloom_bits(bytes.fromhex(c[2:])))
    assert not in_bloom(bytes(256), bloom_bits(bytes.fromhex(ORDER_FILLED_V2[2:])))


def test_keccak256_is_ethereum_keccak():
    assert (
        keccak256(b"").hex() == "c5d2460186f7233c927e7db2dcc703c0e500b653ca82273b7bfad8045d85a470"
    )


def test_merkle_root_matches_ethereum_checkpoint():
    with open(os.path.join(FIXTURES, "checkpoint_106560_headers.json")) as f:
        heads = pl.DataFrame(json.load(f))
    assert heads.height == 90130597 - 90130342 + 1
    assert canonical.merkle_root(heads) == CHECKPOINT_ROOT


def test_first_answering_falls_back(monkeypatch):
    monkeypatch.setattr(canonical.time, "sleep", lambda s: None)

    class Down:
        url = "down"

        def call(self, method, params):
            raise RuntimeError("rate limited")

    class Up:
        url = "up"

        def call(self, method, params):
            return hex(1_234 * canonical.CHECKPOINT_STEP)

    rpc, cur = canonical.first_answering([Down(), Up()])  # type: ignore[list-item]
    assert (rpc.url, cur) == ("up", 1_234 * canonical.CHECKPOINT_STEP)
    with pytest.raises(RuntimeError):
        canonical.first_answering([Down()])  # type: ignore[list-item]


def test_stream_download_exits_on_a_dead_chunk():
    """A chunk that fails every retry must end the process non-zero, not hang the pipeline."""
    code = (
        "import sys; sys.path.insert(0, sys.argv[1]); from conftest import load_node_fetch\n"
        "m = load_node_fetch()\n"
        "def dead(url, sink, a, b, tries=20): raise RuntimeError('gone')\n"
        "m.fetch_chunk = dead\n"
        "m.stream('http://x', 10, 4, 2)\n"
    )
    tests = os.path.join(NODE_DIR, "tests")
    r = subprocess.run(
        [sys.executable, "-c", code, tests], capture_output=True, text=True, timeout=60
    )
    assert r.returncode == 1 and "FAILED" in r.stderr


def test_unlz4_reads_concatenated_frames_and_refuses_a_cut_stream(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Two concatenated frames, read in pieces smaller than a frame, decompress to both payloads;
    a stream cut inside a frame, or empty, raises instead of passing for a whole one."""
    import io

    frame = pytest.importorskip("lz4.frame")
    import unlz4

    monkeypatch.setattr(unlz4, "READ_BYTES", 1000)
    a, b = os.urandom(3000) * 50, b"x" * 100_000
    stream = frame.compress(a) + frame.compress(b)
    out = io.BytesIO()
    assert unlz4.unlz4(io.BytesIO(stream), out) == len(a) + len(b)
    assert out.getvalue() == a + b
    for cut in (stream[:-10], b""):  # cut inside a frame, or no frame at all
        with pytest.raises(ValueError):
            unlz4.unlz4(io.BytesIO(cut), io.BytesIO())
