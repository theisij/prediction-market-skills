"""Validation: receipt and checkpoint roots on real chain data, manifest bookkeeping, comparisons."""

import gzip
import json
import os
import subprocess
import sys
from pathlib import Path

import canonical
import decode_dir
import duckdb
import polars as pl
import pytest
from chain import bloom_bits, in_bloom, keccak256, receipts_root
from compare_subgraph_v1 import compare_month
from compare_wzsg import FIELDS, field_mismatches
from conftest import FIXTURES, NODE_DIR
from files import latest_records, manifest_coverage
from manifest import extraction
from sync_check import block_hash

from pmskills.contracts import EXCHANGES_V2, ORDER_FILLED_V2
from pmskills.download.logs import RAW_SCHEMA, sha256, unit_name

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


def write_unit(raw, a: int, b: int, n: int) -> dict:
    """A unit file with n rows and its ok manifest record."""
    path = os.path.join(raw, f"{a:010d}_{b:010d}.parquet")
    pl.DataFrame({"x": list(range(n))}).write_parquet(path)
    return {"first": a, "last": b, "status": "ok", "logs": n, "attempts": 1, "sha256": sha256(path),
            "workers": 4, "unit": 10, "rpc": "local"}  # fmt: skip


def write_manifest(raw, recs: list[dict]) -> None:
    """RAW/_manifest.jsonl, one record per line in order."""
    with open(os.path.join(raw, "_manifest.jsonl"), "w") as f:
        f.writelines(json.dumps(r) + "\n" for r in recs)


def test_manifest_coverage_retried_unit_passes(tmp_path):
    failed = {"first": 10, "last": 19, "status": "failed", "attempts": 8}
    recs = [write_unit(tmp_path, 0, 9, 3), failed, write_unit(tmp_path, 10, 19, 5)]
    write_manifest(tmp_path, recs)
    assert latest_records(str(tmp_path))[(10, 19)]["status"] == "ok"
    with pytest.raises(FileNotFoundError):
        latest_records(str(tmp_path / "missing"))
    res = manifest_coverage(str(tmp_path), 0, 19)
    assert res["pass"] and res["events_in_manifest"] == 8 and res["units_failed"] == 0


def test_manifest_coverage_finds_gap_failure_and_stray_file(tmp_path):
    recs = [write_unit(tmp_path, 0, 9, 3), write_unit(tmp_path, 15, 19, 1)]
    write_manifest(tmp_path, recs)
    assert manifest_coverage(str(tmp_path), 0, 19)["gaps_or_overlaps"] == [(9, 15)]
    write_manifest(tmp_path, [*recs, {"first": 10, "last": 14, "status": "failed", "attempts": 8}])
    assert manifest_coverage(str(tmp_path), 0, 19)["units_failed"] == 1
    pl.DataFrame({"x": [1]}).write_parquet(tmp_path / "0000000020_0000000029.parquet")
    res = manifest_coverage(str(tmp_path), 0, 19)
    assert not res["pass"] and res["files_not_in_manifest"] == ["0000000020_0000000029.parquet"]


def test_extraction_totals_count_every_run_once(tmp_path):
    raw = tmp_path / "raw"
    raw.mkdir()
    failed = {"first": 10, "last": 19, "status": "failed", "attempts": 8}
    write_manifest(raw, [write_unit(raw, 0, 9, 3), failed, write_unit(raw, 10, 19, 5)])
    (tmp_path / "fetch.log").write_text(
        "100/101 units\n" + json.dumps({"logs": 3, "wall_s": 10.0}) + "\n"
        + "1/1 units\n" + json.dumps({"logs": 5, "wall_s": 2.5}) + "\n"
    )  # fmt: skip
    (tmp_path / "order_filled.parquet").write_bytes(b"x")
    ext = extraction(str(tmp_path))
    assert (ext["units"], ext["events"], ext["runs"], ext["wall_s"]) == (2, 8, 2, 12.5)
    assert ext["workers"] == [4] and ext["batch_blocks"] == [10]


def test_field_mismatches_count_one_sided_nulls():
    row = dict.fromkeys(FIELDS, 1) | {f"{f}_ref": 1 for f in FIELDS}
    both = pl.DataFrame([row, row | {"fee_ref": None}, row | {"maker_ref": 2}])
    got = field_mismatches(both)
    assert got["fee"] == 1 and got["maker"] == 1
    assert sum(got.values()) == 2


def test_block_hash_missing_block_is_none(monkeypatch):
    import sync_check

    monkeypatch.setattr(sync_check, "call", lambda url, m, p: None)
    assert block_hash("x", 1) is None
    monkeypatch.setattr(sync_check, "call", lambda url, m, p: {"hash": "0xab"})
    assert block_hash("x", 1) == "0xab"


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


def test_decode_dir_in_batches_keeps_every_row_in_order(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Unit files decoded one batch each give the rows of all files, sorted by block and log."""
    monkeypatch.setattr(decode_dir, "BATCH_FILES", 1)
    log = {
        "address": next(iter(EXCHANGES_V2)),
        "topics": [ORDER_FILLED_V2, "0x" + "11" * 32, "0x" + "0" * 24 + "aa" * 20, "0x" + "0" * 24 + "bb" * 20],
        "data": "0x" + "".join(f"{x:064x}" for x in (1, 5, 1_000_000, 2_000_000, 3, 0, 0)),
        "blockHash": "0x" + "ee" * 32, "blockTimestamp": hex(1783900801),
        "transactionHash": "0x" + "ff" * 32, "transactionIndex": "0x4", "removed": False,
    }  # fmt: skip
    units = {(5, 8): [(6, 2), (5, 0), (6, 1)], (1, 4): [(4, 0), (2, 3)], (9, 12): [(9, 0)]}
    for (first, last), keys in units.items():
        logs = [log | {"blockNumber": hex(b), "logIndex": hex(i)} for b, i in keys]
        pl.DataFrame(logs, schema=RAW_SCHEMA).write_parquet(tmp_path / unit_name(first, last))
    df = decode_dir.decode_dir(str(tmp_path), ["block_number", "log_index", "maker"])
    assert df.columns == ["block_number", "log_index", "maker", "token_id"]
    assert df.select("block_number", "log_index").rows() == [
        (2, 3), (4, 0), (5, 0), (6, 1), (6, 2), (9, 0)
    ]  # fmt: skip


def test_compare_month_sorts_differences(tmp_path):
    """A fill the subgraph merged (same transaction and order), a fill with another fee and a fill
    on one side only are each counted and shown, summed over the month's days; identical months
    pass."""
    row = {"transactionHash": "0xt", "orderHash": "0xo", "timestamp": 1, "maker": "0xa",
           "taker": "0xb", "makerAssetId": "0", "takerAssetId": "11", "makerAmountFilled": 4,
           "takerAmountFilled": 10, "fee": 0}  # fmt: skip
    other = row | {"orderHash": "0xp"}
    subgraph = [row, other, row | {"orderHash": "0xq", "timestamp": 2 * 86400}]
    node = [row, row, other | {"fee": 1}]
    for name, rows in (("subgraph", subgraph), ("node", node)):
        (tmp_path / name).mkdir()
        pl.DataFrame(rows).write_parquet(tmp_path / name / "x.parquet")
    with duckdb.connect() as con:
        out = compare_month(con, tmp_path / "subgraph", tmp_path / "node")
        assert (out["rows_subgraph"], out["rows_node"]) == (3, 3)
        assert (out["duplicate_keys_subgraph"], out["duplicate_keys_node"]) == (0, 1)
        assert (out["only_subgraph"], out["only_node"]) == (2, 2)
        assert out["missing_on_other_side_subgraph"] == 1
        assert out["examples_only_subgraph"][0]["orderHash"] == "0xq"
        assert out["field_mismatches"]["fee"] == 1
        assert sum(out["field_mismatches"].values()) == 1
        assert not out["pass"]
        assert compare_month(con, tmp_path / "subgraph", tmp_path / "subgraph")["pass"]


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
