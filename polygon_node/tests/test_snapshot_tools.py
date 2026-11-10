"""The snapshot stream tools: the parallel download and the LZ4 decompressor."""

import os
import subprocess
import sys

import pytest
from conftest import NODE_DIR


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
