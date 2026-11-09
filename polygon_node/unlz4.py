"""Decompress an LZ4 frame stream from stdin to stdout, so the snapshot needs no lz4 binary.

    python fetch.py URL - | uv run --no-sync --with lz4 python unlz4.py | tar x -C DIR

Concatenated frames are decompressed one after another, as the lz4 command does.
"""

import sys
from typing import BinaryIO

import lz4.frame

READ_BYTES = 1 << 22


def unlz4(src: BinaryIO, dst: BinaryIO) -> int:
    """Decompress the LZ4 frames read from `src` into `dst`; return the bytes written. A stream that
    ends inside a frame raises ValueError, so a cut-off download never passes for a whole one."""
    d = None
    written = 0
    while chunk := src.read(READ_BYTES):
        while chunk:
            d = d or lz4.frame.LZ4FrameDecompressor()
            out = d.decompress(chunk)
            dst.write(out)
            written += len(out)
            chunk, d = (d.unused_data, None) if d.eof else (b"", d)
    if d is not None:
        raise ValueError("LZ4 stream ends inside a frame")
    return written


if __name__ == "__main__":
    unlz4(sys.stdin.buffer, sys.stdout.buffer)
