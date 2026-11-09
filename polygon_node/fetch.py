"""Download one large file over many parallel HTTP range requests.

Usage: python fetch.py URL OUT [--conns 64] [--chunk-mb 256]
       python fetch.py URL - [--conns 64] [--chunk-mb 64] | uv run --with lz4 python unlz4.py | tar x -C DIR

To a file, each chunk is written in place with pwrite and finished chunks are recorded in
OUT.done, so a killed run resumes. With OUT = "-" the file is streamed to stdout in order (at most
2 x conns chunks held in memory), so extraction runs while the download is still going; a stream
does not resume, and a chunk that fails all its retries ends the process with exit code 1. Progress and the final average rate go to stdout (file) or stderr (stream).
"""

import argparse
import os
import sys
import threading
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor

UA = {"User-Agent": "curl/8.7.1"}  # the snapshot host rejects Python's default agent


def resolve(url: str) -> tuple[str, int]:
    """Follow redirects once and return the final URL and the file size."""
    req = urllib.request.Request(url, headers={**UA, "Range": "bytes=0-0"})
    with urllib.request.urlopen(req) as r:
        return r.geturl(), int(r.headers["Content-Range"].split("/")[1])


def fetch_chunk(url: str, sink, start: int, end: int, tries: int = 20) -> int:
    """Fetch bytes [start, end], passing each piece to sink(buf, pos); retries resume at the last byte."""
    pos = start
    for attempt in range(tries):
        try:
            req = urllib.request.Request(url, headers={**UA, "Range": f"bytes={pos}-{end}"})
            with urllib.request.urlopen(req, timeout=60) as r:
                while buf := r.read(1 << 20):
                    sink(buf, pos)
                    pos += len(buf)
            if pos > end:
                return end - start + 1
        except Exception as e:  # noqa: BLE001 - network errors of every kind are retried
            print(f"retry {start}: {e}", file=sys.stderr, flush=True)
            time.sleep(min(2**attempt, 30))
    raise RuntimeError(f"chunk {start}-{end} failed")


def stream(url: str, size: int, chunk: int, conns: int) -> None:
    """Download the file in parallel chunks and write it to stdout in order."""
    starts = list(range(0, size, chunk))
    slots = threading.Semaphore(2 * conns)
    ready: dict[int, bytearray] = {}
    cond = threading.Condition()

    def work(i: int) -> None:
        """Fetch chunk i into memory and hand it to the writer."""
        buf = bytearray()

        def sink(b: bytes, pos: int) -> None:
            del buf[pos - starts[i] :]  # a retry restarts at pos; drop anything past it
            buf.extend(b)

        try:
            fetch_chunk(url, sink, starts[i], min(starts[i] + chunk, size) - 1)
        except Exception as e:  # noqa: BLE001 - the writer would wait for chunk i forever
            print(f"FAILED: {e}", file=sys.stderr, flush=True)
            os._exit(1)  # non-zero exit fails the `| lz4 | tar` pipeline under pipefail
        with cond:
            ready[i] = buf
            cond.notify_all()

    def submit(ex: ThreadPoolExecutor) -> None:
        """Submit chunks in order, each only once a memory slot is free."""
        for i in range(len(starts)):
            slots.acquire()
            ex.submit(work, i)

    # A buffered handle: its write always writes every byte, while sys.stdout.buffer under
    # PYTHONUNBUFFERED (slurm/env.sh) is a raw file whose write may write fewer.
    t0, done = time.time(), 0
    with open(sys.stdout.fileno(), "wb", closefd=False) as out, ThreadPoolExecutor(conns) as ex:
        threading.Thread(target=submit, args=(ex,), daemon=True).start()
        for i in range(len(starts)):
            with cond:
                cond.wait_for(lambda i=i: i in ready)
                buf = ready.pop(i)
            out.write(buf)
            done += len(buf)
            slots.release()
            if i % 100 == 0:
                print(
                    f"{done / 1e9:8.1f} GB  {done / (time.time() - t0) / 1e6:7.1f} MB/s",
                    file=sys.stderr,
                    flush=True,
                )
    dt = time.time() - t0
    print(
        f"DONE {size / 1e9:.1f} GB in {dt:.0f} s, {size / dt / 1e6:.1f} MB/s",
        file=sys.stderr,
        flush=True,
    )


def main() -> None:
    """Parse arguments, download missing chunks in parallel, report the rate."""
    p = argparse.ArgumentParser()
    p.add_argument("url")
    p.add_argument("out")
    p.add_argument("--conns", type=int, default=64)
    p.add_argument("--chunk-mb", type=int, default=256)
    a = p.parse_args()

    url, size = resolve(a.url)
    chunk = a.chunk_mb << 20
    if a.out == "-":
        stream(url, size, chunk, a.conns)
        return
    done_path = a.out + ".done"
    done: set[int] = set()
    if os.path.exists(done_path):
        with open(done_path) as f:
            done = set(map(int, f.read().split()))
    todo = [s for s in range(0, size, chunk) if s not in done]
    fd = os.open(a.out, os.O_WRONLY | os.O_CREAT, 0o644)
    os.ftruncate(fd, size)
    lock, got, t0 = threading.Lock(), [0], time.time()

    def work(s: int) -> None:
        """Fetch one chunk and record it as done."""
        n = fetch_chunk(url, lambda b, pos: os.pwrite(fd, b, pos), s, min(s + chunk, size) - 1)
        with lock:
            got[0] += n
            with open(done_path, "a") as f:
                f.write(f"{s}\n")
            dt = time.time() - t0
            print(
                f"{got[0] / 1e9:8.1f} GB  {got[0] / dt / 1e6:7.1f} MB/s  {len(done) + got[0] // chunk}/{-(-size // chunk)}",
                flush=True,
            )

    with ThreadPoolExecutor(a.conns) as ex:
        list(ex.map(work, todo))
    os.close(fd)
    dt = time.time() - t0
    print(f"DONE {size / 1e9:.1f} GB in {dt:.0f} s, {got[0] / dt / 1e6:.1f} MB/s", flush=True)


if __name__ == "__main__":
    main()
