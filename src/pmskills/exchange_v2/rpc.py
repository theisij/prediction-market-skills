"""Minimal JSON-RPC client for the local Bor node."""

import time
from typing import Any

import requests


class RPCError(Exception):
    """A JSON-RPC error response (as opposed to a transport failure)."""


class RPC:
    """JSON-RPC over HTTP with one pooled session per process; records call latencies."""

    def __init__(self, url: str, timeout: float = 120) -> None:
        """Open a session to `url`."""
        self.url, self.timeout = url, timeout
        self.session = requests.Session()
        # some public endpoints reject the default python-requests agent
        self.session.headers["User-Agent"] = "pm-polygon-poc/0.1"
        self.latencies: list[float] = []
        self.bytes_in = 0

    def call(self, method: str, params: list) -> Any:
        """Call one method and return its result; raise RPCError on an error response."""
        t = time.perf_counter()
        r = self.session.post(
            self.url,
            json={"jsonrpc": "2.0", "id": 1, "method": method, "params": params},
            timeout=self.timeout,
        )
        self.latencies.append(time.perf_counter() - t)
        self.bytes_in += len(r.content)
        r.raise_for_status()
        out = r.json()
        if "error" in out:
            raise RPCError(out["error"])
        return out["result"]

    def batch(self, calls: list[tuple[str, list]]) -> list[Any]:
        """Send several calls in one batch request; results in call order."""
        body = [
            {"jsonrpc": "2.0", "id": i, "method": m, "params": p} for i, (m, p) in enumerate(calls)
        ]
        r = self.session.post(self.url, json=body, timeout=self.timeout)
        self.bytes_in += len(r.content)
        r.raise_for_status()
        answer = r.json()
        if isinstance(answer, dict):  # one error for the whole batch, e.g. too many calls
            raise RPCError(answer.get("error", answer))
        out = {x["id"]: x for x in answer}
        if any("error" in x for x in out.values()):
            raise RPCError([x["error"] for x in out.values() if "error" in x][:3])
        return [out[i]["result"] for i in range(len(calls))]


def block_ts(rpc: RPC, n: int) -> int:
    """Unix timestamp of block n."""
    return int(rpc.call("eth_getBlockByNumber", [hex(n), False])["timestamp"], 16)


def first_block_at(rpc: RPC, ts: int, lo: int, hi: int) -> int:
    """Smallest block in [lo, hi] with timestamp >= ts (binary search; timestamps are monotone)."""
    while lo < hi:
        mid = (lo + hi) // 2
        if block_ts(rpc, mid) >= ts:
            hi = mid
        else:
            lo = mid + 1
    return lo
