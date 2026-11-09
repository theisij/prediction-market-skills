"""Check that the node, started online, imports valid blocks beyond the snapshot's head.

    python sync_check.py > sync_beyond_snapshot.json

Run after Bor has imported past SNAP: every local block above SNAP must have the same hash as an
independent public RPC (drpc). Standard library only.
"""

import json
import time
import urllib.request

SNAP = 96120698  # head header of the restored snapshot
LOCAL = "http://127.0.0.1:8545"
REMOTE = "https://polygon.drpc.org"


def call(url: str, method: str, params: list, tries: int = 6) -> dict | str | None:
    """One JSON-RPC call, retried with backoff (public endpoints rate-limit)."""
    body = json.dumps({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}).encode()
    headers = {"User-Agent": "pm-polygon-poc/0.1", "content-type": "application/json"}
    for i in range(tries):
        try:
            req = urllib.request.Request(url, body, headers)
            with urllib.request.urlopen(req, timeout=30) as f:
                return json.load(f)["result"]
        except Exception:  # noqa: BLE001 - rate limits and transport errors are retried
            if i == tries - 1:
                raise
            time.sleep(2**i)
    raise AssertionError


def block_hash(url: str, n: int) -> str | None:
    """Hash of block n, or None if the source does not have it."""
    block = call(url, "eth_getBlockByNumber", [hex(n), False])
    return block["hash"] if isinstance(block, dict) else None


def main() -> None:
    """Compare every block above the snapshot head with drpc and print the result as JSON."""
    head = int(call(LOCAL, "eth_blockNumber", []), 16)  # type: ignore[arg-type]
    blocks = range(SNAP + 1, head + 1)
    ok = sum((h := block_hash(LOCAL, n)) is not None and h == block_hash(REMOTE, n) for n in blocks)
    print(
        json.dumps(
            {
                "snapshot_head": SNAP,
                "local_head": head,
                "blocks_beyond_snapshot": len(blocks),
                "hash_matches_drpc": ok,
                "pass": len(blocks) > 0 and ok == len(blocks),
            }
        )
    )


if __name__ == "__main__":
    main()
