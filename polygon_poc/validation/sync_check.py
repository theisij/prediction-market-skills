"""Check that the node, started online, imports valid blocks beyond the snapshot's head.

    python sync_check.py > sync_beyond_snapshot.json

Run after Bor has imported past SNAP: every local block above SNAP must have the same hash as an
independent public RPC (drpc). Standard library only.
"""

import json
import urllib.request

SNAP = 96120698  # head header of the restored snapshot
LOCAL = "http://127.0.0.1:8545"
REMOTE = "https://polygon.drpc.org"


def call(url: str, method: str, params: list) -> dict | str:
    """One JSON-RPC call."""
    body = json.dumps({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}).encode()
    headers = {"User-Agent": "pm-polygon-poc/0.1", "content-type": "application/json"}
    with urllib.request.urlopen(urllib.request.Request(url, body, headers), timeout=30) as f:
        return json.load(f)["result"]


def block_hash(url: str, n: int) -> str:
    """Hash of block n."""
    return call(url, "eth_getBlockByNumber", [hex(n), False])["hash"]  # type: ignore[index]


def main() -> None:
    """Compare every block above the snapshot head with drpc and print the result as JSON."""
    head = int(call(LOCAL, "eth_blockNumber", []), 16)  # type: ignore[arg-type]
    blocks = range(SNAP + 1, head + 1)
    ok = sum(block_hash(LOCAL, n) == block_hash(REMOTE, n) for n in blocks)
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
