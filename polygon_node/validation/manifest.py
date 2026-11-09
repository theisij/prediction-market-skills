"""Machine-readable reproducibility manifest for one extracted week, with every check's status.

    python manifest.py --week DIR --start-block A --end-block B --start-ts T0 --end-ts T1 \
        --commit SHA --node ~/polygon_node > DIR/run_manifest.json

Collects: chain id, Bor and Heimdall versions, the snapshot files (size, Last-Modified, lz4 frame
checksum flags, download logs and Slurm exit states), the node's RPC configuration, contracts and
event signatures (topic0 recomputed), code checksums, both extraction configurations, and the
status of every validation check found in DIR/validation/*.json.
"""

import argparse
import glob
import hashlib
import json
import os
import re
import subprocess
import urllib.request
from pathlib import Path

from Crypto.Hash import keccak
from files import latest_records  # noqa: E402

from pmskills.contracts import EXCHANGES_V2, ORDER_FILLED_V2, ORDER_FILLED_V2_SIG
from pmskills.download.rpc import RPC

HERE = os.path.dirname(os.path.abspath(__file__))
REPORTS = ("chain", "files_A", "files_B", "compare_extractions", "canonical", "compare_wzsg")
SNAPSHOTS = {  # name -> Slurm job that streamed it into lz4 | tar
    "polygon-bor-base-0-75817088": 3822121,
    "polygon-bor-part-75817089-96120696": 3822120,
}
# The Slurm logs of the snapshot and node jobs: by default the repo root, where the sample jobs
# write them when submitted from there.
JOB_LOGS = os.environ.get("JOB_LOGS", os.path.join(HERE, "..", ".."))


def run(cmd: list[str]) -> str:
    """stdout of a command, or the error text."""
    try:
        r = subprocess.run(cmd, capture_output=True, text=True, timeout=120)
        return (r.stdout or r.stderr).strip()  # heimdalld prints its version to stderr
    except Exception as e:  # noqa: BLE001
        return f"ERR {e}"


def snapshot(name: str, job: int) -> dict:
    """Size, Last-Modified and lz4 frame flags of a snapshot, plus how its download ended."""
    req = urllib.request.Request(
        f"https://snapshots.publicnode.com/{name}.tar.lz4",
        headers={"User-Agent": "curl/8.7.1", "Range": "bytes=0-15"},
    )
    with urllib.request.urlopen(req, timeout=60) as r:
        head, size = r.read(), int(r.headers["Content-Range"].split("/")[1])
        modified = r.headers.get("Last-Modified")
        checksum_headers = {k: v for k, v in r.headers.items() if "checksum" in k.lower()}
    flg = head[4]  # lz4 frame: magic 0x184D2204, then FLG
    # The log of slurm/snapshot.sbatch, whose fetch lines start with the snapshot's name (it may
    # fetch base and part at once), or of the POC's jobs, one per snapshot.
    logs = {
        Path(JOB_LOGS, f"snapshot_{job}.log"): f"{name} ",
        Path(JOB_LOGS, f"full_{name.split('-')[2]}_{job}.log"): "",
    }
    # A missing log (it stays with the cluster that ran the job) makes the download NOT VERIFIED.
    path = next((p for p in logs if p.exists()), None)
    log = path.read_text() if path else ""
    prefix = re.escape(logs[path]) if path else ""
    start = rf"^{prefix}" if prefix and re.search(rf"^{prefix}DONE ", log, re.M) else ""
    done = re.search(rf"{start}DONE ([\d.]+) GB in (\d+) s", log, re.M)
    return {
        "url": f"https://snapshots.publicnode.com/{name}.tar.lz4",
        "bytes": size,
        "last_modified": modified,
        "published_checksum": checksum_headers or None,
        "lz4_magic_ok": head[:4] == bytes.fromhex("04224d18"),
        "lz4_block_checksums": bool(flg & 0x10),
        "lz4_content_checksum": bool(flg & 0x04),
        "download_gb_logged": float(done[1]) if done else None,
        "download_s": int(done[2]) if done else None,
        "download_retries": len(re.findall(rf"{start}retry ", log, re.M)) if done else None,
        "download_log": str(path) if path else None,
        "slurm_job": job,
        "slurm_state": run(["sacct", "-j", str(job), "-X", "-n", "-o", "State,ExitCode"]),
    }


def sha256(path: str) -> str:
    """SHA-256 of a file, hex."""
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def extraction(d: str) -> dict:
    """Configuration and totals of one extraction directory, from its manifest and logs."""
    ok = [r for r in latest_records(os.path.join(d, "raw")).values() if r["status"] == "ok"]
    # fetch.log is appended to by every run (resumes included); its JSON lines are run summaries
    runs = [json.loads(x) for x in Path(d, "fetch.log").read_text().splitlines() if x[:1] == "{"]
    return {
        "dir": d,
        "workers": sorted({r["workers"] for r in ok}),
        "batch_blocks": sorted({r["unit"] for r in ok}),
        "rpc": sorted({r["rpc"] for r in ok}),
        "units": len(ok),
        "events": sum(r["logs"] for r in ok),
        "runs": len(runs),
        "wall_s": sum(r["wall_s"] for r in runs),
        "decoded_parquet_sha256": sha256(os.path.join(d, "order_filled.parquet")),
    }


def main() -> None:
    """Assemble the manifest and print it as JSON."""
    p = argparse.ArgumentParser()
    for k in ["--week", "--commit", "--node"]:
        p.add_argument(k, required=True)
    for k in ["--start-block", "--end-block", "--start-ts", "--end-ts"]:
        p.add_argument(k, type=int, required=True)
    p.add_argument("--rpc", default="http://127.0.0.1:8545")
    p.add_argument(
        "--node-job", default="*", help="Slurm job of the node that served the extraction"
    )
    a = p.parse_args()
    rpc = RPC(a.rpc)
    head = rpc.call("eth_getBlockByNumber", ["latest", False])
    node_log = sorted(glob.glob(os.path.join(JOB_LOGS, f"node_{a.node_job}.log")))[-1]
    topic0 = "0x" + keccak.new(digest_bits=256, data=ORDER_FILLED_V2_SIG.encode()).hexdigest()
    code = sorted(
        glob.glob(os.path.join(HERE, "..", "*.py"))
        + glob.glob(os.path.join(HERE, "..", "*", "*.py"))
    )
    pkg = os.path.join(HERE, "..", "..", "src", "pmskills")
    code += [
        os.path.join(pkg, f)
        for f in ("contracts.py", "download/logs.py", "download/rpc.py", "process/fills.py")
    ]
    out = {
        "chain_id": int(rpc.call("eth_chainId", []), 16),
        "client_version": rpc.call("web3_clientVersion", []),
        "bor_version": run([os.path.join(a.node, "bin", "bor"), "version"]),
        "heimdall_version": run(
            [
                os.path.join(a.node, "bin", "heimdalld"),
                "version",
                "--home",
                os.path.join(a.node, "heimdall"),
            ]
        ),
        "snapshots": {n: snapshot(n, j) for n, j in SNAPSHOTS.items()},
        "node_head_block": int(head["number"], 16),
        "node_head_timestamp": int(head["timestamp"], 16),
        "node_config": Path(a.node, "bor_config.toml").read_text(),
        "node_extra_args": re.findall(r"extra args: (.*)", Path(node_log).read_text()),
        "week": {
            "start_utc_ts": a.start_ts,
            "end_utc_ts_exclusive": a.end_ts,
            "first_block": a.start_block,
            "last_block": a.end_block,
            "blocks": a.end_block - a.start_block + 1,
        },
        "contracts": EXCHANGES_V2,
        "event_signature": ORDER_FILLED_V2_SIG,
        "topic0": ORDER_FILLED_V2,
        "topic0_recomputed_matches": topic0 == ORDER_FILLED_V2,
        "code_commit": a.commit,
        "code_sha256": {os.path.relpath(f, os.path.join(HERE, "..")): sha256(f) for f in code},
        "extractions": {
            os.path.basename(d): extraction(d)
            for d in sorted(glob.glob(os.path.join(a.week, "extract_*")))
        },
        # every report run_validation.sh writes; one that is missing stays NOT RUN
        "validation": dict.fromkeys(REPORTS, "NOT RUN"),
    }
    for f in sorted(glob.glob(os.path.join(a.week, "validation", "*.json"))):
        name = os.path.basename(f)[:-5]
        try:
            res = json.loads(Path(f).read_text())
        except ValueError:  # empty or truncated: the check did not complete
            out["validation"][name] = "NOT RUN"
            continue
        if "pass" in res:  # one check per file
            out["validation"][name] = res.get("status", "PASS" if res["pass"] else "FAIL")
        else:  # several checks, each a dict with its own pass
            out["validation"][name] = {
                k: v.get("status", "PASS" if v["pass"] else "FAIL")
                for k, v in res.items()
                if isinstance(v, dict) and "pass" in v
            }
    # DONE is logged when the last byte enters the pipe; the job must also have finished its extraction
    logged = all(
        s["download_gb_logged"] is not None and s["slurm_state"].startswith("COMPLETED")
        for s in out["snapshots"].values()
    )
    out["validation"]["snapshot_downloads"] = "PASS" if logged else "NOT VERIFIED"
    print(json.dumps(out, indent=1))


if __name__ == "__main__":
    main()
