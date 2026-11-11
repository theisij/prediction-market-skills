# Polygon node for trade logs

`pmskills` reads Polymarket fill and fee-refund logs through Polygon `eth_getLogs`. Public RPC services often limit historical log queries, so this repository includes a self-hosted Polygon PoS node using Bor and Heimdall-v2. Any endpoint that serves the full range can be supplied to downloads with `--rpc URL`. Sample jobs are in [`slurm/`](../slurm).

## Requirements

- A Linux x86-64 host. The sample node job requests 64 cores and 200 GB of memory. Allow about 7 TB for the chain and enough additional space during a snapshot refresh to hold the old and new part together. Check current snapshot sizes before allocating storage.
- Slurm, [uv](https://docs.astral.sh/uv/getting-started/installation/), `curl`, GNU `tar`, `ar`, and coreutils (`sha256sum`, `sha512sum`, `realpath`). `uv sync` supplies Python 3.12 and the LZ4 decompressor; `setup.sh` installs Bor and Heimdall-v2 from release packages without root or Conda.
- Outbound HTTPS to GitHub, Google Cloud Storage for Heimdall's genesis, PublicNode for snapshots and Heimdall's REST API, and PyPI.

[`slurm/env.sh`](../slurm/env.sh) sets `$NODE` (default `~/polygon_node`) and adds `uv` to `PATH`. Put module loads and other local settings in ignored `slurm/site.sh`.

## Run the node

From the repository root:

```bash
J=$(sbatch --parsable slurm/snapshot.sbatch polygon-bor-part-75817089-<head>)
sbatch --dependency=afterok:$J slurm/node.sbatch
bash slurm/node_downloads.sh <node job id>
bash slurm/node_validate.sh <node job id>
scancel <node job id>
```

Select the newest `polygon-bor-part-75817089-<head>` at [PublicNode's snapshot index](https://snapshots.publicnode.com/). The first snapshot streams the fixed base and current part to `$NODE/bor`; later updates fetch a new part. `node.sbatch` verifies and installs Bor and Heimdall-v2 packages, then serves Bor RPC at `127.0.0.1:8545`. By default Bor reads the stored chain and uses PublicNode's Heimdall service for spans; it stops at the snapshot head. To sync from peers instead, submit with `HEIMDALL_URL=` and `BOR_ARGS=` both empty and `--export=ALL`; that starts a local Heimdall, which fetches its mainnet genesis.

The RPC is available only on the node host. Run downloads and deep validation inside the node job's allocation using the scripts above; start those scripts from a login node in tmux or screen. Finished download units are skipped. For a monthly update, stop the node, refresh the snapshot, restart the node, run `node_downloads.sh <node job> trades-v2` and `node_validate.sh <node job>`, then run `sbatch slurm/pipeline.sbatch` after stopping the node. If a snapshot job fails, cancel the dependent node job and submit both again; completed snapshot data is retained.

### Shared-cluster access

Loopback binding does **not** isolate the RPC from other jobs on the same compute host. The unauthenticated RPC exposes the `debug` namespace, including `debug_setHead` and `debug_getRawReceipts`; Bor's gRPC port at `127.0.0.1:3131` is similarly reachable. On a shared cluster, use an exclusive host (`sbatch --exclusive`) or a partition that does not share nodes.

## Files and checks

| Path | Purpose |
| --- | --- |
| `setup.sh` | Install Bor and Heimdall-v2 and prepare Heimdall's home; safe to rerun |
| `bor_config.toml` | Full-node PBSS/pebble configuration and localhost RPC |
| `fetch.py` | Parallel HTTP-range download to a file or stdout |
| `unlz4.py` | Stream LZ4 decompression without a system `lz4` binary |
| `tests/` | Snapshot-tool tests, run with `uv run pytest polygon_node/tests --no-cov` |

`pmskills validate` checks downloaded and derived files. `pmskills validate --deep` checks raw months against the node's headers and receipts, public Polygon RPCs, and Ethereum checkpoints; it samples receipts for exact contents and receipt roots. Run deep validation after downloads with `bash slurm/node_validate.sh <node job>` after installing `uv sync --extra deep`. Ordinary validation fails and publication is blocked while any raw month lacks its deep passes. See the [guide](../docs/guide.md#validate) for the individual checks.
