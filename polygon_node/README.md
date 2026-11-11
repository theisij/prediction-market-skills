# A Polygon node for the fills

The fills and fee refunds come from the logs of Polymarket's contracts on Polygon, read with
`eth_getLogs`. Public RPC endpoints cap that call, so we run our own Polygon PoS full node (Bor and
Heimdall-v2) on a Slurm cluster, restored from [PublicNode's snapshot](https://snapshots.publicnode.com/).
This folder holds its setup and the checks of the data it serves. The sample Slurm jobs that run
it are in [`slurm/`](../slurm). Any RPC endpoint that serves `eth_getLogs` over the whole range
works instead: pass it to the downloads with `--rpc URL`.

## What it needs

- **Hardware.** A Linux x86-64 node for the node job, with 64 cores and 200 GB of memory
  (`slurm/node.sbatch`), and about 7 TB of disk for the chain: the snapshot's base (blocks 0 to
  75,817,088), which never changes, and its part (from block 75,817,089 to its head, 3.8 TB on
  2026-11-02). A refresh holds two parts at once for a while.
- **Software.** Slurm, [uv](https://docs.astral.sh/uv/getting-started/installation/) (run
  `uv sync` once), and the standard Linux tools `curl`, GNU `tar`, `ar` (binutils) and coreutils
  (`sha256sum`, `sha512sum`, `realpath`). Python 3.12 and the `lz4` decompressor come from uv,
  and Bor and Heimdall-v2 from their release packages (`setup.sh`): no root, no conda.
- **Network.** Outbound HTTPS to GitHub, Google Cloud Storage (Heimdall's genesis), PublicNode
  (the snapshot and Heimdall's REST API) and PyPI.
- `slurm/env.sh` sets `NODE`, the node's folder (default `~/polygon_node`), and puts uv on the
  `PATH`. Put module loads and other site-specific lines in `slurm/site.sh` (git-ignored).

## Running it

From the repo root:

```bash
J=$(sbatch --parsable slurm/snapshot.sbatch polygon-bor-part-75817089-<head>)  # once, then monthly
sbatch --dependency=afterok:$J slurm/node.sbatch    # after the snapshot; installs Bor and Heimdall-v2
bash slurm/node_downloads.sh <node job id>                       # trades-v1, fee-refunds, trades-v2
scancel <node job id>
```

1. **Snapshot.** Pick the newest part at [snapshots.publicnode.com](https://snapshots.publicnode.com/)
   (`polygon-bor-part-75817089-<head>`). The first run streams the base and the part in parallel
   into `$NODE/bor`, about 3 hours each at 340 MB/s.
2. **Node.** `node.sbatch` runs `setup.sh` (Bor 2.10.3 and Heimdall-v2 0.12.2 from their
   release packages, checked against the published checksums), then starts Bor with RPC on
   `127.0.0.1:8545`. Bor runs offline from the stored chain and asks PublicNode's Heimdall for
   spans: a node on network storage cannot keep up with the chain, so it ends at the snapshot's
   head, and the next month's snapshot extends it. Only with `HEIMDALL_URL=` (empty, to sync from
   peers) does it fetch Heimdall's 4 GB mainnet genesis and run a local Heimdall. If the snapshot
   job fails or times out, the node queued behind it never starts: `scancel` it, then submit both
   again; the snapshot job keeps whatever it had already downloaded.
3. **Downloads.** The RPC listens on the node's host only, so the downloads run inside the node
   job's allocation (`srun --jobid --overlap`); `node_downloads.sh` does that, from a login node
   in tmux or screen. The full `trades-v1` took about 2.5 hours (1.2 billion fills, 91 GB),
   `fee-refunds` about 30 minutes, and a month of `trades-v2` a few minutes. Finished units are
   skipped, so the monthly update only fetches new exchange V2 fills.

   "The node's host only" does not mean private: any job of another user on the same compute
   node reaches `127.0.0.1`. The RPC has no authentication and serves the `debug` namespace
   (the deep checks need `debug_getRawReceipts`), which can rewind the chain (`debug_setHead`)
   and write profile files wherever the job's user can write; Bor's gRPC port (`127.0.0.1:3131`)
   is open the same way. On a shared cluster, run the node job on a host of its own
   (`sbatch --exclusive`, or a partition that does not share nodes).

Each month: a new snapshot (stop the node first), the node, `node_downloads.sh <job> trades-v2`,
then `sbatch slurm/pipeline.sbatch`.

## What is here

| File | What it does |
|---|---|
| `setup.sh` | Installs Bor and Heimdall-v2 without root and lays out the Heimdall home. Idempotent. |
| `bor_config.toml` | Bor's configuration: full node, PBSS and pebble (the snapshot's layout), RPC on localhost. |
| `fetch.py` | Downloads one large file over many parallel HTTP range requests, to a file or streamed to stdout. |
| `unlz4.py` | Decompresses the snapshot's LZ4 stream, so no `lz4` binary is needed. |
| `tests/` | Tests of the snapshot tools, run with the package's (`uv run pytest`, and in CI). |

## Checks of the data

- `pmskills validate` checks every downloaded and built file in production (see
  [the guide](../docs/guide.md#validate)).
- `pmskills validate --deep` (`src/pmskills/validate/chain.py`, `canonical.py`) checks each raw
  month against this node and other sources: the headers link block to block, each stored
  log has its block's hash and time and is in its `logsBloom`, every block whose bloom shows a
  contract's logs that we lack is read again through its receipts, sampled blocks' receipts give
  their `receiptsRoot` and hold the stored logs, and sampled block hashes and checkpoint roots
  match two public Polygon RPCs and the roots on Ethereum. Run it after the downloads, inside the
  node's allocation: `bash slurm/node_validate.sh <node job>` (`uv sync --extra deep` once).
  `validate` fails, and `publish` refuses, while a month lacks its passes.
- The tests of the snapshot tools run with the package's: `uv run pytest polygon_node/tests --no-cov`.
