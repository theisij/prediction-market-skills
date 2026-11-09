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

Each month: a new snapshot (stop the node first), the node, `node_downloads.sh <job> trades-v2`,
then `sbatch slurm/pipeline.sbatch`.

## What is here

| File | What it does |
|---|---|
| `setup.sh` | Installs Bor and Heimdall-v2 without root and lays out the Heimdall home. Idempotent. |
| `bor_config.toml` | Bor's configuration: full node, PBSS and pebble (the snapshot's layout), RPC on localhost. |
| `fetch.py` | Downloads one large file over many parallel HTTP range requests, to a file or streamed to stdout. |
| `unlz4.py` | Decompresses the snapshot's LZ4 stream, so no `lz4` binary is needed. |
| `validation/` | The integrity checks of the extracted logs, and their results for one week. |
| `DATA_INTEGRITY_REPORT.md` | That week (2026-07-13 to 2026-07-20, 38.1M exchange V2 fills): complete, no duplicates, decoded correctly, reproducible, and the chain data authentic against the roots Polygon's validators committed to Ethereum. |
| `tests/` | Tests of the checks, on fixtures. They need packages CI does not install (below). |

## Checks of the data

- `slurm/validate_months.sbatch` runs the file checks on every month of `download trades-v2` and
  compares the fills with the Hugging Face dataset
  [`wzsg/polymarket-orderfilled-v2`](https://huggingface.co/datasets/wzsg/polymarket-orderfilled-v2)
  (set `WZSG` to its folder). Our fills match it field for field to its last block, except 354
  blocks of 2026-05-03 that it lacks and two public RPCs confirm.
- `slurm/extract_week.sbatch` and `validation/run_validation.sh` reproduce the week of the
  integrity report: two independent extractions, the chain checks and the comparisons.
- The tests:

  ```bash
  uv run --with eth-abi --with pycryptodome --with rlp --with trie --with lz4 \
      pytest polygon_node/tests --no-cov -p no:cacheprovider
  ```
