#!/bin/bash
# The three node downloads, run inside the node job's allocation, as the node's RPC listens on
# 127.0.0.1 only. From the repo root on a login node, in tmux or screen (srun waits for each step):
#   bash slurm/node_downloads.sh <node job id> [trades-v1 | fee-refunds | trades-v2 ...]
# With no names it runs all three. Finished units are skipped, so a monthly update fetches only the
# new exchange V2 fills. Start once the node log shows Bor serving RPC.
set -euo pipefail
source slurm/env.sh
JOB=${1:?id of the node job}; shift
[ $# -gt 0 ] || set -- trades-v1 fee-refunds trades-v2
for what in "$@"; do
  srun --jobid="$JOB" --overlap -n1 -c32 uv run --no-sync pmskills download "$what" --workers 32
done
