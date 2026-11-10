#!/bin/bash
# The deep checks (`pmskills validate --deep`), run inside the node job's allocation, as they read
# the node's RPC on 127.0.0.1. From the repo root on a login node, in tmux or screen, after
# slurm/node_downloads.sh:
#   bash slurm/node_validate.sh <node job id> [--month YYYY-MM] [--all] [--accept CHECK]
# Months whose folders passed and are unchanged are skipped. The step is capped at 16 GB, so the
# checks cannot take the memory of Bor and Heimdall.
set -euo pipefail
source slurm/env.sh
JOB=${1:?id of the node job}; shift
srun --jobid="$JOB" --overlap -n1 -c16 --mem=16G \
  uv run --extra deep pmskills validate --deep "$@"
