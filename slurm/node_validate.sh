#!/bin/bash
# The deep checks (`pmskills validate --deep`), run inside the node job's allocation, as they read
# the node's RPC on 127.0.0.1. From the repo root on a login node, in tmux or screen, after
# slurm/node_downloads.sh:
#   bash slurm/node_validate.sh <node job id> [--month YYYY-MM] [--all] [--accept CHECK]
# Months whose folders passed and are unchanged are skipped. Without --month, MONTHS_AT_ONCE months
# (default 4) run at once, newest and busiest first, so one month's RPC and public calls overlap
# another's reading of Bor's freezer, a process per CPU of its step. Each step is capped at 16 GB,
# so the checks cannot take the memory of Bor and Heimdall.
set -euo pipefail
source slurm/env.sh
JOB=${1:?id of the node job}; shift
step() { srun --jobid="$JOB" --overlap -n1 -c12 --mem=16G uv run --extra deep pmskills validate --deep "$@"; }
if [[ " $* " == *" --month "* ]]; then step "$@"; exit; fi
export JOB; export -f step
ls -d "${PMSKILLS_DATA_DIR:-data}"/raw/*/20??-?? | xargs -n1 basename | sort -ru |
  xargs -P "${MONTHS_AT_ONCE:-4}" -I{} bash -c 'step --month {} "$@"' _ "$@"
