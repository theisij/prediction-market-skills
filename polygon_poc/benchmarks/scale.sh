#!/bin/bash
# Worker-scaling benchmark: fetch.py with 1, 4, 8, 16 (and 32) worker processes, each on its own
# block range of equal length (distinct ranges so no run reads blocks another run warmed up).
# Run inside the node's allocation:  srun --jobid=<node job> --overlap -n1 -c 32 bash scale.sh FIRST LEN
set -euo pipefail
FIRST=$1; LEN=${2:-3000}; UNIT=${UNIT:-100}
HERE=$(cd "$(dirname "$0")" && pwd); OUT=${OUT:-$HOME/polygon_node/bench}; mkdir -p "$OUT"
cd "$HERE/../collector"
s=$FIRST
for w in 1 4 8 16 32; do
  rm -rf "$OUT/w$w"
  ~/.local/bin/uv run --no-sync --project "$HERE/../.." python -m pmskills.exchange_v2.fetch --start $s --end $((s+LEN-1)) \
      --unit $UNIT --workers $w --out "$OUT/w$w" | tail -1 | tee -a "$HERE/scale_results.jsonl"
  s=$((s+LEN))
done
