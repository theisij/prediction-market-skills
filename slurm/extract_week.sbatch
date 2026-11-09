#!/bin/bash
#SBATCH -J extract_week
#SBATCH -c 32
#SBATCH --mem=64G
#SBATCH -t 1-00:00:00
#SBATCH -o %x_%j.log
# Fetch and decode one block range from the node's RPC on 127.0.0.1, so it must run on the node's
# host. Extracts the validation week of polygon_node/DATA_INTEGRITY_REPORT.md; from the repo root:
#   sbatch -w <node host> slurm/extract_week.sbatch START END OUTDIR [WORKERS] [UNIT]
# Stages are timed separately (fetch, then decode + Parquet write); peak RSS via /usr/bin/time.
set -euo pipefail
START=$1; END=$2; OUT=$3; W=${4:-16}; UNIT=${5:-500}
source slurm/env.sh
OUT=$(realpath -m "$OUT"); cd polygon_node/validation
PY="uv run --no-sync --project ../.. python"
mkdir -p "$OUT"
echo "host $(hostname) start $(date -u +%FT%TZ) blocks $START-$END workers $W unit $UNIT"
/usr/bin/time -v $PY fetch_range.py --start "$START" --end "$END" --out "$OUT/raw" --workers "$W" --unit "$UNIT" \
  2> "$OUT/fetch_time.txt" | tee -a "$OUT/fetch.log"   # -a: a resumed run keeps every run's summary
/usr/bin/time -v $PY decode_dir.py "$OUT/raw" "$OUT/order_filled.parquet" 2> "$OUT/decode_time.txt" | tee "$OUT/decode.log"
du -s --block-size=1M "$OUT/raw" "$OUT/order_filled.parquet"
echo "done $(date -u +%FT%TZ)"
