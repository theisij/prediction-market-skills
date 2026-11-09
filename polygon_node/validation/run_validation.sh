#!/bin/bash
# All integrity checks for one week extracted twice (WEEK/extract_A, WEEK/extract_B); results go
# to WEEK/validation/*.json and WEEK/run_manifest.json. Run inside the node's allocation:
#   WZSG=<wzsg folder> srun --jobid=<node job> --overlap -n1 -c 32 bash polygon_node/validation/run_validation.sh WEEK A B T0 T1 COMMIT [FROM_STAGE]
# Stages: 1 decode, 2 file and chain checks, 3 comparisons and external sources, 4 manifest.
# Parallel steps are each waited for, so one failure never cuts the others short.
set -uo pipefail
WEEK=$(realpath -m "$1"); A=$2; B=$3; T0=$4; T1=$5; COMMIT=$6; FROM=${7:-1}
[ "$FROM" -gt 3 ] || : "${WZSG:?set WZSG to the wzsg dataset folder}"  # read by stage 3 only
HERE=$(cd "$(dirname "$0")" && pwd); V=$WEEK/validation; mkdir -p "$V"; cd "$HERE"
PY="uv run --no-sync --project $HERE/../.. --with eth-abi --with pycryptodome --with rlp --with trie python"
BLK="--start-block $A --end-block $B"
FAIL=0
t() { echo "$(date -u +%T) $*"; }
waitall() { for p in $(jobs -p); do wait "$p" || FAIL=1; done; }

if [ "$FROM" -le 1 ]; then
  t "1 decode both extractions with the current code"
  for x in A B; do $PY decode_dir.py "$WEEK/extract_$x/raw" "$WEEK/extract_$x/order_filled.parquet" || FAIL=1; done
fi
if [ "$FROM" -le 2 ]; then
  t "2 files A then files B (each ~100 GB peak), chain checks alongside"
  $PY chain.py --raw "$WEEK/extract_A/raw" --decoded "$WEEK/extract_A/order_filled.parquet" $BLK --out "$V" > "$V/chain.json" &
  for x in A B; do
    $PY files.py --raw "$WEEK/extract_$x/raw" --decoded "$WEEK/extract_$x/order_filled.parquet" $BLK > "$V/files_$x.json" || FAIL=1
  done
  waitall
fi
if [ "$FROM" -le 3 ]; then
  t "3 independent extractions, external sources, wzsg (parallel)"
  $PY compare_extractions.py "$WEEK/extract_A/order_filled.parquet" "$WEEK/extract_B/order_filled.parquet" > "$V/compare_extractions.json" &
  $PY canonical.py --headers "$V/headers.parquet" $BLK > "$V/canonical.json" &
  $PY compare_wzsg.py "$WEEK/extract_A/order_filled.parquet" "$WZSG" "$A" "$B" http://127.0.0.1:8545 > "$V/compare_wzsg.json" &
  waitall
fi
t "4 reproducibility manifest"
$PY manifest.py --week "$WEEK" $BLK --start-ts "$T0" --end-ts "$T1" --commit "$COMMIT" --node "${NODE:-$HOME/polygon_node}" \
  --node-job "${SLURM_JOB_ID:-*}" > "$WEEK/run_manifest.json" || FAIL=1
# The scripts exit 0 when a check fails; the manifest collects every status. FAIL or NOT RUN fails
# the run; NOT VERIFIED (an external source unreachable) is listed but does not.
$PY - "$WEEK/run_manifest.json" <<'PYEOF' || FAIL=1
import json, sys
def leaves(d, path=""):
    for k, v in d.items():
        yield from leaves(v, f"{path}{k}.") if isinstance(v, dict) else [(path + k, v)]
bad = [(k, v) for k, v in leaves(json.load(open(sys.argv[1]))["validation"]) if v != "PASS"]
for k, v in bad:
    print(f"  {v}: {k}")
sys.exit(any(v in ("FAIL", "NOT RUN") for _, v in bad))
PYEOF
t "done, failures: $FAIL"
exit $FAIL
