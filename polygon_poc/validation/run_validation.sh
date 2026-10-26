#!/bin/bash
# All integrity checks for one week extracted twice (WEEK/extract_A, WEEK/extract_B); results go
# to WEEK/validation/*.json and WEEK/run_manifest.json. Run inside the node's allocation:
#   srun --jobid=<node job> --overlap -c 32 bash run_validation.sh WEEK A B T0 T1 COMMIT [WZSG_DIR]
set -euo pipefail
WEEK=$1; A=$2; B=$3; T0=$4; T1=$5; COMMIT=$6; WZSG=${7:-$HOME/polygon_poc_data/wzsg}
HERE=$(cd "$(dirname "$0")" && pwd); V=$WEEK/validation; mkdir -p "$V"; cd "$HERE"
PY="$HOME/.local/bin/uv run --no-sync --project $HOME/pm-polygon-poc --with eth-abi --with pycryptodome --with rlp --with trie python"
BLK="--start-block $A --end-block $B"
t() { echo "$(date -u +%T) $*"; }

t "decode both extractions with the current code"
for x in A B; do $PY ../collector/decode.py "$WEEK/extract_$x/raw" "$WEEK/extract_$x/order_filled.parquet"; done

t "files A, files B, chain checks (parallel)"
$PY files.py --raw "$WEEK/extract_A/raw" --decoded "$WEEK/extract_A/order_filled.parquet" $BLK > "$V/files_A.json" &
$PY files.py --raw "$WEEK/extract_B/raw" --decoded "$WEEK/extract_B/order_filled.parquet" $BLK > "$V/files_B.json" &
$PY chain.py --raw "$WEEK/extract_A/raw" --decoded "$WEEK/extract_A/order_filled.parquet" $BLK --out "$V" > "$V/chain.json"
wait

t "independent extractions, external sources, wzsg (parallel)"
$PY compare_extractions.py "$WEEK/extract_A/order_filled.parquet" "$WEEK/extract_B/order_filled.parquet" > "$V/compare_extractions.json" &
$PY canonical.py --headers "$V/headers.parquet" $BLK > "$V/canonical.json" &
$PY compare_wzsg.py "$WEEK/extract_A/order_filled.parquet" "$WZSG" "$A" "$B" http://127.0.0.1:8545 > "$V/compare_wzsg.json"
wait

t "reproducibility manifest"
$PY manifest.py --week "$WEEK" $BLK --start-ts "$T0" --end-ts "$T1" --commit "$COMMIT" --node "$HOME/polygon_node" > "$WEEK/run_manifest.json"
t "done"
