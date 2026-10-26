#!/bin/bash
# File checks (files.py) and the wzsg comparison for every month folder that
# `pmskills download trades-exchange-v2` wrote. No RPC; run it in its own job:
#   sbatch validate_months.sbatch RAW_DIR OUT_DIR [MONTH ...]   (its own job: ~150 GB per month)
# Each month is decoded to a temporary Parquet (deleted afterwards); results go to
# OUT_DIR/<month>_files.json and OUT_DIR/<month>_wzsg.json. wzsg (~/polygon_poc_data/wzsg) starts at
# its first event, block 86,127,122, and ends at the last block it has scanned, so its comparison
# covers the overlap; our events before its first block are counted separately (expected 0).
set -u
RAW=$1; OUT=$2; shift 2
HERE=$(cd "$(dirname "$0")" && pwd); cd "$HERE"
PY="$HOME/.local/bin/uv run --no-sync --project $HERE/../.. --with eth-abi --with pycryptodome --with rlp --with trie python"
WZ=$HOME/polygon_poc_data/wzsg; TMP=$HOME/polygon_node/v2_decoded; mkdir -p "$OUT" "$TMP"
WZ_FIRST=86127122
WZ_LAST=$($PY -c "import polars as pl; print(pl.scan_parquet('$WZ/**/*.parquet').select(pl.col('block_number').max()).collect().item())")
FAIL=0
for d in $(if [ $# -gt 0 ]; then printf "$RAW/%s\n" "$@"; else ls -d "$RAW"/20*; fi); do
  m=$(basename "$d")
  read A B < <($PY -c "import json; r=[json.loads(x) for x in open('$d/_manifest.jsonl')]; print(min(x['first'] for x in r), max(x['last'] for x in r))")
  echo "$m blocks $A-$B $(date -u +%T)"
  $PY -m pmskills.exchange_v2.decode "$d" "$TMP/$m.parquet" > "$OUT/${m}_decode.json" || FAIL=1
  $PY files.py --raw "$d" --decoded "$TMP/$m.parquet" --start-block "$A" --end-block "$B" > "$OUT/${m}_files.json" || FAIL=1
  $PY -c "import json; r=json.load(open('$OUT/${m}_files.json')); print('files', {k: v['pass'] for k, v in r.items() if k != 'all_pass'})"
  a=$(( A > WZ_FIRST ? A : WZ_FIRST )); b=$(( B < WZ_LAST ? B : WZ_LAST ))
  if [ "$a" -le "$b" ]; then
    $PY compare_wzsg.py "$TMP/$m.parquet" "$WZ" "$a" "$b" > "$OUT/${m}_wzsg.json" || FAIL=1
    $PY -c "import json; r=json.load(open('$OUT/${m}_wzsg.json')); print('wzsg', $a, $b, r['status'], {k: r.get(k) for k in ['rows_ours','rows_wzsg','only_ours','only_wzsg']})"
  fi
  $PY -c "import polars as pl; print('events before wzsg first block:', pl.scan_parquet('$TMP/$m.parquet').filter(pl.col('block_number') < $WZ_FIRST).select(pl.len()).collect().item())"
  rm -f "$TMP/$m.parquet"
done
exit $FAIL
