#!/bin/bash
# File checks (files.py) and the wzsg comparison for every month folder that
# `pmskills download trades-v2` wrote, in chunks of CHUNK units (about the size of the
# validation week, which the checks hold in memory). No RPC; run it in its own job:
#   sbatch slurm/validate_months.sbatch RAW_DIR OUT_DIR [MONTH ...]
# A chunk is a folder of links to its unit files with the manifest records of those units, so
# files.py checks it as one extraction; the chunks of a month tile it. Each chunk is decoded to a
# temporary Parquet (deleted afterwards); results go to OUT_DIR/<month>_<first block>_{files,wzsg}.json.
# wzsg ($WZSG) starts at its first event, block 86,127,122, and ends at the last
# block it has scanned, so its comparison covers the overlap; our events before its first block
# are counted separately. Exits non-zero, after cleaning up, if a command or a check failed.
set -u
FAIL=0
RAW=$(realpath -m "$1"); OUT=$(realpath -m "$2"); shift 2
CHUNK=${CHUNK:-250}
HERE=$(cd "$(dirname "$0")" && pwd); cd "$HERE"
PY="uv run --no-sync --project $HERE/../.. --with eth-abi --with pycryptodome --with rlp --with trie python"
WZ=${WZSG:?set WZSG to the wzsg dataset folder}; TMP=${NODE:-$HOME/polygon_node}/v2_check; mkdir -p "$OUT"
WZ_FIRST=86127122
WZ_LAST=$($PY -c "import polars as pl; print(pl.scan_parquet('$WZ/**/*.parquet').select(pl.col('block_number').max()).collect().item())")
for d in $(if [ $# -gt 0 ]; then printf "$RAW/%s\n" "$@"; else ls -d "$RAW"/20*; fi); do
  m=$(basename "$d")
  rm -rf "$TMP"; mkdir -p "$TMP"
  # one folder per chunk: links to its unit files and its units' manifest records; prints "dir first last"
  chunks=$($PY - "$d" "$TMP" "$CHUNK" <<'PYEOF'
import json, os, sys
src, tmp, size = sys.argv[1], sys.argv[2], int(sys.argv[3])
recs = [json.loads(x) for x in open(os.path.join(src, "_manifest.jsonl"))]
units = sorted({(r["first"], r["last"]) for r in recs})
for i in range(0, len(units), size):
    part = set(units[i : i + size])
    d = os.path.join(tmp, f"{min(part)[0]}")
    os.makedirs(d)
    for a, b in part:
        name = f"{a:010d}_{b:010d}.parquet"
        if os.path.exists(os.path.join(src, name)):
            os.symlink(os.path.join(src, name), os.path.join(d, name))
    with open(os.path.join(d, "_manifest.jsonl"), "w") as f:
        f.writelines(json.dumps(r) + "\n" for r in recs if (r["first"], r["last"]) in part)
    print(d, min(part)[0], max(part)[1])
PYEOF
) || FAIL=1
  while read -r c A B <&3; do  # fd 3: the commands below must not eat the list
    tag="${m}_$A"; echo "$tag blocks $A-$B $(date -u +%T)"
    $PY decode_dir.py "$c" "$c.parquet" > "$OUT/${tag}_decode.json" || FAIL=1
    $PY files.py --raw "$c" --decoded "$c.parquet" --start-block "$A" --end-block "$B" > "$OUT/${tag}_files.json" || FAIL=1
    $PY -c "import json, sys; r=json.load(open('$OUT/${tag}_files.json')); print('  files', r['all_pass'], [k for k, v in r.items() if k != 'all_pass' and not v['pass']]); sys.exit(not r['all_pass'])" || FAIL=1
    a=$(( A > WZ_FIRST ? A : WZ_FIRST )); b=$(( B < WZ_LAST ? B : WZ_LAST ))
    if [ "$a" -le "$b" ]; then
      $PY compare_wzsg.py "$c.parquet" "$WZ" "$a" "$b" > "$OUT/${tag}_wzsg.json" || FAIL=1
      $PY -c "import json, sys; r=json.load(open('$OUT/${tag}_wzsg.json')); print('  wzsg', $a, $b, r['status'], {k: r.get(k) for k in ['rows_ours', 'rows_wzsg', 'only_ours', 'only_wzsg']}, {k: v for k, v in r.get('field_mismatches', {}).items() if v}); sys.exit(r['status'] != 'PASS')" || FAIL=1
    fi
    if [ "$A" -lt "$WZ_FIRST" ]; then
      $PY -c "import polars as pl; print('  events before wzsg first block:', pl.scan_parquet('$c.parquet').filter(pl.col('block_number') < $WZ_FIRST).select(pl.len()).collect().item())"
    fi
    rm -f "$c.parquet"
  done 3<<< "$chunks"
done
rm -rf "$TMP"
exit $FAIL
