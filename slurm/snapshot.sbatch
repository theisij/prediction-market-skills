#!/bin/bash
#SBATCH -J snapshot
#SBATCH -c 16
#SBATCH --mem=48G
#SBATCH -t 1-00:00:00
#SBATCH -o %x_%j.log
# Stream PublicNode's full Bor snapshot into $NODE/bor: the base (blocks 0 to 75,817,088), which
# never changes, and the newest part (block 75,817,089 to its head, about 3.8 TB), which PublicNode
# refreshes. The node serves eth_getLogs up to the part's head, so each monthly update starts here.
# Find the part's name (polygon-bor-part-75817089-<head>) at https://snapshots.publicnode.com/ and
# submit from the repo root, with no node job running:
#   sbatch slurm/snapshot.sbatch polygon-bor-part-75817089-96581439
# The first run fetches base and part in parallel and records the base's files in $NODE/base.files.
# A later run fetches only the new part, hard-links the base files over from $NODE/bor and deletes
# the old part, so it needs room for two parts at once. Each part took about 3 h at 340 MB/s. The
# current $NODE/bor stays whole until the final swap, so an interrupted run can simply be resubmitted.
set -euo pipefail
source slurm/env.sh
PART=${1:?name of the part snapshot, polygon-bor-part-75817089-<head>}
[[ $PART == polygon-bor-part-75817089-* ]] || { echo "not a part snapshot: $PART"; exit 1; }
if [ -n "$(squeue -h -u "$USER" -n node -o %i)" ]; then echo "stop the node job first"; exit 1; fi
BASE=polygon-bor-base-0-75817088
NEW=$NODE/bor.new
if [ ! -e "$NODE/bor" ] && [ -d "$NODE/bor.old" ]; then mv "$NODE/bor.old" "$NODE/bor"; fi  # cut-off swap
rm -rf "$NEW"; mkdir -p "$NEW"

get() {  # get NAME DIR LIST: stream one snapshot into DIR and write the paths of its files to LIST
  echo "$(date -u +%FT%TZ) start $1 -> $2"
  $PY polygon_node/fetch.py "https://snapshots.publicnode.com/$1.tar.lz4" - --conns 64 --chunk-mb 64 \
    | uv run --no-sync --with lz4 python polygon_node/unlz4.py | tar xv -C "$2" | grep -v '/$' > "$3"
  echo "$(date -u +%FT%TZ) done $1: $(wc -l < "$3") files"
}

if [ -s "$NODE/base.files" ] && [ -d "$NODE/bor" ]; then
  SRC=$NODE/bor                                   # refresh: the base files sit in the current folder
  get "$PART" "$NEW" "$NODE/part.files"
else
  SRC=$NODE/bor.base; rm -rf "$SRC"; mkdir -p "$SRC"
  get "$BASE" "$SRC" "$NODE/base.files.tmp" & B=$!
  get "$PART" "$NEW" "$NODE/part.files"
  wait $B; mv "$NODE/base.files.tmp" "$NODE/base.files"
fi
while read -r f; do
  if [ ! -e "$NEW/$f" ]; then mkdir -p "$(dirname "$NEW/$f")"; ln "$SRC/$f" "$NEW/$f"; fi
done < "$NODE/base.files"
missing=0; while read -r f; do [ -e "$NEW/$f" ] || missing=$((missing + 1)); done < "$NODE/base.files"
[ "$missing" -eq 0 ] || { echo "$missing base files missing from $NEW"; exit 1; }

if [ -e "$NODE/bor" ]; then mv "$NODE/bor" "$NODE/bor.old"; fi
mv "$NEW" "$NODE/bor"
rm -rf "$NODE/bor.old" "$NODE/bor.base"
echo "$(date -u +%FT%TZ) $NODE/bor holds $BASE and $PART"; du -s --block-size=1G "$NODE/bor"
