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
# submit from the repo root, with no node job running, and start the node once it has finished:
#   J=$(sbatch --parsable slurm/snapshot.sbatch polygon-bor-part-75817089-96581439)
#   sbatch --dependency=afterok:$J slurm/node.sbatch
# The first run fetches base and part in parallel and records the base's files in $NODE/base.files.
# A later run fetches only the new part, hard-links the base files over from $NODE/bor and deletes
# the old part, so it needs room for two parts at once. Each part took about 3 h at 340 MB/s. The
# current $NODE/bor stays whole until the final swap, so an interrupted run can simply be resubmitted:
# a part or base already downloaded is kept, and a swap cut off midway is finished in seconds.
set -euo pipefail
source slurm/env.sh
PART=${1:?name of the part snapshot, polygon-bor-part-75817089-<head>}
[[ $PART == polygon-bor-part-75817089-* ]] || { echo "not a part snapshot: $PART"; exit 1; }
# a running or stopping node; one queued behind this job (--dependency) is what the docs ask for
if running node R,CG; then echo "stop the node job first"; exit 1; fi
if running snapshot R; then echo "another snapshot job is running"; exit 1; fi
BASE=polygon-bor-base-0-75817088
NEW=$NODE/bor.new
READY=$NODE/bor.new.ready  # bor.new is complete: holds its part's name from the last base link to the swap
GOT=$NODE/bor.new.got      # bor.new holds the whole part: its name, from the end of its download to the swap
swap() {  # bor.new becomes bor; safe to rerun from any point at which an earlier swap was cut off
  if [ -d "$NEW" ]; then
    if [ -e "$NODE/bor" ]; then rm -rf "$NODE/bor.old"; mv "$NODE/bor" "$NODE/bor.old"; fi
    mv "$NEW" "$NODE/bor"
  fi
  rm -rf "$NODE/bor.old" "$NODE/bor.base"; rm -f "$READY" "$GOT"
}
if [ -e "$READY" ]; then  # a run cut off inside the swap: finish it, then fetch PART if it was another
  DONE_PART=$(cat "$READY"); swap
  echo "$(date -u +%FT%TZ) finished the swap of an interrupted run of $DONE_PART"
  [ "$DONE_PART" != "$PART" ] || exit 0
fi
# No bor but a bor.old: a swap cut off by a version of this job without the marker; bor.old is whole.
if [ ! -e "$NODE/bor" ] && [ -d "$NODE/bor.old" ]; then mv "$NODE/bor.old" "$NODE/bor"; fi
rm -rf "$NODE/bor.old"  # left over from a cut-off cleanup
if [ -d "$NEW" ] && [ "$(cat "$GOT" 2>/dev/null)" = "$PART" ]; then
  echo "$(date -u +%FT%TZ) $PART is already in $NEW, from an interrupted run"
else
  rm -f "$GOT"; rm -rf "$NEW"; mkdir -p "$NEW"
fi

# get NAME DIR LIST: stream one snapshot into DIR and write the paths of its files to LIST. The
# fetch's progress lines carry NAME, so the base's and the part's are told apart in the one log.
get() {
  echo "$(date -u +%FT%TZ) start $1 -> $2"
  n=$($PY polygon_node/fetch.py "https://snapshots.publicnode.com/$1.tar.lz4" - --conns 64 --chunk-mb 64 \
        2> >(sed -u "s/^/$1 /" >&2) \
      | uv run --no-sync --with lz4==4.4.5 python polygon_node/unlz4.py | tar xv -C "$2" | grep -v '/$' \
      | tee "$3" | wc -l) || return  # explicit: set -e does not apply inside `get ... || P=$?`
  echo "$(date -u +%FT%TZ) done $1: $n files"
}
fetch_part() {  # the part into bor.new, unless an interrupted run already got it
  if [ ! -e "$GOT" ]; then get "$PART" "$NEW" /dev/null || return; echo "$PART" > "$GOT"; fi
}

SRC=
if [ -s "$NODE/base.files" ] && [ -d "$NODE/bor" ]; then
  SRC=$NODE/bor          # refresh: the base files sit in the current folder
elif [ -s "$NODE/base.files" ] && [ -d "$NODE/bor.base" ]; then
  SRC=$NODE/bor.base     # a first run whose part failed: its base is whole
fi
if [ -n "$SRC" ]; then
  # every base file must be there to be linked: find out now, not after the part's 3 hours
  missing=$(while read -r f; do [ -e "$SRC/$f" ] || echo "$f"; done < "$NODE/base.files" | wc -l)
  [ "$missing" -eq 0 ] || { echo "$missing base files missing from $SRC"; exit 1; }
  fetch_part
else
  SRC=$NODE/bor.base; rm -rf "$SRC"; mkdir -p "$SRC"
  get "$BASE" "$SRC" "$NODE/base.files.tmp" & B=$!
  P=0; fetch_part || P=$?
  wait $B; mv "$NODE/base.files.tmp" "$NODE/base.files"  # kept even when the part failed
  [ "$P" -eq 0 ] || exit "$P"
fi
while read -r f; do  # set -e stops the job on a base file that cannot be linked
  if [ ! -e "$NEW/$f" ]; then mkdir -p "$(dirname "$NEW/$f")"; ln "$SRC/$f" "$NEW/$f"; fi
done < "$NODE/base.files"
echo "$PART" > "$READY"
swap
echo "$(date -u +%FT%TZ) $NODE/bor holds $BASE and $PART"; du -s --block-size=1G "$NODE/bor"
