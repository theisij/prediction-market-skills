#!/bin/bash
#SBATCH -J node
#SBATCH -c 64
#SBATCH --mem=200G
#SBATCH -t 7-00:00:00
#SBATCH -o %x_%j.log
# Bor on one node, RPC on 127.0.0.1, serving the chain stored by slurm/snapshot.sbatch, so it
# refuses to start while a snapshot job runs or the chain is incomplete. A local Heimdall-v2 runs
# only when HEIMDALL_URL is empty. Restartable: each resumes from its database under $NODE. Writes a
# resource log (sync height, RSS, disk, P2P bytes) every minute. Submit from the repo root, after
# the snapshot job if one is queued:
#   sbatch [--dependency=afterok:<snapshot job>] slurm/node.sbatch
# then run slurm/node_downloads.sh with this job's id. By default Bor runs offline, with no peers
# and no log indexer (which slows eth_getLogs about 10x), and asks PublicNode's Heimdall for spans:
# a node on network storage cannot keep up with the chain, so a new snapshot extends it instead.
# To sync from peers, submit with HEIMDALL_URL= BOR_ARGS= (both empty) and --export=ALL.
source slurm/env.sh
if running snapshot R; then echo "wait for the snapshot job to finish"; exit 1; fi
HEIMDALL_URL=${HEIMDALL_URL-https://polygon-heimdall-rest.publicnode.com}
BOR_ARGS=${BOR_ARGS-"--maxpeers 0 --nodiscover --history.logs.disable"}
if [ -e "$NODE/bor.new.ready" ]; then  # snapshot.sbatch's marker of a swap it has not finished
  echo "a snapshot job was cut off mid-swap: resubmit slurm/snapshot.sbatch to finish it"; exit 1
fi
if [ -n "$HEIMDALL_URL" ] && [ ! -d "$NODE/bor" ]; then  # offline, Bor serves only the chain on disk
  echo "no chain in $NODE/bor: run slurm/snapshot.sbatch first"; exit 1
fi
B=$NODE/bin; L=$NODE/logs; mkdir -p "$L"
echo "host $(hostname) start $(date -u +%FT%TZ)"
HEIMDALL_URL=$HEIMDALL_URL bash polygon_node/setup.sh || exit 1   # idempotent; verifies binaries and genesis

# A local Heimdall runs only when Bor uses it, that is when HEIMDALL_URL is empty.
HP=
if [ -z "${HEIMDALL_URL:-}" ]; then
  "$B/heimdalld" start --home "$NODE/heimdall" > "$L/heimdall.log" 2>&1 &
  HP=$!
  until curl -sf http://127.0.0.1:1317/bor/spans/latest >/dev/null 2>&1; do sleep 5; kill -0 $HP || { echo "heimdall died"; tail -20 "$L/heimdall.log"; exit 1; }; done
  echo "heimdall REST up $(date -u +%FT%TZ)"
fi
echo "bor uses heimdall ${HEIMDALL_URL:-http://127.0.0.1:1317}, extra args: ${BOR_ARGS:-none}"
"$B/bor" server --config "$NODE/bor_config.toml" ${HEIMDALL_URL:+--bor.heimdall "$HEIMDALL_URL"} ${BOR_ARGS:-} > "$L/bor_$SLURM_JOB_ID.log" 2>&1 &
BP=$!
# stop PID SECS [LOG]: SIGINT, then SIGKILL after SECS (counted from "Blockchain stopped" in LOG if
# given). Bor persists its state and logs "Blockchain stopped", then can idle forever without
# exiting, holding the datadir lock; pebble's WAL makes the kill safe at that point.
stop() {
  kill -INT "$1" 2>/dev/null
  for ((t = 0; t < 600; t++)); do
    kill -0 "$1" 2>/dev/null || return 0
    if [ -z "${3:-}" ] || grep -q "Blockchain stopped" "$3"; then ((t >= $2)) && break; fi
    sleep 1
  done
  echo "killing $1 $(date -u +%FT%TZ)"; kill -9 "$1" 2>/dev/null; wait "$1" 2>/dev/null
}
BLOG=$L/bor_$SLURM_JOB_ID.log
trap 'stop $BP 60 "$BLOG"; [ -z "$HP" ] || stop $HP 60; exit 0' TERM INT

rpc() { curl -s -m 10 -H 'content-type: application/json' -d "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"$1\",\"params\":${2:-[]}}" http://127.0.0.1:8545; }
echo "utc,block,block_ts,peers,bor_rss_gb,heimdall_rss_gb,disk_gb,p2p_in_gb,p2p_out_gb" > "$L/resources_$SLURM_JOB_ID.csv"
i=0
while kill -0 $BP 2>/dev/null; do
  blk=$(rpc eth_getBlockByNumber '["latest",false]' | $PY -c 'import sys,json;r=json.load(sys.stdin)["result"];print(int(r["number"],16),int(r["timestamp"],16))' 2>/dev/null | tr ' ' ,)
  peers=$(rpc net_peerCount | $PY -c 'import sys,json;print(int(json.load(sys.stdin)["result"],16))' 2>/dev/null)
  p2p=$(rpc debug_metrics '[true]' | $PY -c 'import sys,json;m=json.load(sys.stdin)["result"]["p2p"];print(round(m["ingress"]["Overall"]["Count"]/1e9,3) if isinstance(m["ingress"],dict) and "Overall" in m["ingress"] else round(m["ingress"]["Count"]/1e9,3) if "Count" in m["ingress"] else "",end=",");print(round(m["egress"]["Overall"]["Count"]/1e9,3) if isinstance(m["egress"],dict) and "Overall" in m["egress"] else "")' 2>/dev/null)
  rb=$(awk '/VmRSS/{printf "%.1f",$2/1048576}' /proc/$BP/status); rh=$([ -z "$HP" ] || awk '/VmRSS/{printf "%.1f",$2/1048576}' /proc/$HP/status)
  (( i % 10 == 0 )) && disk=$(du -s --block-size=1G "$NODE/bor" "$NODE/heimdall" | awk '{s+=$1} END{print s}')
  echo "$(date -u +%FT%TZ),${blk:-,},$peers,$rb,$rh,$disk,${p2p:-,}" >> "$L/resources_$SLURM_JOB_ID.csv"
  # Bor stopped by a SIGINT sent to it directly (pkill): enforce the same bounded exit
  grep -q "Blockchain stopped" "$BLOG" && stop $BP 60 "$BLOG"
  i=$((i+1)); sleep 60 & wait $!   # wait, unlike sleep, is interrupted by the trap
done
echo "bor exited $(date -u +%FT%TZ)"; tail -30 "$BLOG"; [ -z "$HP" ] || stop $HP 60
