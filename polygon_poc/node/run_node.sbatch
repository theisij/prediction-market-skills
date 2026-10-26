#!/bin/bash
#SBATCH -J pgnode
#SBATCH -p gpunormal
#SBATCH -c 64
#SBATCH --mem=200G
#SBATCH -t 7-00:00:00
#SBATCH -o /gpfs/home/ffr7/pmskills_jobs/polygon_poc/node_%j.log
# Heimdall-v2 + Bor on one node, all RPC on 127.0.0.1. Restartable: both resume from their
# databases under $NODE. Writes a resource log (sync height, RSS, disk, P2P bytes) every minute.
NODE=${NODE:-$HOME/polygon_node}; B=$NODE/bin; L=$NODE/logs; mkdir -p "$L"
echo "host $(hostname) start $(date -u +%FT%TZ)"
export PATH=$HOME/miniconda/bin:$PATH
NODE=$NODE bash "$HOME/pm-polygon-poc/polygon_poc/node/setup.sh" || exit 1   # idempotent; verifies binaries and genesis

"$B/heimdalld" start --home "$NODE/heimdall" > "$L/heimdall.log" 2>&1 &
HP=$!
# HEIMDALL_URL overrides the local Heimdall for Bor (fallback while the local one has no peers);
# the local Heimdall still runs and syncs on its own.
if [ -z "${HEIMDALL_URL:-}" ]; then
  until curl -sf http://127.0.0.1:1317/bor/spans/latest >/dev/null 2>&1; do sleep 5; kill -0 $HP || { echo "heimdall died"; tail -20 "$L/heimdall.log"; exit 1; }; done
  echo "heimdall REST up $(date -u +%FT%TZ)"
fi
echo "bor uses heimdall ${HEIMDALL_URL:-http://127.0.0.1:1317}, extra args: ${BOR_ARGS:-none}"
# BOR_ARGS: extra bor flags, e.g. offline extraction from the stored chain:
#   BOR_ARGS="--maxpeers 0 --nodiscover --history.logs.disable"
"$B/bor" server --config "$NODE/bor_config.toml" ${HEIMDALL_URL:+--bor.heimdall "$HEIMDALL_URL"} ${BOR_ARGS:-} > "$L/bor_$SLURM_JOB_ID.log" 2>&1 &
BP=$!
trap 'kill -INT $BP; wait $BP; kill -INT $HP; wait $HP' TERM INT

rpc() { curl -s -m 10 -H 'content-type: application/json' -d "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"$1\",\"params\":${2:-[]}}" http://127.0.0.1:8545; }
echo "utc,block,block_ts,peers,bor_rss_gb,heimdall_rss_gb,disk_gb,p2p_in_gb,p2p_out_gb" > "$L/resources_$SLURM_JOB_ID.csv"
i=0
while kill -0 $BP 2>/dev/null; do
  blk=$(rpc eth_getBlockByNumber '["latest",false]' | python3 -c 'import sys,json;r=json.load(sys.stdin)["result"];print(int(r["number"],16),int(r["timestamp"],16))' 2>/dev/null | tr ' ' ,)
  peers=$(rpc net_peerCount | python3 -c 'import sys,json;print(int(json.load(sys.stdin)["result"],16))' 2>/dev/null)
  p2p=$(rpc debug_metrics '[true]' | python3 -c 'import sys,json;m=json.load(sys.stdin)["result"]["p2p"];print(round(m["ingress"]["Overall"]["Count"]/1e9,3) if isinstance(m["ingress"],dict) and "Overall" in m["ingress"] else round(m["ingress"]["Count"]/1e9,3) if "Count" in m["ingress"] else "",end=",");print(round(m["egress"]["Overall"]["Count"]/1e9,3) if isinstance(m["egress"],dict) and "Overall" in m["egress"] else "")' 2>/dev/null)
  rb=$(awk '/VmRSS/{printf "%.1f",$2/1048576}' /proc/$BP/status); rh=$(awk '/VmRSS/{printf "%.1f",$2/1048576}' /proc/$HP/status)
  (( i % 10 == 0 )) && disk=$(du -s --block-size=1G "$NODE/bor" "$NODE/heimdall" | awk '{s+=$1} END{print s}')
  echo "$(date -u +%FT%TZ),${blk:-,},$peers,$rb,$rh,$disk,${p2p:-,}" >> "$L/resources_$SLURM_JOB_ID.csv"
  i=$((i+1)); sleep 60
done
echo "bor exited $(date -u +%FT%TZ)"; tail -30 "$L/bor_$SLURM_JOB_ID.log"; kill -INT $HP; wait $HP
