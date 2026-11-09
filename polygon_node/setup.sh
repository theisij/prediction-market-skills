#!/bin/bash
# Install Bor and Heimdall-v2 without root and lay out the Heimdall home.
# Usage: NODE=~/polygon_node bash polygon_node/setup.sh   (in a job, not on a login node; slurm/node.sbatch runs it)
set -euo pipefail
BOR_V=2.10.3; HEIMDALL_V=0.12.2
NODE=${NODE:-$HOME/polygon_node}; HERE=$(cd "$(dirname "$0")" && pwd)
mkdir -p "$NODE/bin" "$NODE/pkg"; cd "$NODE/pkg"

# Release .deb packages, checked against the published checksums, unpacked with ar + tar.
for spec in "bor v$BOR_V bor-v$BOR_V-amd64.deb" "heimdall-v2 v$HEIMDALL_V heimdall-v$HEIMDALL_V-amd64.deb"; do
  set -- $spec
  curl -sSfLO "https://github.com/0xPolygon/$1/releases/download/$2/$3"
  curl -sSfLO "https://github.com/0xPolygon/$1/releases/download/$2/$3.checksum"
  sha256sum -c "$3.checksum"
  rm -rf x && mkdir x && (cd x && ar x "../$3" && tar xf data.tar.*)
  find x -type f -perm -u+x \( -name bor -o -name heimdalld \) -exec cp {} "$NODE/bin/" \;
done
"$NODE/bin/bor" version | head -3; "$NODE/bin/heimdalld" version --home "$NODE/heimdall.init"

# Heimdall home: init writes node_key and default config; replace config with the mainnet
# templates, bind every service to localhost and drop the template's external address.
H=$NODE/heimdall
[ -f "$H/config/node_key.json" ] || "$NODE/bin/heimdalld" init poc --chain-id heimdallv2-137 --home "$H.init" >/dev/null 2>&1
mkdir -p "$H/config"; cp -n "$H.init/config/node_key.json" "$H.init/config/priv_validator_key.json" "$H/config/" 2>/dev/null || true
mkdir -p "$H/data"; [ -f "$H/data/priv_validator_state.json" ] || cp "$H.init/data/priv_validator_state.json" "$H/data/" 2>/dev/null || true
T=https://raw.githubusercontent.com/0xPolygon/heimdall-v2/v$HEIMDALL_V/packaging/templates/config/mainnet
for f in app.toml config.toml client.toml; do curl -sSfL "$T/$f" -o "$H/config/$f"; done
# Extra peers (id@ip:port, comma-separated) from $NODE/heimdall_peers.txt: Polygon's own sentries
# accept the handshake and then drop new inbound peers (full on 2026-10-25), so we add community
# nodes found by probing Bor's peers.
if [ -s "$NODE/heimdall_peers.txt" ]; then
  EXTRA=$(tr -d '[:space:]' < "$NODE/heimdall_peers.txt")
  sed -i -E "s#^persistent_peers = \"(.*)\"#persistent_peers = \"$EXTRA,\1\"#" "$H/config/config.toml"
fi
sed -i -e 's#^external_address = .*#external_address = ""#' -e 's#^moniker = .*#moniker = "poc"#' "$H/config/config.toml"
sed -i -e 's#tcp://0.0.0.0:1317#tcp://127.0.0.1:1317#' -e 's#localhost:9090#127.0.0.1:9090#' -e 's#0.0.0.0:9090#127.0.0.1:9090#' \
       -e 's#^comet_bft_rpc_url = .*#comet_bft_rpc_url = "http://127.0.0.1:26657"#' "$H/config/app.toml"
# Mainnet genesis (4 GB), fetched in parallel ranges until its SHA-512 checks out; fetch.py resumes
# an interrupted download from genesis.json.done. A file that fails the check is removed, so the
# next run downloads it afresh.
G=https://storage.googleapis.com/mainnet-heimdallv2-genesis/migrated_dump-genesis.json
# Skipped when Bor uses a remote Heimdall (HEIMDALL_URL set), as node.sbatch then runs no local one.
if [ -z "${HEIMDALL_URL:-}" ] && [ ! -f "$H/config/genesis.sha512.ok" ]; then
  uv run --no-sync --project "$HERE/.." python "$HERE/fetch.py" "$G" "$H/config/genesis.json" --conns 32 | tail -1
  curl -sSfL "$G.sha512" | awk "{print \$1\"  $H/config/genesis.json\"}" | sha512sum -c - \
    || { rm -f "$H/config/genesis.json" "$H/config/genesis.json.done"; echo "genesis checksum failed"; exit 1; }
  touch "$H/config/genesis.sha512.ok"
fi
sed "s#NODE#$NODE#g" "$HERE/bor_config.toml" > "$NODE/bor_config.toml"
echo "setup done"
