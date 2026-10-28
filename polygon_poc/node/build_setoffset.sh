#!/bin/bash
# Build setoffset against the Bor source of the running release (Go toolchain in $NODE/go, no root).
set -euo pipefail
NODE=${NODE:-$HOME/polygon_node}; HERE=$(cd "$(dirname "$0")" && pwd); GO_V=1.26.8; BOR_V=2.10.3
[ -x "$NODE/go/bin/go" ] || curl -sSfL "https://go.dev/dl/go$GO_V.linux-amd64.tar.gz" | tar xz -C "$NODE"
[ -d "$NODE/src/bor" ] || git clone -q --depth 1 --branch "v$BOR_V" https://github.com/0xPolygon/bor.git "$NODE/src/bor"
mkdir -p "$NODE/src/bor/cmd/setoffset"; cp "$HERE/setoffset/main.go" "$NODE/src/bor/cmd/setoffset/"
cd "$NODE/src/bor" && GOTOOLCHAIN=local "$NODE/go/bin/go" build -o "$NODE/bin/setoffset" ./cmd/setoffset
echo "built $NODE/bin/setoffset"
