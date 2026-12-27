#!/bin/sh
# Downloads a pinned, checksum-verified toxiproxy-server (linux amd64) and runs it in the foreground.
set -eu
VERSION=2.12.0
SHA256=556d891134a3c582dc1e1a3f7335fd55142e5965769855a00b944e13e48302fc
DIR="${TOXIPROXY_DIR:-$HOME/.cache/lazarus}"
BIN="$DIR/toxiproxy-server-$VERSION"
if [ ! -x "$BIN" ]; then
  mkdir -p "$DIR"
  curl -fsSL -o "$BIN.tmp" "https://github.com/Shopify/toxiproxy/releases/download/v$VERSION/toxiproxy-server-linux-amd64"
  echo "$SHA256  $BIN.tmp" | sha256sum -c - >/dev/null
  chmod +x "$BIN.tmp"
  mv "$BIN.tmp" "$BIN"
fi
exec "$BIN" -port 8474
