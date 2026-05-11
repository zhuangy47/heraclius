#!/usr/bin/env bash

set -euo pipefail

N="${1:?usage: run-bench.sh <N> <ssh-user> [node-prefix] [out-file]}"
SSH_USER="${2:?}"
NODE_PREFIX="${3:-vm}"
OUT="${4:-bftsmart-n${N}.txt}"

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
DIST="$SCRIPT_DIR/library/build/install/library"
CFG_DIR="$SCRIPT_DIR/configs/n${N}"

if [[ ! -x "$DIST/smartrun.sh" ]]; then
  echo "missing $DIST/smartrun.sh — run setup-jump.sh / bootstrap-jump.sh" >&2
  exit 1
fi
if [[ ! -d "$CFG_DIR/config" ]]; then
  "$SCRIPT_DIR/gen-config.sh" "$N" "$CFG_DIR"
fi

WORK=$(mktemp -d)
mkdir -p "$WORK"
cp -r "$DIST/lib"        "$WORK/lib"
cp -r "$DIST/config"     "$WORK/config"
cp    "$DIST/smartrun.sh" "$WORK/smartrun.sh"
chmod +x "$WORK/smartrun.sh"
cp "$CFG_DIR/config/hosts.config"  "$WORK/config/hosts.config"
cp "$CFG_DIR/config/system.config" "$WORK/config/system.config"
rm -f "$WORK/config/currentView"
trap 'rm -rf "$WORK"' EXIT

export JAVA_HOME="${JAVA_HOME:-/usr/lib/jvm/java-11-openjdk-amd64}"
export PATH="$JAVA_HOME/bin:$PATH"

touch "$OUT"
echo "# bftsmart N=$N $(date -u +%FT%TZ)" >> "$OUT"

PROXIES=4
for vus in 1024 2048 4096 8192 16384 32768 65536 131072; do
  echo "restarting cluster ($vus VUs next)"
  "$SCRIPT_DIR/restart-vms.sh" "$SSH_USER" "$N" "$NODE_PREFIX" >/dev/null
  sleep 15

  echo "running bench: vus=$vus proxies=$PROXIES"
  ( cd "$WORK" && ./smartrun.sh bftsmart.demo.map.BenchClient \
        -vus "$vus" -proxies "$PROXIES" -step-duration 30 -prepopulate 256 ) | tee -a "$OUT"
done

echo "Results in $OUT"
