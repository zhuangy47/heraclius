#!/usr/bin/env bash

set -euo pipefail

N="${1:?usage: run-bench.sh <N> <ssh-user> [node-prefix] [out-file]}"
SSH_USER="${2:?}"
NODE_PREFIX="${3:-vm}"
OUT="${4:-etcd-n${N}.txt}"

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
BENCH="$SCRIPT_DIR/bench-client.bin"

if [[ ! -x "$BENCH" ]]; then
  echo "missing $BENCH — run bootstrap-jump.sh first" >&2
  exit 1
fi

# build the etcd client endpoint list from the same IP convention as gen-config.sh
endpoints=""
for (( i=0; i<N; i++ )); do
  ip="10.10.1.$(( i + 1 ))"
  [[ -n "$endpoints" ]] && endpoints+=","
  endpoints+="${ip}:2379"
done

touch "$OUT"
echo "# etcd N=$N $(date -u +%FT%TZ)" >> "$OUT"

for vus in 1024 2048 4096 8192 16384 32768 65536 131072; do
  echo "restarting cluster ($vus VUs next)"
  "$SCRIPT_DIR/restart-vms.sh" "$SSH_USER" "$N" "$NODE_PREFIX" >/dev/null
  # etcd needs a moment to elect a leader after a clean restart
  sleep 15

  echo "running bench: vus=$vus"
  "$BENCH" -endpoints "$endpoints" -vus "$vus" -step-duration 30s -prepopulate 256 \
      | tee -a "$OUT"
done

echo "Results in $OUT"
