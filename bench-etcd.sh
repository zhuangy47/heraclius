#!/bin/bash

set -euo pipefail

SSH_USER="${1:?usage: bench-etcd.sh <ssh-user> [node-prefix]}"
NODE_PREFIX="${2:-node}"

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
ETCD_DIR="$SCRIPT_DIR/compare/etcd"

if [[ ! -x "$ETCD_DIR/bench-client.bin" ]] \
   || ! find "$ETCD_DIR/dist" -maxdepth 1 -type d -name 'etcd-*-linux-amd64' | grep -q .; then
  echo "missing prebuilt artifacts under $ETCD_DIR — run setup-jump.sh from local" >&2
  exit 1
fi

for N in 4 8 16 32; do
  echo "etcd N=${N}"
  "$ETCD_DIR/deploy-vms.sh" "$N" "$SSH_USER" "$NODE_PREFIX"
  sleep 20
  "$ETCD_DIR/run-bench.sh" "$N" "$SSH_USER" "$NODE_PREFIX" "$SCRIPT_DIR/etcd-n${N}.txt"
done

echo "Results: etcd-n4.txt, etcd-n8.txt, etcd-n16.txt, etcd-n32.txt"
