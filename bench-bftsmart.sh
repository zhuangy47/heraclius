#!/bin/bash

set -euo pipefail

SSH_USER="${1:?usage: bench-bftsmart.sh <ssh-user> [node-prefix]}"
NODE_PREFIX="${2:-node}"

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
BFT_DIR="$SCRIPT_DIR/compare/bftsmart"

"$BFT_DIR/bootstrap-jump.sh"

for N in 8 16 32; do
  echo "BFT-SMaRt N=${N}"
  "$BFT_DIR/deploy-vms.sh" "$N" "$SSH_USER" "$NODE_PREFIX"
  sleep 20
  "$BFT_DIR/run-bench.sh" "$N" "$SSH_USER" "$NODE_PREFIX" "$SCRIPT_DIR/bftsmart-n${N}.txt"
done

echo "Results: bftsmart-n8.txt, bftsmart-n16.txt, bftsmart-n32.txt"
