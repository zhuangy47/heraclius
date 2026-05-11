#!/bin/bash
SSH_USER="${1:?usage: bench-heraclius.sh <ssh-user>}"
COORD_NODES="${2:-node}"
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"

for N in 1024 2048 4096 8192 16384 32768 65536 131072 262144 524288 1048576; do
  echo "heraclius VUs=${N}"
  ./deploy/cloudlab/restart-vms.sh $SSH_USER 64 node
  ./bin/benchmark -coordinators $COORD_NODES -vus $N >  $SCRIPT_DIR/heraclius-VU${N}.txt
done