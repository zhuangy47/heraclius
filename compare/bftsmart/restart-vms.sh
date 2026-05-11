#!/usr/bin/env bash

set -euo pipefail

SSH_USER="${1:?usage: restart-vms.sh <ssh-user> <N> [node-prefix]}"
N="${2:?}"
NODE_PREFIX="${3:-vm}"

if ! [[ "$N" =~ ^[0-9]+$ ]]; then
  echo "N must be a non-negative integer" >&2
  exit 1
fi

echo "Restarting bftsmart on ${N} nodes"
tmpdir=$(mktemp -d)
pids=()
for (( i=0; i<N; i++ )); do
  vm="${NODE_PREFIX}${i}"
  (
    if ssh -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null "$SSH_USER@$vm" \
        'sudo truncate -s 0 /var/log/bftsmart.log 2>/dev/null || true;
         sudo rm -f /opt/bftsmart/dist/config/currentView;
         sudo systemctl restart bftsmart'; then
      echo "${vm}: restarted"
    else
      echo "${vm}: FAILED"
    fi
  ) > "${tmpdir}/${i}.log" 2>&1 &
  pids+=($!)
done
wait "${pids[@]}"

for (( i=0; i<N; i++ )); do
  cat "${tmpdir}/${i}.log"
done
rm -rf "$tmpdir"

echo "All ${N} nodes restarted."
