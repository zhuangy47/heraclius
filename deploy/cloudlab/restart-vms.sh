#!/usr/bin/env bash
set -euo pipefail

SSH_USER="${1:?usage: restart-vms.sh <ssh-user> <node-count> [node-prefix]}"
NODE_COUNT="${2:?}"
NODE_PREFIX="${3:-vm}"

if ! [[ "$NODE_COUNT" =~ ^[0-9]+$ ]]; then
  echo "error: NODE_COUNT must be a non-negative integer, got: '${NODE_COUNT}'" >&2
  exit 1
fi

echo "Restarting heraclius on ${NODE_COUNT} nodes"
pids=()
results=()
tmpdir=$(mktemp -d)

for (( i=0; i<NODE_COUNT; i++ )); do
  vm="${NODE_PREFIX}${i}"
  (
    if ssh -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null "$vm" 'sudo systemctl restart heraclius'; then
      echo "${vm}: restarted"
    else
      echo "${vm}: FAILED"
    fi
  ) > "${tmpdir}/${i}.log" 2>&1 &
  pids+=($!)
done

wait "${pids[@]}"

for (( i=0; i<NODE_COUNT; i++ )); do
  cat "${tmpdir}/${i}.log"
done

rm -rf "$tmpdir"

echo "All ${NODE_COUNT} nodes restarted."