#!/usr/bin/env bash

set -euo pipefail

CONFIGS_DIR="${1:?usage: deploy-vms.sh <configs-dir> <ssh-user> [node-prefix]}"
SSH_USER="${2:?}"
NODE_PREFIX="${3:-vm}"

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
BIN="$REPO_ROOT/bin/heraclius"
SERVICE_UNIT="$SCRIPT_DIR/heraclius.service"

if [[ ! -x "$BIN" ]]; then
  echo "missing binary: $BIN — run provision-jump.sh first" >&2
  exit 1
fi

if [[ ! -f "$SERVICE_UNIT" ]]; then
  echo "missing service unit: $SERVICE_UNIT" >&2
  exit 1
fi

node_dirs=()
while IFS= read -r d; do
  node_dirs+=("$d")
done < <(find "$CONFIGS_DIR" -mindepth 2 -maxdepth 2 -type d -name "node-*" | sort -V)

total=${#node_dirs[@]}
echo "Deploying ${total} nodes from ${CONFIGS_DIR}"

stage_node() {
  local node_dir="$1"
  local node_id vm_index vm tmpdir
  node_id=$(basename "$node_dir" | sed 's/node-//')
  vm_index=$(( node_id - 1 ))
  vm="${NODE_PREFIX}${vm_index}"

  echo "staging node-${node_id} -> ${vm}"

  tmpdir=$(mktemp -d)
  trap 'rm -rf "$tmpdir"' RETURN

  cp "$BIN"                       "$tmpdir/heraclius"
  cp "$node_dir/config.json"      "$tmpdir/config.json"
  cp "$node_dir/node.key"         "$tmpdir/node.key"
  cp "$node_dir/node.key.noise"   "$tmpdir/node.key.noise"
  cp "$SERVICE_UNIT"              "$tmpdir/heraclius.service"

  tar -C "$tmpdir" -czf - . | \
    ssh \
      -o StrictHostKeyChecking=no \
      "$SSH_USER@$vm" \
      'set -euo pipefail
       tmpd=$(mktemp -d)
       tar -C "$tmpd" -xzf -
       sudo mkdir -p /opt/heraclius
       sudo install -m 0755 "$tmpd/heraclius"         /opt/heraclius/heraclius
       sudo install -m 0644 "$tmpd/config.json"       /opt/heraclius/config.json
       sudo install -m 0600 "$tmpd/node.key"          /opt/heraclius/node.key
       sudo install -m 0600 "$tmpd/node.key.noise"    /opt/heraclius/node.key.noise
       sudo install -m 0644 "$tmpd/heraclius.service" /etc/systemd/system/heraclius.service
       sudo systemctl daemon-reload
       sudo systemctl enable heraclius
       sudo systemctl stop heraclius 2>/dev/null || true
       rm -rf "$tmpd"'

  echo "node-${node_id} staged"
}

pids=()
for node_dir in "${node_dirs[@]}"; do
  stage_node "$node_dir" &
  pids+=("$!")
done

failed=0
for pid in "${pids[@]}"; do
  if ! wait "$pid"; then
    failed=$(( failed + 1 ))
  fi
done

if (( failed > 0 )); then
  echo "${failed} node(s) failed to stage; aborting before restart." >&2
  exit 1
fi

echo "Restarting all ${total} nodes"
for node_dir in "${node_dirs[@]}"; do
  node_id=$(basename "$node_dir" | sed 's/node-//')
  vm="${NODE_PREFIX}$(( node_id - 1 ))"
  ssh \
    -o StrictHostKeyChecking=no \
    "$SSH_USER@$vm" \
    'sudo systemctl start heraclius'
  echo "node-${node_id} started"
done

echo "All ${total} nodes deployed."