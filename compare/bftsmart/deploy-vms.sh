#!/usr/bin/env bash

set -euo pipefail

N="${1:?usage: deploy-vms.sh <N> <ssh-user> [node-prefix]}"
SSH_USER="${2:?}"
NODE_PREFIX="${3:-vm}"

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
DIST="$SCRIPT_DIR/library/build/install/library"
SERVICE_UNIT="$SCRIPT_DIR/bftsmart.service"

if [[ ! -d "$DIST/lib" ]]; then
  echo "missing $DIST/lib — run setup-jump.sh first" >&2
  exit 1
fi

CFG_DIR="$SCRIPT_DIR/configs/n${N}"
"$SCRIPT_DIR/gen-config.sh" "$N" "$CFG_DIR"

STAGE=$(mktemp -d)
cp -a "$DIST" "$STAGE/dist"
cp "$CFG_DIR/config/hosts.config"  "$STAGE/dist/config/hosts.config"
cp "$CFG_DIR/config/system.config" "$STAGE/dist/config/system.config"
rm -f "$STAGE/dist/config/currentView"
chmod +x "$STAGE/dist/smartrun.sh" 2>/dev/null || true
[[ -d "$STAGE/dist/runscripts" ]] && chmod +x "$STAGE/dist/runscripts/"*.sh 2>/dev/null || true
cp "$SERVICE_UNIT"                 "$STAGE/bftsmart.service"

DIST_TGZ="$STAGE/bftsmart-dist.tgz"
tar -C "$STAGE" -czf "$DIST_TGZ" dist bftsmart.service

echo "Deploying $N replicas from $CFG_DIR"

for (( i=0; i<N; i++ )); do
  vm="${NODE_PREFIX}${i}"
  echo "replica ${i} -> ${vm}"
  ssh -o StrictHostKeyChecking=no "$SSH_USER@$vm" \
    "sudo mkdir -p /opt/bftsmart && echo 'REPLICA_ID=${i}' | sudo tee /opt/bftsmart/replica.env >/dev/null"

  cat "$DIST_TGZ" | ssh -o StrictHostKeyChecking=no "$SSH_USER@$vm" '
    set -euo pipefail
    tmpd=$(mktemp -d)
    tar -C "$tmpd" -xzf -
    sudo rm -rf /opt/bftsmart/dist
    sudo mv "$tmpd/dist" /opt/bftsmart/dist
    # README tip #5: always delete currentView after changing
    # hosts.config / system.config; otherwise BFT-SMaRt picks the stale
    # group from the cached file.
    sudo rm -f /opt/bftsmart/dist/config/currentView
    sudo chmod +x /opt/bftsmart/dist/smartrun.sh /opt/bftsmart/dist/runscripts/*.sh 2>/dev/null || true
    sudo install -m 0644 "$tmpd/bftsmart.service" /etc/systemd/system/bftsmart.service
    sudo systemctl daemon-reload
    sudo systemctl enable bftsmart
    sudo systemctl stop bftsmart 2>/dev/null || true
    sudo rm -f /var/log/bftsmart.log
    rm -rf "$tmpd"
  '
  echo "replica ${i} staged"
done

rm -rf "$STAGE"

echo "Starting all $N replicas"
for (( i=0; i<N; i++ )); do
  vm="${NODE_PREFIX}${i}"
  ssh -o StrictHostKeyChecking=no "$SSH_USER@$vm" 'sudo systemctl start bftsmart' &
done
wait

echo "All $N replicas deployed."
