#!/usr/bin/env bash

set -euo pipefail

N="${1:?usage: deploy-vms.sh <N> <ssh-user> [node-prefix]}"
SSH_USER="${2:?}"
NODE_PREFIX="${3:-vm}"

VOTERS="${VOTERS:-$N}"
if (( VOTERS > N )); then VOTERS=$N; fi
export VOTERS

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
ETCD_BIN_DIR="$(find "$SCRIPT_DIR/dist" -maxdepth 1 -type d -name 'etcd-*-linux-amd64' | head -n1 || true)"
ETCD_BIN="${ETCD_BIN_DIR}/etcd"
ETCDCTL="${ETCD_BIN_DIR}/etcdctl"
SERVICE_UNIT="$SCRIPT_DIR/etcd.service"

if [[ ! -x "$ETCD_BIN" || ! -x "$ETCDCTL" ]]; then
  echo "missing etcd/etcdctl under $SCRIPT_DIR/dist — run bootstrap-jump.sh first" >&2
  exit 1
fi

CFG_DIR="$SCRIPT_DIR/configs/n${N}"
rm -rf "$CFG_DIR"
"$SCRIPT_DIR/gen-config.sh" "$N" "$CFG_DIR"

stage_node() {
  local i="$1" env_file="$2"
  local vm="${NODE_PREFIX}${i}"
  local tmpdir
  tmpdir=$(mktemp -d)
  trap 'rm -rf "$tmpdir"' RETURN

  cp "$ETCD_BIN"      "$tmpdir/etcd"
  cp "$env_file"      "$tmpdir/etcd.env"
  cp "$SERVICE_UNIT"  "$tmpdir/etcd.service"

  echo "staging node ${i} -> ${vm}"
  tar -C "$tmpdir" -czf - . | \
    ssh -o StrictHostKeyChecking=no "$SSH_USER@$vm" '
      set -euo pipefail
      tmpd=$(mktemp -d)
      tar -C "$tmpd" -xzf -
      sudo mkdir -p /opt/etcd
      sudo install -m 0755 "$tmpd/etcd"          /opt/etcd/etcd
      sudo install -m 0644 "$tmpd/etcd.env"      /opt/etcd/etcd.env
      sudo install -m 0644 "$tmpd/etcd.service"  /etc/systemd/system/etcd.service
      sudo systemctl daemon-reload
      sudo systemctl enable etcd
      sudo systemctl stop etcd 2>/dev/null || true
      sudo rm -rf /var/lib/etcd
      sudo rm -f /var/log/etcd.log
      rm -rf "$tmpd"
    '
}

echo "Bootstrapping $VOTERS voting members"
pids=()
for (( i=0; i<VOTERS; i++ )); do
  stage_node "$i" "$CFG_DIR/node${i}.env" &
  pids+=($!)
done
for pid in "${pids[@]}"; do wait "$pid" || { echo "voter stage failed"; exit 1; }; done

for (( i=0; i<VOTERS; i++ )); do
  vm="${NODE_PREFIX}${i}"
  ssh -o StrictHostKeyChecking=no "$SSH_USER@$vm" 'sudo systemctl start etcd' &
done
wait

voter_eps=""
for (( i=0; i<VOTERS; i++ )); do
  ip="10.10.1.$(( i + 1 ))"
  [[ -n "$voter_eps" ]] && voter_eps+=","
  voter_eps+="http://${ip}:2379"
done

echo "Waiting for voter quorum to be healthy"
for attempt in $(seq 1 60); do
  if "$ETCDCTL" --endpoints="$voter_eps" --command-timeout=3s endpoint health >/dev/null 2>&1; then
    break
  fi
  sleep 2
done
"$ETCDCTL" --endpoints="$voter_eps" --command-timeout=5s endpoint health \
  || { echo "voter cluster never became healthy"; exit 1; }

echo "Waiting for leader + apply to settle"
for attempt in $(seq 1 60); do
  status_json=$("$ETCDCTL" --endpoints="$voter_eps" --command-timeout=3s \
                  -w json endpoint status 2>/dev/null || true)
  if echo "$status_json" | grep -q '"leader":[1-9]' \
     && echo "$status_json" | grep -q '"raftAppliedIndex":[1-9]'; then
    break
  fi
  sleep 1
done

echo "Members:"
"$ETCDCTL" --endpoints="$voter_eps" member list
echo "Cluster deployed"
