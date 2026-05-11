#!/usr/bin/env bash

set -euo pipefail

N="${1:?usage: gen-config.sh <N> <out-dir>}"
OUT="${2:?}"

VOTERS="${VOTERS:-$N}"

if ! [[ "$N" =~ ^[0-9]+$ ]] || (( N < 1 )); then
  echo "N must be a positive integer" >&2
  exit 1
fi
if (( VOTERS > N )); then VOTERS=$N; fi
mkdir -p "$OUT"

CLUSTER=""
for (( i=0; i<VOTERS; i++ )); do
  ip="10.10.1.$(( i + 1 ))"
  [[ -n "$CLUSTER" ]] && CLUSTER+=","
  CLUSTER+="node${i}=http://${ip}:2380"
done
TOKEN="heraclius-etcd-n${N}"

# shared etcd tuning — same for voters and learners
common_env() {
  cat <<EOF
ETCD_DATA_DIR=/var/lib/etcd
ETCD_LISTEN_CLIENT_URLS=http://0.0.0.0:2379
ETCD_INITIAL_CLUSTER_TOKEN=${TOKEN}
ETCD_AUTO_COMPACTION_MODE=periodic
ETCD_AUTO_COMPACTION_RETENTION=1h
ETCD_QUOTA_BACKEND_BYTES=8589934592
ETCD_MAX_REQUEST_BYTES=10485760
ETCD_SNAPSHOT_COUNT=100000
ETCD_HEARTBEAT_INTERVAL=100
ETCD_ELECTION_TIMEOUT=1000
ETCD_LOG_LEVEL=warn
EOF
}

for (( i=0; i<VOTERS; i++ )); do
  ip="10.10.1.$(( i + 1 ))"
  {
    cat <<EOF
ETCD_NAME=node${i}
ETCD_LISTEN_PEER_URLS=http://${ip}:2380
ETCD_INITIAL_ADVERTISE_PEER_URLS=http://${ip}:2380
ETCD_ADVERTISE_CLIENT_URLS=http://${ip}:2379
ETCD_INITIAL_CLUSTER=${CLUSTER}
ETCD_INITIAL_CLUSTER_STATE=new
EOF
    common_env
  } > "$OUT/node${i}.env"
done

{
  cat <<'EOF'
ETCD_NAME=__NAME__
ETCD_LISTEN_PEER_URLS=http://__IP__:2380
ETCD_INITIAL_ADVERTISE_PEER_URLS=http://__IP__:2380
ETCD_ADVERTISE_CLIENT_URLS=http://__IP__:2379
ETCD_INITIAL_CLUSTER=__CLUSTER__
ETCD_INITIAL_CLUSTER_STATE=existing
EOF
  common_env
} > "$OUT/learner.env.tmpl"

echo "wrote $VOTERS voter env files"
