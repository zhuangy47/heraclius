#!/usr/bin/env bash
# end-to-end test of Byzantine fault tolerance under Docker

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
CONFIG_DIR="$SCRIPT_DIR/configs"
COMPOSE_FILE="$SCRIPT_DIR/docker-compose.yaml"
PROFILE_FILE="$SCRIPT_DIR/profiles/byzantine-follower.json"

BYZANTINE_NODE="node-2"
BYZANTINE_CLUSTER="coord-0"
BYZANTINE_CONTAINER="${BYZANTINE_CLUSTER}-${BYZANTINE_NODE}"

cleanup() {
  docker compose -f "$COMPOSE_FILE" down --remove-orphans 2>/dev/null || true
  rm -rf "$CONFIG_DIR"
  rm -f "$SCRIPT_DIR/genconfig" "$SCRIPT_DIR/demo" "$SCRIPT_DIR/injectfaults"
}
trap cleanup EXIT

docker compose -f "$COMPOSE_FILE" down --remove-orphans 2>/dev/null || true

cd "$PROJECT_ROOT"
go build -o "$SCRIPT_DIR/genconfig" ./cmd/genconfig
go build -o "$SCRIPT_DIR/demo" ./cmd/demo
go build -o "$SCRIPT_DIR/injectfaults" ./cmd/injectfaults

rm -rf "$CONFIG_DIR"
"$SCRIPT_DIR/genconfig" \
  -coordinators 1 \
  -shards 1 \
  -nodes-per-cluster 4 \
  -out "$CONFIG_DIR" \
  -docker \
  -key-path /data/node.key

"$SCRIPT_DIR/injectfaults" \
  -config "$CONFIG_DIR/${BYZANTINE_CLUSTER}/${BYZANTINE_NODE}/config.json" \
  -profile "$PROFILE_FILE"

docker compose -f "$COMPOSE_FILE" up -d --build

sleep 3

RUNNING=$(docker compose -f "$COMPOSE_FILE" ps --status running -q | wc -l | tr -d ' ')
if [ "$RUNNING" -ne 8 ]; then
  echo "ERROR: Expected 8 running containers, got $RUNNING"
  docker compose -f "$COMPOSE_FILE" ps
  docker compose -f "$COMPOSE_FILE" logs
  exit 1
fi
echo "All 8 containers running."

for i in $(seq 1 30); do
  if docker compose -f "$COMPOSE_FILE" logs "$BYZANTINE_CONTAINER" 2>&1 \
      | grep -q "byzantine fault injection enabled"; then
    echo "${BYZANTINE_CONTAINER} confirmed Byzantine (after ${i}s)."
    break
  fi
  sleep 1
  if [ "$i" -eq 30 ]; then
    echo "ERROR: ${BYZANTINE_CONTAINER} did not log fault-injection startup"
    docker compose -f "$COMPOSE_FILE" logs "$BYZANTINE_CONTAINER"
    exit 1
  fi
done

# sanity check: only node-2 should be Byzantine. if any other node logged
# fault injection enabled, the test setup is wrong
for node in coord-0-node-1 coord-0-node-3 coord-0-node-4 \
            shard-0-node-5 shard-0-node-6 shard-0-node-7 shard-0-node-8; do
  if docker compose -f "$COMPOSE_FILE" logs "$node" 2>&1 \
      | grep -q "byzantine fault injection enabled"; then
    echo "ERROR: $node unexpectedly has fault injection enabled"
    exit 1
  fi
done
echo "All honest nodes confirmed clean."

for i in $(seq 1 30); do
  if docker compose -f "$COMPOSE_FILE" logs coord-0-node-1 2>&1 | grep -q "BFT node started"; then
    echo "Coordinator leader logged 'BFT node started' (after ${i}s)."
    break
  fi
  sleep 1
  if [ "$i" -eq 30 ]; then
    echo "ERROR: Coordinator leader not ready after 30s"
    docker compose -f "$COMPOSE_FILE" logs coord-0-node-1
    exit 1
  fi
done

# with one Byzantine coordinator follower, the
# remaining 3 honest nodes still form a quorum
if ! "$SCRIPT_DIR/demo" -coordinators 127.0.0.1:9001 -wait-ready 120s -timeout 60s; then
  echo ""
  echo "FAIL: demo workload did not complete with 1 Byzantine follower"
  echo "--- Byzantine node logs ---"
  docker compose -f "$COMPOSE_FILE" logs "$BYZANTINE_CONTAINER" | tail -50
  echo "--- Coordinator leader logs ---"
  docker compose -f "$COMPOSE_FILE" logs coord-0-node-1 | tail -50
  exit 1
fi

# drop+delay rules cause node 2's consensus messages to occasionally go
# missing or arrive late. workload should still run
LOG_FILE=$(mktemp)
docker compose -f "$COMPOSE_FILE" logs coord-0-node-1 > "$LOG_FILE" 2>&1 || true

QUORUM_WITHOUT_2=$(grep -cE "from \[3 4\]|from \[4 3\]" "$LOG_FILE" || true)
if [ "$QUORUM_WITHOUT_2" -gt 0 ]; then
  echo "Confirmed: leader formed $QUORUM_WITHOUT_2 quorums excluding Byzantine node 2."
else
  echo "WARNING: no quorums-without-node-2 observed in leader logs."
  echo "  (Drops/delays are probabilistic; small workloads may not trigger this pattern.)"
fi
rm -f "$LOG_FILE"

# surface drop/delay-induced "got message ... but our sequence is" warnings on
# the Byzantine node — these prove node 2 fell out of step due to faults
BZ_LOG_FILE=$(mktemp)
docker compose -f "$COMPOSE_FILE" logs "$BYZANTINE_CONTAINER" > "$BZ_LOG_FILE" 2>&1 || true
LAG_COUNT=$(grep -cE "got message from .* sequence .* but our sequence" "$BZ_LOG_FILE" || true)
if [ "$LAG_COUNT" -gt 0 ]; then
  echo "Confirmed: Byzantine node logged $LAG_COUNT sequence-lag warnings (faults caused drift)."
fi
rm -f "$BZ_LOG_FILE"

echo "PASS: 1 Byzantine coord follower + 3 honest nodes -> cluster maintained safety + liveness."
