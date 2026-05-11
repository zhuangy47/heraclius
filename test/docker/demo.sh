#!/usr/bin/env bash
# demo.sh - bring up the Heraclius Docker stack and run the demo binary

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
CONFIG_DIR="$SCRIPT_DIR/configs"
COMPOSE_FILE="$SCRIPT_DIR/docker-compose.yaml"

cleanup() {
  docker compose -f "$COMPOSE_FILE" down --remove-orphans 2>/dev/null || true
  rm -rf "$CONFIG_DIR"
  rm -f "$SCRIPT_DIR/genconfig" "$SCRIPT_DIR/benchmark"
}
trap cleanup EXIT

docker compose -f "$COMPOSE_FILE" down --remove-orphans 2>/dev/null || true

cd "$PROJECT_ROOT"
go build -o "$SCRIPT_DIR/genconfig" ./cmd/genconfig
go build -o "$SCRIPT_DIR/demo" ./cmd/demo
go build -o "$SCRIPT_DIR/benchmark" ./cmd/benchmark

rm -rf "$CONFIG_DIR"
"$SCRIPT_DIR/genconfig" \
  -coordinators 1 \
  -shards 1 \
  -nodes-per-cluster 4 \
  -out "$CONFIG_DIR" \
  -docker \
  -key-path /data/node.key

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

"$SCRIPT_DIR/demo" -coordinators 127.0.0.1:9001

echo done
