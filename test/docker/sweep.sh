#!/usr/bin/env bash
#
# sweep.sh - run the benchmark binary across a doubling VU range
#
# usage:
#   sweep.sh [options]
#   sweep.sh -c 127.0.0.1:9001 -n 1024 -x 1048576 -d 30s -w 90s
#
# options:
#   -c  coordinator addresses, comma-separated  (default: node0:9000)
#   -n  min VUs (default: 1024)
#   -x  max VUs (default: 1048576)
#   -d  step duration (default: 30s)
#   -s  settle seconds between steps to drain the BFT pool (default: 5)
#   -t  target TPS, 0=unlimited (default: 0)
#   -T  per-request timeout, 0=unbounded (default: 0)
#   -w  wait-ready timeout before first step, 0=skip (default: 0)
#
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
BENCH="${BENCH:-$SCRIPT_DIR/benchmark}"

COORDINATORS="node0:9000"
MIN_VUS=1024
MAX_VUS=1048576
STEP_DUR=30s
SETTLE=5
TPS=0
TIMEOUT=0
WAIT_READY=0

usage() {
  grep '^#' "$0" | grep -v '#!/' | sed 's/^# \{0,2\}//'
  exit 0
}

while getopts "c:n:x:d:s:t:T:w:h" opt; do
  case $opt in
    c) COORDINATORS="$OPTARG" ;;
    n) MIN_VUS="$OPTARG" ;;
    x) MAX_VUS="$OPTARG" ;;
    d) STEP_DUR="$OPTARG" ;;
    s) SETTLE="$OPTARG" ;;
    t) TPS="$OPTARG" ;;
    T) TIMEOUT="$OPTARG" ;;
    w) WAIT_READY="$OPTARG" ;;
    h) usage ;;
    *) usage ;;
  esac
done

if [ ! -x "$BENCH" ]; then
  echo "benchmark binary not found at $BENCH" >&2
  exit 1
fi

printf "%-12s  %-12s  %-16s  %-16s  %-12s  %-12s\n" \
  "vus" "requests" "throughput_rps" "avg_latency_ms" "cancelled" "errors"
printf "%-12s  %-12s  %-16s  %-16s  %-12s  %-12s\n" \
  "------------" "------------" "----------------" "----------------" "------------" "------------"

first=1
vus=$MIN_VUS
while [ "$vus" -le "$MAX_VUS" ]; do
  wait_arg=0s
  if [ "$first" -eq 1 ] && [ "$WAIT_READY" != "0" ]; then
    wait_arg="$WAIT_READY"
    first=0
  else
    sleep "$SETTLE"
  fi

  "$BENCH" \
    -vus "$vus" \
    -coordinators "$COORDINATORS" \
    -step-duration "$STEP_DUR" \
    -tps "$TPS" \
    -timeout "$TIMEOUT" \
    -wait-ready "$wait_arg"

  vus=$(( vus * 2 ))
done
