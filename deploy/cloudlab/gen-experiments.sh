#!/usr/bin/env bash
# generates configs for each experiment size (8..256 nodes, doubling each time)
# layout: equal coord/shard split, 4 nodes per cluster, hosts 10.10.1.1..10.10.1.N
# output: deploy/cloudlab/experiments/n<N>/
#
# usage: gen-experiments.sh
# requires: bin/genconfig (run `make all` first)

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
GENCONFIG="$REPO_ROOT/bin/genconfig"
OUT_BASE="$SCRIPT_DIR/experiments"

if [[ ! -x "$GENCONFIG" ]]; then
  echo "missing binary: $GENCONFIG — run 'make all' first" >&2
  exit 1
fi

for n_nodes in 8 16 32 64 128 256; do
  # n_nodes = (n_coord + n_shard) * 4, equal split → n_coord = n_shard = n_nodes/8
  n_coord=$(( n_nodes / 8 ))
  n_shard=$(( n_nodes / 8 ))

  hosts=""
  for i in $(seq 1 "$n_nodes"); do
    [[ -n "$hosts" ]] && hosts="${hosts},"
    hosts="${hosts}10.10.1.${i}"
  done

  out_dir="$OUT_BASE/n${n_nodes}"
  echo "n=${n_nodes}: ${n_coord} coord + ${n_shard} shard clusters → ${out_dir}"

  "$GENCONFIG" \
    -coordinators "$n_coord" \
    -shards       "$n_shard" \
    -nodes-per-cluster 4 \
    -hosts        "$hosts" \
    -base-port    9000 \
    -out          "$out_dir"
done

echo "Experiments under $OUT_BASE"
