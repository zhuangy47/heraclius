#!/usr/bin/env bash

set -euo pipefail

ETCD_VER="${ETCD_VER:-v3.5.16}"

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
DOWNLOAD_DIR="$SCRIPT_DIR/dist"
ETCD_DIR="$DOWNLOAD_DIR/etcd-${ETCD_VER}-linux-amd64"
BENCH_DIR="$SCRIPT_DIR/bench-client"

if ! command -v go >/dev/null; then
  echo "go is required on this machine to build the bench client" >&2
  exit 1
fi

mkdir -p "$DOWNLOAD_DIR"
if [[ ! -x "$ETCD_DIR/etcd" ]]; then
  url="https://github.com/etcd-io/etcd/releases/download/${ETCD_VER}/etcd-${ETCD_VER}-linux-amd64.tar.gz"
  curl -fsSL "$url" -o "$DOWNLOAD_DIR/etcd.tgz"
  tar -C "$DOWNLOAD_DIR" -xzf "$DOWNLOAD_DIR/etcd.tgz"
  rm "$DOWNLOAD_DIR/etcd.tgz"
fi
[[ -x "$ETCD_DIR/etcd" && -x "$ETCD_DIR/etcdctl" ]] \
  || { echo "etcd/etcdctl missing at $ETCD_DIR"; exit 1; }

cd "$BENCH_DIR"
GOOS=linux GOARCH=amd64 CGO_ENABLED=0 \
  GOFLAGS="${GOFLAGS:--mod=mod}" \
  go build -o "$SCRIPT_DIR/bench-client.bin" ./...

echo "Local artifacts ready:"
echo "  etcd / etcdctl: $ETCD_DIR/{etcd,etcdctl}"
echo "  bench client:   $SCRIPT_DIR/bench-client.bin"
