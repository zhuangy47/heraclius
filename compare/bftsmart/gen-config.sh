#!/usr/bin/env bash

set -euo pipefail

N="${1:?usage: gen-config.sh <N> <out-dir>}"
OUT="${2:?}"

if ! [[ "$N" =~ ^[0-9]+$ ]] || (( N < 4 )); then
  echo "N must be an integer >= 4" >&2
  exit 1
fi

F=$(( (N - 1) / 3 ))

CFG="$OUT/config"
mkdir -p "$CFG"

{
  echo "# id host port reply-port"
  for (( i=0; i<N; i++ )); do
    ip="10.10.1.$(( i + 1 ))"
    port=$(( 11000 + i ))
    rport=$(( 11000 + 1000 + i ))
    echo "$i $ip $port $rport"
  done
  for (( cid=1000; cid<1000 + 8; cid++ )); do
    echo "$cid 10.10.1.1 $(( 12000 + cid )) $(( 13000 + cid ))"
  done
} > "$CFG/hosts.config"

# initial.view: 0,1,...,N-1
view=$(seq -s, 0 $(( N - 1 )))

cat > "$CFG/system.config" <<EOF
# BFT-SMaRt system config (generated)

system.communication.useSenderThread = true
system.communication.useSignatures = 0
system.communication.useMACs = 1
# defaultkeys=true → all replicas/clients share the same keypair. README says
# only use this for benchmarks, never in real deployments. We're benchmarking.
system.communication.defaultkeys = true
system.communication.bindaddress = 0.0.0.0
system.optimizations.readonly_requests = false
system.ssltls.protocol_version = TLSv1.2
system.ssltls.enabled_ciphers = TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256,TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384

system.servers.num = $N
system.servers.f   = $F

system.initial.view = $view
system.ttp.id       = 7002
system.bft = true

system.totalordermulticast.timeout = 2000
system.totalordermulticast.maxBatchSize = 1024
system.totalordermulticast.maxbatchsize = 1024
system.totalordermulticast.batchtimeout = -1

system.communication.inQueueSize  = 500000
system.communication.outQueueSize = 500000

system.totalordermulticast.checkpoint_period = 50000
system.totalordermulticast.global_checkpoint_period = 120000
system.totalordermulticast.state_transfer = true
system.totalordermulticast.revival_reception_timeout = 10000
system.totalordermulticast.timeout_highMark = 10000

system.shutdownhook = true
system.totalordermulticast.nonces = 0
system.client.invokeOrderedTimeout = 60
EOF

echo "wrote $CFG/hosts.config ($N replicas)"
echo "wrote $CFG/system.config (N=$N, f=$F)"
