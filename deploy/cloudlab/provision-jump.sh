#!/usr/bin/env bash

set -euo pipefail

SSH_USER="${1:?usage: provision-jump.sh <ssh-user> <jump-host>}"
JUMP_HOST="${2:?}"

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
BIN="$REPO_ROOT/bin/heraclius"

if [[ ! -x "$BIN" ]]; then
  echo "missing binary: $BIN — run 'make all' first" >&2
  exit 1
fi

JUMP_HOST_NAME="${JUMP_HOST%:*}"
JUMP_HOST_PORT="${JUMP_HOST##*:}"
SSH_OPTS="-o StrictHostKeyChecking=no -p $JUMP_HOST_PORT"

echo "Syncing repo to jump host ${JUMP_HOST}"
rsync -avz --delete \
  -e "ssh $SSH_OPTS" \
  "$REPO_ROOT/" \
  "$SSH_USER@$JUMP_HOST_NAME:~/heraclius/"

echo "Run ~/heraclius/deploy/cloudlab/deploy-vms.sh <configs-dir> $SSH_USER [node-prefix]"
