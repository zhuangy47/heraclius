#!/usr/bin/env bash

set -euo pipefail

SSH_USER="${1:?usage: setup-jump.sh <ssh-user> <jump-host:port>}"
JUMP_HOST="${2:?}"

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"

JUMP_NAME="${JUMP_HOST%:*}"
JUMP_PORT="${JUMP_HOST##*:}"
SSH_OPTS="-o StrictHostKeyChecking=no -p $JUMP_PORT"

"$SCRIPT_DIR/bootstrap-local.sh"

echo "Syncing repo + artifacts to $JUMP_HOST"
rsync -avz --delete \
  --exclude '.git' \
  --exclude 'compare/bftsmart/library' \
  --exclude 'compare/bftsmart/build' \
  --exclude 'compare/bftsmart/configs' \
  -e "ssh $SSH_OPTS" \
  "$REPO_ROOT/" \
  "$SSH_USER@$JUMP_NAME:~/heraclius/"

echo "Run on jump: ~/heraclius/bench-etcd.sh $SSH_USER node"
