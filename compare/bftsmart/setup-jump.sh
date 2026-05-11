#!/usr/bin/env bash
set -euo pipefail

SSH_USER="${1:?usage: setup-jump.sh <ssh-user> <jump-host>}"
JUMP_HOST="${2:?}"

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"

JUMP_NAME="${JUMP_HOST%:*}"
JUMP_PORT="${JUMP_HOST##*:}"
SSH_OPTS="-o StrictHostKeyChecking=no -p $JUMP_PORT"

echo "Syncing repo to jump host $JUMP_HOST"
rsync -avz --delete \
  --exclude '.git' \
  --exclude 'compare/bftsmart/library' \
  --exclude 'compare/bftsmart/build' \
  --exclude 'compare/bftsmart/configs' \
  -e "ssh $SSH_OPTS" \
  "$REPO_ROOT/" \
  "$SSH_USER@$JUMP_NAME:~/heraclius/"

ssh $SSH_OPTS "$SSH_USER@$JUMP_NAME" \
  'bash ~/heraclius/compare/bftsmart/bootstrap-jump.sh'

echo "Run ~/heraclius/bench-bftsmart.sh $SSH_USER node"
