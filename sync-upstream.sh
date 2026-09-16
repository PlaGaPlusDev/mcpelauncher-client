#!/bin/bash
# sync-upstream.sh — Sincroniza con minecraft-linux/mcpelauncher-client
# manteniendo tus parches (commits propios) en el historial.
#
# Uso: ./sync-upstream.sh [--push]
#   sin args : fetch + merge upstream/master (los parches quedan como commits)
#   --push   : además hace push a origin/master
set -euo pipefail

UPSTREAM="https://github.com/minecraft-linux/mcpelauncher-client.git"
BRANCH="master"
REMOTE="upstream"

# --- Auto-config: auto-resuelve conflictos que ya arreglaste antes ---
git config rerere.enabled true

# Garantizar que existe el remote upstream
if [[ "$(git remote get-url $REMOTE 2>/dev/null || true)" != "$UPSTREAM" ]]; then
    git remote remove "$REMOTE" 2>/dev/null || true
    git remote add "$REMOTE" "$UPSTREAM"
fi

echo "=== 1. Fetch upstream ==="
git fetch "$REMOTE"

if git merge-base --is-ancestor "$REMOTE/$BRANCH" HEAD; then
    echo "Ya estás al día con upstream/$BRANCH. Nada que hacer."
    exit 0
fi

echo "=== 2. Merge upstream/$BRANCH ==="
git merge "$REMOTE/$BRANCH" --no-edit

echo ""
echo "HEAD ahora:"
git log --oneline -8

if [[ "${1:-}" == "--push" ]]; then
    echo "=== 3. Push ==="
    git push origin "$BRANCH"
fi