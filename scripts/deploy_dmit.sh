#!/usr/bin/env bash
# Deploy a git ref (default: main) of winddd666/wagtail cleanly to dmit-hk:/opt/wagtail.
# Uses `git archive` so untracked files never leak, and never touches state/, mcp-state/, or tls/.
set -euo pipefail

REF="${1:-main}"
DRY_RUN="${DRY_RUN:-0}"
HOST="${WAGTAIL_DEPLOY_HOST:-dmit-hk}"
REMOTE_DIR="${WAGTAIL_REMOTE_DIR:-/opt/wagtail}"
SSH_CFG="${WAGTAIL_SSH_CONFIG:-$HOME/.ssh/config}"

REPO_ROOT="$(git -C "$(dirname "$0")/.." rev-parse --show-toplevel)"
COMMIT="$(git -C "$REPO_ROOT" rev-parse --short "$REF")"
FULL_COMMIT="$(git -C "$REPO_ROOT" rev-parse "$REF")"

CORE_FILES=(
  context.py
  control.py
  events.py
  model.py
  scheduler.py
  tool.py
  tool_registry.py
  wagtail
  scripts/dispatch_worker.py
  scripts/github_app_token.py
)

echo "[deploy_dmit] repo=$REPO_ROOT ref=$REF commit=$COMMIT target=$HOST:$REMOTE_DIR"
if [[ "$DRY_RUN" == "1" ]]; then
  echo "[deploy_dmit] DRY_RUN=1; would archive and extract:"
  printf '  - %s\n' "${CORE_FILES[@]}"
  exit 0
fi

SSH_OPTS=(-F "$SSH_CFG" -o BatchMode=yes -o ServerAliveInterval=5)

git -C "$REPO_ROOT" archive --format=tar "$FULL_COMMIT" "${CORE_FILES[@]}" \
  | ssh "${SSH_OPTS[@]}" "$HOST" "set -euo pipefail
      tmp=\$(mktemp -d /tmp/wagtail-deploy.XXXXXX)
      trap 'rm -rf \"\$tmp\"' EXIT
      tar -xf - -C \"\$tmp\"
      cp -f \"\$tmp\"/*.py \"$REMOTE_DIR/\"
      mkdir -p \"$REMOTE_DIR/wagtail\"
      if [[ -d \"\$tmp/wagtail/brain\" && -f \"$REMOTE_DIR/wagtail/brain.py\" ]]; then
        rm -f \"$REMOTE_DIR/wagtail/brain.py\"
      fi
      cp -rf \"\$tmp/wagtail/.\" \"$REMOTE_DIR/wagtail/\"
      if [[ -f \"\$tmp/scripts/dispatch_worker.py\" ]]; then
        cp -f \"\$tmp/scripts/dispatch_worker.py\" \"$REMOTE_DIR/wagtail/dispatch_worker.py\"
      fi
      if [[ -f \"\$tmp/scripts/github_app_token.py\" ]]; then
        cp -f \"\$tmp/scripts/github_app_token.py\" \"$REMOTE_DIR/wagtail/github_app_token.py\"
      fi
      printf '%s %s %s\n' '$FULL_COMMIT' '$REF' \"\$(date -u +%Y-%m-%dT%H:%M:%SZ)\" > \"$REMOTE_DIR/.deployed_commit\"
      systemctl restart wagtail-hub.service wagtail-tg-bot.service wagtail-mcp.service
      sleep 2
      systemctl is-active wagtail-hub.service wagtail-tg-bot.service wagtail-mcp.service
      cat \"$REMOTE_DIR/.deployed_commit\"
    "
