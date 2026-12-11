#!/usr/bin/env bash
# Idempotent migration & rollback script unifying legacy nano-jarvis / jarvis
# installations into wagtail across all 5 cluster roles:
#   - control-plane (Hub + MCP + Telegram Bot + Consolidator + SQLite DB)
#   - worker-py     (Python Tier-1/Tier-2 workstation worker)
#   - worker-rs     (Rust Tier-0 VPS edge worker)
#
# Usage:
#   scripts/migrate_to_wagtail.sh --role control-plane [--dry-run] [--rollback]
#   scripts/migrate_to_wagtail.sh --role worker-py     [--dry-run] [--rollback]
#   scripts/migrate_to_wagtail.sh --role worker-rs     [--dry-run] [--rollback] [--rust-bin /path/to/wagtail-edge-worker]
#
# Override environment variables for non-default paths or offline test harnesses:
#   MIGRATE_OLD_OPT_DIR=/opt/nano-jarvis
#   MIGRATE_NEW_OPT_DIR=/opt/wagtail
#   MIGRATE_SYSTEMD_DIR=/etc/systemd/system
#   MIGRATE_USER_SYSTEMD_DIR=$HOME/.config/systemd/user
#   MIGRATE_OLD_WORKERS_DIR=$HOME/.config/jarvis-workers
#   MIGRATE_NEW_WORKERS_DIR=$HOME/.config/wagtail-workers
#   MIGRATE_BIN_DIR=/usr/local/bin
#   MIGRATE_SKIP_SYSTEMCTL=0   (set to 1 in offline/container test runs)

set -euo pipefail

ROLE=""
DRY_RUN=0
ROLLBACK=0
RUST_BIN=""

while [[ $# -gt 0 ]]; do
  case "$1" in
    --role)
      ROLE="${2:-}"
      shift 2
      ;;
    --dry-run)
      DRY_RUN=1
      shift
      ;;
    --rollback)
      ROLLBACK=1
      shift
      ;;
    --rust-bin)
      RUST_BIN="${2:-}"
      shift 2
      ;;
    -h|--help)
      sed -n '2,23p' "$0"
      exit 0
      ;;
    *)
      echo "[migrate] unknown argument: $1" >&2
      exit 2
      ;;
  esac
done

if [[ "$ROLE" != "control-plane" && "$ROLE" != "worker-py" && "$ROLE" != "worker-rs" ]]; then
  echo "[migrate] --role must be one of: control-plane, worker-py, worker-rs" >&2
  exit 2
fi

OLD_OPT_DIR="${MIGRATE_OLD_OPT_DIR:-/opt/nano-jarvis}"
NEW_OPT_DIR="${MIGRATE_NEW_OPT_DIR:-/opt/wagtail}"
SYSTEMD_DIR="${MIGRATE_SYSTEMD_DIR:-/etc/systemd/system}"
USER_SYSTEMD_DIR="${MIGRATE_USER_SYSTEMD_DIR:-$HOME/.config/systemd/user}"
OLD_WORKERS_DIR="${MIGRATE_OLD_WORKERS_DIR:-$HOME/.config/jarvis-workers}"
NEW_WORKERS_DIR="${MIGRATE_NEW_WORKERS_DIR:-$HOME/.config/wagtail-workers}"
BIN_DIR="${MIGRATE_BIN_DIR:-/usr/local/bin}"
SKIP_SYSTEMCTL="${MIGRATE_SKIP_SYSTEMCTL:-0}"

log() {
  echo "[migrate:$ROLE] $*"
}

run_cmd() {
  if [[ "$DRY_RUN" == "1" ]]; then
    log "DRY-RUN: $*"
    return 0
  fi
  "$@"
}

ctl_sys() {
  if [[ "$SKIP_SYSTEMCTL" == "1" ]]; then
    log "SKIP-SYSTEMCTL: systemctl $*"
    return 0
  fi
  if [[ "$DRY_RUN" == "1" ]]; then
    log "DRY-RUN: systemctl $*"
    return 0
  fi
  systemctl "$@"
}

ctl_user() {
  if [[ "$SKIP_SYSTEMCTL" == "1" ]]; then
    log "SKIP-SYSTEMCTL: systemctl --user $*"
    return 0
  fi
  if [[ "$DRY_RUN" == "1" ]]; then
    log "DRY-RUN: systemctl --user $*"
    return 0
  fi
  systemctl --user "$@"
}

rewrite_env_file_forward() {
  local f="$1"
  [[ -f "$f" ]] || return 0
  if ! grep -qE '^(JARVIS_|NANO_JARVIS_)' "$f"; then
    return 0
  fi
  log "rewriting legacy env keys in $f"
  if [[ "$DRY_RUN" == "1" ]]; then
    return 0
  fi
  [[ -f "${f}.pre-wagtail.bak" ]] || cp -p "$f" "${f}.pre-wagtail.bak"
  sed -i -E \
    -e 's/^JARVIS_LLM_/WAGTAIL_LLM_/g' \
    -e 's/^JARVIS_SMART_LLM_/WAGTAIL_SMART_LLM_/g' \
    -e 's/^JARVIS_MCP_PASSPHRASE=/WAGTAIL_MCP_PASSPHRASE=/g' \
    -e 's/^JARVIS_HUB_URLS=/WAGTAIL_HUB_URLS=/g' \
    -e 's/^JARVIS_CORE_STATE_DIR=/WAGTAIL_CORE_STATE_DIR=/g' \
    -e 's/^JARVIS_TG_ALLOWED_USER_IDS=/WAGTAIL_TG_ALLOWED_USER_IDS=/g' \
    -e 's/^JARVIS_TG_BOT_TOKEN=/WAGTAIL_TG_BOT_TOKEN=/g' \
    "$f"
}

restore_env_file_rollback() {
  local f="$1"
  if [[ -f "${f}.pre-wagtail.bak" ]]; then
    log "restoring env backup ${f}.pre-wagtail.bak -> $f"
    run_cmd mv -f "${f}.pre-wagtail.bak" "$f"
  fi
}

rewrite_unit_content_forward() {
  local src="$1"
  local dst="$2"
  [[ -f "$src" ]] || return 0
  log "migrating unit $src -> $dst"
  if [[ "$DRY_RUN" == "1" ]]; then
    return 0
  fi
  mkdir -p "$(dirname "$dst")"
  if [[ "$src" != "$dst" ]]; then
    [[ -f "${src}.pre-wagtail.bak" ]] || cp -p "$src" "${src}.pre-wagtail.bak"
    cp -p "$src" "$dst"
    rm -f "$src"
  else
    [[ -f "${src}.pre-wagtail.bak" ]] || cp -p "$src" "${src}.pre-wagtail.bak"
  fi
  sed -i -E \
    -e "s|/opt/nano-jarvis|/opt/wagtail|g" \
    -e "s|nano-jarvis-hub\\.service|wagtail-hub.service|g" \
    -e "s|nano-jarvis-mcp\\.service|wagtail-mcp.service|g" \
    -e "s|nano-jarvis-worker\\.service|wagtail-worker.service|g" \
    -e "s|jarvis-consolidate\\.service|wagtail-consolidate.service|g" \
    -e "s|jarvis-consolidate\\.timer|wagtail-consolidate.timer|g" \
    -e "s|nano-edge-worker|wagtail-edge-worker|g" \
    -e "s|jarvis_core\\.db|wagtail_core.db|g" \
    -e "s|JARVIS_LLM_|WAGTAIL_LLM_|g" \
    -e "s|JARVIS_SMART_LLM_|WAGTAIL_SMART_LLM_|g" \
    -e "s|JARVIS_MCP_PASSPHRASE|WAGTAIL_MCP_PASSPHRASE|g" \
    -e "s|JARVIS_HUB_URLS|WAGTAIL_HUB_URLS|g" \
    -e "s|JARVIS_CORE_STATE_DIR|WAGTAIL_CORE_STATE_DIR|g" \
    -e "s|JARVIS_TG_ALLOWED_USER_IDS|WAGTAIL_TG_ALLOWED_USER_IDS|g" \
    -e "s|JARVIS_TG_BOT_TOKEN|WAGTAIL_TG_BOT_TOKEN|g" \
    "$dst"
}

restore_unit_rollback() {
  local old_unit="$1"
  local new_unit="$2"
  if [[ -f "${old_unit}.pre-wagtail.bak" ]]; then
    log "restoring unit ${old_unit}.pre-wagtail.bak -> $old_unit"
    if [[ "$DRY_RUN" != "1" ]]; then
      if [[ "$old_unit" != "$new_unit" ]]; then
        rm -f "$new_unit"
      fi
      mv -f "${old_unit}.pre-wagtail.bak" "$old_unit"
    fi
  fi
}

migrate_control_plane_forward() {
  log "starting forward migration ($OLD_OPT_DIR -> $NEW_OPT_DIR)"

  # 1. Stop legacy services before touching SQLite / directories
  for u in nano-jarvis-hub.service nano-jarvis-mcp.service wagtail-tg-bot.service jarvis-consolidate.timer; do
    if [[ -f "$SYSTEMD_DIR/$u" ]]; then
      ctl_sys stop "$u" || true
      if [[ "$u" != "wagtail-tg-bot.service" ]]; then
        ctl_sys disable "$u" || true
      fi
    fi
  done

  # 2. Move /opt/nano-jarvis -> /opt/wagtail (idempotent)
  if [[ -d "$OLD_OPT_DIR" && ! -e "$NEW_OPT_DIR" ]]; then
    log "moving $OLD_OPT_DIR -> $NEW_OPT_DIR"
    run_cmd mv "$OLD_OPT_DIR" "$NEW_OPT_DIR"
  elif [[ -d "$NEW_OPT_DIR" ]]; then
    log "$NEW_OPT_DIR already exists; skipping directory move"
  else
    log "neither $OLD_OPT_DIR nor $NEW_OPT_DIR exists; skipping directory move"
  fi

  # 3. Rename SQLite jarvis_core.db -> wagtail_core.db (with -wal/-shm)
  local state_dir="$NEW_OPT_DIR/state"
  if [[ -f "$state_dir/jarvis_core.db" && ! -f "$state_dir/wagtail_core.db" ]]; then
    log "renaming $state_dir/jarvis_core.db -> wagtail_core.db"
    run_cmd mv "$state_dir/jarvis_core.db" "$state_dir/wagtail_core.db"
    for suffix in -wal -shm; do
      if [[ -f "$state_dir/jarvis_core.db${suffix}" ]]; then
        run_cmd mv "$state_dir/jarvis_core.db${suffix}" "$state_dir/wagtail_core.db${suffix}"
      fi
    done
  elif [[ -f "$state_dir/wagtail_core.db" ]]; then
    log "wagtail_core.db already present; skipping DB rename"
  fi

  # 4. Rewrite legacy env vars in state/*.env
  for envf in "$state_dir/llm.env" "$state_dir/deepseek.env"; do
    rewrite_env_file_forward "$envf"
  done

  # 5. Move ~/.config/jarvis-workers -> ~/.config/wagtail-workers
  if [[ -d "$OLD_WORKERS_DIR" && ! -e "$NEW_WORKERS_DIR" ]]; then
    log "moving $OLD_WORKERS_DIR -> $NEW_WORKERS_DIR"
    run_cmd mv "$OLD_WORKERS_DIR" "$NEW_WORKERS_DIR"
  fi

  # 6. Rename & rewrite systemd units
  rewrite_unit_content_forward "$SYSTEMD_DIR/nano-jarvis-hub.service" "$SYSTEMD_DIR/wagtail-hub.service"
  rewrite_unit_content_forward "$SYSTEMD_DIR/nano-jarvis-mcp.service" "$SYSTEMD_DIR/wagtail-mcp.service"
  rewrite_unit_content_forward "$SYSTEMD_DIR/jarvis-consolidate.service" "$SYSTEMD_DIR/wagtail-consolidate.service"
  rewrite_unit_content_forward "$SYSTEMD_DIR/jarvis-consolidate.timer" "$SYSTEMD_DIR/wagtail-consolidate.timer"
  rewrite_unit_content_forward "$SYSTEMD_DIR/wagtail-tg-bot.service" "$SYSTEMD_DIR/wagtail-tg-bot.service"

  # 7. Reload and enable/start unified units
  ctl_sys daemon-reload
  for u in wagtail-hub.service wagtail-mcp.service wagtail-tg-bot.service; do
    if [[ -f "$SYSTEMD_DIR/$u" ]]; then
      ctl_sys enable --now "$u"
    fi
  done
  if [[ -f "$SYSTEMD_DIR/wagtail-consolidate.timer" ]]; then
    ctl_sys enable --now wagtail-consolidate.timer
  fi

  log "forward migration complete"
}

migrate_control_plane_rollback() {
  log "starting rollback ($NEW_OPT_DIR -> $OLD_OPT_DIR)"

  for u in wagtail-hub.service wagtail-mcp.service wagtail-tg-bot.service wagtail-consolidate.timer; do
    if [[ -f "$SYSTEMD_DIR/$u" ]]; then
      ctl_sys stop "$u" || true
      if [[ "$u" != "wagtail-tg-bot.service" ]]; then
        ctl_sys disable "$u" || true
      fi
    fi
  done

  restore_unit_rollback "$SYSTEMD_DIR/nano-jarvis-hub.service" "$SYSTEMD_DIR/wagtail-hub.service"
  restore_unit_rollback "$SYSTEMD_DIR/nano-jarvis-mcp.service" "$SYSTEMD_DIR/wagtail-mcp.service"
  restore_unit_rollback "$SYSTEMD_DIR/jarvis-consolidate.service" "$SYSTEMD_DIR/wagtail-consolidate.service"
  restore_unit_rollback "$SYSTEMD_DIR/jarvis-consolidate.timer" "$SYSTEMD_DIR/wagtail-consolidate.timer"
  restore_unit_rollback "$SYSTEMD_DIR/wagtail-tg-bot.service" "$SYSTEMD_DIR/wagtail-tg-bot.service"

  local state_dir="$NEW_OPT_DIR/state"
  for envf in "$state_dir/llm.env" "$state_dir/deepseek.env"; do
    restore_env_file_rollback "$envf"
  done

  if [[ -f "$state_dir/wagtail_core.db" && ! -f "$state_dir/jarvis_core.db" ]]; then
    log "restoring $state_dir/wagtail_core.db -> jarvis_core.db"
    run_cmd mv "$state_dir/wagtail_core.db" "$state_dir/jarvis_core.db"
    for suffix in -wal -shm; do
      if [[ -f "$state_dir/wagtail_core.db${suffix}" ]]; then
        run_cmd mv "$state_dir/wagtail_core.db${suffix}" "$state_dir/jarvis_core.db${suffix}"
      fi
    done
  fi

  if [[ -d "$NEW_OPT_DIR" && ! -e "$OLD_OPT_DIR" ]]; then
    log "moving $NEW_OPT_DIR -> $OLD_OPT_DIR"
    run_cmd mv "$NEW_OPT_DIR" "$OLD_OPT_DIR"
  fi

  if [[ -d "$NEW_WORKERS_DIR" && ! -e "$OLD_WORKERS_DIR" ]]; then
    log "moving $NEW_WORKERS_DIR -> $OLD_WORKERS_DIR"
    run_cmd mv "$NEW_WORKERS_DIR" "$OLD_WORKERS_DIR"
  fi

  ctl_sys daemon-reload
  for u in nano-jarvis-hub.service nano-jarvis-mcp.service wagtail-tg-bot.service; do
    if [[ -f "$SYSTEMD_DIR/$u" ]]; then
      ctl_sys enable --now "$u"
    fi
  done
  if [[ -f "$SYSTEMD_DIR/jarvis-consolidate.timer" ]]; then
    ctl_sys enable --now jarvis-consolidate.timer
  fi

  log "rollback complete"
}

migrate_worker_py_forward() {
  log "starting worker-py forward migration"
  if [[ -d "$OLD_WORKERS_DIR" && ! -e "$NEW_WORKERS_DIR" ]]; then
    log "moving $OLD_WORKERS_DIR -> $NEW_WORKERS_DIR"
    run_cmd mv "$OLD_WORKERS_DIR" "$NEW_WORKERS_DIR"
  fi

  if [[ -f "$USER_SYSTEMD_DIR/nano-jarvis-worker.service" ]]; then
    ctl_user stop nano-jarvis-worker.service || true
    ctl_user disable nano-jarvis-worker.service || true
    rewrite_unit_content_forward \
      "$USER_SYSTEMD_DIR/nano-jarvis-worker.service" \
      "$USER_SYSTEMD_DIR/wagtail-worker.service"
  elif [[ -f "$USER_SYSTEMD_DIR/wagtail-worker.service" ]]; then
    rewrite_unit_content_forward \
      "$USER_SYSTEMD_DIR/wagtail-worker.service" \
      "$USER_SYSTEMD_DIR/wagtail-worker.service"
  fi

  ctl_user daemon-reload
  if [[ -f "$USER_SYSTEMD_DIR/wagtail-worker.service" ]]; then
    ctl_user enable --now wagtail-worker.service
  fi
  log "worker-py forward migration complete"
}

migrate_worker_py_rollback() {
  log "starting worker-py rollback"
  if [[ -f "$USER_SYSTEMD_DIR/wagtail-worker.service" ]]; then
    ctl_user stop wagtail-worker.service || true
    ctl_user disable wagtail-worker.service || true
  fi
  restore_unit_rollback \
    "$USER_SYSTEMD_DIR/nano-jarvis-worker.service" \
    "$USER_SYSTEMD_DIR/wagtail-worker.service"
  restore_unit_rollback \
    "$USER_SYSTEMD_DIR/wagtail-worker.service" \
    "$USER_SYSTEMD_DIR/wagtail-worker.service"

  if [[ -d "$NEW_WORKERS_DIR" && ! -e "$OLD_WORKERS_DIR" ]]; then
    log "moving $NEW_WORKERS_DIR -> $OLD_WORKERS_DIR"
    run_cmd mv "$NEW_WORKERS_DIR" "$OLD_WORKERS_DIR"
  fi

  ctl_user daemon-reload
  for u in nano-jarvis-worker.service wagtail-worker.service; do
    if [[ -f "$USER_SYSTEMD_DIR/$u" ]]; then
      ctl_user enable --now "$u"
      break
    fi
  done
  log "worker-py rollback complete"
}

migrate_worker_rs_forward() {
  log "starting worker-rs forward migration"
  if [[ -f "$SYSTEMD_DIR/nano-edge-worker.service" ]]; then
    ctl_sys stop nano-edge-worker.service || true
    ctl_sys disable nano-edge-worker.service || true
  fi

  if [[ -n "$RUST_BIN" ]]; then
    if [[ ! -f "$RUST_BIN" ]]; then
      echo "[migrate:worker-rs] --rust-bin not found: $RUST_BIN" >&2
      exit 1
    fi
    log "installing $RUST_BIN -> $BIN_DIR/wagtail-edge-worker"
    if [[ "$DRY_RUN" != "1" ]]; then
      mkdir -p "$BIN_DIR"
      if [[ -f "$BIN_DIR/nano-edge-worker" && ! -f "$BIN_DIR/nano-edge-worker.pre-wagtail.bak" ]]; then
        cp -p "$BIN_DIR/nano-edge-worker" "$BIN_DIR/nano-edge-worker.pre-wagtail.bak"
      fi
      install -m 0755 "$RUST_BIN" "$BIN_DIR/wagtail-edge-worker"
    fi
  elif [[ -f "$BIN_DIR/nano-edge-worker" && ! -f "$BIN_DIR/wagtail-edge-worker" ]]; then
    log "renaming $BIN_DIR/nano-edge-worker -> $BIN_DIR/wagtail-edge-worker"
    if [[ "$DRY_RUN" != "1" ]]; then
      cp -p "$BIN_DIR/nano-edge-worker" "$BIN_DIR/nano-edge-worker.pre-wagtail.bak"
      mv "$BIN_DIR/nano-edge-worker" "$BIN_DIR/wagtail-edge-worker"
    fi
  fi

  rewrite_unit_content_forward \
    "$SYSTEMD_DIR/nano-edge-worker.service" \
    "$SYSTEMD_DIR/wagtail-edge-worker.service"

  ctl_sys daemon-reload
  if [[ -f "$SYSTEMD_DIR/wagtail-edge-worker.service" ]]; then
    ctl_sys enable --now wagtail-edge-worker.service
  fi
  log "worker-rs forward migration complete"
}

migrate_worker_rs_rollback() {
  log "starting worker-rs rollback"
  if [[ -f "$SYSTEMD_DIR/wagtail-edge-worker.service" ]]; then
    ctl_sys stop wagtail-edge-worker.service || true
    ctl_sys disable wagtail-edge-worker.service || true
  fi

  restore_unit_rollback \
    "$SYSTEMD_DIR/nano-edge-worker.service" \
    "$SYSTEMD_DIR/wagtail-edge-worker.service"

  if [[ -f "$BIN_DIR/nano-edge-worker.pre-wagtail.bak" ]]; then
    log "restoring $BIN_DIR/nano-edge-worker.pre-wagtail.bak -> $BIN_DIR/nano-edge-worker"
    if [[ "$DRY_RUN" != "1" ]]; then
      rm -f "$BIN_DIR/wagtail-edge-worker"
      mv -f "$BIN_DIR/nano-edge-worker.pre-wagtail.bak" "$BIN_DIR/nano-edge-worker"
    fi
  fi

  ctl_sys daemon-reload
  if [[ -f "$SYSTEMD_DIR/nano-edge-worker.service" ]]; then
    ctl_sys enable --now nano-edge-worker.service
  fi
  log "worker-rs rollback complete"
}

case "${ROLE}:${ROLLBACK}" in
  control-plane:0) migrate_control_plane_forward ;;
  control-plane:1) migrate_control_plane_rollback ;;
  worker-py:0)     migrate_worker_py_forward ;;
  worker-py:1)     migrate_worker_py_rollback ;;
  worker-rs:0)     migrate_worker_rs_forward ;;
  worker-rs:1)     migrate_worker_rs_rollback ;;
esac
