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

die() {
  echo "[migrate:$ROLE] ERROR: $*" >&2
  exit 1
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

stop_sys_unit_checked() {
  local u="$1"
  local disable_unit="${2:-0}"
  [[ -f "$SYSTEMD_DIR/$u" ]] || return 0
  log "stopping system unit $u"
  if [[ "$SKIP_SYSTEMCTL" == "1" || "$DRY_RUN" == "1" ]]; then
    ctl_sys stop "$u"
    if [[ "$disable_unit" == "1" ]]; then
      ctl_sys disable "$u"
    fi
    return 0
  fi
  if ! systemctl stop "$u"; then
    die "failed to stop active writer unit $u; aborting before mutating state"
  fi
  if systemctl is-active --quiet "$u"; then
    die "unit $u is still active after stop; aborting before mutating state"
  fi
  if [[ "$disable_unit" == "1" ]]; then
    systemctl disable "$u" || true
  fi
}

stop_user_unit_checked() {
  local u="$1"
  local disable_unit="${2:-0}"
  [[ -f "$USER_SYSTEMD_DIR/$u" ]] || return 0
  log "stopping user unit $u"
  if [[ "$SKIP_SYSTEMCTL" == "1" || "$DRY_RUN" == "1" ]]; then
    ctl_user stop "$u"
    if [[ "$disable_unit" == "1" ]]; then
      ctl_user disable "$u"
    fi
    return 0
  fi
  if ! systemctl --user stop "$u"; then
    die "failed to stop user unit $u; aborting before mutating state"
  fi
  if systemctl --user is-active --quiet "$u"; then
    die "user unit $u is still active after stop; aborting before mutating state"
  fi
  if [[ "$disable_unit" == "1" ]]; then
    systemctl --user disable "$u" || true
  fi
}

checkpoint_sqlite_db() {
  local db_path="$1"
  [[ -f "$db_path" ]] || return 0
  if [[ "$DRY_RUN" == "1" ]]; then
    log "DRY-RUN: checkpoint SQLite WAL for $db_path"
    return 0
  fi
  python3 - "$db_path" <<'PY'
import pathlib, sqlite3, sys
p = pathlib.Path(sys.argv[1])
head = p.read_bytes()[:16]
if not head.startswith(b"SQLite format 3"):
    sys.exit(0)
conn = sqlite3.connect(str(p), timeout=15.0)
try:
    row = conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
    if row and row[0] != 0:
        raise RuntimeError(f"SQLite WAL checkpoint busy/blocked: {row}")
finally:
    conn.close()
PY
}

migrate_sqlite_db_pair() {
  local state_dir="$1"
  local src_name="$2"
  local dst_name="$3"
  local src_db="$state_dir/$src_name"
  local dst_db="$state_dir/$dst_name"

  # Case A: Previous retry moved main DB but left orphaned WAL/SHM sidecars behind
  if [[ ! -f "$src_db" && -f "$dst_db" ]]; then
    if [[ -f "${src_db}-wal" ]]; then
      if [[ -f "${dst_db}-wal" ]]; then
        die "conflicting WAL files exist (${src_db}-wal and ${dst_db}-wal); refusing to proceed"
      fi
      log "recovering orphaned WAL sidecar ${src_db}-wal -> ${dst_db}-wal"
      run_cmd mv "${src_db}-wal" "${dst_db}-wal"
      if [[ -f "${src_db}-shm" && ! -f "${dst_db}-shm" ]]; then
        run_cmd mv "${src_db}-shm" "${dst_db}-shm"
      fi
      checkpoint_sqlite_db "$dst_db"
    elif [[ -f "${src_db}-shm" ]]; then
      run_cmd rm -f "${src_db}-shm"
    else
      log "$dst_name already present; skipping DB rename"
    fi
    return 0
  fi

  # Case B: Both source and destination DB files exist -> refuse to guess
  if [[ -f "$src_db" && -f "$dst_db" ]]; then
    die "both $src_db and $dst_db exist; resolve manually before migrating"
  fi

  # Case C: Normal rename with pre-rename WAL checkpoint + sidecar move
  if [[ -f "$src_db" ]]; then
    checkpoint_sqlite_db "$src_db"
    log "renaming $src_db -> $dst_db"
    run_cmd mv "$src_db" "$dst_db"
    for suffix in -wal -shm; do
      if [[ -f "${src_db}${suffix}" ]]; then
        run_cmd mv "${src_db}${suffix}" "${dst_db}${suffix}"
      fi
    done
    # Verify no unmatched WAL remains under the old name
    if [[ "$DRY_RUN" != "1" && -f "${src_db}-wal" ]]; then
      die "unmatched WAL file ${src_db}-wal remained after rename"
    fi
    checkpoint_sqlite_db "$dst_db"
  fi
}

backup_code_snapshot() {
  local opt_dir="$1"
  local backup_dir="$opt_dir/.pre-wagtail-code-backup"
  local tmp_dir="$opt_dir/.pre-wagtail-code-backup.tmp.$$"
  [[ -d "$opt_dir" ]] || return 0
  if [[ -f "$backup_dir/.complete" ]]; then
    return 0
  fi
  if [[ ! -d "$opt_dir/wagtail" ]] && ! compgen -G "$opt_dir/*.py" >/dev/null; then
    return 0
  fi
  log "backing up pre-migration code snapshot to $backup_dir"
  if [[ "$DRY_RUN" == "1" ]]; then
    return 0
  fi
  rm -rf "$backup_dir" "$tmp_dir"
  mkdir -p "$tmp_dir"
  if [[ -d "$opt_dir/wagtail" ]]; then
    cp -a "$opt_dir/wagtail" "$tmp_dir/wagtail"
  fi
  for pyf in "$opt_dir"/*.py; do
    if [[ -f "$pyf" ]]; then
      cp -a "$pyf" "$tmp_dir/"
    fi
  done
  printf 'complete\n' > "$tmp_dir/.complete"
  mv "$tmp_dir" "$backup_dir"
}

verify_code_snapshot_for_rollback() {
  local opt_dir="$1"
  local backup_dir="$opt_dir/.pre-wagtail-code-backup"
  [[ -d "$opt_dir" ]] || return 0
  if [[ -d "$opt_dir/wagtail" ]] || compgen -G "$opt_dir/*.py" >/dev/null; then
    if [[ ! -f "$backup_dir/.complete" ]]; then
      die "missing or incomplete pre-migration code snapshot ($backup_dir/.complete); refusing to roll back DB without matching code"
    fi
  fi
}

restore_code_snapshot() {
  local opt_dir="$1"
  local backup_dir="$opt_dir/.pre-wagtail-code-backup"
  [[ -f "$backup_dir/.complete" ]] || return 0
  log "restoring pre-migration code snapshot from $backup_dir"
  if [[ "$DRY_RUN" == "1" ]]; then
    return 0
  fi
  if [[ -d "$backup_dir/wagtail" ]]; then
    rm -rf "$opt_dir/wagtail"
    cp -a "$backup_dir/wagtail" "$opt_dir/wagtail"
  fi
  for pyf in "$backup_dir"/*.py; do
    if [[ -f "$pyf" ]]; then
      cp -a "$pyf" "$opt_dir/"
    fi
  done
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

  # 1. Stop & verify ALL state writers (including running consolidate service) before touching SQLite/dirs
  stop_sys_unit_checked "jarvis-consolidate.timer" 1
  stop_sys_unit_checked "jarvis-consolidate.service" 0
  stop_sys_unit_checked "nano-jarvis-hub.service" 1
  stop_sys_unit_checked "nano-jarvis-mcp.service" 1
  stop_sys_unit_checked "wagtail-tg-bot.service" 0

  # 2. Move /opt/nano-jarvis -> /opt/wagtail (idempotent) + snapshot pre-migration code for safe rollback
  if [[ -d "$OLD_OPT_DIR" && ! -e "$NEW_OPT_DIR" ]]; then
    log "moving $OLD_OPT_DIR -> $NEW_OPT_DIR"
    run_cmd mv "$OLD_OPT_DIR" "$NEW_OPT_DIR"
  elif [[ -d "$NEW_OPT_DIR" ]]; then
    log "$NEW_OPT_DIR already exists; skipping directory move"
  else
    log "neither $OLD_OPT_DIR nor $NEW_OPT_DIR exists; skipping directory move"
  fi
  backup_code_snapshot "$NEW_OPT_DIR"

  # 3. Checkpoint & rename SQLite jarvis_core.db -> wagtail_core.db (with WAL recovery guard)
  local state_dir="$NEW_OPT_DIR/state"
  migrate_sqlite_db_pair "$state_dir" "jarvis_core.db" "wagtail_core.db"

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

  # 1. Verify code snapshot integrity BEFORE mutating any units or SQLite state
  verify_code_snapshot_for_rollback "$NEW_OPT_DIR"

  # 2. Stop & verify ALL current state writers before mutating state
  stop_sys_unit_checked "wagtail-consolidate.timer" 1
  stop_sys_unit_checked "wagtail-consolidate.service" 0
  stop_sys_unit_checked "wagtail-hub.service" 1
  stop_sys_unit_checked "wagtail-mcp.service" 1
  stop_sys_unit_checked "wagtail-tg-bot.service" 0

  # 2. Restore legacy units & env files
  restore_unit_rollback "$SYSTEMD_DIR/nano-jarvis-hub.service" "$SYSTEMD_DIR/wagtail-hub.service"
  restore_unit_rollback "$SYSTEMD_DIR/nano-jarvis-mcp.service" "$SYSTEMD_DIR/wagtail-mcp.service"
  restore_unit_rollback "$SYSTEMD_DIR/jarvis-consolidate.service" "$SYSTEMD_DIR/wagtail-consolidate.service"
  restore_unit_rollback "$SYSTEMD_DIR/jarvis-consolidate.timer" "$SYSTEMD_DIR/wagtail-consolidate.timer"
  restore_unit_rollback "$SYSTEMD_DIR/wagtail-tg-bot.service" "$SYSTEMD_DIR/wagtail-tg-bot.service"

  local state_dir="$NEW_OPT_DIR/state"
  for envf in "$state_dir/llm.env" "$state_dir/deepseek.env"; do
    restore_env_file_rollback "$envf"
  done

  # 3. Checkpoint & restore SQLite wagtail_core.db -> jarvis_core.db
  migrate_sqlite_db_pair "$state_dir" "wagtail_core.db" "jarvis_core.db"

  # 4. Restore matching pre-migration code snapshot so legacy jarvis_core.db is opened by matching code
  restore_code_snapshot "$NEW_OPT_DIR"

  if [[ -d "$NEW_OPT_DIR" && ! -e "$OLD_OPT_DIR" ]]; then
    log "moving $NEW_OPT_DIR -> $OLD_OPT_DIR"
    run_cmd mv "$NEW_OPT_DIR" "$OLD_OPT_DIR"
  fi
  if [[ "$DRY_RUN" != "1" && -d "$OLD_OPT_DIR/.pre-wagtail-code-backup" ]]; then
    rm -rf "$OLD_OPT_DIR/.pre-wagtail-code-backup"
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
    stop_user_unit_checked "nano-jarvis-worker.service" 1
    rewrite_unit_content_forward \
      "$USER_SYSTEMD_DIR/nano-jarvis-worker.service" \
      "$USER_SYSTEMD_DIR/wagtail-worker.service"
  elif [[ -f "$USER_SYSTEMD_DIR/wagtail-worker.service" ]]; then
    stop_user_unit_checked "wagtail-worker.service" 0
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
  stop_user_unit_checked "wagtail-worker.service" 1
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
  stop_sys_unit_checked "nano-edge-worker.service" 1

  if [[ -n "$RUST_BIN" ]]; then
    if [[ ! -f "$RUST_BIN" ]]; then
      die "--rust-bin not found: $RUST_BIN"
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
  stop_sys_unit_checked "wagtail-edge-worker.service" 1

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
