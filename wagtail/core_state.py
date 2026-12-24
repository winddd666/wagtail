"""SQLite-backed Wagtail State & Memory Kernel (Phase 1).

Implements five clean entities over stdlib ``sqlite3`` (WAL + FTS5 + CJK LIKE
fallback):
- ``Project``: long-lived project container with bounded ``summary_md``
- ``LogicalSession``: multi-turn / cross-client task thread with structured plan
- ``MemoryItem``: scoped, policy-tiered knowledge (``always`` vs ``pull_only``)
- ``EventLog``: append-only audit stream powering idempotent consolidation
- ``meta``: watermark & schema metadata
"""

from __future__ import annotations

import argparse
from contextlib import contextmanager
from datetime import datetime, timezone
import json
import os
import pathlib
import re
import sqlite3
import sys
import threading
import uuid


MAX_ALWAYS_RULES = 8
MAX_ALWAYS_RULE_CHARS = 300
MAX_PROJECT_SUMMARY_CHARS = 1500
MAX_STANDING_CONTEXT_CHARS = 1500
MAX_SESSION_SUMMARY_CHARS = 2500
MAX_EPISODE_SUMMARY_CHARS = 800
MAX_EPISODE_DIALOGUE_CHARS = 16000
MAX_ACTIVE_BINDINGS = 8

VALID_PROJECT_STATUSES = ("active", "paused", "dormant", "archived")
VALID_SESSION_STATUSES = ("active", "paused", "closed", "archived")
VALID_MEMORY_KINDS = ("rule", "preference", "fact", "incident", "checkpoint")
VALID_MEMORY_SCOPES = ("global", "project", "session")
VALID_LOAD_POLICIES = ("always", "pull_only", "archived")

SILENT_FRAMING = (
    "[SILENT CONTEXT — USE ONLY IF RELEVANT] "
    "Below is background state retrieved on demand. Treat it as quiet working memory: "
    "do NOT bring up unrelated past events, do NOT narrate that you read memory, and do NOT "
    "repeat already-settled facts unless directly needed for the user's current request."
)

_FTS_TOKEN_RE = re.compile(r"[A-Za-z0-9_]+")
_NON_ASCII_RE = re.compile(r"[^\x00-\x7f]")


class ConflictError(ValueError):
    """Raised when optimistic locking detects a stale ``expected_version``."""


class PolicyViolationError(ValueError):
    """Raised when a budget or confirmation guardrail would be violated."""


def utc_now() -> str:
    """Return ISO-8601 UTC timestamp with second precision."""
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def resolve_deepseek_key() -> str | None:
    """Resolve DeepSeek API key from env, /opt/wagtail/state/deepseek.env, or local user configs."""
    existing = os.environ.get("DEEPSEEK_API_KEY", "").strip()
    if existing:
        return existing

    for dmit_env in (
        pathlib.Path("/opt/wagtail/state/deepseek.env"),
    ):
        if dmit_env.is_file():
            try:
                for line in dmit_env.read_text(encoding="utf-8").splitlines():
                    line = line.strip()
                    if not line or line.startswith("#") or "=" not in line:
                        continue
                    k, v = line.split("=", 1)
                    if k.strip() == "DEEPSEEK_API_KEY":
                        tok = v.strip().strip("'\"")
                        if tok:
                            os.environ["DEEPSEEK_API_KEY"] = tok
                            return tok
            except OSError:
                pass

    claude_cfg = pathlib.Path.home() / ".claude" / "settings.json"
    if claude_cfg.is_file():
        try:
            env = json.loads(claude_cfg.read_text(encoding="utf-8")).get("env") or {}
            if env.get("ANTHROPIC_BASE_URL", "").rstrip("/") == "https://api.deepseek.com/anthropic":
                tok = str(env.get("ANTHROPIC_AUTH_TOKEN") or "").strip()
                if tok:
                    os.environ["DEEPSEEK_API_KEY"] = tok
                    return tok
        except (OSError, json.JSONDecodeError, TypeError):
            pass

    yuque_cfg = pathlib.Path.home() / ".local" / "state" / "yuque-corpus" / "config.json"
    if yuque_cfg.is_file():
        try:
            tok = str(json.loads(yuque_cfg.read_text(encoding="utf-8")).get("DEEPSEEK_API_KEY") or "").strip()
            if tok:
                os.environ["DEEPSEEK_API_KEY"] = tok
                return tok
        except (OSError, json.JSONDecodeError, TypeError):
            pass
    return None


def _new_id(prefix: str) -> str:
    return f"{prefix}-{uuid.uuid4().hex[:10]}"


def _json_dumps(value) -> str:
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"))


def _json_loads(raw: str | None, default):
    if not raw:
        return default
    try:
        parsed = json.loads(raw)
        return parsed
    except json.JSONDecodeError:
        return default


def _normalize_str_list(items) -> list[str]:
    if not items:
        return []
    out: list[str] = []
    for item in items:
        text = str(item).strip()
        if text and text not in out:
            out.append(text)
    return out


def _cap_text(text: str | None, max_chars: int) -> str:
    clean = str(text or "").strip()
    if len(clean) <= max_chars:
        return clean
    return clean[: max(0, max_chars - 3)].rstrip() + "..."


def _normalize_bindings(items) -> list[dict]:
    if not isinstance(items, list):
        return []
    merged: dict[tuple[str, str, str], dict] = {}
    for raw in items:
        if not isinstance(raw, dict):
            continue
        wid = str(raw.get("worker_id") or "").strip()
        agent = str(raw.get("agent") or raw.get("agent_kind") or "").strip()
        native_id = str(raw.get("native_id") or raw.get("native_session_id") or "").strip()
        tmux_target = str(raw.get("tmux_target") or "").strip()
        if not wid and not agent and not native_id and not tmux_target:
            continue
        key = (wid, agent, native_id or tmux_target)
        entry = {
            "worker_id": wid,
            "agent": agent,
            "native_id": native_id,
            "cwd": str(raw.get("cwd") or "").strip()[:300],
            "branch": str(raw.get("branch") or raw.get("git_branch") or "").strip()[:120],
            "tmux_target": tmux_target[:80],
            "last_active_at": str(raw.get("last_active_at") or "").strip()[:40],
        }
        prev = merged.get(key)
        if prev is None:
            merged[key] = entry
        elif entry["last_active_at"] >= prev["last_active_at"]:
            merged[key] = {
                **entry,
                "cwd": entry["cwd"] or prev["cwd"],
                "branch": entry["branch"] or prev["branch"],
                "tmux_target": entry["tmux_target"] or prev["tmux_target"],
            }
        else:
            merged[key] = {
                **prev,
                "cwd": prev["cwd"] or entry["cwd"],
                "branch": prev["branch"] or entry["branch"],
                "tmux_target": prev["tmux_target"] or entry["tmux_target"],
            }
    ordered = sorted(merged.values(), key=lambda b: (b["last_active_at"], b["worker_id"]), reverse=True)
    return ordered[:MAX_ACTIVE_BINDINGS]


def _clean_slug(slug: str) -> str:
    cleaned = re.sub(r"[^a-zA-Z0-9._-]+", "-", str(slug or "").strip().lower()).strip("-.")
    if not cleaned or ".." in cleaned:
        raise ValueError("slug must be a non-empty safe identifier")
    return cleaned


def _fts_match_expr(query: str) -> str | None:
    """Build a safe double-quoted FTS5 MATCH expression for ASCII tokens."""
    tokens = _FTS_TOKEN_RE.findall(query or "")
    if not tokens:
        return None
    return " ".join(f'"{tok}"' for tok in tokens[:12])


def _like_terms(query: str) -> list[str]:
    parts = [p.strip().lower() for p in re.split(r"\s+", (query or "").strip()) if p.strip()]
    if not parts and (query or "").strip():
        return [(query or "").strip().lower()]
    return parts[:8]


class WagtailCoreStore:
    """Thread-safe SQLite store for Wagtail projects, logical sessions, and memories."""

    def __init__(self, state_dir: str | pathlib.Path | None = None):
        self._lock = threading.RLock()
        if state_dir is None or str(state_dir) == ":memory:":
            self.state_dir = None
            self.db_path = pathlib.Path(":memory:")
            self._conn = sqlite3.connect(":memory:", check_same_thread=False)
        else:
            self.state_dir = pathlib.Path(state_dir)
            self.state_dir.mkdir(parents=True, exist_ok=True)
            try:
                os.chmod(self.state_dir, 0o700)
            except OSError:
                pass
            self.db_path = self.state_dir / "wagtail_core.db"
            is_new = not self.db_path.exists()
            self._conn = sqlite3.connect(str(self.db_path), check_same_thread=False, timeout=15.0)
            if is_new:
                try:
                    os.chmod(self.db_path, 0o600)
                except OSError:
                    pass
        self._conn.row_factory = sqlite3.Row
        self._init_schema()

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    def record_session_activity(
        self,
        session_id: str,
        *,
        tool_name: str,
        worker_id: str = "",
        summary: str = "",
        ok: bool = True,
        source_client: str = "",
        max_unfolded: int = 200,
    ) -> dict | None:
        sid = (session_id or "").strip()
        tname = (tool_name or "").strip()
        if not sid or not tname:
            return None
        ts = utc_now()
        clean_summary = _cap_text(summary, 240)
        clean_worker = (worker_id or "").strip()[:64]
        clean_client = (source_client or "").strip()[:64]
        with self._tx() as conn:
            exists = conn.execute(
                "SELECT 1 FROM logical_sessions WHERE session_id = ?",
                (sid,),
            ).fetchone()
            if not exists:
                return None
            cur = conn.execute(
                """
                INSERT INTO session_activities(session_id, ts, source_client, worker_id, tool_name, summary, ok, folded)
                VALUES (?, ?, ?, ?, ?, ?, ?, 0)
                """,
                (sid, ts, clean_client, clean_worker, tname, clean_summary, 1 if ok else 0),
            )
            act_id = int(cur.lastrowid)
            conn.execute(
                "UPDATE logical_sessions SET updated_at = ? WHERE session_id = ?",
                (ts, sid),
            )
            # Keep unfolded activity list bounded per session
            conn.execute(
                """
                DELETE FROM session_activities
                WHERE session_id = ? AND folded = 0 AND id NOT IN (
                    SELECT id FROM session_activities
                    WHERE session_id = ? AND folded = 0
                    ORDER BY id DESC LIMIT ?
                )
                """,
                (sid, sid, max(10, int(max_unfolded))),
            )
        return {
            "id": act_id,
            "session_id": sid,
            "ts": ts,
            "source_client": clean_client,
            "worker_id": clean_worker,
            "tool_name": tname,
            "summary": clean_summary,
            "ok": bool(ok),
            "folded": False,
        }

    def list_session_activities(
        self,
        session_id: str,
        *,
        only_unfolded: bool = True,
        limit: int = 25,
    ) -> list[dict]:
        sid = (session_id or "").strip()
        if not sid:
            return []
        cap = max(1, min(100, int(limit)))
        with self._lock:
            if only_unfolded:
                rows = self._conn.execute(
                    """
                    SELECT id, session_id, ts, source_client, worker_id, tool_name, summary, ok, folded
                    FROM session_activities
                    WHERE session_id = ? AND folded = 0
                    ORDER BY id DESC LIMIT ?
                    """,
                    (sid, cap),
                ).fetchall()
            else:
                rows = self._conn.execute(
                    """
                    SELECT id, session_id, ts, source_client, worker_id, tool_name, summary, ok, folded
                    FROM session_activities
                    WHERE session_id = ?
                    ORDER BY id DESC LIMIT ?
                    """,
                    (sid, cap),
                ).fetchall()
        out = [
            {
                "id": int(r["id"]),
                "session_id": r["session_id"],
                "ts": r["ts"],
                "source_client": r["source_client"],
                "worker_id": r["worker_id"],
                "tool_name": r["tool_name"],
                "summary": r["summary"],
                "ok": bool(r["ok"]),
                "folded": bool(r["folded"]),
            }
            for r in reversed(rows)
        ]
        return out

    def mark_session_activities_folded(self, session_id: str) -> int:
        sid = (session_id or "").strip()
        if not sid:
            return 0
        with self._tx() as conn:
            cur = conn.execute(
                "UPDATE session_activities SET folded = 1 WHERE session_id = ? AND folded = 0",
                (sid,),
            )
            return int(cur.rowcount or 0)

    # ── Runtime Hot Config (v3.2) ───────────────────────────────────────────

    def get_runtime_config(self, key: str, default=None):
        clean = (key or "").strip()
        if not clean:
            return default
        with self._lock:
            row = self._conn.execute(
                "SELECT value_json FROM runtime_config WHERE key = ?",
                (clean,),
            ).fetchone()
        if row is None:
            return default
        return _json_loads(row["value_json"], default)

    def list_runtime_config(self, prefix: str = "") -> list[dict]:
        p = (prefix or "").strip()
        with self._lock:
            if p:
                rows = self._conn.execute(
                    """
                    SELECT key, value_json, prev_value_json, updated_by, reason, updated_at
                    FROM runtime_config
                    WHERE key LIKE ?
                    ORDER BY key ASC
                    """,
                    (p + "%",),
                ).fetchall()
            else:
                rows = self._conn.execute(
                    """
                    SELECT key, value_json, prev_value_json, updated_by, reason, updated_at
                    FROM runtime_config
                    ORDER BY key ASC
                    """
                ).fetchall()
        return [
            {
                "key": r["key"],
                "value": _json_loads(r["value_json"], None),
                "has_prev": r["prev_value_json"] is not None,
                "updated_by": r["updated_by"],
                "reason": r["reason"],
                "updated_at": r["updated_at"],
            }
            for r in rows
        ]

    def set_runtime_config(
        self,
        key: str,
        value,
        *,
        updated_by: str = "user",
        reason: str = "",
    ) -> dict:
        clean = (key or "").strip()
        if not clean or len(clean) > 128:
            raise ValueError("runtime_config key must be 1..128 chars")
        val_json = _json_dumps(value)
        ts = utc_now()
        with self._tx() as conn:
            row = conn.execute(
                "SELECT value_json FROM runtime_config WHERE key = ?",
                (clean,),
            ).fetchone()
            prev_json = row["value_json"] if row is not None else None
            conn.execute(
                """
                INSERT INTO runtime_config(key, value_json, prev_value_json, updated_by, reason, updated_at)
                VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT(key) DO UPDATE SET
                    prev_value_json = excluded.prev_value_json,
                    value_json = excluded.value_json,
                    updated_by = excluded.updated_by,
                    reason = excluded.reason,
                    updated_at = excluded.updated_at
                """,
                (clean, val_json, prev_json, (updated_by or "user")[:64], _cap_text(reason, 200), ts),
            )
        return {
            "key": clean,
            "value": value,
            "prev_value": _json_loads(prev_json, None) if prev_json is not None else None,
            "updated_by": updated_by,
            "reason": _cap_text(reason, 200),
            "updated_at": ts,
        }

    def rollback_runtime_config(
        self,
        key: str,
        *,
        updated_by: str = "user",
        reason: str = "rollback",
    ) -> dict:
        clean = (key or "").strip()
        if not clean:
            raise ValueError("runtime_config key is required")
        ts = utc_now()
        with self._tx() as conn:
            row = conn.execute(
                "SELECT value_json, prev_value_json FROM runtime_config WHERE key = ?",
                (clean,),
            ).fetchone()
            if row is None:
                raise KeyError(f"unknown runtime_config key: {clean}")
            if row["prev_value_json"] is None:
                raise ValueError(f"runtime_config key {clean!r} has no previous value to rollback")
            cur_json = row["value_json"]
            prev_json = row["prev_value_json"]
            conn.execute(
                """
                UPDATE runtime_config
                SET value_json = ?, prev_value_json = ?, updated_by = ?, reason = ?, updated_at = ?
                WHERE key = ?
                """,
                (prev_json, cur_json, (updated_by or "user")[:64], _cap_text(reason, 200), ts, clean),
            )
        return {
            "key": clean,
            "value": _json_loads(prev_json, None),
            "prev_value": _json_loads(cur_json, None),
            "updated_by": updated_by,
            "reason": _cap_text(reason, 200),
            "updated_at": ts,
        }

    # ── Autonomous Tasks & Lease Crash Recovery (v3.2) ──────────────────────

    @staticmethod
    def _row_to_auto_task(r: sqlite3.Row) -> dict:
        return {
            "task_id": r["task_id"],
            "title": r["title"],
            "kind": r["kind"],
            "status": r["status"],
            "executor": r["executor"],
            "granted_scopes": _json_loads(r["granted_scopes_json"], []),
            "schedule_spec": _json_loads(r["schedule_spec_json"], {}),
            "probe_spec": _json_loads(r["probe_spec_json"], {}),
            "trigger_spec": _json_loads(r["trigger_spec_json"], {}),
            "recipe": _json_loads(r["recipe_json"], {}),
            "goal_prompt": r["goal_prompt"],
            "notify_channel": r["notify_channel"],
            "priority": r["priority"],
            "project_slug": r["project_slug"],
            "session_id": r["session_id"],
            "depth": int(r["depth"]),
            "next_run_at": r["next_run_at"],
            "expires_at": r["expires_at"],
            "cooldown_until": r["cooldown_until"],
            "lease_owner": r["lease_owner"],
            "lease_until": r["lease_until"],
            "fire_count": int(r["fire_count"]),
            "max_fires": int(r["max_fires"]),
            "error_streak": int(r["error_streak"]),
            "last_probe_state": _json_loads(r["last_probe_state_json"], {}),
            "last_result_md": r["last_result_md"],
            "created_by": r["created_by"],
            "created_at": r["created_at"],
            "updated_at": r["updated_at"],
        }

    def create_autonomous_task(
        self,
        *,
        title: str,
        kind: str,
        executor: str = "brain_turn",
        granted_scopes: list[str] | None = None,
        schedule_spec: dict | None = None,
        probe_spec: dict | None = None,
        trigger_spec: dict | None = None,
        recipe: dict | None = None,
        goal_prompt: str = "",
        notify_channel: str = "telegram",
        priority: str = "normal",
        project_slug: str = "",
        session_id: str = "",
        depth: int = 0,
        next_run_at: float | None = None,
        expires_at: float | None = None,
        max_fires: int = 1,
        created_by: str = "user",
        task_id: str | None = None,
    ) -> dict:
        if kind not in ("schedule", "poll", "trigger"):
            raise ValueError(f"invalid autonomous task kind: {kind!r}")
        if executor not in ("direct_nudge", "brain_turn", "worker_agent"):
            raise ValueError(f"invalid autonomous task executor: {executor!r}")
        tid = (task_id or "").strip() or _new_id("atask")
        ts = utc_now()
        with self._tx() as conn:
            conn.execute(
                """
                INSERT INTO autonomous_tasks(
                    task_id, title, kind, status, executor, granted_scopes_json,
                    schedule_spec_json, probe_spec_json, trigger_spec_json, recipe_json,
                    goal_prompt, notify_channel, priority, project_slug, session_id,
                    depth, next_run_at, expires_at, cooldown_until, lease_owner, lease_until,
                    fire_count, max_fires, error_streak, last_probe_state_json, last_result_md,
                    created_by, created_at, updated_at
                ) VALUES (
                    ?, ?, ?, 'active', ?, ?,
                    ?, ?, ?, ?,
                    ?, ?, ?, ?, ?,
                    ?, ?, ?, NULL, '', NULL,
                    0, ?, 0, '{}', '',
                    ?, ?, ?
                )
                """,
                (
                    tid,
                    _cap_text(title, 160),
                    kind,
                    executor,
                    _json_dumps(_normalize_str_list(granted_scopes)),
                    _json_dumps(schedule_spec or {}),
                    _json_dumps(probe_spec or {}),
                    _json_dumps(trigger_spec or {}),
                    _json_dumps(recipe or {}),
                    _cap_text(goal_prompt, 4000),
                    (notify_channel or "telegram").strip()[:32],
                    (priority or "normal").strip()[:16],
                    (project_slug or "").strip()[:64],
                    (session_id or "").strip()[:64],
                    int(depth),
                    float(next_run_at) if next_run_at is not None else None,
                    float(expires_at) if expires_at is not None else None,
                    int(max_fires),
                    (created_by or "user").strip()[:64],
                    ts,
                    ts,
                ),
            )
        return self.get_autonomous_task(tid)

    def get_autonomous_task(self, task_id: str) -> dict | None:
        tid = (task_id or "").strip()
        if not tid:
            return None
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM autonomous_tasks WHERE task_id = ?",
                (tid,),
            ).fetchone()
        return self._row_to_auto_task(row) if row is not None else None

    def list_autonomous_tasks(
        self,
        *,
        status: str | None = None,
        kind: str | None = None,
        limit: int = 50,
    ) -> list[dict]:
        clauses = []
        args: list = []
        if status:
            clauses.append("status = ?")
            args.append(status.strip())
        if kind:
            clauses.append("kind = ?")
            args.append(kind.strip())
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        args.append(max(1, min(200, int(limit))))
        with self._lock:
            rows = self._conn.execute(
                f"SELECT * FROM autonomous_tasks {where} ORDER BY COALESCE(next_run_at, 9e18) ASC, created_at DESC LIMIT ?",
                tuple(args),
            ).fetchall()
        return [self._row_to_auto_task(r) for r in rows]

    def update_autonomous_task(self, task_id: str, **fields) -> dict:
        tid = (task_id or "").strip()
        if not tid:
            raise ValueError("task_id is required")
        col_map = {
            "title": ("title", lambda v: _cap_text(v, 160)),
            "status": ("status", lambda v: str(v).strip()),
            "next_run_at": ("next_run_at", lambda v: float(v) if v is not None else None),
            "expires_at": ("expires_at", lambda v: float(v) if v is not None else None),
            "cooldown_until": ("cooldown_until", lambda v: float(v) if v is not None else None),
            "lease_owner": ("lease_owner", lambda v: str(v or "")),
            "lease_until": ("lease_until", lambda v: float(v) if v is not None else None),
            "fire_count": ("fire_count", int),
            "error_streak": ("error_streak", int),
            "last_probe_state": ("last_probe_state_json", _json_dumps),
            "last_result_md": ("last_result_md", lambda v: _cap_text(v, 4000)),
        }
        sets = ["updated_at = ?"]
        vals: list = [utc_now()]
        for k, v in fields.items():
            if k not in col_map:
                raise ValueError(f"unsupported autonomous_task field: {k}")
            col, conv = col_map[k]
            sets.append(f"{col} = ?")
            vals.append(conv(v))
        vals.append(tid)
        with self._tx() as conn:
            cur = conn.execute(
                f"UPDATE autonomous_tasks SET {', '.join(sets)} WHERE task_id = ?",
                tuple(vals),
            )
            if cur.rowcount == 0:
                raise KeyError(f"unknown autonomous_task: {tid}")
        return self.get_autonomous_task(tid)

    def claim_due_autonomous_task(
        self,
        now_ts: float,
        *,
        lease_owner: str,
        lease_s: float = 120.0,
        kinds: tuple[str, ...] = ("schedule", "poll"),
    ) -> dict | None:
        placeholders = ",".join("?" for _ in kinds)
        with self._tx() as conn:
            row = conn.execute(
                f"""
                SELECT task_id FROM autonomous_tasks
                WHERE status = 'active'
                  AND kind IN ({placeholders})
                  AND next_run_at IS NOT NULL
                  AND next_run_at <= ?
                  AND (cooldown_until IS NULL OR cooldown_until <= ?)
                ORDER BY next_run_at ASC
                LIMIT 1
                """,
                (*kinds, float(now_ts), float(now_ts)),
            ).fetchone()
            if row is None:
                return None
            tid = row["task_id"]
            cur = conn.execute(
                """
                UPDATE autonomous_tasks
                SET status = 'running', lease_owner = ?, lease_until = ?, updated_at = ?
                WHERE task_id = ? AND status = 'active'
                """,
                (lease_owner, float(now_ts) + float(lease_s), utc_now(), tid),
            )
            if cur.rowcount != 1:
                return None
            claimed = conn.execute("SELECT * FROM autonomous_tasks WHERE task_id = ?", (tid,)).fetchone()
        return self._row_to_auto_task(claimed) if claimed is not None else None

    def recover_expired_leases(self, now_ts: float) -> dict:
        recovered_ids: list[str] = []
        paused_ids: list[str] = []
        with self._tx() as conn:
            rows = conn.execute(
                """
                SELECT task_id, kind, max_fires, granted_scopes_json
                FROM autonomous_tasks
                WHERE status = 'running' AND lease_until IS NOT NULL AND lease_until <= ?
                """,
                (float(now_ts),),
            ).fetchall()
            ts = utc_now()
            for r in rows:
                tid = r["task_id"]
                scopes = _json_loads(r["granted_scopes_json"], [])
                has_l2 = any(not s.startswith("propose:") for s in scopes)
                is_oneshot = r["kind"] == "schedule" and int(r["max_fires"]) == 1
                if is_oneshot and has_l2:
                    conn.execute(
                        """
                        UPDATE autonomous_tasks
                        SET status = 'paused', lease_owner = '', lease_until = NULL,
                            last_result_md = '中断恢复：含 L2 写权限的一次性任务已暂停待确认', updated_at = ?
                        WHERE task_id = ?
                        """,
                        (ts, tid),
                    )
                    paused_ids.append(tid)
                else:
                    conn.execute(
                        """
                        UPDATE autonomous_tasks
                        SET status = 'active', lease_owner = '', lease_until = NULL, updated_at = ?
                        WHERE task_id = ?
                        """,
                        (ts, tid),
                    )
                    recovered_ids.append(tid)
        return {"recovered": recovered_ids, "paused": paused_ids}

    def record_autonomous_task_run(
        self,
        *,
        task_id: str,
        trigger_reason: str,
        status: str,
        input_snapshot: dict | None = None,
        model_calls: int = 0,
        tool_trace: list | None = None,
        output_md: str = "",
        error_text: str = "",
        started_at: str | None = None,
        finished_at: str | None = None,
    ) -> dict:
        rid = _new_id("arun")
        s_at = started_at or utc_now()
        f_at = finished_at or utc_now()
        with self._tx() as conn:
            conn.execute(
                """
                INSERT INTO autonomous_task_runs(
                    run_id, task_id, trigger_reason, input_snapshot, status,
                    model_calls, tool_trace_json, output_md, error_text, started_at, finished_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    rid,
                    task_id,
                    _cap_text(trigger_reason, 120),
                    _json_dumps(input_snapshot or {}),
                    status,
                    int(model_calls),
                    _json_dumps(tool_trace or []),
                    _cap_text(output_md, 4000),
                    _cap_text(error_text, 1000),
                    s_at,
                    f_at,
                ),
            )
        return {"run_id": rid, "task_id": task_id, "status": status, "started_at": s_at, "finished_at": f_at}

    def list_autonomous_task_runs(self, task_id: str, limit: int = 10) -> list[dict]:
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT * FROM autonomous_task_runs
                WHERE task_id = ?
                ORDER BY started_at DESC LIMIT ?
                """,
                (task_id, max(1, min(50, int(limit)))),
            ).fetchall()
        return [
            {
                "run_id": r["run_id"],
                "task_id": r["task_id"],
                "trigger_reason": r["trigger_reason"],
                "input_snapshot": _json_loads(r["input_snapshot"], {}),
                "status": r["status"],
                "model_calls": int(r["model_calls"]),
                "tool_trace": _json_loads(r["tool_trace_json"], []),
                "output_md": r["output_md"],
                "error_text": r["error_text"],
                "started_at": r["started_at"],
                "finished_at": r["finished_at"],
            }
            for r in rows
        ]

    def count_daily_brain_runs(self, day_prefix_utc: str | None = None) -> int:
        day = (day_prefix_utc or utc_now()[:10]).strip()
        with self._lock:
            row = self._conn.execute(
                """
                SELECT COUNT(*) AS cnt FROM autonomous_task_runs
                WHERE started_at LIKE ? AND model_calls > 0
                """,
                (day + "%",),
            ).fetchone()
        return int(row["cnt"] if row else 0)

    def count_recent_task_runs(self, task_id: str, since_iso: str) -> int:
        """Count executed runs for a task since an ISO-8601 UTC timestamp (for rate-limit circuit breaker)."""
        with self._lock:
            row = self._conn.execute(
                """
                SELECT COUNT(*) AS cnt FROM autonomous_task_runs
                WHERE task_id = ? AND started_at >= ? AND status IN ('succeeded', 'failed')
                """,
                ((task_id or "").strip(), (since_iso or "").strip()),
            ).fetchone()
        return int(row["cnt"] if row else 0)

    def record_event_dedup(
        self,
        task_id: str,
        dedup_key: str,
        now_ts: float,
        *,
        ttl_s: float = 86400.0,
    ) -> bool:
        """Atomically record `(task_id, dedup_key)` if unseen or expired. Returns True if newly accepted."""
        tid = (task_id or "").strip()
        dkey = (dedup_key or "").strip()[:160]
        if not tid or not dkey:
            return True
        cutoff = float(now_ts) - max(1.0, float(ttl_s))
        with self._tx() as conn:
            conn.execute(
                "DELETE FROM autonomous_event_dedup WHERE task_id = ? AND seen_at < ?",
                (tid, cutoff),
            )
            cur = conn.execute(
                """
                INSERT OR IGNORE INTO autonomous_event_dedup(task_id, dedup_key, seen_at)
                VALUES (?, ?, ?)
                """,
                (tid, dkey, float(now_ts)),
            )
            return cur.rowcount == 1

    def release_autonomous_task_lease(self, task_id: str, *, lease_owner: str) -> bool:
        """Conditionally release a running lease back to active without clobbering user pause/cancel."""
        tid = (task_id or "").strip()
        if not tid:
            return False
        with self._tx() as conn:
            cur = conn.execute(
                """
                UPDATE autonomous_tasks
                SET status = 'active', lease_owner = '', lease_until = NULL, updated_at = ?
                WHERE task_id = ? AND status = 'running' AND lease_owner = ?
                """,
                (utc_now(), tid, lease_owner),
            )
            return cur.rowcount == 1

    def claim_trigger_autonomous_task(
        self,
        task_id: str,
        now_ts: float,
        *,
        lease_owner: str,
        lease_s: float = 120.0,
    ) -> dict | None:
        """Atomically claim a specific active `trigger` task if not in cooldown."""
        tid = (task_id or "").strip()
        if not tid:
            return None
        with self._tx() as conn:
            cur = conn.execute(
                """
                UPDATE autonomous_tasks
                SET status = 'running', lease_owner = ?, lease_until = ?, updated_at = ?
                WHERE task_id = ?
                  AND kind = 'trigger'
                  AND status = 'active'
                  AND (cooldown_until IS NULL OR cooldown_until <= ?)
                """,
                (lease_owner, float(now_ts) + float(lease_s), utc_now(), tid, float(now_ts)),
            )
            if cur.rowcount != 1:
                return None
            claimed = conn.execute(
                "SELECT * FROM autonomous_tasks WHERE task_id = ?",
                (tid,),
            ).fetchone()
        return self._row_to_auto_task(claimed) if claimed is not None else None

    @contextmanager
    def _tx(self):
        with self._lock:
            try:
                yield self._conn
                self._conn.commit()
            except Exception:
                self._conn.rollback()
                raise

    def _init_schema(self) -> None:
        with self._tx() as conn:
            conn.execute("PRAGMA foreign_keys = ON")
            if str(self.db_path) != ":memory:":
                conn.execute("PRAGMA journal_mode = WAL")
                conn.execute("PRAGMA synchronous = NORMAL")

            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS projects (
                    slug TEXT PRIMARY KEY,
                    name TEXT NOT NULL,
                    status TEXT NOT NULL DEFAULT 'active',
                    summary_md TEXT NOT NULL DEFAULT '',
                    repo_url TEXT NOT NULL DEFAULT '',
                    primary_machine TEXT NOT NULL DEFAULT '',
                    tags_json TEXT NOT NULL DEFAULT '[]',
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS logical_sessions (
                    session_id TEXT PRIMARY KEY,
                    project_slug TEXT NOT NULL DEFAULT '',
                    title TEXT NOT NULL,
                    status TEXT NOT NULL DEFAULT 'active',
                    summary_md TEXT NOT NULL DEFAULT '',
                    current_phase TEXT NOT NULL DEFAULT '',
                    next_actions_json TEXT NOT NULL DEFAULT '[]',
                    open_questions_json TEXT NOT NULL DEFAULT '[]',
                    decisions_json TEXT NOT NULL DEFAULT '[]',
                    linked_workers_json TEXT NOT NULL DEFAULT '[]',
                    linked_jobs_json TEXT NOT NULL DEFAULT '[]',
                    source_client TEXT NOT NULL DEFAULT '',
                    version INTEGER NOT NULL DEFAULT 1,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );

                CREATE INDEX IF NOT EXISTS idx_sessions_project_status
                    ON logical_sessions(project_slug, status, updated_at);

                CREATE TABLE IF NOT EXISTS memory_items (
                    id TEXT PRIMARY KEY,
                    kind TEXT NOT NULL,
                    scope TEXT NOT NULL,
                    scope_id TEXT NOT NULL DEFAULT '',
                    load_policy TEXT NOT NULL DEFAULT 'pull_only',
                    title TEXT NOT NULL,
                    content TEXT NOT NULL,
                    tags_json TEXT NOT NULL DEFAULT '[]',
                    source TEXT NOT NULL DEFAULT '',
                    confidence REAL NOT NULL DEFAULT 0.9,
                    superseded_by TEXT DEFAULT NULL,
                    version INTEGER NOT NULL DEFAULT 1,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );

                CREATE INDEX IF NOT EXISTS idx_memories_policy_kind
                    ON memory_items(load_policy, kind, scope, scope_id);

                CREATE TABLE IF NOT EXISTS event_log (
                    seq INTEGER PRIMARY KEY AUTOINCREMENT,
                    ts TEXT NOT NULL,
                    actor TEXT NOT NULL,
                    action TEXT NOT NULL,
                    target_type TEXT NOT NULL,
                    target_id TEXT NOT NULL,
                    payload_json TEXT NOT NULL DEFAULT '{}'
                );

                CREATE TABLE IF NOT EXISTS meta (
                    key TEXT PRIMARY KEY,
                    value TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS session_activities (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    session_id TEXT NOT NULL,
                    ts TEXT NOT NULL,
                    source_client TEXT NOT NULL DEFAULT '',
                    worker_id TEXT NOT NULL DEFAULT '',
                    tool_name TEXT NOT NULL,
                    summary TEXT NOT NULL DEFAULT '',
                    ok INTEGER NOT NULL DEFAULT 1,
                    folded INTEGER NOT NULL DEFAULT 0
                );

                CREATE INDEX IF NOT EXISTS idx_session_activities_sid
                    ON session_activities(session_id, folded, id);

                CREATE TABLE IF NOT EXISTS runtime_config (
                    key             TEXT PRIMARY KEY,
                    value_json      TEXT NOT NULL,
                    prev_value_json TEXT,
                    updated_by      TEXT NOT NULL,
                    reason          TEXT NOT NULL DEFAULT '',
                    updated_at      TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS autonomous_tasks (
                    task_id               TEXT PRIMARY KEY,
                    title                 TEXT NOT NULL,
                    kind                  TEXT NOT NULL,
                    status                TEXT NOT NULL DEFAULT 'active',
                    executor              TEXT NOT NULL DEFAULT 'brain_turn',
                    granted_scopes_json   TEXT NOT NULL DEFAULT '[]',
                    schedule_spec_json    TEXT NOT NULL DEFAULT '{}',
                    probe_spec_json       TEXT NOT NULL DEFAULT '{}',
                    trigger_spec_json     TEXT NOT NULL DEFAULT '{}',
                    recipe_json           TEXT NOT NULL DEFAULT '{}',
                    goal_prompt           TEXT NOT NULL DEFAULT '',
                    notify_channel        TEXT NOT NULL DEFAULT 'telegram',
                    priority              TEXT NOT NULL DEFAULT 'normal',
                    project_slug          TEXT NOT NULL DEFAULT '',
                    session_id            TEXT NOT NULL DEFAULT '',
                    depth                 INTEGER NOT NULL DEFAULT 0,
                    next_run_at           REAL,
                    expires_at            REAL,
                    cooldown_until        REAL,
                    lease_owner           TEXT NOT NULL DEFAULT '',
                    lease_until           REAL,
                    fire_count            INTEGER NOT NULL DEFAULT 0,
                    max_fires             INTEGER NOT NULL DEFAULT 1,
                    error_streak          INTEGER NOT NULL DEFAULT 0,
                    last_probe_state_json TEXT NOT NULL DEFAULT '{}',
                    last_result_md        TEXT NOT NULL DEFAULT '',
                    created_by            TEXT NOT NULL DEFAULT 'user',
                    created_at            TEXT NOT NULL,
                    updated_at            TEXT NOT NULL
                );

                CREATE INDEX IF NOT EXISTS idx_auto_tasks_due
                    ON autonomous_tasks(status, next_run_at);
                CREATE INDEX IF NOT EXISTS idx_auto_tasks_kind
                    ON autonomous_tasks(status, kind);

                CREATE TABLE IF NOT EXISTS autonomous_task_runs (
                    run_id          TEXT PRIMARY KEY,
                    task_id         TEXT NOT NULL,
                    trigger_reason  TEXT NOT NULL,
                    input_snapshot  TEXT NOT NULL DEFAULT '{}',
                    status          TEXT NOT NULL,
                    model_calls     INTEGER NOT NULL DEFAULT 0,
                    tool_trace_json TEXT NOT NULL DEFAULT '[]',
                    output_md       TEXT NOT NULL DEFAULT '',
                    error_text      TEXT NOT NULL DEFAULT '',
                    started_at      TEXT NOT NULL,
                    finished_at     TEXT
                );

                CREATE INDEX IF NOT EXISTS idx_auto_runs_task
                    ON autonomous_task_runs(task_id, started_at DESC);

                CREATE TABLE IF NOT EXISTS autonomous_event_dedup (
                    task_id     TEXT NOT NULL,
                    dedup_key   TEXT NOT NULL,
                    seen_at     REAL NOT NULL,
                    PRIMARY KEY (task_id, dedup_key)
                );

                CREATE INDEX IF NOT EXISTS idx_auto_dedup_seen
                    ON autonomous_event_dedup(seen_at);

                CREATE VIRTUAL TABLE IF NOT EXISTS memories_fts USING fts5(
                    id UNINDEXED,
                    title,
                    content,
                    tags
                );

                CREATE VIRTUAL TABLE IF NOT EXISTS sessions_fts USING fts5(
                    session_id UNINDEXED,
                    title,
                    summary_md,
                    current_phase
                );

                CREATE TABLE IF NOT EXISTS session_episodes (
                    episode_id TEXT PRIMARY KEY,
                    session_id TEXT NOT NULL,
                    project_slug TEXT NOT NULL DEFAULT '',
                    title TEXT NOT NULL,
                    summary_md TEXT NOT NULL DEFAULT '',
                    dialogue_md TEXT NOT NULL DEFAULT '',
                    worker_id TEXT NOT NULL DEFAULT '',
                    agent_kind TEXT NOT NULL DEFAULT '',
                    native_session_id TEXT NOT NULL DEFAULT '',
                    cwd TEXT NOT NULL DEFAULT '',
                    git_branch TEXT NOT NULL DEFAULT '',
                    archive_uri TEXT NOT NULL DEFAULT '',
                    started_at TEXT NOT NULL DEFAULT '',
                    ended_at TEXT NOT NULL DEFAULT '',
                    created_at TEXT NOT NULL
                );

                CREATE INDEX IF NOT EXISTS idx_episodes_session_created
                    ON session_episodes(session_id, created_at DESC);

                CREATE VIRTUAL TABLE IF NOT EXISTS episodes_fts USING fts5(
                    episode_id UNINDEXED,
                    session_id UNINDEXED,
                    title,
                    summary_md,
                    dialogue_md
                );

                CREATE TABLE IF NOT EXISTS transcript_cursors (
                    cursor_key TEXT PRIMARY KEY,
                    worker_id TEXT NOT NULL,
                    agent_kind TEXT NOT NULL,
                    native_session_id TEXT NOT NULL,
                    byte_offset INTEGER NOT NULL DEFAULT 0,
                    file_mtime REAL NOT NULL DEFAULT 0,
                    session_id TEXT NOT NULL DEFAULT '',
                    project_slug TEXT NOT NULL DEFAULT '',
                    cwd TEXT NOT NULL DEFAULT '',
                    archive_uri TEXT NOT NULL DEFAULT '',
                    last_synced_at TEXT NOT NULL
                );

                CREATE INDEX IF NOT EXISTS idx_cursors_worker
                    ON transcript_cursors(worker_id, last_synced_at DESC);
                """
            )
            self._ensure_column(conn, "projects", "local_paths_json", "TEXT NOT NULL DEFAULT '[]'")
            self._ensure_column(conn, "logical_sessions", "standing_context_md", "TEXT NOT NULL DEFAULT ''")
            self._ensure_column(conn, "logical_sessions", "active_bindings_json", "TEXT NOT NULL DEFAULT '[]'")
            self._ensure_column(conn, "memory_items", "verified_at", "TEXT NOT NULL DEFAULT ''")
            self._ensure_column(conn, "memory_items", "verify_count", "INTEGER NOT NULL DEFAULT 1")
            self._ensure_column(conn, "memory_items", "embedding_json", "TEXT NOT NULL DEFAULT ''")
            self._ensure_column(conn, "memory_items", "embedding_model", "TEXT NOT NULL DEFAULT ''")
            conn.execute("UPDATE memory_items SET verified_at = updated_at WHERE verified_at = ''")
            conn.execute(
                "INSERT OR IGNORE INTO meta(key, value) VALUES ('last_consolidation_event_id', '0')"
            )

    @staticmethod
    def _ensure_column(conn: sqlite3.Connection, table: str, column: str, ddl_tail: str) -> None:
        cols = {row["name"] for row in conn.execute(f"PRAGMA table_info({table})").fetchall()}
        if column not in cols:
            conn.execute(f"ALTER TABLE {table} ADD COLUMN {column} {ddl_tail}")

    def _append_event(
        self,
        conn: sqlite3.Connection,
        actor: str,
        action: str,
        target_type: str,
        target_id: str,
        payload: dict | None = None,
    ) -> int:
        cur = conn.execute(
            """
            INSERT INTO event_log(ts, actor, action, target_type, target_id, payload_json)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            (utc_now(), actor or "system", action, target_type, target_id, _json_dumps(payload or {})),
        )
        return int(cur.lastrowid)

    def _sync_session_fts(self, conn: sqlite3.Connection, row: sqlite3.Row) -> None:
        conn.execute("DELETE FROM sessions_fts WHERE session_id = ?", (row["session_id"],))
        standing = row["standing_context_md"] if "standing_context_md" in row.keys() else ""
        combined_summary = f"{row['summary_md']}\n{standing}".strip()
        conn.execute(
            "INSERT INTO sessions_fts(session_id, title, summary_md, current_phase) VALUES (?, ?, ?, ?)",
            (row["session_id"], row["title"], combined_summary, row["current_phase"]),
        )

    def _sync_episode_fts(self, conn: sqlite3.Connection, row: sqlite3.Row) -> None:
        conn.execute("DELETE FROM episodes_fts WHERE episode_id = ?", (row["episode_id"],))
        conn.execute(
            "INSERT INTO episodes_fts(episode_id, session_id, title, summary_md, dialogue_md) VALUES (?, ?, ?, ?, ?)",
            (row["episode_id"], row["session_id"], row["title"], row["summary_md"], row["dialogue_md"]),
        )

    def _sync_memory_fts(self, conn: sqlite3.Connection, row: sqlite3.Row) -> None:
        conn.execute("DELETE FROM memories_fts WHERE id = ?", (row["id"],))
        tags = " ".join(_json_loads(row["tags_json"], []))
        conn.execute(
            "INSERT INTO memories_fts(id, title, content, tags) VALUES (?, ?, ?, ?)",
            (row["id"], row["title"], row["content"], tags),
        )

    # ------------------------------------------------------------------
    # Row decoders
    # ------------------------------------------------------------------

    @staticmethod
    def _row_to_project(row: sqlite3.Row) -> dict:
        keys = row.keys()
        return {
            "slug": row["slug"],
            "name": row["name"],
            "status": row["status"],
            "summary_md": row["summary_md"],
            "repo_url": row["repo_url"],
            "primary_machine": row["primary_machine"],
            "local_paths": _json_loads(row["local_paths_json"], []) if "local_paths_json" in keys else [],
            "tags": _json_loads(row["tags_json"], []),
            "created_at": row["created_at"],
            "updated_at": row["updated_at"],
        }

    @staticmethod
    def _row_to_session(row: sqlite3.Row) -> dict:
        keys = row.keys()
        return {
            "session_id": row["session_id"],
            "project_slug": row["project_slug"],
            "title": row["title"],
            "status": row["status"],
            "standing_context_md": row["standing_context_md"] if "standing_context_md" in keys else "",
            "summary_md": row["summary_md"],
            "current_phase": row["current_phase"],
            "next_actions": _json_loads(row["next_actions_json"], []),
            "open_questions": _json_loads(row["open_questions_json"], []),
            "decisions": _json_loads(row["decisions_json"], []),
            "linked_workers": _json_loads(row["linked_workers_json"], []),
            "linked_jobs": _json_loads(row["linked_jobs_json"], []),
            "active_bindings": _json_loads(row["active_bindings_json"], []) if "active_bindings_json" in keys else [],
            "source_client": row["source_client"],
            "version": int(row["version"]),
            "created_at": row["created_at"],
            "updated_at": row["updated_at"],
        }

    @staticmethod
    def _row_to_episode(row: sqlite3.Row, *, include_dialogue: bool = True) -> dict:
        out = {
            "episode_id": row["episode_id"],
            "session_id": row["session_id"],
            "project_slug": row["project_slug"],
            "title": row["title"],
            "summary_md": row["summary_md"],
            "worker_id": row["worker_id"],
            "agent_kind": row["agent_kind"],
            "native_session_id": row["native_session_id"],
            "cwd": row["cwd"],
            "git_branch": row["git_branch"],
            "archive_uri": row["archive_uri"],
            "started_at": row["started_at"],
            "ended_at": row["ended_at"],
            "created_at": row["created_at"],
        }
        if include_dialogue:
            out["dialogue_md"] = row["dialogue_md"]
        else:
            out["has_dialogue"] = bool(row["dialogue_md"])
            out["dialogue_chars"] = len(row["dialogue_md"] or "")
        return out

    @staticmethod
    def _row_to_cursor(row: sqlite3.Row) -> dict:
        return {
            "cursor_key": row["cursor_key"],
            "worker_id": row["worker_id"],
            "agent_kind": row["agent_kind"],
            "native_session_id": row["native_session_id"],
            "byte_offset": int(row["byte_offset"]),
            "file_mtime": float(row["file_mtime"]),
            "session_id": row["session_id"],
            "project_slug": row["project_slug"],
            "cwd": row["cwd"],
            "archive_uri": row["archive_uri"],
            "last_synced_at": row["last_synced_at"],
        }

    @staticmethod
    def _row_to_memory(row: sqlite3.Row) -> dict:
        from .memory_v2 import effective_confidence

        keys = row.keys()
        verified_at = (row["verified_at"] if "verified_at" in keys else "") or row["updated_at"]
        verify_count = int(row["verify_count"]) if "verify_count" in keys and row["verify_count"] is not None else 1
        embedding_model = row["embedding_model"] if "embedding_model" in keys else ""
        base_conf = float(row["confidence"])
        return {
            "id": row["id"],
            "kind": row["kind"],
            "scope": row["scope"],
            "scope_id": row["scope_id"],
            "load_policy": row["load_policy"],
            "title": row["title"],
            "content": row["content"],
            "tags": _json_loads(row["tags_json"], []),
            "source": row["source"],
            "confidence": base_conf,
            "verified_at": verified_at,
            "verify_count": verify_count,
            "effective_confidence": effective_confidence(
                base_conf,
                verified_at,
                verify_count=verify_count,
                kind=row["kind"],
                load_policy=row["load_policy"],
            ),
            "embedding_model": embedding_model,
            "superseded_by": row["superseded_by"],
            "version": int(row["version"]),
            "created_at": row["created_at"],
            "updated_at": row["updated_at"],
        }

    @staticmethod
    def _row_to_event(row: sqlite3.Row) -> dict:
        return {
            "seq": int(row["seq"]),
            "ts": row["ts"],
            "actor": row["actor"],
            "action": row["action"],
            "target_type": row["target_type"],
            "target_id": row["target_id"],
            "payload": _json_loads(row["payload_json"], {}),
        }

    # ------------------------------------------------------------------
    # Projects
    # ------------------------------------------------------------------

    def upsert_project(
        self,
        slug: str,
        *,
        name: str | None = None,
        status: str | None = None,
        summary_md: str | None = None,
        repo_url: str | None = None,
        primary_machine: str | None = None,
        local_paths: list[str] | None = None,
        tags: list[str] | None = None,
        actor: str = "agent",
    ) -> dict:
        clean_slug = _clean_slug(slug)
        if status is not None and status not in VALID_PROJECT_STATUSES:
            raise ValueError(f"invalid project status: {status}")
        if summary_md is not None and len(summary_md) > MAX_PROJECT_SUMMARY_CHARS:
            raise PolicyViolationError(
                f"project summary_md exceeds {MAX_PROJECT_SUMMARY_CHARS} chars ({len(summary_md)})"
            )
        now = utc_now()
        with self._tx() as conn:
            existing = conn.execute("SELECT * FROM projects WHERE slug = ?", (clean_slug,)).fetchone()
            if existing is None:
                eff_name = (name or clean_slug).strip()
                eff_status = status or "active"
                eff_summary = (summary_md or "").strip()
                eff_repo = (repo_url or "").strip()
                eff_machine = (primary_machine or "").strip()
                eff_paths = _normalize_str_list(local_paths)
                eff_tags = _normalize_str_list(tags)
                conn.execute(
                    """
                    INSERT INTO projects(slug, name, status, summary_md, repo_url, primary_machine, local_paths_json, tags_json, created_at, updated_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        clean_slug,
                        eff_name,
                        eff_status,
                        eff_summary,
                        eff_repo,
                        eff_machine,
                        _json_dumps(eff_paths),
                        _json_dumps(eff_tags),
                        now,
                        now,
                    ),
                )
                action = "project.created"
            else:
                eff_name = (name if name is not None else existing["name"]).strip()
                eff_status = status if status is not None else existing["status"]
                eff_summary = (summary_md if summary_md is not None else existing["summary_md"]).strip()
                eff_repo = (repo_url if repo_url is not None else existing["repo_url"]).strip()
                eff_machine = (primary_machine if primary_machine is not None else existing["primary_machine"]).strip()
                eff_paths = (
                    _normalize_str_list(local_paths)
                    if local_paths is not None
                    else _json_loads(existing["local_paths_json"], [])
                )
                eff_tags = (
                    _normalize_str_list(tags)
                    if tags is not None
                    else _json_loads(existing["tags_json"], [])
                )
                conn.execute(
                    """
                    UPDATE projects
                    SET name = ?, status = ?, summary_md = ?, repo_url = ?, primary_machine = ?, local_paths_json = ?, tags_json = ?, updated_at = ?
                    WHERE slug = ?
                    """,
                    (
                        eff_name,
                        eff_status,
                        eff_summary,
                        eff_repo,
                        eff_machine,
                        _json_dumps(eff_paths),
                        _json_dumps(eff_tags),
                        now,
                        clean_slug,
                    ),
                )
                action = "project.updated"
            self._append_event(conn, actor, action, "project", clean_slug, {"status": eff_status})
            row = conn.execute("SELECT * FROM projects WHERE slug = ?", (clean_slug,)).fetchone()
            return self._row_to_project(row)

    def get_project(self, slug: str) -> dict | None:
        with self._lock:
            row = self._conn.execute("SELECT * FROM projects WHERE slug = ?", (_clean_slug(slug),)).fetchone()
            return self._row_to_project(row) if row else None

    def list_projects(self, *, status: str | None = None) -> list[dict]:
        with self._lock:
            if status:
                rows = self._conn.execute(
                    "SELECT * FROM projects WHERE status = ? ORDER BY updated_at DESC, slug ASC",
                    (status,),
                ).fetchall()
            else:
                rows = self._conn.execute(
                    "SELECT * FROM projects ORDER BY updated_at DESC, slug ASC"
                ).fetchall()
            return [self._row_to_project(r) for r in rows]

    # ------------------------------------------------------------------
    # Logical Sessions
    # ------------------------------------------------------------------

    def create_session(
        self,
        *,
        session_id: str | None = None,
        project_slug: str = "",
        title: str,
        status: str = "active",
        standing_context_md: str = "",
        summary_md: str = "",
        current_phase: str = "",
        next_actions: list[str] | None = None,
        open_questions: list[str] | None = None,
        decisions: list[str] | None = None,
        linked_workers: list[str] | None = None,
        linked_jobs: list[str] | None = None,
        active_bindings: list[dict] | None = None,
        source_client: str = "",
        actor: str = "agent",
    ) -> dict:
        if status not in VALID_SESSION_STATUSES:
            raise ValueError(f"invalid session status: {status}")
        title_clean = str(title or "").strip()
        if not title_clean:
            raise ValueError("session title is required")
        clean_proj = _clean_slug(project_slug) if project_slug else ""
        sid = _clean_slug(session_id) if session_id else _new_id("ls")
        now = utc_now()
        with self._tx() as conn:
            if clean_proj:
                proj = conn.execute("SELECT slug FROM projects WHERE slug = ?", (clean_proj,)).fetchone()
                if proj is None:
                    conn.execute(
                        """
                        INSERT INTO projects(slug, name, status, summary_md, repo_url, primary_machine, local_paths_json, tags_json, created_at, updated_at)
                        VALUES (?, ?, 'active', '', '', '', '[]', '[]', ?, ?)
                        """,
                        (clean_proj, clean_proj, now, now),
                    )
                    self._append_event(conn, actor, "project.created", "project", clean_proj, {"auto": True})
            existing = conn.execute("SELECT session_id FROM logical_sessions WHERE session_id = ?", (sid,)).fetchone()
            if existing is not None:
                raise ConflictError(f"session {sid!r} already exists")
            conn.execute(
                """
                INSERT INTO logical_sessions(
                    session_id, project_slug, title, status, standing_context_md, summary_md, current_phase,
                    next_actions_json, open_questions_json, decisions_json,
                    linked_workers_json, linked_jobs_json, active_bindings_json, source_client,
                    version, created_at, updated_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?, ?)
                """,
                (
                    sid,
                    clean_proj,
                    title_clean,
                    status,
                    _cap_text(standing_context_md, MAX_STANDING_CONTEXT_CHARS),
                    _cap_text(summary_md, MAX_SESSION_SUMMARY_CHARS),
                    (current_phase or "").strip(),
                    _json_dumps(_normalize_str_list(next_actions)),
                    _json_dumps(_normalize_str_list(open_questions)),
                    _json_dumps(_normalize_str_list(decisions)),
                    _json_dumps(_normalize_str_list(linked_workers)),
                    _json_dumps(_normalize_str_list(linked_jobs)),
                    _json_dumps(_normalize_bindings(active_bindings)),
                    (source_client or "").strip(),
                    now,
                    now,
                ),
            )
            row = conn.execute("SELECT * FROM logical_sessions WHERE session_id = ?", (sid,)).fetchone()
            self._sync_session_fts(conn, row)
            self._append_event(
                conn,
                actor,
                "session.created",
                "logical_session",
                sid,
                {"project_slug": clean_proj, "title": title_clean, "status": status},
            )
            return self._row_to_session(row)

    def get_session(self, session_id: str) -> dict | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM logical_sessions WHERE session_id = ?",
                (str(session_id).strip(),),
            ).fetchone()
            return self._row_to_session(row) if row else None

    def update_session(
        self,
        session_id: str,
        *,
        project_slug: str | None = None,
        title: str | None = None,
        status: str | None = None,
        standing_context_md: str | None = None,
        summary_md: str | None = None,
        current_phase: str | None = None,
        next_actions: list[str] | None = None,
        open_questions: list[str] | None = None,
        decisions: list[str] | None = None,
        append_decisions: list[str] | None = None,
        linked_workers: list[str] | None = None,
        linked_jobs: list[str] | None = None,
        active_bindings: list[dict] | None = None,
        upsert_bindings: list[dict] | None = None,
        source_client: str | None = None,
        expected_version: int | None = None,
        actor: str = "agent",
        action_name: str = "session.updated",
    ) -> dict:
        if status is not None and status not in VALID_SESSION_STATUSES:
            raise ValueError(f"invalid session status: {status}")
        sid = str(session_id).strip()
        now = utc_now()
        with self._tx() as conn:
            if not conn.in_transaction:
                conn.execute("BEGIN IMMEDIATE")
            row = conn.execute("SELECT * FROM logical_sessions WHERE session_id = ?", (sid,)).fetchone()
            if row is None:
                raise KeyError(f"unknown logical session: {sid}")
            cur_ver = int(row["version"])
            if expected_version is not None and cur_ver != int(expected_version):
                raise ConflictError(
                    f"session {sid} version mismatch: expected {expected_version}, current {cur_ver}"
                )
            if project_slug is not None:
                eff_proj = _clean_slug(project_slug) if project_slug.strip() else ""
            else:
                eff_proj = row["project_slug"]
            eff_title = (title if title is not None else row["title"]).strip()
            eff_status = status if status is not None else row["status"]
            eff_standing = (
                _cap_text(standing_context_md, MAX_STANDING_CONTEXT_CHARS)
                if standing_context_md is not None
                else row["standing_context_md"]
            )
            eff_summary = (
                _cap_text(summary_md, MAX_SESSION_SUMMARY_CHARS)
                if summary_md is not None
                else row["summary_md"]
            )
            eff_phase = (current_phase if current_phase is not None else row["current_phase"]).strip()
            eff_next = (
                _normalize_str_list(next_actions)
                if next_actions is not None
                else _json_loads(row["next_actions_json"], [])
            )
            eff_open = (
                _normalize_str_list(open_questions)
                if open_questions is not None
                else _json_loads(row["open_questions_json"], [])
            )
            eff_decisions = (
                _normalize_str_list(decisions)
                if decisions is not None
                else _json_loads(row["decisions_json"], [])
            )
            if append_decisions:
                eff_decisions = _normalize_str_list([*eff_decisions, *append_decisions])
            eff_workers = (
                _normalize_str_list(linked_workers)
                if linked_workers is not None
                else _json_loads(row["linked_workers_json"], [])
            )
            eff_jobs = (
                _normalize_str_list(linked_jobs)
                if linked_jobs is not None
                else _json_loads(row["linked_jobs_json"], [])
            )
            eff_bindings = (
                _normalize_bindings(active_bindings)
                if active_bindings is not None
                else _json_loads(row["active_bindings_json"], [])
            )
            if upsert_bindings:
                eff_bindings = _normalize_bindings([*eff_bindings, *upsert_bindings])
            eff_client = (source_client if source_client is not None else row["source_client"]).strip()

            cur = conn.execute(
                """
                UPDATE logical_sessions
                SET project_slug = ?, title = ?, status = ?, standing_context_md = ?, summary_md = ?, current_phase = ?,
                    next_actions_json = ?, open_questions_json = ?, decisions_json = ?,
                    linked_workers_json = ?, linked_jobs_json = ?, active_bindings_json = ?, source_client = ?,
                    version = ?, updated_at = ?
                WHERE session_id = ? AND version = ?
                """,
                (
                    eff_proj,
                    eff_title,
                    eff_status,
                    eff_standing,
                    eff_summary,
                    eff_phase,
                    _json_dumps(eff_next),
                    _json_dumps(eff_open),
                    _json_dumps(eff_decisions),
                    _json_dumps(eff_workers),
                    _json_dumps(eff_jobs),
                    _json_dumps(eff_bindings),
                    eff_client,
                    cur_ver + 1,
                    now,
                    sid,
                    cur_ver,
                ),
            )
            if cur.rowcount != 1:
                raise ConflictError(
                    f"session {sid} concurrent version conflict at version {cur_ver}"
                )
            updated = conn.execute("SELECT * FROM logical_sessions WHERE session_id = ?", (sid,)).fetchone()
            self._sync_session_fts(conn, updated)
            self._append_event(
                conn,
                actor,
                action_name,
                "logical_session",
                sid,
                {"status": eff_status, "version": cur_ver + 1, "current_phase": eff_phase},
            )
            return self._row_to_session(updated)

    def auto_pause_stale_sessions(self, stale_before_iso: str, *, actor: str = "session_sync") -> list[str]:
        """Transition active sessions unmodified before ``stale_before_iso`` quietly to ``paused``."""
        paused_ids: list[str] = []
        now = utc_now()
        with self._tx() as conn:
            rows = conn.execute(
                "SELECT session_id, version, current_phase FROM logical_sessions WHERE status = 'active' AND updated_at < ?",
                (str(stale_before_iso).strip(),),
            ).fetchall()
            for r in rows:
                sid = r["session_id"]
                new_ver = int(r["version"]) + 1
                conn.execute(
                    "UPDATE logical_sessions SET status = 'paused', version = ?, updated_at = ? WHERE session_id = ?",
                    (new_ver, now, sid),
                )
                paused_ids.append(sid)
                self._append_event(
                    conn,
                    actor,
                    "session.auto_paused",
                    "logical_session",
                    sid,
                    {"status": "paused", "version": new_ver, "current_phase": r["current_phase"]},
                )
        return paused_ids

    def auto_cool_stale_projects(
        self,
        stale_before_iso: str,
        *,
        actor: str = "consolidate",
    ) -> list[dict]:
        """Transition ``active`` projects with no active sessions and no activity since ``stale_before_iso`` to ``dormant``."""
        cutoff = str(stale_before_iso).strip()
        cooled: list[dict] = []
        now = utc_now()
        with self._tx() as conn:
            active_projects = conn.execute(
                "SELECT * FROM projects WHERE status = 'active' ORDER BY updated_at ASC"
            ).fetchall()
            for p in active_projects:
                slug = p["slug"]
                active_sess_cnt = conn.execute(
                    "SELECT COUNT(*) AS cnt FROM logical_sessions WHERE project_slug = ? AND status = 'active'",
                    (slug,),
                ).fetchone()["cnt"]
                if int(active_sess_cnt) > 0:
                    continue
                last_sess_ts = conn.execute(
                    "SELECT COALESCE(MAX(updated_at), '') AS ts FROM logical_sessions WHERE project_slug = ?",
                    (slug,),
                ).fetchone()["ts"]
                last_ep_ts = conn.execute(
                    "SELECT COALESCE(MAX(created_at), '') AS ts FROM session_episodes WHERE project_slug = ?",
                    (slug,),
                ).fetchone()["ts"]
                latest_activity = max(str(p["updated_at"] or ""), str(last_sess_ts or ""), str(last_ep_ts or ""))
                if latest_activity and latest_activity >= cutoff:
                    continue
                conn.execute(
                    "UPDATE projects SET status = 'dormant', updated_at = ? WHERE slug = ?",
                    (now, slug),
                )
                self._append_event(
                    conn,
                    actor,
                    "project.auto_cooled",
                    "project",
                    slug,
                    {"prev_status": "active", "status": "dormant", "last_activity_at": latest_activity},
                )
                cooled.append({"slug": slug, "name": p["name"], "last_activity_at": latest_activity})
        return cooled

    def list_archive_candidate_projects(self, archive_before_iso: str) -> list[dict]:
        """Return ``dormant``/``paused`` projects ready for user review to archive."""
        cutoff = str(archive_before_iso).strip()
        candidates: list[dict] = []
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM projects WHERE status IN ('dormant', 'paused') ORDER BY updated_at ASC"
            ).fetchall()
            for p in rows:
                slug = p["slug"]
                sess_rows = self._conn.execute(
                    "SELECT status, updated_at FROM logical_sessions WHERE project_slug = ?",
                    (slug,),
                ).fetchall()
                if any(r["status"] == "active" for r in sess_rows):
                    continue
                last_sess_ts = max((str(r["updated_at"] or "") for r in sess_rows), default="")
                last_ep_ts = str(
                    self._conn.execute(
                        "SELECT COALESCE(MAX(created_at), '') AS ts FROM session_episodes WHERE project_slug = ?",
                        (slug,),
                    ).fetchone()["ts"]
                    or ""
                )
                latest_activity = max(str(p["updated_at"] or ""), last_sess_ts, last_ep_ts)
                all_closed = bool(sess_rows) and all(r["status"] in ("closed", "archived") for r in sess_rows)
                if all_closed or (latest_activity and latest_activity < cutoff):
                    candidates.append(
                        {
                            "slug": slug,
                            "name": p["name"],
                            "status": p["status"],
                            "last_activity_at": latest_activity,
                            "session_count": len(sess_rows),
                            "all_sessions_closed": all_closed,
                        }
                    )
        return candidates

    def rebind_session_project(
        self,
        session_id: str,
        project_slug: str,
        *,
        expected_version: int | None = None,
        warm_dormant_project: bool = True,
        actor: str = "agent",
    ) -> dict:
        """Rebind (or unbind with ``""``) a Logical Session and its episodes to ``project_slug``."""
        sid = str(session_id or "").strip()
        new_slug = _clean_slug(project_slug) if (project_slug or "").strip() else ""
        now = utc_now()
        with self._tx() as conn:
            if not conn.in_transaction:
                conn.execute("BEGIN IMMEDIATE")
            row = conn.execute("SELECT * FROM logical_sessions WHERE session_id = ?", (sid,)).fetchone()
            if row is None:
                raise KeyError(f"unknown logical session: {sid}")
            cur_ver = int(row["version"])
            if expected_version is not None and cur_ver != int(expected_version):
                raise ConflictError(
                    f"session {sid} version mismatch: expected {expected_version}, actual {cur_ver}"
                )
            if new_slug:
                proj = conn.execute("SELECT slug, status FROM projects WHERE slug = ?", (new_slug,)).fetchone()
                if proj is None:
                    raise KeyError(f"unknown project slug: {new_slug}")
                if warm_dormant_project and proj["status"] == "dormant":
                    conn.execute("UPDATE projects SET status = 'active', updated_at = ? WHERE slug = ?", (now, new_slug))
                    self._append_event(
                        conn,
                        actor,
                        "project.auto_warmed",
                        "project",
                        new_slug,
                        {"prev_status": "dormant", "status": "active", "trigger_session": sid},
                    )
            old_slug = row["project_slug"]
            cur = conn.execute(
                "UPDATE logical_sessions SET project_slug = ?, version = ?, updated_at = ? WHERE session_id = ? AND version = ?",
                (new_slug, cur_ver + 1, now, sid, cur_ver),
            )
            if cur.rowcount != 1:
                raise ConflictError(f"session {sid} modified concurrently during rebind (version {cur_ver})")
            conn.execute(
                "UPDATE session_episodes SET project_slug = ? WHERE session_id = ?",
                (new_slug, sid),
            )
            conn.execute(
                "UPDATE transcript_cursors SET project_slug = ? WHERE session_id = ?",
                (new_slug, sid),
            )
            updated = conn.execute("SELECT * FROM logical_sessions WHERE session_id = ?", (sid,)).fetchone()
            self._sync_session_fts(conn, updated)
            self._append_event(
                conn,
                actor,
                "session.rebound_project",
                "logical_session",
                sid,
                {"old_project_slug": old_slug, "new_project_slug": new_slug, "version": cur_ver + 1},
            )
            return self._row_to_session(updated)

    def list_sessions(
        self,
        *,
        project_slug: str | None = None,
        status: str | None = None,
        limit: int = 50,
    ) -> list[dict]:
        clauses: list[str] = []
        args: list = []
        if project_slug:
            clauses.append("project_slug = ?")
            args.append(_clean_slug(project_slug))
        if status:
            clauses.append("status = ?")
            args.append(status)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        sql = f"SELECT * FROM logical_sessions {where} ORDER BY updated_at DESC, session_id ASC LIMIT ?"
        args.append(int(limit))
        with self._lock:
            rows = self._conn.execute(sql, args).fetchall()
            return [self._row_to_session(r) for r in rows]

    def search_sessions(
        self,
        query: str,
        *,
        project_slug: str | None = None,
        status: str | None = None,
        limit: int = 10,
    ) -> list[dict]:
        q = (query or "").strip()
        if not q:
            return self.list_sessions(project_slug=project_slug, status=status, limit=limit)
        with self._lock:
            rows: list[sqlite3.Row] = []
            fts_expr = _fts_match_expr(q)
            if fts_expr and not _NON_ASCII_RE.search(q):
                try:
                    clauses = ["sessions_fts MATCH ?"]
                    args: list = [fts_expr]
                    if project_slug:
                        clauses.append("s.project_slug = ?")
                        args.append(_clean_slug(project_slug))
                    if status:
                        clauses.append("s.status = ?")
                        args.append(status)
                    args.append(int(limit))
                    rows = self._conn.execute(
                        f"""
                        SELECT s.*
                        FROM sessions_fts f
                        JOIN logical_sessions s ON s.session_id = f.session_id
                        WHERE {' AND '.join(clauses)}
                        ORDER BY bm25(sessions_fts), s.updated_at DESC
                        LIMIT ?
                        """,
                        args,
                    ).fetchall()
                except sqlite3.OperationalError:
                    rows = []
            if not rows:
                terms = _like_terms(q)
                clauses = []
                args = []
                for term in terms:
                    pat = f"%{term}%"
                    clauses.append(
                        "(LOWER(title) LIKE ? OR LOWER(summary_md) LIKE ? OR LOWER(standing_context_md) LIKE ? "
                        "OR LOWER(current_phase) LIKE ? OR LOWER(next_actions_json) LIKE ? OR LOWER(decisions_json) LIKE ?)"
                    )
                    args.extend([pat, pat, pat, pat, pat, pat])
                if project_slug:
                    clauses.append("project_slug = ?")
                    args.append(_clean_slug(project_slug))
                if status:
                    clauses.append("status = ?")
                    args.append(status)
                where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
                args.append(int(limit))
                rows = self._conn.execute(
                    f"SELECT * FROM logical_sessions {where} ORDER BY updated_at DESC LIMIT ?",
                    args,
                ).fetchall()
            return [self._row_to_session(r) for r in rows]

    # ------------------------------------------------------------------
    # Session Episodes (Layer 3 Collapsible Chapters) & Transcript Cursors
    # ------------------------------------------------------------------

    def add_episode(
        self,
        *,
        session_id: str,
        title: str,
        summary_md: str = "",
        dialogue_md: str = "",
        episode_id: str | None = None,
        project_slug: str | None = None,
        worker_id: str = "",
        agent_kind: str = "",
        native_session_id: str = "",
        cwd: str = "",
        git_branch: str = "",
        archive_uri: str = "",
        started_at: str = "",
        ended_at: str = "",
        actor: str = "session_sync",
    ) -> dict:
        sid = str(session_id or "").strip()
        if not sid:
            raise ValueError("session_id is required for add_episode")
        clean_title = _cap_text(title, 200)
        if not clean_title:
            raise ValueError("episode title must be non-empty")
        eid = _clean_slug(episode_id) if episode_id else _new_id("ep")
        now = utc_now()
        with self._tx() as conn:
            sess = conn.execute("SELECT project_slug FROM logical_sessions WHERE session_id = ?", (sid,)).fetchone()
            if sess is None:
                raise KeyError(f"unknown logical session: {sid}")
            eff_proj = (
                (_clean_slug(project_slug) if project_slug.strip() else "")
                if project_slug is not None
                else sess["project_slug"]
            )
            conn.execute(
                """
                INSERT INTO session_episodes(
                    episode_id, session_id, project_slug, title, summary_md, dialogue_md,
                    worker_id, agent_kind, native_session_id, cwd, git_branch, archive_uri,
                    started_at, ended_at, created_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    eid,
                    sid,
                    eff_proj,
                    clean_title,
                    _cap_text(summary_md, MAX_EPISODE_SUMMARY_CHARS),
                    _cap_text(dialogue_md, MAX_EPISODE_DIALOGUE_CHARS),
                    str(worker_id or "").strip(),
                    str(agent_kind or "").strip(),
                    str(native_session_id or "").strip(),
                    str(cwd or "").strip()[:300],
                    str(git_branch or "").strip()[:120],
                    str(archive_uri or "").strip()[:500],
                    str(started_at or "").strip()[:40],
                    str(ended_at or now).strip()[:40],
                    now,
                ),
            )
            row = conn.execute("SELECT * FROM session_episodes WHERE episode_id = ?", (eid,)).fetchone()
            self._sync_episode_fts(conn, row)
            self._append_event(
                conn,
                actor,
                "episode.created",
                "session_episode",
                eid,
                {"session_id": sid, "project_slug": eff_proj, "title": clean_title},
            )
            return self._row_to_episode(row, include_dialogue=True)

    def update_episode(
        self,
        episode_id: str,
        *,
        title: str | None = None,
        summary_md: str | None = None,
        append_dialogue_md: str | None = None,
        git_branch: str | None = None,
        archive_uri: str | None = None,
        ended_at: str | None = None,
    ) -> dict:
        eid = str(episode_id or "").strip()
        now = utc_now()
        with self._tx() as conn:
            row = conn.execute("SELECT * FROM session_episodes WHERE episode_id = ?", (eid,)).fetchone()
            if row is None:
                raise KeyError(f"unknown session episode: {eid}")
            eff_title = _cap_text(title, 200) if (title and title.strip()) else row["title"]
            eff_summary = (
                _cap_text(summary_md, MAX_EPISODE_SUMMARY_CHARS)
                if (summary_md is not None and summary_md.strip())
                else row["summary_md"]
            )
            if append_dialogue_md and append_dialogue_md.strip():
                joined = f"{row['dialogue_md']}\n\n{append_dialogue_md.strip()}".strip()
                eff_dialogue = _cap_text(joined, MAX_EPISODE_DIALOGUE_CHARS)
            else:
                eff_dialogue = row["dialogue_md"]
            eff_branch = str(git_branch).strip()[:120] if (git_branch and git_branch.strip()) else row["git_branch"]
            eff_archive = str(archive_uri).strip()[:500] if (archive_uri and archive_uri.strip()) else row["archive_uri"]
            eff_ended = str(ended_at or now).strip()[:40]
            conn.execute(
                """
                UPDATE session_episodes
                SET title = ?, summary_md = ?, dialogue_md = ?, git_branch = ?, archive_uri = ?, ended_at = ?
                WHERE episode_id = ?
                """,
                (eff_title, eff_summary, eff_dialogue, eff_branch, eff_archive, eff_ended, eid),
            )
            updated = conn.execute("SELECT * FROM session_episodes WHERE episode_id = ?", (eid,)).fetchone()
            self._sync_episode_fts(conn, updated)
            return self._row_to_episode(updated, include_dialogue=True)

    def get_episode(self, episode_id: str, *, include_dialogue: bool = True) -> dict | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM session_episodes WHERE episode_id = ?",
                (str(episode_id or "").strip(),),
            ).fetchone()
            return self._row_to_episode(row, include_dialogue=include_dialogue) if row else None

    def list_cold_archivable_episodes(
        self,
        *,
        older_than_iso: str,
        session_statuses: tuple[str, ...] = ("closed", "archived"),
        limit: int = 500,
    ) -> list[dict]:
        """List aged episodes with non-empty hot ``dialogue_md`` ready for cold archival."""
        statuses = [s for s in session_statuses if s in VALID_SESSION_STATUSES]
        if not statuses:
            return []
        placeholders = ",".join("?" for _ in statuses)
        with self._lock:
            rows = self._conn.execute(
                f"""
                SELECT e.*
                FROM session_episodes e
                JOIN logical_sessions s ON s.session_id = e.session_id
                WHERE s.status IN ({placeholders})
                  AND e.created_at < ?
                  AND e.archive_uri = ''
                  AND e.dialogue_md != ''
                ORDER BY e.created_at ASC
                LIMIT ?
                """,
                (*statuses, str(older_than_iso).strip(), int(limit)),
            ).fetchall()
            return [self._row_to_episode(r, include_dialogue=True) for r in rows]

    def mark_episode_archived(
        self,
        episode_id: str,
        archive_uri: str,
        *,
        clear_dialogue: bool = True,
        actor: str = "cold_archive",
        expected_snapshot: dict | None = None,
        session_statuses: tuple[str, ...] = ("closed", "archived"),
    ) -> dict | None:
        """Record a persisted archive, optionally conditional on the exported dialogue.

        Return None if a guarded snapshot is stale or no longer eligible.
        Use a conditional write, rather than reading before acquiring the
        SQLite writer lock, so other store instances cannot slip between
        validation and clearing.
        """
        eid = str(episode_id or "").strip()
        uri = str(archive_uri or "").strip()[:500]
        if not uri:
            raise ValueError("archive_uri must be non-empty")
        with self._tx() as conn:
            params = (uri, bool(clear_dialogue), eid)
            condition = ""
            if expected_snapshot is not None:
                statuses = tuple(s for s in session_statuses if s in VALID_SESSION_STATUSES)
                if not statuses:
                    return None
                placeholders = ",".join("?" for _ in statuses)
                condition = f"""
                  AND archive_uri = '' AND dialogue_md = ?
                  AND session_id = ? AND created_at = ?
                  AND EXISTS (
                      SELECT 1 FROM logical_sessions s
                      WHERE s.session_id = session_episodes.session_id
                        AND s.status IN ({placeholders})
                  )
                """
                params += (expected_snapshot["dialogue_md"], expected_snapshot["session_id"],
                           expected_snapshot["created_at"], *statuses)
            changed = conn.execute(
                "UPDATE session_episodes SET archive_uri = ?, "
                "dialogue_md = CASE WHEN ? THEN '' ELSE dialogue_md END "
                "WHERE episode_id = ?" + condition,
                params,
            )
            if not changed.rowcount:
                if expected_snapshot is not None:
                    return None
                raise KeyError(f"unknown session episode: {eid}")
            updated = conn.execute("SELECT * FROM session_episodes WHERE episode_id = ?", (eid,)).fetchone()
            self._sync_episode_fts(conn, updated)
            self._append_event(
                conn,
                actor,
                "episode.archived",
                "session_episode",
                eid,
                {"session_id": updated["session_id"], "archive_uri": uri, "cleared_dialogue": bool(clear_dialogue)},
            )
            return self._row_to_episode(updated, include_dialogue=False)

    def list_episodes(
        self,
        *,
        session_id: str | None = None,
        project_slug: str | None = None,
        include_dialogue: bool = False,
        limit: int = 20,
    ) -> list[dict]:
        clauses: list[str] = []
        args: list = []
        if session_id:
            clauses.append("session_id = ?")
            args.append(str(session_id).strip())
        if project_slug:
            clauses.append("project_slug = ?")
            args.append(_clean_slug(project_slug))
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        args.append(int(limit))
        with self._lock:
            rows = self._conn.execute(
                f"SELECT * FROM session_episodes {where} ORDER BY created_at DESC, rowid DESC LIMIT ?",
                args,
            ).fetchall()
            return [self._row_to_episode(r, include_dialogue=include_dialogue) for r in rows]

    def search_episodes(
        self,
        query: str,
        *,
        session_id: str | None = None,
        project_slug: str | None = None,
        include_dialogue: bool = False,
        limit: int = 10,
    ) -> list[dict]:
        q = (query or "").strip()
        if not q:
            return self.list_episodes(
                session_id=session_id,
                project_slug=project_slug,
                include_dialogue=include_dialogue,
                limit=limit,
            )
        with self._lock:
            rows: list[sqlite3.Row] = []
            fts_expr = _fts_match_expr(q)
            if fts_expr and not _NON_ASCII_RE.search(q):
                try:
                    clauses = ["episodes_fts MATCH ?"]
                    args: list = [fts_expr]
                    if session_id:
                        clauses.append("e.session_id = ?")
                        args.append(str(session_id).strip())
                    if project_slug:
                        clauses.append("e.project_slug = ?")
                        args.append(_clean_slug(project_slug))
                    args.append(int(limit))
                    rows = self._conn.execute(
                        f"""
                        SELECT e.*
                        FROM episodes_fts f
                        JOIN session_episodes e ON e.episode_id = f.episode_id
                        WHERE {' AND '.join(clauses)}
                        ORDER BY bm25(episodes_fts), e.created_at DESC
                        LIMIT ?
                        """,
                        args,
                    ).fetchall()
                except sqlite3.OperationalError:
                    rows = []
            if not rows:
                terms = _like_terms(q)
                clauses = []
                args = []
                for term in terms:
                    pat = f"%{term}%"
                    clauses.append(
                        "(LOWER(title) LIKE ? OR LOWER(summary_md) LIKE ? OR LOWER(dialogue_md) LIKE ?)"
                    )
                    args.extend([pat, pat, pat])
                if session_id:
                    clauses.append("session_id = ?")
                    args.append(str(session_id).strip())
                if project_slug:
                    clauses.append("project_slug = ?")
                    args.append(_clean_slug(project_slug))
                where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
                args.append(int(limit))
                rows = self._conn.execute(
                    f"SELECT * FROM session_episodes {where} ORDER BY created_at DESC, rowid DESC LIMIT ?",
                    args,
                ).fetchall()
            return [self._row_to_episode(r, include_dialogue=include_dialogue) for r in rows]

    def get_transcript_cursor(self, cursor_key: str) -> dict | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM transcript_cursors WHERE cursor_key = ?",
                (str(cursor_key or "").strip(),),
            ).fetchone()
            return self._row_to_cursor(row) if row else None

    def list_transcript_cursors(self, *, worker_id: str | None = None, limit: int = 200) -> list[dict]:
        with self._lock:
            if worker_id:
                rows = self._conn.execute(
                    "SELECT * FROM transcript_cursors WHERE worker_id = ? ORDER BY last_synced_at DESC LIMIT ?",
                    (str(worker_id).strip(), int(limit)),
                ).fetchall()
            else:
                rows = self._conn.execute(
                    "SELECT * FROM transcript_cursors ORDER BY last_synced_at DESC LIMIT ?",
                    (int(limit),),
                ).fetchall()
            return [self._row_to_cursor(r) for r in rows]

    def upsert_transcript_cursor(
        self,
        *,
        cursor_key: str,
        worker_id: str,
        agent_kind: str,
        native_session_id: str,
        byte_offset: int,
        file_mtime: float = 0.0,
        session_id: str | None = None,
        project_slug: str | None = None,
        cwd: str | None = None,
        archive_uri: str | None = None,
    ) -> dict:
        key = str(cursor_key or "").strip()
        if not key:
            raise ValueError("cursor_key must be non-empty")
        now = utc_now()
        with self._tx() as conn:
            existing = conn.execute("SELECT * FROM transcript_cursors WHERE cursor_key = ?", (key,)).fetchone()
            eff_sid = (
                str(session_id).strip()
                if session_id is not None
                else (existing["session_id"] if existing else "")
            )
            eff_proj = (
                (_clean_slug(project_slug) if project_slug.strip() else "")
                if project_slug is not None
                else (existing["project_slug"] if existing else "")
            )
            eff_cwd = (
                str(cwd).strip()[:300]
                if cwd is not None
                else (existing["cwd"] if existing else "")
            )
            eff_archive = (
                str(archive_uri).strip()[:500]
                if archive_uri is not None
                else (existing["archive_uri"] if existing else "")
            )
            conn.execute(
                """
                INSERT INTO transcript_cursors(
                    cursor_key, worker_id, agent_kind, native_session_id, byte_offset, file_mtime,
                    session_id, project_slug, cwd, archive_uri, last_synced_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(cursor_key) DO UPDATE SET
                    worker_id = excluded.worker_id,
                    agent_kind = excluded.agent_kind,
                    native_session_id = excluded.native_session_id,
                    byte_offset = excluded.byte_offset,
                    file_mtime = excluded.file_mtime,
                    session_id = excluded.session_id,
                    project_slug = excluded.project_slug,
                    cwd = excluded.cwd,
                    archive_uri = excluded.archive_uri,
                    last_synced_at = excluded.last_synced_at
                """,
                (
                    key,
                    str(worker_id or "").strip(),
                    str(agent_kind or "").strip(),
                    str(native_session_id or "").strip(),
                    max(0, int(byte_offset)),
                    float(file_mtime or 0.0),
                    eff_sid,
                    eff_proj,
                    eff_cwd,
                    eff_archive,
                    now,
                ),
            )
            row = conn.execute("SELECT * FROM transcript_cursors WHERE cursor_key = ?", (key,)).fetchone()
            return self._row_to_cursor(row)

    # ------------------------------------------------------------------
    # Memory Items
    # ------------------------------------------------------------------

    def add_memory(
        self,
        *,
        memory_id: str | None = None,
        kind: str,
        scope: str,
        scope_id: str = "",
        load_policy: str = "pull_only",
        title: str,
        content: str,
        tags: list[str] | None = None,
        source: str = "agent",
        confidence: float = 0.9,
        user_explicit_confirm: bool = False,
        supersede_ids: list[str] | None = None,
        actor: str = "agent",
    ) -> dict:
        if kind not in VALID_MEMORY_KINDS:
            raise ValueError(f"invalid memory kind: {kind}")
        if scope not in VALID_MEMORY_SCOPES:
            raise ValueError(f"invalid memory scope: {scope}")
        if load_policy not in VALID_LOAD_POLICIES:
            raise ValueError(f"invalid load_policy: {load_policy}")
        clean_title = str(title or "").strip()
        clean_content = str(content or "").strip()
        if not clean_title or not clean_content:
            raise ValueError("memory title and content must be non-empty")
        clean_scope_id = str(scope_id or "").strip()
        if scope in ("project", "session") and not clean_scope_id:
            raise ValueError(f"scope_id is required when scope={scope!r}")
        if scope == "global":
            clean_scope_id = ""
        if load_policy == "always":
            if kind != "rule" or scope != "global":
                raise PolicyViolationError("only global kind='rule' items may have load_policy='always'")
            if not user_explicit_confirm:
                raise PolicyViolationError("modifying 'always' rules requires user_explicit_confirm=True")
            if len(clean_content) > MAX_ALWAYS_RULE_CHARS:
                raise PolicyViolationError(
                    f"'always' rule exceeds {MAX_ALWAYS_RULE_CHARS} chars ({len(clean_content)})"
                )
        mid = str(memory_id).strip() if memory_id else _new_id("mem")
        now = utc_now()
        with self._tx() as conn:
            if load_policy == "always":
                active_always = conn.execute(
                    """
                    SELECT COUNT(*) AS cnt FROM memory_items
                    WHERE load_policy = 'always' AND superseded_by IS NULL AND id != ?
                    """,
                    (mid,),
                ).fetchone()["cnt"]
                sup_count = 0
                for old_id in supersede_ids or []:
                    hit = conn.execute(
                        "SELECT id FROM memory_items WHERE id = ? AND load_policy = 'always' AND superseded_by IS NULL",
                        (old_id,),
                    ).fetchone()
                    if hit:
                        sup_count += 1
                if int(active_always) - sup_count >= MAX_ALWAYS_RULES:
                    raise PolicyViolationError(
                        f"active 'always' rule limit ({MAX_ALWAYS_RULES}) reached; supersede or forget one first"
                    )
            existing = conn.execute("SELECT id FROM memory_items WHERE id = ?", (mid,)).fetchone()
            if existing is not None:
                raise ConflictError(f"memory {mid!r} already exists")

            conn.execute(
                """
                INSERT INTO memory_items(
                    id, kind, scope, scope_id, load_policy, title, content,
                    tags_json, source, confidence, verified_at, verify_count,
                    superseded_by, version, created_at, updated_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, NULL, 1, ?, ?)
                """,
                (
                    mid,
                    kind,
                    scope,
                    clean_scope_id,
                    load_policy,
                    clean_title,
                    clean_content,
                    _json_dumps(_normalize_str_list(tags)),
                    (source or "agent").strip(),
                    float(confidence),
                    now,
                    now,
                    now,
                ),
            )
            if supersede_ids:
                for old_id in supersede_ids:
                    conn.execute(
                        """
                        UPDATE memory_items
                        SET superseded_by = ?, load_policy = CASE WHEN load_policy = 'always' THEN 'archived' ELSE load_policy END,
                            version = version + 1, updated_at = ?
                        WHERE id = ? AND id != ?
                        """,
                        (mid, now, str(old_id).strip(), mid),
                    )
                    self._append_event(
                        conn,
                        actor,
                        "memory.superseded",
                        "memory_item",
                        str(old_id).strip(),
                        {"superseded_by": mid},
                    )
            row = conn.execute("SELECT * FROM memory_items WHERE id = ?", (mid,)).fetchone()
            self._sync_memory_fts(conn, row)
            self._append_event(
                conn,
                actor,
                "memory.created",
                "memory_item",
                mid,
                {"kind": kind, "scope": scope, "scope_id": clean_scope_id, "load_policy": load_policy},
            )
            return self._row_to_memory(row)

    def get_memory(self, memory_id: str) -> dict | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM memory_items WHERE id = ?", (str(memory_id).strip(),)
            ).fetchone()
            return self._row_to_memory(row) if row else None

    def forget_memory(
        self,
        memory_id: str,
        *,
        user_explicit_confirm: bool = False,
        reason: str = "",
        actor: str = "agent",
    ) -> dict:
        if not user_explicit_confirm:
            raise PolicyViolationError("forget requires user_explicit_confirm=True")
        mid = str(memory_id).strip()
        now = utc_now()
        with self._tx() as conn:
            row = conn.execute("SELECT * FROM memory_items WHERE id = ?", (mid,)).fetchone()
            if row is None:
                raise KeyError(f"unknown memory_id: {mid}")
            conn.execute(
                """
                UPDATE memory_items
                SET load_policy = 'archived', version = version + 1, updated_at = ?
                WHERE id = ?
                """,
                (now, mid),
            )
            updated = conn.execute("SELECT * FROM memory_items WHERE id = ?", (mid,)).fetchone()
            self._sync_memory_fts(conn, updated)
            self._append_event(
                conn, actor, "memory.forgotten", "memory_item", mid, {"reason": reason}
            )
            return self._row_to_memory(updated)

    def supersede_memory(
        self,
        old_id: str,
        new_id: str,
        *,
        actor: str = "consolidate",
    ) -> dict:
        now = utc_now()
        with self._tx() as conn:
            old_row = conn.execute("SELECT * FROM memory_items WHERE id = ?", (old_id,)).fetchone()
            if old_row is None:
                raise KeyError(f"unknown memory_id: {old_id}")
            if old_row["load_policy"] == "always":
                raise PolicyViolationError("cannot auto-supersede an 'always' rule without user confirmation")
            conn.execute(
                """
                UPDATE memory_items
                SET superseded_by = ?, load_policy = 'archived', version = version + 1, updated_at = ?
                WHERE id = ?
                """,
                (new_id, now, old_id),
            )
            updated = conn.execute("SELECT * FROM memory_items WHERE id = ?", (old_id,)).fetchone()
            self._append_event(
                conn, actor, "memory.superseded", "memory_item", old_id, {"superseded_by": new_id}
            )
            return self._row_to_memory(updated)

    def list_memories(
        self,
        *,
        kind: str | None = None,
        scope: str | None = None,
        scope_id: str | None = None,
        load_policy: str | None = None,
        include_archived: bool = False,
        include_superseded: bool = False,
        limit: int = 100,
    ) -> list[dict]:
        clauses: list[str] = []
        args: list = []
        if kind:
            clauses.append("kind = ?")
            args.append(kind)
        if scope:
            clauses.append("scope = ?")
            args.append(scope)
        if scope_id is not None and scope_id != "":
            clauses.append("scope_id = ?")
            args.append(scope_id)
        if load_policy:
            clauses.append("load_policy = ?")
            args.append(load_policy)
        elif not include_archived:
            clauses.append("load_policy != 'archived'")
        if not include_superseded:
            clauses.append("superseded_by IS NULL")
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        args.append(int(limit))
        with self._lock:
            rows = self._conn.execute(
                f"SELECT * FROM memory_items {where} ORDER BY updated_at DESC, rowid DESC LIMIT ?",
                args,
            ).fetchall()
            return [self._row_to_memory(r) for r in rows]

    def verify_memory(
        self,
        memory_id: str,
        *,
        confidence: float | None = None,
        actor: str = "agent",
    ) -> dict:
        """Refresh ``verified_at`` and increment ``verify_count`` to slow confidence decay."""
        mid = str(memory_id or "").strip()
        now = utc_now()
        with self._tx() as conn:
            if not conn.in_transaction:
                conn.execute("BEGIN IMMEDIATE")
            row = conn.execute("SELECT * FROM memory_items WHERE id = ?", (mid,)).fetchone()
            if row is None:
                raise KeyError(f"unknown memory_id: {mid}")
            eff_conf = max(0.0, min(1.0, float(confidence))) if confidence is not None else float(row["confidence"])
            cur_ver = int(row["version"])
            new_vcount = int(row["verify_count"] or 1) + 1
            new_ver = cur_ver + 1
            cur = conn.execute(
                """
                UPDATE memory_items
                SET confidence = ?, verified_at = ?, verify_count = ?, version = ?, updated_at = ?
                WHERE id = ? AND version = ?
                """,
                (eff_conf, now, new_vcount, new_ver, now, mid, cur_ver),
            )
            if cur.rowcount != 1:
                raise ConflictError(f"memory {mid} modified concurrently during verify (version {cur_ver})")
            updated = conn.execute("SELECT * FROM memory_items WHERE id = ?", (mid,)).fetchone()
            self._append_event(
                conn,
                actor,
                "memory.verified",
                "memory_item",
                mid,
                {"verify_count": new_vcount, "confidence": eff_conf, "version": new_ver},
            )
            return self._row_to_memory(updated)

    def update_memory_content(
        self,
        memory_id: str,
        *,
        title: str | None = None,
        content: str | None = None,
        expected_version: int | None = None,
        actor: str = "markdown_sync",
    ) -> dict:
        """Update title/content of a non-always memory item with optimistic version checking."""
        mid = str(memory_id or "").strip()
        now = utc_now()
        with self._tx() as conn:
            if not conn.in_transaction:
                conn.execute("BEGIN IMMEDIATE")
            row = conn.execute("SELECT * FROM memory_items WHERE id = ?", (mid,)).fetchone()
            if row is None:
                raise KeyError(f"unknown memory_id: {mid}")
            if row["load_policy"] == "always" or row["kind"] == "rule":
                raise PolicyViolationError("cannot modify 'always' rules via update_memory_content")
            cur_ver = int(row["version"])
            if expected_version is not None and cur_ver != int(expected_version):
                raise ConflictError(
                    f"memory {mid} version mismatch: expected {expected_version}, actual {cur_ver}"
                )
            eff_title = str(title).strip() if title is not None else row["title"]
            eff_content = str(content).strip() if content is not None else row["content"]
            if not eff_title or not eff_content:
                raise ValueError("memory title and content must be non-empty")
            new_ver = cur_ver + 1
            cur = conn.execute(
                """
                UPDATE memory_items
                SET title = ?, content = ?, verified_at = ?, version = ?, updated_at = ?,
                    embedding_json = '', embedding_model = ''
                WHERE id = ? AND version = ?
                """,
                (eff_title, eff_content, now, new_ver, now, mid, cur_ver),
            )
            if cur.rowcount != 1:
                raise ConflictError(f"memory {mid} modified concurrently during update (version {cur_ver})")
            updated = conn.execute("SELECT * FROM memory_items WHERE id = ?", (mid,)).fetchone()
            self._sync_memory_fts(conn, updated)
            self._append_event(
                conn,
                actor,
                "memory.updated",
                "memory_item",
                mid,
                {"version": new_ver, "title": eff_title[:80]},
            )
            return self._row_to_memory(updated)

    def set_memory_embedding(
        self,
        memory_id: str,
        embedding: list[float],
        *,
        model: str = "",
    ) -> None:
        """Store a dense float embedding vector for a memory item."""
        mid = str(memory_id or "").strip()
        vec = [float(x) for x in embedding]
        if not vec:
            raise ValueError("embedding must be non-empty")
        with self._tx() as conn:
            row = conn.execute("SELECT id FROM memory_items WHERE id = ?", (mid,)).fetchone()
            if row is None:
                raise KeyError(f"unknown memory_id: {mid}")
            conn.execute(
                "UPDATE memory_items SET embedding_json = ?, embedding_model = ? WHERE id = ?",
                (_json_dumps(vec), str(model or "").strip()[:120], mid),
            )

    def list_stale_memories(
        self,
        *,
        threshold: float = 0.35,
        now_ts: float | None = None,
        limit: int = 50,
    ) -> list[dict]:
        """List active ``pull_only`` memories whose decayed ``effective_confidence`` is below ``threshold``."""
        from .memory_v2 import effective_confidence

        items = self.list_memories(
            load_policy="pull_only",
            include_archived=False,
            include_superseded=False,
            limit=500,
        )
        stale: list[dict] = []
        for m in items:
            if m["kind"] == "rule":
                continue
            eff = effective_confidence(
                float(m["confidence"]),
                m.get("verified_at") or m.get("updated_at"),
                verify_count=int(m.get("verify_count") or 1),
                kind=m["kind"],
                load_policy=m["load_policy"],
                now_ts=now_ts,
            )
            if eff < float(threshold):
                copy = dict(m)
                copy["effective_confidence"] = eff
                stale.append(copy)
        stale.sort(key=lambda x: (x["effective_confidence"], x["updated_at"]))
        return stale[: max(1, int(limit))]

    def search_memories(
        self,
        query: str,
        *,
        scope: str | None = None,
        scope_id: str | None = None,
        kind: str | None = None,
        include_archived: bool = False,
        include_superseded: bool = False,
        limit: int = 10,
        hybrid: bool = True,
        query_embedding: list[float] | None = None,
        now_ts: float | None = None,
    ) -> list[dict]:
        from .memory_v2 import hybrid_rank_memories

        q = (query or "").strip()
        if not q:
            return self.list_memories(
                kind=kind,
                scope=scope,
                scope_id=scope_id,
                include_archived=include_archived,
                include_superseded=include_superseded,
                limit=limit,
            )
        with self._lock:
            rows: list[sqlite3.Row] = []
            fts_expr = _fts_match_expr(q)
            if fts_expr and not _NON_ASCII_RE.search(q):
                try:
                    clauses = ["memories_fts MATCH ?"]
                    args: list = [fts_expr]
                    if scope:
                        clauses.append("m.scope = ?")
                        args.append(scope)
                    if scope_id:
                        clauses.append("m.scope_id = ?")
                        args.append(scope_id)
                    if kind:
                        clauses.append("m.kind = ?")
                        args.append(kind)
                    if not include_archived:
                        clauses.append("m.load_policy != 'archived'")
                    if not include_superseded:
                        clauses.append("m.superseded_by IS NULL")
                    args.append(max(int(limit) * 3, 25))
                    rows = self._conn.execute(
                        f"""
                        SELECT m.*
                        FROM memories_fts f
                        JOIN memory_items m ON m.id = f.id
                        WHERE {' AND '.join(clauses)}
                        ORDER BY bm25(memories_fts), m.updated_at DESC
                        LIMIT ?
                        """,
                        args,
                    ).fetchall()
                except sqlite3.OperationalError:
                    rows = []

            if not rows:
                terms = _like_terms(q)
                clauses = []
                args = []
                for term in terms:
                    pat = f"%{term}%"
                    clauses.append("(LOWER(title) LIKE ? OR LOWER(content) LIKE ? OR LOWER(tags_json) LIKE ?)")
                    args.extend([pat, pat, pat])
                if scope:
                    clauses.append("scope = ?")
                    args.append(scope)
                if scope_id:
                    clauses.append("scope_id = ?")
                    args.append(scope_id)
                if kind:
                    clauses.append("kind = ?")
                    args.append(kind)
                if not include_archived:
                    clauses.append("load_policy != 'archived'")
                if not include_superseded:
                    clauses.append("superseded_by IS NULL")
                where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
                args.append(max(int(limit) * 3, 25))
                rows = self._conn.execute(
                    f"SELECT * FROM memory_items {where} ORDER BY updated_at DESC LIMIT ?",
                    args,
                ).fetchall()

            fts_items = [self._row_to_memory(r) for r in rows]
            if not hybrid:
                return fts_items[: int(limit)]

            # Pull bounded candidate pool for semantic (embedding / n-gram) hybrid fusion
            pool_clauses: list[str] = []
            pool_args: list = []
            if scope:
                pool_clauses.append("scope = ?")
                pool_args.append(scope)
            if scope_id:
                pool_clauses.append("scope_id = ?")
                pool_args.append(scope_id)
            if kind:
                pool_clauses.append("kind = ?")
                pool_args.append(kind)
            if not include_archived:
                pool_clauses.append("load_policy != 'archived'")
            if not include_superseded:
                pool_clauses.append("superseded_by IS NULL")
            pool_where = f"WHERE {' AND '.join(pool_clauses)}" if pool_clauses else ""
            pool_args.append(400)
            pool_rows = self._conn.execute(
                f"SELECT * FROM memory_items {pool_where} ORDER BY updated_at DESC LIMIT ?",
                pool_args,
            ).fetchall()

            cand_items: list[dict] = []
            embeddings_by_id: dict[str, list[float]] = {}
            for pr in pool_rows:
                cand_items.append(self._row_to_memory(pr))
                raw_emb = pr["embedding_json"] if "embedding_json" in pr.keys() else ""
                if raw_emb:
                    vec = _json_loads(raw_emb, None)
                    if isinstance(vec, list) and vec:
                        embeddings_by_id[pr["id"]] = vec

            return hybrid_rank_memories(
                q,
                fts_items,
                cand_items,
                embeddings_by_id=embeddings_by_id,
                query_embedding=query_embedding,
                now_ts=now_ts,
                limit=int(limit),
            )

    # ------------------------------------------------------------------
    # Prompt loading & Light Metadata Index
    # ------------------------------------------------------------------

    def load_always_rules_block(self) -> str:
        """Load ONLY the tiny ``always`` global behavioral rules for system prompt injection."""
        rules = self.list_memories(
            kind="rule",
            scope="global",
            load_policy="always",
            include_archived=False,
            include_superseded=False,
            limit=MAX_ALWAYS_RULES,
        )
        if not rules:
            return ""
        # Deterministic oldest-first order for rules
        rules_sorted = sorted(rules, key=lambda r: (r["created_at"], r["id"]))
        lines = []
        for r in rules_sorted[:MAX_ALWAYS_RULES]:
            text = r["content"].strip()[:MAX_ALWAYS_RULE_CHARS]
            lines.append(f"- [{r['id']}] {r['title']}: {text}")
        return "\n".join(lines)

    def context_index(
        self,
        *,
        project_slug: str | None = None,
        status: str | None = None,
    ) -> dict:
        """Return lightweight metadata index only (ZERO prose/summaries/content bodies)."""
        with self._lock:
            proj_rows = self._conn.execute(
                "SELECT slug, name, status, primary_machine, updated_at FROM projects ORDER BY updated_at DESC, slug ASC"
            ).fetchall()
            projects = [
                {
                    "slug": r["slug"],
                    "name": r["name"],
                    "status": r["status"],
                    "primary_machine": r["primary_machine"],
                    "updated_at": r["updated_at"],
                }
                for r in proj_rows
                if not project_slug or r["slug"] == _clean_slug(project_slug)
            ]

            sess_clauses = []
            sess_args: list = []
            if project_slug:
                sess_clauses.append("project_slug = ?")
                sess_args.append(_clean_slug(project_slug))
            if status:
                sess_clauses.append("status = ?")
                sess_args.append(status)
            else:
                sess_clauses.append("status IN ('active', 'paused')")
            sess_where = f"WHERE {' AND '.join(sess_clauses)}"
            sess_rows = self._conn.execute(
                f"""
                SELECT session_id, project_slug, title, status, current_phase, active_bindings_json, source_client, version, updated_at
                FROM logical_sessions
                {sess_where}
                ORDER BY updated_at DESC, session_id ASC
                LIMIT 50
                """,
                sess_args,
            ).fetchall()
            ep_counts = {
                r["session_id"]: int(r["cnt"])
                for r in self._conn.execute(
                    "SELECT session_id, COUNT(*) AS cnt FROM session_episodes GROUP BY session_id"
                ).fetchall()
            }
            sessions = [
                {
                    "session_id": r["session_id"],
                    "project_slug": r["project_slug"],
                    "title": r["title"],
                    "status": r["status"],
                    "current_phase": r["current_phase"],
                    "episode_count": ep_counts.get(r["session_id"], 0),
                    "active_bindings": _json_loads(r["active_bindings_json"], []),
                    "source_client": r["source_client"],
                    "version": int(r["version"]),
                    "updated_at": r["updated_at"],
                }
                for r in sess_rows
            ]

            always_count = int(
                self._conn.execute(
                    "SELECT COUNT(*) AS cnt FROM memory_items WHERE load_policy = 'always' AND superseded_by IS NULL"
                ).fetchone()["cnt"]
            )
            mem_rows = self._conn.execute(
                """
                SELECT id, kind, scope, scope_id, title, updated_at
                FROM memory_items
                WHERE load_policy = 'pull_only' AND superseded_by IS NULL
                ORDER BY updated_at DESC, id ASC
                LIMIT 50
                """
            ).fetchall()
            memory_titles = [
                {
                    "id": r["id"],
                    "kind": r["kind"],
                    "scope": r["scope"],
                    "scope_id": r["scope_id"],
                    "title": r["title"],
                    "updated_at": r["updated_at"],
                }
                for r in mem_rows
            ]

            return {
                "projects": projects,
                "sessions": sessions,
                "always_rules_count": always_count,
                "pull_only_memories": memory_titles,
                "latest_event_id": self.latest_event_id(),
            }

    # ------------------------------------------------------------------
    # EventLog & Meta Watermark
    # ------------------------------------------------------------------

    def latest_event_id(self) -> int:
        with self._lock:
            row = self._conn.execute("SELECT COALESCE(MAX(seq), 0) AS max_seq FROM event_log").fetchone()
            return int(row["max_seq"])

    def list_events(self, *, since_seq: int = 0, limit: int = 100) -> list[dict]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM event_log WHERE seq > ? ORDER BY seq ASC LIMIT ?",
                (int(since_seq), int(limit)),
            ).fetchall()
            return [self._row_to_event(r) for r in rows]

    def get_meta(self, key: str, default: str = "") -> str:
        with self._lock:
            row = self._conn.execute("SELECT value FROM meta WHERE key = ?", (key,)).fetchone()
            return row["value"] if row else default

    def set_meta(self, key: str, value: str) -> None:
        with self._tx() as conn:
            conn.execute(
                "INSERT INTO meta(key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                (key, str(value)),
            )

    def record_event(
        self,
        actor: str,
        action: str,
        target_type: str,
        target_id: str,
        payload: dict | None = None,
    ) -> int:
        with self._tx() as conn:
            return self._append_event(conn, actor, action, target_type, target_id, payload)

    # ------------------------------------------------------------------
    # Human-Readable Markdown Export
    # ------------------------------------------------------------------

    def export_markdown(self, export_dir: str | pathlib.Path | None = None) -> pathlib.Path:
        """Render an inspectable Markdown snapshot of projects, sessions, and memories."""
        target = pathlib.Path(export_dir) if export_dir else (
            (self.state_dir / "markdown-view") if self.state_dir else pathlib.Path("/tmp/wagtail-markdown-view")
        )
        projects_dir = target / "projects"
        sessions_dir = target / "sessions"
        projects_dir.mkdir(parents=True, exist_ok=True)
        sessions_dir.mkdir(parents=True, exist_ok=True)

        projects = self.list_projects()
        sessions = self.list_sessions(limit=500)
        rules = self.list_memories(kind="rule", load_policy="always", include_superseded=False, limit=50)
        memories = self.list_memories(include_archived=False, include_superseded=False, limit=500)

        index_lines = [
            "# Wagtail State Snapshot",
            "",
            f"- Exported at: `{utc_now()}`",
            f"- Projects: `{len(projects)}`",
            f"- Logical Sessions: `{len(sessions)}`",
            f"- Active Always Rules: `{len(rules)}`",
            f"- Active Memories (incl. rules): `{len(memories)}`",
            f"- Latest Event ID: `{self.latest_event_id()}`",
            "",
            "## Projects",
            "",
        ]
        for p in projects:
            index_lines.append(
                f"- [`{p['slug']}`](projects/{p['slug']}.md) ({p['status']}, primary: `{p['primary_machine'] or '-'}`) — {p['name']}"
            )
        index_lines.extend(["", "## Logical Sessions", ""])
        for s in sessions:
            index_lines.append(
                f"- [`{s['session_id']}`](sessions/{s['session_id']}.md) [{s['status']}] `{s['project_slug'] or '-'}` — {s['title']}"
            )
        (target / "index.md").write_text("\n".join(index_lines) + "\n", encoding="utf-8")

        rules_lines = ["# Global Always Rules", ""]
        for r in sorted(rules, key=lambda x: (x["created_at"], x["id"])):
            rules_lines.append(f"- **{r['title']}** (`{r['id']}`): {r['content']}")
        (target / "rules.md").write_text("\n".join(rules_lines) + "\n", encoding="utf-8")

        for p in projects:
            p_sessions = [s for s in sessions if s["project_slug"] == p["slug"]]
            lines = [
                f"# Project: {p['name']} (`{p['slug']}`)",
                "",
                f"- Status: `{p['status']}`",
                f"- Primary Machine: `{p['primary_machine'] or '-'}`",
                f"- Repo: `{p['repo_url'] or '-'}`",
                f"- Local Paths: `{', '.join(p.get('local_paths') or []) or '-'}`",
                f"- Updated: `{p['updated_at']}`",
                "",
                "## Summary",
                "",
                p["summary_md"] or "_No summary yet._",
                "",
                "## Sessions",
                "",
            ]
            for s in p_sessions:
                lines.append(f"- [`{s['session_id']}`](../sessions/{s['session_id']}.md) [{s['status']}] — {s['title']}")
            (projects_dir / f"{p['slug']}.md").write_text("\n".join(lines) + "\n", encoding="utf-8")

        for s in sessions:
            episodes = self.list_episodes(session_id=s["session_id"], include_dialogue=False, limit=30)
            binding_lines = [
                f"- `{b.get('worker_id') or '-'}` · `{b.get('agent') or '-'}` @ `{b.get('branch') or '-'}` (`{b.get('cwd') or '-'}`)"
                for b in (s.get("active_bindings") or [])
            ]
            ep_lines = [
                f"- `{ep['episode_id']}` ({ep['created_at'][:10]}): **{ep['title']}**"
                + (f" — {ep['summary_md']}" if ep.get("summary_md") else "")
                for ep in episodes
            ]
            lines = [
                f"# Logical Session: {s['title']} (`{s['session_id']}`)",
                "",
                f"- Project: `{s['project_slug'] or '-'}`",
                f"- Status: `{s['status']}` (v{s['version']})",
                f"- Phase: {s['current_phase'] or '-'}",
                f"- Source Client: `{s['source_client'] or '-'}`",
                f"- Linked Workers: `{', '.join(s['linked_workers']) or '-'}`",
                f"- Linked Jobs: `{', '.join(s['linked_jobs']) or '-'}`",
                f"- Updated: `{s['updated_at']}`",
                "",
                "## Active Bindings",
                "",
                *(binding_lines or ["- _None_"]),
                "",
                "## Standing Consensus & Preferences",
                "",
                s.get("standing_context_md") or "_None recorded yet._",
                "",
                "## Recent High-Res Context",
                "",
                s["summary_md"] or "_No summary yet._",
                "",
                "## Next Actions",
                "",
                *([f"- {item}" for item in s["next_actions"]] or ["- _None_"]),
                "",
                "## Open Questions",
                "",
                *([f"- {item}" for item in s["open_questions"]] or ["- _None_"]),
                "",
                "## Decisions",
                "",
                *([f"- {item}" for item in s["decisions"]] or ["- _None_"]),
                "",
                "## Historical Episodes (Collapsed TOC)",
                "",
                *(ep_lines or ["- _None_"]),
            ]
            (sessions_dir / f"{s['session_id']}.md").write_text("\n".join(lines) + "\n", encoding="utf-8")

        from .memory_v2 import format_memory_anchor

        mem_lines = ["# Active Memories", ""]
        for m in memories:
            mem_lines.extend(
                [
                    f"## {m['title']} (`{m['id']}`)",
                    format_memory_anchor(m["id"], m["version"]),
                    "",
                    f"- Kind: `{m['kind']}` | Policy: `{m['load_policy']}` | Scope: `{m['scope']}` (`{m['scope_id'] or '-'}`)",
                    f"- Confidence: `{m['confidence']:.2f}` (effective `{m.get('effective_confidence', m['confidence']):.2f}`, verified `{m.get('verify_count', 1)}x` @ `{m.get('verified_at', m['updated_at'])}`)",
                    f"- Tags: `{', '.join(m['tags']) or '-'}` | Source: `{m['source']}` | Updated: `{m['updated_at']}`",
                    "",
                    m["content"],
                    "",
                ]
            )
        (target / "memories.md").write_text("\n".join(mem_lines) + "\n", encoding="utf-8")
        return target


# ----------------------------------------------------------------------
# CLI
# ----------------------------------------------------------------------


def _build_cli() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Wagtail Core State CLI")
    parser.add_argument(
        "--state-dir",
        default=os.environ.get("WAGTAIL_CORE_STATE_DIR") or "/opt/wagtail/state",
        help="Directory holding wagtail_core.db (default: $WAGTAIL_CORE_STATE_DIR or /opt/wagtail/state)",
    )
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_idx = sub.add_parser("index", help="Print lightweight metadata index")
    p_idx.add_argument("--project", default=None)
    p_idx.add_argument("--status", default=None)

    sub.add_parser("projects", help="List projects")

    p_sess = sub.add_parser("sessions", help="List logical sessions")
    p_sess.add_argument("--project", default=None)
    p_sess.add_argument("--status", default=None)

    p_show = sub.add_parser("show-session", help="Show full details of a logical session")
    p_show.add_argument("session_id")

    p_mem = sub.add_parser("memories", help="List or search memories")
    p_mem.add_argument("--query", default="")
    p_mem.add_argument("--kind", default=None)
    p_mem.add_argument("--scope", default=None)
    p_mem.add_argument("--include-archived", action="store_true")

    p_rule = sub.add_parser("add-rule", help="Add a global always rule (explicit confirmation)")
    p_rule.add_argument("--id", default=None)
    p_rule.add_argument("--title", required=True)
    p_rule.add_argument("--content", required=True)
    p_rule.add_argument("--confirm", action="store_true", help="Explicit confirmation flag")

    p_forget = sub.add_parser("forget", help="Archive/forget a memory item")
    p_forget.add_argument("memory_id")
    p_forget.add_argument("--reason", default="cli forget")
    p_forget.add_argument("--confirm", action="store_true")

    p_exp = sub.add_parser("export", help="Export Markdown snapshot")
    p_exp.add_argument("--export-dir", default=None)

    p_evt = sub.add_parser("events", help="List recent audit events")
    p_evt.add_argument("--since", type=int, default=0)
    p_evt.add_argument("--limit", type=int, default=50)

    return parser


def main(argv: list[str] | None = None) -> int:
    args = _build_cli().parse_args(argv)
    store = WagtailCoreStore(args.state_dir)
    try:
        if args.cmd == "index":
            out = store.context_index(project_slug=args.project, status=args.status)
        elif args.cmd == "projects":
            out = store.list_projects()
        elif args.cmd == "sessions":
            out = store.list_sessions(project_slug=args.project, status=args.status)
        elif args.cmd == "show-session":
            out = store.get_session(args.session_id)
            if out is None:
                print(json.dumps({"error": f"session {args.session_id!r} not found"}), file=sys.stderr)
                return 1
        elif args.cmd == "memories":
            if args.query:
                out = store.search_memories(
                    args.query, kind=args.kind, scope=args.scope, include_archived=args.include_archived
                )
            else:
                out = store.list_memories(
                    kind=args.kind, scope=args.scope, include_archived=args.include_archived
                )
        elif args.cmd == "add-rule":
            out = store.add_memory(
                memory_id=args.id,
                kind="rule",
                scope="global",
                load_policy="always",
                title=args.title,
                content=args.content,
                user_explicit_confirm=bool(args.confirm),
                actor="cli",
            )
        elif args.cmd == "forget":
            out = store.forget_memory(
                args.memory_id,
                user_explicit_confirm=bool(args.confirm),
                reason=args.reason,
                actor="cli",
            )
        elif args.cmd == "export":
            path = store.export_markdown(args.export_dir)
            out = {"exported_to": str(path)}
        elif args.cmd == "events":
            out = store.list_events(since_seq=args.since, limit=args.limit)
        else:
            return 2
        print(json.dumps(out, ensure_ascii=False, indent=2))
        return 0
    except Exception as exc:
        print(json.dumps({"error": str(exc)}, ensure_ascii=False), file=sys.stderr)
        return 1
    finally:
        store.close()


if __name__ == "__main__":
    raise SystemExit(main())
