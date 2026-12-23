"""SQLite WAL persistence for Unified Watcher rules, events, and metadata."""
from __future__ import annotations

import datetime as dt
import hashlib
import json
import pathlib
import sqlite3
import threading
import uuid
from typing import Any

from .http_utils import (
    DEFAULT_QUIET_END,
    DEFAULT_QUIET_START,
    DEFAULT_TZ,
    MIN_INTERVAL_S,
    VALID_KINDS,
    VALID_PRIORITIES,
    _clean_rule_id,
    _iso_utc,
    is_quiet_hours,
)


class WatchStore:
    """SQLite WAL store for watch rules and deduplicated watch events."""

    def __init__(self, state_dir: str | pathlib.Path):
        self.state_dir = pathlib.Path(state_dir)
        self.state_dir.mkdir(parents=True, exist_ok=True)
        self.db_path = self.state_dir / "watch_state.db"
        self._lock = threading.Lock()
        self._conn = sqlite3.connect(str(self.db_path), check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        with self._lock:
            self._conn.execute("PRAGMA journal_mode=WAL")
            self._conn.execute("PRAGMA busy_timeout=5000")
            self._init_schema_locked()

    def _init_schema_locked(self) -> None:
        self._conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS watch_rules (
                id TEXT PRIMARY KEY,
                kind TEXT NOT NULL,
                name TEXT NOT NULL,
                config_json TEXT NOT NULL,
                interval_s INTEGER NOT NULL DEFAULT 300,
                cooldown_s INTEGER NOT NULL DEFAULT 1800,
                priority TEXT NOT NULL DEFAULT 'normal',
                enabled INTEGER NOT NULL DEFAULT 1,
                confirm_failures INTEGER NOT NULL DEFAULT 1,
                investigate_on_alert INTEGER NOT NULL DEFAULT 0,
                state_json TEXT,
                last_checked_at REAL,
                last_alerted_at REAL,
                last_error TEXT,
                consecutive_errors INTEGER NOT NULL DEFAULT 0,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS watch_events (
                id TEXT PRIMARY KEY,
                rule_id TEXT NOT NULL,
                dedup_key TEXT NOT NULL,
                priority TEXT NOT NULL,
                title TEXT NOT NULL,
                summary TEXT NOT NULL,
                url TEXT,
                payload_json TEXT NOT NULL,
                delivery_status TEXT NOT NULL,
                created_at TEXT NOT NULL,
                sent_at TEXT,
                UNIQUE(rule_id, dedup_key)
            );

            CREATE TABLE IF NOT EXISTS watch_meta (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
            );
            """
        )
        self._conn.commit()
        cols = {row["name"] for row in self._conn.execute("PRAGMA table_info(watch_rules)").fetchall()}
        if "confirm_failures" not in cols:
            self._conn.execute("ALTER TABLE watch_rules ADD COLUMN confirm_failures INTEGER NOT NULL DEFAULT 1")
        if "investigate_on_alert" not in cols:
            self._conn.execute("ALTER TABLE watch_rules ADD COLUMN investigate_on_alert INTEGER NOT NULL DEFAULT 0")
        self._conn.commit()

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    def _row_to_rule(self, row: sqlite3.Row) -> dict[str, Any]:
        return {
            "id": row["id"],
            "kind": row["kind"],
            "name": row["name"],
            "config": json.loads(row["config_json"]) if row["config_json"] else {},
            "interval_s": int(row["interval_s"]),
            "cooldown_s": int(row["cooldown_s"]),
            "priority": row["priority"],
            "enabled": bool(row["enabled"]),
            "confirm_failures": int(row["confirm_failures"]),
            "investigate_on_alert": bool(row["investigate_on_alert"]),
            "state": json.loads(row["state_json"]) if row["state_json"] else None,
            "last_checked_at": row["last_checked_at"],
            "last_alerted_at": row["last_alerted_at"],
            "last_error": row["last_error"],
            "consecutive_errors": int(row["consecutive_errors"]),
            "created_at": row["created_at"],
            "updated_at": row["updated_at"],
        }

    def upsert_rule(
        self,
        *,
        rule_id: str,
        kind: str,
        name: str,
        config: dict[str, Any],
        interval_s: int = 300,
        cooldown_s: int = 1800,
        priority: str = "normal",
        enabled: bool = True,
        confirm_failures: int = 1,
        investigate_on_alert: bool = False,
    ) -> dict[str, Any]:
        rid = _clean_rule_id(rule_id)
        if kind not in VALID_KINDS:
            raise ValueError(f"unsupported watcher kind: {kind!r}; expected one of {VALID_KINDS}")
        if priority not in VALID_PRIORITIES:
            raise ValueError(f"unsupported priority: {priority!r}; expected one of {VALID_PRIORITIES}")
        if not isinstance(config, dict):
            raise ValueError("config must be a dict")
        interval_val = max(MIN_INTERVAL_S, int(interval_s))
        cooldown_val = max(0, int(cooldown_s))
        confirm_val = max(1, int(confirm_failures))
        investigate_val = int(bool(investigate_on_alert))
        now_iso = _iso_utc()
        cfg_json = json.dumps(config, ensure_ascii=False, separators=(",", ":"))
        with self._lock:
            existing = self._conn.execute("SELECT id, config_json FROM watch_rules WHERE id = ?", (rid,)).fetchone()
            if existing is None:
                self._conn.execute(
                    """
                    INSERT INTO watch_rules
                    (id, kind, name, config_json, interval_s, cooldown_s, priority, enabled,
                     confirm_failures, investigate_on_alert, created_at, updated_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        rid, kind, name.strip() or rid, cfg_json, interval_val, cooldown_val,
                        priority, int(enabled), confirm_val, investigate_val, now_iso, now_iso,
                    ),
                )
            else:
                # Reset baseline only if source-scanning config changed (editing auto_dispatch hook alone preserves state)
                try:
                    old_cfg_cmp = {k: v for k, v in json.loads(existing["config_json"]).items() if k != "auto_dispatch"}
                except Exception:
                    old_cfg_cmp = None
                new_cfg_cmp = {k: v for k, v in config.items() if k != "auto_dispatch"}
                reset_state = old_cfg_cmp != new_cfg_cmp
                if reset_state:
                    self._conn.execute(
                        """
                        UPDATE watch_rules
                        SET kind=?, name=?, config_json=?, interval_s=?, cooldown_s=?, priority=?, enabled=?,
                            confirm_failures=?, investigate_on_alert=?,
                            state_json=NULL, last_error=NULL, consecutive_errors=0, updated_at=?
                        WHERE id=?
                        """,
                        (
                            kind, name.strip() or rid, cfg_json, interval_val, cooldown_val,
                            priority, int(enabled), confirm_val, investigate_val, now_iso, rid,
                        ),
                    )
                else:
                    self._conn.execute(
                        """
                        UPDATE watch_rules
                        SET kind=?, name=?, config_json=?, interval_s=?, cooldown_s=?, priority=?, enabled=?,
                            confirm_failures=?, investigate_on_alert=?, updated_at=?
                        WHERE id=?
                        """,
                        (
                            kind, name.strip() or rid, cfg_json, interval_val, cooldown_val,
                            priority, int(enabled), confirm_val, investigate_val, now_iso, rid,
                        ),
                    )
            self._conn.commit()
            row = self._conn.execute("SELECT * FROM watch_rules WHERE id = ?", (rid,)).fetchone()
            return self._row_to_rule(row)

    def get_rule(self, rule_id: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute("SELECT * FROM watch_rules WHERE id = ?", (rule_id,)).fetchone()
            return self._row_to_rule(row) if row else None

    def list_rules(self, *, enabled_only: bool = False) -> list[dict[str, Any]]:
        q = "SELECT * FROM watch_rules"
        if enabled_only:
            q += " WHERE enabled = 1"
        q += " ORDER BY id ASC"
        with self._lock:
            rows = self._conn.execute(q).fetchall()
            return [self._row_to_rule(r) for r in rows]

    def set_rule_enabled(self, rule_id: str, enabled: bool) -> dict[str, Any]:
        with self._lock:
            cur = self._conn.execute(
                "UPDATE watch_rules SET enabled=?, updated_at=? WHERE id=?",
                (int(enabled), _iso_utc(), rule_id),
            )
            self._conn.commit()
            if cur.rowcount == 0:
                raise KeyError(f"watch rule not found: {rule_id}")
            row = self._conn.execute("SELECT * FROM watch_rules WHERE id = ?", (rule_id,)).fetchone()
            return self._row_to_rule(row)

    def delete_rule(self, rule_id: str) -> bool:
        with self._lock:
            cur = self._conn.execute("DELETE FROM watch_rules WHERE id = ?", (rule_id,))
            self._conn.commit()
            return cur.rowcount > 0

    def update_rule_scan(
        self,
        rule_id: str,
        *,
        state: dict[str, Any] | None,
        checked_at: float,
        alerted_at: float | None = None,
        error: str | None = None,
    ) -> None:
        with self._lock:
            if error is not None:
                self._conn.execute(
                    """
                    UPDATE watch_rules
                    SET last_checked_at=?, last_error=?, consecutive_errors=consecutive_errors+1, updated_at=?
                    WHERE id=?
                    """,
                    (checked_at, error[:500], _iso_utc(checked_at), rule_id),
                )
            else:
                state_str = json.dumps(state, ensure_ascii=False, separators=(",", ":")) if state is not None else None
                if alerted_at is not None:
                    self._conn.execute(
                        """
                        UPDATE watch_rules
                        SET state_json=?, last_checked_at=?, last_alerted_at=?, last_error=NULL,
                            consecutive_errors=0, updated_at=?
                        WHERE id=?
                        """,
                        (state_str, checked_at, alerted_at, _iso_utc(checked_at), rule_id),
                    )
                else:
                    self._conn.execute(
                        """
                        UPDATE watch_rules
                        SET state_json=?, last_checked_at=?, last_error=NULL, consecutive_errors=0, updated_at=?
                        WHERE id=?
                        """,
                        (state_str, checked_at, _iso_utc(checked_at), rule_id),
                    )
            self._conn.commit()

    def record_event(
        self,
        *,
        rule_id: str,
        dedup_key: str,
        priority: str,
        title: str,
        summary: str,
        url: str | None,
        payload: dict[str, Any],
        delivery_status: str,
    ) -> dict[str, Any] | None:
        """Insert a deduplicated event; returns None if (rule_id, dedup_key) already exists."""
        eid = "wevt-" + uuid.uuid4().hex[:10]
        now_iso = _iso_utc()
        payload_json = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
        try:
            with self._lock, self._conn:
                self._conn.execute(
                    """
                    INSERT INTO watch_events
                    (id, rule_id, dedup_key, priority, title, summary, url, payload_json, delivery_status, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (eid, rule_id, dedup_key, priority, title, summary, url, payload_json, delivery_status, now_iso),
                )
        except sqlite3.IntegrityError:
            return None
        return {
            "id": eid,
            "rule_id": rule_id,
            "dedup_key": dedup_key,
            "priority": priority,
            "title": title,
            "summary": summary,
            "url": url,
            "payload": payload,
            "delivery_status": delivery_status,
            "created_at": now_iso,
            "sent_at": None,
        }

    def list_events(self, *, status: str | None = None, limit: int = 20) -> list[dict[str, Any]]:
        q = "SELECT * FROM watch_events"
        params: list[Any] = []
        if status:
            q += " WHERE delivery_status = ?"
            params.append(status)
        q += " ORDER BY created_at DESC LIMIT ?"
        params.append(max(1, min(100, int(limit))))
        with self._lock:
            rows = self._conn.execute(q, params).fetchall()
            return [self._row_to_event(row) for row in rows]

    @staticmethod
    def _row_to_event(row: sqlite3.Row) -> dict[str, Any]:
        event = dict(row)
        event["payload"] = json.loads(event.pop("payload_json") or "{}")
        return event

    @staticmethod
    def _brief_digest_ids(row: sqlite3.Row) -> list[str]:
        if row["rule_id"] not in ("brief:morning", "brief:midday", "brief:evening"):
            return []
        payload = json.loads(row["payload_json"] or "{}")
        ids = payload.get("digest_event_ids") if isinstance(payload, dict) else None
        return [value for value in ids if isinstance(value, str)] if isinstance(ids, list) else []

    def list_unbundled_digest(self, *, limit: int = 50) -> list[dict[str, Any]]:
        """Read queued items not already owned by an unacknowledged brief."""
        limit = max(1, min(100, int(limit)))
        with self._lock, self._conn:
            # Both reads must see the same snapshot: ACK can close a brief
            # concurrently, and its members must not be selected independently.
            self._conn.execute("BEGIN")
            bundles = self._conn.execute(
                "SELECT rule_id, payload_json FROM watch_events "
                "WHERE delivery_status='pending_immediate' "
                "AND rule_id IN ('brief:morning', 'brief:midday', 'brief:evening')"
            )
            bundled = {eid for row in bundles for eid in self._brief_digest_ids(row)}
            rows = self._conn.execute(
                "SELECT * FROM watch_events WHERE delivery_status='queued_digest' "
                "ORDER BY created_at DESC, rowid DESC"
            )
            selected = []
            for row in rows:
                if row["id"] not in bundled:
                    selected.append(self._row_to_event(row))
                    if len(selected) >= limit:
                        break
            rows.close()
            return selected

    def acknowledge_outbox(self, event_ids: list[str]) -> list[tuple[str, str]]:
        """Acknowledge exact pending IDs and their digest members atomically."""
        notices: list[tuple[str, str]] = []
        if not event_ids:
            return notices
        with self._lock, self._conn:
            self._conn.execute("BEGIN IMMEDIATE")
            now_iso = _iso_utc()
            for eid in dict.fromkeys(event_ids):
                row = self._conn.execute(
                    "SELECT rule_id, payload_json, title, summary FROM watch_events "
                    "WHERE id=? AND delivery_status='pending_immediate'", (eid,),
                ).fetchone()
                if row is None:
                    continue
                summary = str(row["summary"] or row["title"] or "").strip()
                if summary:
                    notices.append((eid, summary))
                self._conn.execute(
                    "UPDATE watch_events SET delivery_status='sent', sent_at=? WHERE id=?",
                    (now_iso, eid),
                )
                self._conn.executemany(
                    "UPDATE watch_events SET delivery_status='sent', sent_at=? "
                    "WHERE id=? AND delivery_status='queued_digest'",
                    ((now_iso, member) for member in self._brief_digest_ids(row)),
                )
        return notices

    def mark_events_sent(self, event_ids: list[str]) -> None:
        if not event_ids:
            return
        now_iso = _iso_utc()
        placeholders = ",".join("?" for _ in event_ids)
        with self._lock:
            self._conn.execute(
                f"UPDATE watch_events SET delivery_status='sent', sent_at=? WHERE id IN ({placeholders})",
                [now_iso, *event_ids],
            )
            self._conn.commit()

    def list_pending_immediate(self, *, limit: int = 50) -> list[dict[str, Any]]:
        """Outbox query: return oldest unsent pending_immediate events for reliable delivery."""
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM watch_events WHERE delivery_status = 'pending_immediate' "
                "ORDER BY created_at ASC LIMIT ?",
                (max(1, int(limit)),),
            ).fetchall()
        return [self._row_to_event(row) for row in rows]

    def get_meta(self, key: str, default: str | None = None) -> str | None:
        with self._lock:
            row = self._conn.execute("SELECT value FROM watch_meta WHERE key = ?", (key,)).fetchone()
            return str(row["value"]) if row else default

    def set_meta(self, key: str, value: str) -> None:
        with self._lock:
            self._conn.execute(
                "INSERT INTO watch_meta(key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                (key, str(value)),
            )
            self._conn.commit()

    def ingest_external_event(
        self,
        *,
        source: str,
        title: str,
        summary: str,
        dedup_key: str | None = None,
        url: str | None = None,
        priority: str = "normal",
        payload: dict[str, Any] | None = None,
        tz_name: str = DEFAULT_TZ,
        quiet_start: str = DEFAULT_QUIET_START,
        quiet_end: str = DEFAULT_QUIET_END,
        now_dt: dt.datetime | None = None,
    ) -> dict[str, Any]:
        """Accept a push event from an external collector (e.g. changedetection.io) into watch_events."""
        src_clean = _clean_rule_id(source or "external")
        rule_id = f"ingest-{src_clean}"
        prio = priority if priority in VALID_PRIORITIES else "normal"
        now_iso = _iso_utc()
        cfg_json = json.dumps({"passive_ingest": True, "source": src_clean}, ensure_ascii=False, separators=(",", ":"))
        with self._lock:
            self._conn.execute(
                """
                INSERT OR IGNORE INTO watch_rules
                (id, kind, name, config_json, interval_s, cooldown_s, priority, enabled,
                 confirm_failures, investigate_on_alert, created_at, updated_at)
                VALUES (?, 'script', ?, ?, 86400, 300, ?, 0, 1, 0, ?, ?)
                """,
                (rule_id, f"外部推入: {src_clean}", cfg_json, prio, now_iso, now_iso),
            )
            self._conn.commit()
        clean_title = (title or "").strip()[:240]
        if not clean_title:
            raise ValueError("title is required")
        clean_summary = (summary or clean_title).strip()[:1000]
        dkey = (dedup_key or "").strip()
        if not dkey:
            dkey = hashlib.sha256(f"{clean_title}\n{clean_summary}\n{url or ''}".encode("utf-8")).hexdigest()[:20]
        quiet = is_quiet_hours(now_dt, tz_name=tz_name, quiet_start=quiet_start, quiet_end=quiet_end)
        if prio == "digest_only":
            dstatus = "queued_digest"
        elif prio == "urgent":
            dstatus = "pending_immediate"
        else:
            dstatus = "queued_digest" if quiet else "pending_immediate"
        saved = self.record_event(
            rule_id=rule_id,
            dedup_key=dkey,
            priority=prio,
            title=clean_title,
            summary=clean_summary,
            url=(url or "").strip() or None,
            payload={"source": src_clean, "ingested": True, **(payload or {})},
            delivery_status=dstatus,
        )
        return {
            "ok": True,
            "duplicate": saved is None,
            "delivery_status": dstatus if saved is not None else "duplicate",
            "event": saved,
        }


