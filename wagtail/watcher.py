"""Zero-LLM Unified Watcher engine for Wagtail (stdlib only, SQLite WAL).

Supports 5 passive, low-noise watcher kinds:
- ``github_issues``: monitors open issues/labels (e.g. wagtail-forum status:review / status:blocked)
- ``github_prs``: monitors open PRs, draft/ready transitions, and comment/review activity
- ``cluster_workers``: monitors Hub worker online/offline transitions and active job completions
- ``rss``: monitors RSS 2.0 / Atom 1.0 feeds for new entries
- ``webpage``: monitors denoised visible webpage text via SHA-256 hash diff

Anti-nagging safeguards:
- Baseline-first: first scan records current state without flooding historical items
- Event deduplication by (rule_id, dedup_key)
- Per-rule cooldown window for non-urgent notifications
- Quiet hours (default 23:30–08:00 Asia/Shanghai): normal events queue into the 09:00 morning digest
"""
from __future__ import annotations

import datetime as dt
import gzip
import hashlib
from html.parser import HTMLParser
import json
import os
import pathlib
import re
import sqlite3
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
import xml.etree.ElementTree as ET
from typing import Any, Callable
from zoneinfo import ZoneInfo

VALID_KINDS = (
    "github_issues",
    "github_prs",
    "github_commits",
    "cluster_workers",
    "rss",
    "webpage",
    "aihot_resets",
    "aihot_items",
    "lore_list",
    "gitlab_mrs",
    "gitlab_issues",
    "script",
)
VALID_PRIORITIES = ("urgent", "normal", "digest_only")
DEFAULT_TZ = "Asia/Shanghai"
DEFAULT_QUIET_START = "23:30"
DEFAULT_QUIET_END = "08:00"
DEFAULT_BRIEF_TIME = "09:00"
DEFAULT_MIDDAY_TIME = "12:30"
DEFAULT_EVENING_TIME = "18:30"
DEFAULT_MIDDAY_MIN_SCORE = 82
MIN_INTERVAL_S = 60


def _now_ts() -> float:
    return time.time()


def _iso_utc(ts: float | None = None) -> str:
    val = _now_ts() if ts is None else ts
    return dt.datetime.fromtimestamp(val, tz=dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _clean_rule_id(rule_id: str) -> str:
    cleaned = re.sub(r"[^a-zA-Z0-9._-]+", "-", str(rule_id or "").strip().lower()).strip("-")
    if not cleaned:
        raise ValueError("rule_id must be a non-empty identifier")
    return cleaned


def _parse_hhmm(value: str) -> tuple[int, int]:
    parts = value.strip().split(":")
    if len(parts) != 2:
        raise ValueError(f"invalid HH:MM time: {value!r}")
    h, m = int(parts[0]), int(parts[1])
    if not (0 <= h <= 23 and 0 <= m <= 59):
        raise ValueError(f"invalid HH:MM time: {value!r}")
    return h, m


def is_quiet_hours(
    now: dt.datetime | None = None,
    *,
    tz_name: str = DEFAULT_TZ,
    quiet_start: str = DEFAULT_QUIET_START,
    quiet_end: str = DEFAULT_QUIET_END,
) -> bool:
    tz = ZoneInfo(tz_name)
    cur = now.astimezone(tz) if now is not None else dt.datetime.now(tz)
    sh, sm = _parse_hhmm(quiet_start)
    eh, em = _parse_hhmm(quiet_end)
    cur_min = cur.hour * 60 + cur.minute
    start_min = sh * 60 + sm
    end_min = eh * 60 + em
    if start_min == end_min:
        return False
    if start_min < end_min:
        return start_min <= cur_min < end_min
    return cur_min >= start_min or cur_min < end_min


class _TextExtractor(HTMLParser):
    """Strip scripts/styles/noscript and extract normalized visible text."""

    _SKIP_TAGS = {"script", "style", "noscript", "svg", "template"}

    def __init__(self) -> None:
        super().__init__()
        self._skip_depth = 0
        self._chunks: list[str] = []

    def handle_starttag(self, tag: str, attrs) -> None:
        if tag.lower() in self._SKIP_TAGS:
            self._skip_depth += 1

    def handle_endtag(self, tag: str) -> None:
        if tag.lower() in self._SKIP_TAGS and self._skip_depth > 0:
            self._skip_depth -= 1

    def handle_data(self, data: str) -> None:
        if self._skip_depth == 0:
            text = data.strip()
            if text:
                self._chunks.append(text)

    def get_text(self) -> str:
        return re.sub(r"\s+", " ", " ".join(self._chunks)).strip()


def denoise_html(raw_html: str, *, strip_numbers: bool = False) -> str:
    parser = _TextExtractor()
    parser.feed(raw_html or "")
    text = parser.get_text()
    if strip_numbers:
        text = re.sub(r"\b\d[\d,.:/-]*\b", "#", text)
    return text


MAX_HTTP_BODY_BYTES = 4 * 1024 * 1024  # 4 MiB guard against oversized responses / zip bombs


def _decode_http_body(raw: bytes, content_encoding: str) -> str:
    if "gzip" in (content_encoding or "").lower():
        try:
            raw = gzip.decompress(raw)
        except OSError as exc:
            raise ValueError(f"invalid gzip response body: {exc}") from exc
    return raw.decode("utf-8", errors="replace")


def _default_http_get(url: str, headers: dict[str, str] | None = None, timeout_s: float = 15.0) -> tuple[int, str]:
    status, body, _ = _default_http_get_ex(url, headers, timeout_s)
    return status, body


def _default_http_get_ex(
    url: str,
    headers: dict[str, str] | None = None,
    timeout_s: float = 15.0,
) -> tuple[int, str, dict[str, str]]:
    hdrs = {
        "User-Agent": "wagtail-watcher/1.0",
        "Accept-Encoding": "gzip",
    }
    if headers:
        hdrs.update(headers)
    req = urllib.request.Request(url, headers=hdrs, method="GET")
    try:
        with urllib.request.urlopen(req, timeout=timeout_s) as resp:
            raw = resp.read(MAX_HTTP_BODY_BYTES + 1)
            if len(raw) > MAX_HTTP_BODY_BYTES:
                raise ValueError(f"HTTP response exceeded {MAX_HTTP_BODY_BYTES} bytes limit")
            resp_headers = {k.lower(): v for k, v in resp.headers.items()}
            return int(resp.status), _decode_http_body(raw, resp_headers.get("content-encoding", "")), resp_headers
    except urllib.error.HTTPError as exc:
        try:
            raw = exc.read(MAX_HTTP_BODY_BYTES)
            resp_headers = {k.lower(): v for k, v in (exc.headers.items() if exc.headers else [])}
            try:
                body_text = _decode_http_body(raw, resp_headers.get("content-encoding", ""))
            except ValueError:
                body_text = raw.decode("utf-8", errors="replace")
            return int(exc.code), body_text, resp_headers
        finally:
            exc.close()


def _parse_feed_entries(xml_text: str, max_items: int = 20) -> list[dict[str, str]]:
    root = ET.fromstring(xml_text.strip())
    entries: list[dict[str, str]] = []

    def _local(tag: str) -> str:
        return tag.split("}", 1)[-1].lower()

    root_name = _local(root.tag)
    if root_name == "rss" or root_name == "rdf":
        items = [el for el in root.iter() if _local(el.tag) == "item"]
        for item in items[:max_items]:
            title = ""
            link = ""
            guid = ""
            for child in item:
                cname = _local(child.tag)
                text = (child.text or "").strip()
                if cname == "title" and not title:
                    title = text
                elif cname == "link" and not link:
                    link = text
                elif cname == "guid" and not guid:
                    guid = text
            eid = guid or link or hashlib.sha1(title.encode("utf-8")).hexdigest()[:16]
            if title or link:
                entries.append({"id": eid, "title": title or link, "url": link})
    elif root_name == "feed":
        items = [el for el in root if _local(el.tag) == "entry"]
        for item in items[:max_items]:
            title = ""
            link = ""
            eid = ""
            for child in item:
                cname = _local(child.tag)
                text = (child.text or "").strip()
                if cname == "title" and not title:
                    title = text
                elif cname == "id" and not eid:
                    eid = text
                elif cname == "link" and not link:
                    href = (child.attrib.get("href") or "").strip()
                    rel = (child.attrib.get("rel") or "alternate").strip().lower()
                    if href and rel in ("alternate", ""):
                        link = href
                    elif href and not link:
                        link = href
            eid = eid or link or hashlib.sha1(title.encode("utf-8")).hexdigest()[:16]
            if title or link:
                entries.append({"id": eid, "title": title or link, "url": link})
    return entries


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
        with self._lock:
            try:
                self._conn.execute(
                    """
                    INSERT INTO watch_events
                    (id, rule_id, dedup_key, priority, title, summary, url, payload_json, delivery_status, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (eid, rule_id, dedup_key, priority, title, summary, url, payload_json, delivery_status, now_iso),
                )
                self._conn.commit()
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
            return [
                {
                    "id": r["id"],
                    "rule_id": r["rule_id"],
                    "dedup_key": r["dedup_key"],
                    "priority": r["priority"],
                    "title": r["title"],
                    "summary": r["summary"],
                    "url": r["url"],
                    "payload": json.loads(r["payload_json"]) if r["payload_json"] else {},
                    "delivery_status": r["delivery_status"],
                    "created_at": r["created_at"],
                    "sent_at": r["sent_at"],
                }
                for r in rows
            ]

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
        return [
            {
                "id": r["id"],
                "rule_id": r["rule_id"],
                "dedup_key": r["dedup_key"],
                "priority": r["priority"],
                "title": r["title"],
                "summary": r["summary"],
                "url": r["url"],
                "payload": json.loads(r["payload_json"]) if r["payload_json"] else {},
                "delivery_status": r["delivery_status"],
                "created_at": r["created_at"],
                "sent_at": r["sent_at"],
            }
            for r in rows
        ]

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


class UnifiedWatcher:
    """Runs passive 0-LLM watchers, applies anti-nagging policy, and builds morning briefs."""

    def __init__(
        self,
        store: WatchStore,
        *,
        hub=None,
        core_store=None,
        http_get: Callable[[str, dict[str, str] | None, float], tuple[int, str]] | None = None,
        tz_name: str = DEFAULT_TZ,
        quiet_start: str = DEFAULT_QUIET_START,
        quiet_end: str = DEFAULT_QUIET_END,
        brief_time: str = DEFAULT_BRIEF_TIME,
        midday_time: str | None = DEFAULT_MIDDAY_TIME,
        evening_time: str | None = DEFAULT_EVENING_TIME,
        midday_min_score: int = DEFAULT_MIDDAY_MIN_SCORE,
        brief_grace_minutes: int = 90,
    ):
        self.store = store
        self.hub = hub
        self.core_store = core_store
        self._http_get = http_get or _default_http_get
        self._http_get_ex = _default_http_get_ex if http_get is None else None
        self.tz_name = tz_name
        self.quiet_start = quiet_start
        self.quiet_end = quiet_end
        self.brief_time = brief_time
        self.midday_time = midday_time
        self.evening_time = evening_time
        self.midday_min_score = int(midday_min_score)
        self.brief_grace_minutes = max(5, int(brief_grace_minutes))
        self._rule_locks_guard = threading.Lock()
        self._rule_locks: dict[str, threading.Lock] = {}

    def _get_rule_lock(self, rule_id: str) -> threading.Lock:
        with self._rule_locks_guard:
            lock = self._rule_locks.get(rule_id)
            if lock is None:
                lock = threading.Lock()
                self._rule_locks[rule_id] = lock
            return lock

    def _fetch(
        self,
        url: str,
        headers: dict[str, str] | None = None,
        timeout_s: float = 15.0,
    ) -> tuple[int, str, dict[str, str]]:
        if self._http_get_ex is not None:
            return self._http_get_ex(url, headers, timeout_s)
        status, body = self._http_get(url, headers, timeout_s)
        return status, body, {}

    def _github_headers(self, cfg: dict[str, Any]) -> dict[str, str]:
        hdrs = {
            "Accept": "application/vnd.github+json",
            "X-GitHub-Api-Version": "2022-11-28",
        }
        token_env = str(cfg.get("token_env") or "GITHUB_TOKEN").strip()
        tok = os.environ.get(token_env, "").strip()
        if not tok:
            tok_file = self.store.state_dir / "github.token"
            if tok_file.is_file():
                try:
                    tok = tok_file.read_text(encoding="utf-8").strip()
                except OSError:
                    tok = ""
        if tok:
            hdrs["Authorization"] = f"Bearer {tok}"
        return hdrs

    def _scan_github_issues(
        self, rule: dict[str, Any]
    ) -> tuple[dict[str, Any], list[dict[str, Any]]]:
        cfg = rule["config"]
        repo = str(cfg.get("repo") or "").strip()
        if "/" not in repo:
            raise ValueError("github_issues requires config.repo='owner/repo'")
        state_filter = str(cfg.get("state") or "open").strip()
        watch_labels = [str(lb).strip() for lb in (cfg.get("labels") or []) if str(lb).strip()]
        watch_numbers = [int(n) for n in (cfg.get("numbers") or []) if str(n).strip().isdigit()]
        watch_author = str(cfg.get("author") or "").strip().lower()

        prev_state = rule.get("state") if isinstance(rule.get("state"), dict) else None
        prev = prev_state.get("items") if isinstance(prev_state, dict) else None
        prev_etag = str(prev_state.get("etag") or "") if isinstance(prev_state, dict) else ""
        gh_headers = self._github_headers(cfg)

        current: dict[str, dict[str, Any]] = {}
        new_etag = prev_etag
        if watch_numbers:
            item_etags: dict[str, str] = dict((prev_state or {}).get("item_etags") or {})
            for num_i in watch_numbers:
                num = str(num_i)
                hdrs = dict(gh_headers)
                if item_etags.get(num) and prev and num in prev:
                    hdrs["If-None-Match"] = item_etags[num]
                status, body, resp_hdrs = self._fetch(
                    f"https://api.github.com/repos/{repo}/issues/{num_i}",
                    hdrs,
                    15.0,
                )
                if status == 304 and prev and num in prev:
                    current[num] = prev[num]
                    continue
                if not (200 <= status < 300):
                    raise RuntimeError(f"GitHub issue #{num_i} HTTP {status}: {body[:160]}")
                item = json.loads(body)
                if resp_hdrs.get("etag"):
                    item_etags[num] = resp_hdrs["etag"]
                labels = sorted(str(lb.get("name") or "") for lb in (item.get("labels") or []) if isinstance(lb, dict))
                current[num] = {
                    "title": str(item.get("title") or ""),
                    "state": str(item.get("state") or "open"),
                    "labels": labels,
                    "comments": int(item.get("comments") or 0),
                    "updated_at": str(item.get("updated_at") or ""),
                    "url": str(item.get("html_url") or ""),
                }
            if prev is None:
                return {"items": current, "item_etags": item_etags}, []
        else:
            item_etags = {}
            url = f"https://api.github.com/repos/{repo}/issues?state={state_filter}&per_page=30"
            hdrs = dict(gh_headers)
            if prev_etag and prev is not None:
                hdrs["If-None-Match"] = prev_etag
            status, body, resp_hdrs = self._fetch(url, hdrs, 15.0)
            if status == 304 and prev_state is not None:
                return prev_state, []
            if not (200 <= status < 300):
                raise RuntimeError(f"GitHub issues HTTP {status}: {body[:160]}")
            if resp_hdrs.get("etag"):
                new_etag = resp_hdrs["etag"]
            raw_items = json.loads(body)
            if not isinstance(raw_items, list):
                raise RuntimeError("Unexpected GitHub issues payload")

            for item in raw_items:
                if "pull_request" in item:
                    continue
                if watch_author and str((item.get("user") or {}).get("login") or "").lower() != watch_author:
                    continue
                num = str(item["number"])
                labels = sorted(str(lb.get("name") or "") for lb in (item.get("labels") or []) if isinstance(lb, dict))
                if watch_labels and not any(lb in labels for lb in watch_labels):
                    continue
                current[num] = {
                    "title": str(item.get("title") or ""),
                    "state": str(item.get("state") or "open"),
                    "labels": labels,
                    "comments": int(item.get("comments") or 0),
                    "updated_at": str(item.get("updated_at") or ""),
                    "url": str(item.get("html_url") or ""),
                }
            if prev is None:
                return {"items": current, "etag": new_etag}, []

        events: list[dict[str, Any]] = []
        for num, info in current.items():
            old = prev.get(num)
            if old is None:
                lb_text = ", ".join(info["labels"]) if info["labels"] else "无标签"
                events.append(
                    {
                        "dedup_key": f"issue:{num}:new:{info['updated_at']}",
                        "title": f"[{repo}] 新关注 Issue #{num}",
                        "summary": f"{info['title']}（标签：{lb_text}）",
                        "url": info["url"],
                        "payload": {"repo": repo, "issue_number": int(num), **info},
                    }
                )
            elif (
                old.get("labels") != info["labels"]
                or int(old.get("comments", 0)) < info["comments"]
                or (old.get("state") and info.get("state") and old.get("state") != info.get("state"))
            ):
                added = [lb for lb in info["labels"] if lb not in (old.get("labels") or [])]
                change_parts = []
                if old.get("state") and info.get("state") and old.get("state") != info.get("state"):
                    change_parts.append(f"状态 {old.get('state')}→{info.get('state')}")
                if added:
                    change_parts.append(f"新增标签: {', '.join(added)}")
                if info["comments"] > int(old.get("comments", 0)):
                    change_parts.append(f"评论 {old.get('comments', 0)}→{info['comments']}")
                events.append(
                    {
                        "dedup_key": f"issue:{num}:upd:{info['updated_at']}:{info.get('state')}:{info['comments']}:{','.join(info['labels'])}",
                        "title": f"[{repo}] Issue #{num} 状态更新",
                        "summary": f"{info['title']}（{'；'.join(change_parts) or '有更新'}）",
                        "url": info["url"],
                        "payload": {"repo": repo, "issue_number": int(num), **info},
                    }
                )
        out_state: dict[str, Any] = {"items": current}
        if watch_numbers:
            out_state["item_etags"] = item_etags
        elif new_etag:
            out_state["etag"] = new_etag
        return out_state, events

    def _scan_github_prs(
        self, rule: dict[str, Any]
    ) -> tuple[dict[str, Any], list[dict[str, Any]]]:
        cfg = rule["config"]
        repo = str(cfg.get("repo") or "").strip()
        if "/" not in repo:
            raise ValueError("github_prs requires config.repo='owner/repo'")
        state_filter = str(cfg.get("state") or "open").strip()
        watch_numbers = [int(n) for n in (cfg.get("numbers") or []) if str(n).strip().isdigit()]
        watch_author = str(cfg.get("author") or "").strip().lower()
        track_reviews = bool(cfg.get("track_reviews", True))
        track_comments = bool(cfg.get("track_comments", track_reviews))

        prev_state = rule.get("state") if isinstance(rule.get("state"), dict) else None
        prev = prev_state.get("prs") if isinstance(prev_state, dict) else None
        prev_etag = str(prev_state.get("etag") or "") if isinstance(prev_state, dict) else ""
        gh_headers = self._github_headers(cfg)

        current: dict[str, dict[str, Any]] = {}
        new_etag = prev_etag
        pr_etags: dict[str, str] = dict((prev_state or {}).get("pr_etags") or {})
        if watch_numbers:
            for num_i in watch_numbers:
                num = str(num_i)
                hdrs = dict(gh_headers)
                if pr_etags.get(num) and prev and num in prev:
                    hdrs["If-None-Match"] = pr_etags[num]
                status, body, resp_hdrs = self._fetch(
                    f"https://api.github.com/repos/{repo}/pulls/{num_i}",
                    hdrs,
                    15.0,
                )
                if status == 304 and prev and num in prev:
                    current[num] = dict(prev[num])
                    continue
                if not (200 <= status < 300):
                    raise RuntimeError(f"GitHub PR #{num_i} HTTP {status}: {body[:160]}")
                pr = json.loads(body)
                if resp_hdrs.get("etag"):
                    pr_etags[num] = resp_hdrs["etag"]
                current[num] = {
                    "title": str(pr.get("title") or ""),
                    "author": str((pr.get("user") or {}).get("login") or ""),
                    "state": "merged" if pr.get("merged") or pr.get("merged_at") else str(pr.get("state") or "open"),
                    "draft": bool(pr.get("draft")),
                    "head_sha": str((pr.get("head") or {}).get("sha") or "")[:10],
                    "updated_at": str(pr.get("updated_at") or ""),
                    "url": str(pr.get("html_url") or ""),
                }
            if prev is None:
                for info in current.values():
                    info["reviews_synced_at"] = info["updated_at"]
                    info["comments_synced_at"] = info["updated_at"]
                return {"prs": current, "pr_etags": pr_etags}, []
        else:
            url = f"https://api.github.com/repos/{repo}/pulls?state={state_filter}&per_page=20"
            hdrs = dict(gh_headers)
            if prev_etag and prev is not None:
                hdrs["If-None-Match"] = prev_etag
            status, body, resp_hdrs = self._fetch(url, hdrs, 15.0)
            if status == 304 and prev_state is not None:
                needs_sub_retry = False
                if prev and (track_reviews or track_comments):
                    for info in prev.values():
                        upd = str(info.get("updated_at") or "")
                        if track_reviews and str(info.get("reviews_synced_at") or upd) != upd:
                            needs_sub_retry = True
                            break
                        if track_comments and str(info.get("comments_synced_at") or upd) != upd:
                            needs_sub_retry = True
                            break
                if not needs_sub_retry:
                    return prev_state, []
                current = {k: dict(v) for k, v in (prev or {}).items()}
            else:
                if not (200 <= status < 300):
                    raise RuntimeError(f"GitHub PRs HTTP {status}: {body[:160]}")
                if resp_hdrs.get("etag"):
                    new_etag = resp_hdrs["etag"]
                raw_items = json.loads(body)
                if not isinstance(raw_items, list):
                    raise RuntimeError("Unexpected GitHub PRs payload")

                for pr in raw_items:
                    author_login = str((pr.get("user") or {}).get("login") or "")
                    if watch_author and author_login.lower() != watch_author:
                        continue
                    num = str(pr["number"])
                    current[num] = {
                        "title": str(pr.get("title") or ""),
                        "author": author_login,
                        "state": "merged" if pr.get("merged_at") else str(pr.get("state") or "open"),
                        "draft": bool(pr.get("draft")),
                        "head_sha": str((pr.get("head") or {}).get("sha") or "")[:10],
                        "updated_at": str(pr.get("updated_at") or ""),
                        "url": str(pr.get("html_url") or ""),
                    }

                if prev is None:
                    for info in current.values():
                        info["reviews_synced_at"] = info["updated_at"]
                        info["comments_synced_at"] = info["updated_at"]
                    return {"prs": current, "etag": new_etag}, []

        events: list[dict[str, Any]] = []
        # Detect open PRs that disappeared from list mode -> check whether merged or closed
        if not watch_numbers and state_filter == "open":
            for old_num, old_info in prev.items():
                if old_num in current:
                    continue
                st_p, body_p, _ = self._fetch(f"https://api.github.com/repos/{repo}/pulls/{old_num}", gh_headers, 15.0)
                if 200 <= st_p < 300:
                    try:
                        pr_detail = json.loads(body_p)
                        detail_state = str(pr_detail.get("state") or "").strip().lower()
                        merged = bool(pr_detail.get("merged") or pr_detail.get("merged_at"))
                        if not merged and detail_state != "closed":
                            # Pagination drop guard: PR is still open beyond page 1, keep it tracked
                            current[old_num] = dict(old_info)
                            continue
                        st_label = "已合并 (merged)" if merged else f"已关闭 ({detail_state or 'closed'})"
                        ev_type = "pr_merged" if merged else "pr_closed"
                        events.append(
                            {
                                "dedup_key": f"pr:{old_num}:{ev_type}:{pr_detail.get('updated_at', '')}",
                                "title": f"[{repo}] PR #{old_num} {st_label}",
                                "summary": str(pr_detail.get("title") or old_info.get("title") or ""),
                                "url": str(pr_detail.get("html_url") or old_info.get("url") or ""),
                                "payload": {
                                    "event_type": ev_type,
                                    "repo": repo,
                                    "pr_number": int(old_num),
                                    "merged": merged,
                                    "author": str(old_info.get("author") or ""),
                                },
                            }
                        )
                    except Exception:
                        pass

        for num, info in current.items():
            old = prev.get(num)
            if old is None:
                info["reviews_synced_at"] = info["updated_at"]
                info["comments_synced_at"] = info["updated_at"]
                ev_type = "pr_open_draft" if info["draft"] else "pr_open"
                events.append(
                    {
                        "dedup_key": f"pr:{num}:open:{info['head_sha']}",
                        "title": f"[{repo}] 新 PR #{num} ({info['author']})",
                        "summary": info["title"],
                        "url": info["url"],
                        "payload": {"event_type": ev_type, "repo": repo, "pr_number": int(num), **info},
                    }
                )
                continue

            seen_rev_ids = list(old.get("seen_review_ids") or [])
            seen_cmt_ids = list(old.get("seen_comment_ids") or [])
            prev_rev_sync = str(old.get("reviews_synced_at") or old.get("updated_at") or "")
            prev_cmt_sync = str(old.get("comments_synced_at") or old.get("updated_at") or "")
            new_rev_sync = prev_rev_sync
            new_cmt_sync = prev_cmt_sync

            old_st = str(old.get("state") or "open")
            cur_st = str(info.get("state") or "open")
            if old_st != cur_st:
                st_label = "已合并 (merged)" if cur_st == "merged" else f"状态变更 ({old_st}→{cur_st})"
                events.append(
                    {
                        "dedup_key": f"pr:{num}:state:{cur_st}:{info['updated_at']}",
                        "title": f"[{repo}] PR #{num} {st_label}",
                        "summary": info["title"],
                        "url": info["url"],
                        "payload": {
                            "event_type": "pr_merged" if cur_st == "merged" else "pr_closed",
                            "repo": repo,
                            "pr_number": int(num),
                            **info,
                        },
                    }
                )

            if old.get("head_sha") != info["head_sha"] or old.get("draft") != info["draft"]:
                became_ready = bool(old.get("draft") and not info["draft"])
                note = "转为 Ready" if became_ready else f"新提交 {info['head_sha']}"
                events.append(
                    {
                        "dedup_key": f"pr:{num}:upd:{info['head_sha']}:{info['draft']}",
                        "title": f"[{repo}] PR #{num} 更新",
                        "summary": f"{info['title']}（{note}）",
                        "url": info["url"],
                        "payload": {
                            "event_type": "pr_ready" if became_ready else "pr_update",
                            "repo": repo,
                            "pr_number": int(num),
                            **info,
                        },
                    }
                )

            if track_reviews and prev_rev_sync != info["updated_at"]:
                st_r, body_r = self._http_get(
                    f"https://api.github.com/repos/{repo}/pulls/{num}/reviews?per_page=100",
                    gh_headers,
                    15.0,
                )
                if 200 <= st_r < 300:
                    revs = json.loads(body_r)
                    if isinstance(revs, list):
                        prev_rev_set = set(seen_rev_ids)
                        for rev in revs:
                            rid = str(rev.get("id") or "")
                            rstate = str(rev.get("state") or "")
                            if not rid or rstate == "PENDING":
                                continue
                            if rid not in prev_rev_set:
                                seen_rev_ids.append(rid)
                                submitted = str(rev.get("submitted_at") or "")
                                if not prev_rev_sync or not submitted or submitted > prev_rev_sync:
                                    author = str((rev.get("user") or {}).get("login") or "?")
                                    snippet = re.sub(r"\s+", " ", str(rev.get("body") or "")).strip()[:160]
                                    events.append(
                                        {
                                            "dedup_key": f"pr:{num}:rev:{rid}",
                                            "title": f"[{repo}] PR #{num} 新 Review ({author}: {rstate})",
                                            "summary": snippet or f"{info['title']}（状态：{rstate}）",
                                            "url": str(rev.get("html_url") or info["url"]),
                                            "payload": {
                                                "event_type": "pr_review",
                                                "repo": repo,
                                                "pr_number": int(num),
                                                "review_id": rid,
                                                "review_state": rstate,
                                                "author": author,
                                            },
                                        }
                                    )
                        new_rev_sync = info["updated_at"]

            if track_comments and prev_cmt_sync != info["updated_at"]:
                st_c, body_c = self._http_get(
                    f"https://api.github.com/repos/{repo}/issues/{num}/comments?per_page=100",
                    gh_headers,
                    15.0,
                )
                if 200 <= st_c < 300:
                    cmts = json.loads(body_c)
                    if isinstance(cmts, list):
                        prev_cmt_set = set(seen_cmt_ids)
                        cmd_authors = {
                            str(a).strip().lower()
                            for a in (
                                cfg.get("command_authors")
                                or (cfg.get("auto_dispatch") or {}).get("command_authors")
                                or [repo.split("/")[0]]
                            )
                            if str(a).strip()
                        }
                        for cmt in cmts:
                            cid = str(cmt.get("id") or "")
                            if not cid:
                                continue
                            if cid not in prev_cmt_set:
                                seen_cmt_ids.append(cid)
                                created = str(cmt.get("created_at") or "")
                                if not prev_cmt_sync or not created or created > prev_cmt_sync:
                                    author = str((cmt.get("user") or {}).get("login") or "?")
                                    raw_body = str(cmt.get("body") or "").strip()
                                    snippet = re.sub(r"\s+", " ", raw_body).strip()[:160]
                                    # Check for owner /review [qbot|dot|all] trigger command
                                    ev_type = "pr_comment"
                                    req_workers: list[str] | None = None
                                    first_line = raw_body.splitlines()[0].strip().lower() if raw_body else ""
                                    if author.lower() in cmd_authors and re.match(r"^/review(?:\s|$)", first_line):
                                        tokens = first_line.split()[1:]
                                        if not tokens or "all" in tokens or "both" in tokens:
                                            ev_type = "pr_review_cmd"
                                            req_workers = ["qbot", "dot"]
                                        else:
                                            valid_toks = [t for t in tokens if t in ("qbot", "dot")]
                                            if valid_toks:
                                                ev_type = "pr_review_cmd"
                                                req_workers = list(dict.fromkeys(valid_toks))
                                            else:
                                                # Unknown worker typo (e.g. /review dott) -> never expand to all workers
                                                ev_type = "pr_comment"
                                                req_workers = []
                                    events.append(
                                        {
                                            "dedup_key": f"pr:{num}:cmt:{cid}",
                                            "title": f"[{repo}] PR #{num} {'复审指令' if ev_type == 'pr_review_cmd' else '新评论'} ({author})",
                                            "summary": snippet or info["title"],
                                            "url": str(cmt.get("html_url") or info["url"]),
                                            "payload": {
                                                "event_type": ev_type,
                                                "repo": repo,
                                                "pr_number": int(num),
                                                "head_sha": info["head_sha"],
                                                "comment_id": cid,
                                                "author": author,
                                                "requested_workers": req_workers or [],
                                            },
                                        }
                                    )
                        new_cmt_sync = info["updated_at"]

            info["seen_review_ids"] = seen_rev_ids[-100:]
            info["seen_comment_ids"] = seen_cmt_ids[-100:]
            info["reviews_synced_at"] = new_rev_sync
            info["comments_synced_at"] = new_cmt_sync

        out_state: dict[str, Any] = {"prs": current}
        if watch_numbers:
            out_state["pr_etags"] = pr_etags
        elif new_etag:
            out_state["etag"] = new_etag
        return out_state, events

    def _scan_github_commits(
        self, rule: dict[str, Any]
    ) -> tuple[dict[str, Any], list[dict[str, Any]]]:
        cfg = rule["config"]
        repo = str(cfg.get("repo") or "").strip()
        if "/" not in repo:
            raise ValueError("github_commits requires config.repo='owner/repo'")
        branch = str(cfg.get("branch") or "").strip()
        q = f"sha={urllib.parse.quote(branch)}&per_page=10" if branch else "per_page=10"
        url = f"https://api.github.com/repos/{repo}/commits?{q}"
        prev_state = rule.get("state") if isinstance(rule.get("state"), dict) else None
        prev_shas = prev_state.get("seen_shas") if isinstance(prev_state, dict) else None
        prev_etag = str(prev_state.get("etag") or "") if isinstance(prev_state, dict) else ""
        hdrs = self._github_headers(cfg)
        if prev_etag and prev_shas is not None:
            hdrs["If-None-Match"] = prev_etag
        status, body, resp_hdrs = self._fetch(url, hdrs, 15.0)
        if status == 304 and prev_state is not None:
            return prev_state, []
        if not (200 <= status < 300):
            raise RuntimeError(f"GitHub commits HTTP {status}: {body[:160]}")
        raw_items = json.loads(body)
        if not isinstance(raw_items, list):
            raise RuntimeError("Unexpected GitHub commits payload")
        new_etag = resp_hdrs.get("etag") or prev_etag
        cur_shas = [str(c.get("sha") or "")[:12] for c in raw_items if isinstance(c, dict) and c.get("sha")]
        if prev_shas is None:
            return {"seen_shas": cur_shas, "etag": new_etag}, []

        prev_set = set(prev_shas)
        events: list[dict[str, Any]] = []
        branch_label = f" ({branch})" if branch else ""
        for c in reversed(raw_items):
            if not isinstance(c, dict):
                continue
            sha = str(c.get("sha") or "")[:12]
            if not sha or sha in prev_set:
                continue
            msg = str(((c.get("commit") or {}).get("message") or "")).splitlines()[0].strip()[:140]
            author = str(
                ((c.get("author") or {}).get("login"))
                or ((c.get("commit") or {}).get("author") or {}).get("name")
                or "?"
            )
            is_merge = msg.lower().startswith("merge pull request") or len(c.get("parents") or []) > 1
            kind_label = "合并提交" if is_merge else "新提交"
            events.append(
                {
                    "dedup_key": f"commit:{sha}",
                    "title": f"[{repo}{branch_label}] {kind_label} {sha[:7]} ({author})",
                    "summary": msg or sha,
                    "url": str(c.get("html_url") or f"https://github.com/{repo}/commit/{sha}"),
                    "payload": {
                        "source_kind": "github_commits",
                        "repo": repo,
                        "branch": branch,
                        "sha": sha,
                        "author": author,
                        "is_merge": is_merge,
                    },
                }
            )
        merged_shas = list(dict.fromkeys([*cur_shas, *prev_shas]))[:100]
        return {"seen_shas": merged_shas, "etag": new_etag}, events

    def _scan_cluster_workers(
        self, rule: dict[str, Any]
    ) -> tuple[dict[str, Any], list[dict[str, Any]]]:
        if self.hub is None:
            raise RuntimeError("cluster_workers watcher requires hub client")
        cfg = rule["config"]
        ignored = set(str(w) for w in (cfg.get("ignore_workers") or []))
        workers = self.hub.list_workers()
        current: dict[str, dict[str, Any]] = {}
        for w in workers:
            if not isinstance(w, dict):
                continue
            wid = str(w.get("worker_id") or "")
            if not wid or wid in ignored:
                continue
            jobs = sorted(str(j) for j in (w.get("active_jobs") or []))
            current[wid] = {
                "online": bool(w.get("online")),
                "active_jobs": jobs,
            }

        prev = (rule.get("state") or {}).get("workers") if isinstance(rule.get("state"), dict) else None
        prev_streaks = dict((rule.get("state") or {}).get("offline_streaks") or {}) if isinstance(rule.get("state"), dict) else {}
        confirm_n = max(1, int(rule.get("confirm_failures") or 1))
        if prev is None:
            # Pre-seed offline_streaks for already-offline workers so baseline-offline does not alert on next tick.
            init_streaks = {wid: confirm_n for wid, info in current.items() if not info.get("online")}
            return {"workers": current, "offline_streaks": init_streaks}, []

        new_streaks: dict[str, int] = {}
        next_workers: dict[str, dict[str, Any]] = {}
        events: list[dict[str, Any]] = []
        all_ids = sorted(set(prev.keys()) | set(current.keys()))
        for wid in all_ids:
            old = prev.get(wid) or {}
            old_online = bool(old.get("online"))
            old_jobs = list(old.get("active_jobs") or [])
            cur_present = wid in current
            cur = current.get(wid) or {"online": False, "active_jobs": old_jobs}
            cur_online = bool(cur.get("online")) if cur_present else False
            prev_streak = int(prev_streaks.get(wid) or 0)

            if not cur_online:
                streak = prev_streak + 1
                new_streaks[wid] = streak
                # Preserve last known active_jobs while offline/missing so transient drops never forge job_done.
                next_workers[wid] = {"online": False, "active_jobs": old_jobs}
                if prev_streak < confirm_n <= streak:
                    events.append(
                        {
                            "dedup_key": f"worker:{wid}:offline:{int(_now_ts() // 300)}",
                            "title": f"[集群] 节点 {wid} 连续 {streak} 轮离线",
                            "summary": f"worker={wid} 已连续 {streak} 次探测离线（阈值 {confirm_n}）",
                            "url": None,
                            "payload": {
                                "worker_id": wid,
                                "online": False,
                                "consecutive_failures": streak,
                                "investigate": bool(rule.get("investigate_on_alert")),
                            },
                        }
                    )
            else:
                next_workers[wid] = {"online": True, "active_jobs": list(cur.get("active_jobs") or [])}
                if prev_streak >= confirm_n or (confirm_n == 1 and old and not old_online):
                    events.append(
                        {
                            "dedup_key": f"worker:{wid}:online:{int(_now_ts() // 300)}",
                            "title": f"[集群] 节点 {wid} 恢复上线",
                            "summary": f"worker={wid} 已恢复在线（此前连续离线 {prev_streak} 轮）",
                            "url": None,
                            "payload": {"worker_id": wid, "online": True},
                        }
                    )
            # Report job completion: normal finish if stayed online; post-recovery notice if gone after reconnect.
            if cur_online and old_jobs:
                cur_jobs_set = set(cur.get("active_jobs") or [])
                finished = sorted(set(old_jobs) - cur_jobs_set)
                for jid in finished:
                    if old_online:
                        title = f"[集群] {wid} 后台任务结束"
                        summary = f"任务 {jid} 已从 active_jobs 结束（可用 remote_job_status 查终态）"
                    else:
                        title = f"[集群] {wid} 恢复后原任务已结束"
                        summary = f"节点恢复上线后，原任务 {jid} 已不在 active_jobs（可能于离线期间结束，可用 remote_job_status 核实终态）"
                    events.append(
                        {
                            "dedup_key": f"worker:{wid}:job_done:{jid}",
                            "title": title,
                            "summary": summary,
                            "url": None,
                            "payload": {
                                "worker_id": wid,
                                "job_id": jid,
                                "recovered_from_offline": not old_online,
                                "investigate": bool(rule.get("investigate_on_alert")),
                            },
                        }
                    )
        return {"workers": next_workers, "offline_streaks": new_streaks}, events

    def _scan_rss(self, rule: dict[str, Any]) -> tuple[dict[str, Any], list[dict[str, Any]]]:
        cfg = rule["config"]
        url = str(cfg.get("url") or "").strip()
        if not url:
            raise ValueError("rss requires config.url")
        max_items = int(cfg.get("max_items") or 15)
        status, body = self._http_get(url, None, 15.0)
        if not (200 <= status < 300):
            raise RuntimeError(f"RSS HTTP {status}: {body[:160]}")
        entries = _parse_feed_entries(body, max_items=max_items)
        seen_ids = [e["id"] for e in entries]
        prev = (rule.get("state") or {}).get("seen_ids") if isinstance(rule.get("state"), dict) else None
        if prev is None:
            return {"seen_ids": seen_ids}, []

        prev_set = set(prev)
        events: list[dict[str, Any]] = []
        for entry in entries:
            if entry["id"] not in prev_set:
                events.append(
                    {
                        "dedup_key": f"rss:{entry['id']}",
                        "title": f"[{rule['name']}] {entry['title']}",
                        "summary": entry["title"],
                        "url": entry["url"] or url,
                        "payload": entry,
                    }
                )
        merged = list(dict.fromkeys([*seen_ids, *prev]))[:200]
        return {"seen_ids": merged}, events

    def _scan_webpage(self, rule: dict[str, Any]) -> tuple[dict[str, Any], list[dict[str, Any]]]:
        cfg = rule["config"]
        url = str(cfg.get("url") or "").strip()
        if not url:
            raise ValueError("webpage requires config.url")
        strip_numbers = bool(cfg.get("strip_numbers", False))
        include_regex = str(cfg.get("include_regex") or "").strip()
        start_marker = str(cfg.get("start_marker") or "").strip()
        end_marker = str(cfg.get("end_marker") or "").strip()
        diff_lines = bool(cfg.get("diff_lines", True))
        ignore_patterns = [str(p) for p in (cfg.get("ignore_patterns") or []) if str(p)]
        status, body, _ = self._fetch(url, None, 15.0)
        if not (200 <= status < 300):
            raise RuntimeError(f"Webpage HTTP {status}: {body[:160]}")
        if start_marker and start_marker in body:
            body = body.split(start_marker, 1)[1]
        if end_marker and end_marker in body:
            body = body.split(end_marker, 1)[0]
        if include_regex:
            m = re.search(include_regex, body, flags=re.DOTALL | re.IGNORECASE)
            body = m.group(0) if m else ""

        raw_lines = [
            re.sub(r"\s+", " ", denoise_html(chunk, strip_numbers=strip_numbers)).strip()
            for chunk in re.split(r"(?:</(?:p|div|li|tr|h[1-6]|br)>|\n)+", body, flags=re.IGNORECASE)
        ]
        lines = [ln for ln in raw_lines if len(ln) >= 4][:400]
        clean_text = denoise_html(body, strip_numbers=strip_numbers)
        for pat in ignore_patterns:
            clean_text = re.sub(pat, " ", clean_text, flags=re.IGNORECASE)
            lines = [re.sub(pat, " ", ln, flags=re.IGNORECASE).strip() for ln in lines]
        lines = [ln for ln in lines if len(ln) >= 4]
        clean_text = re.sub(r"\s+", " ", clean_text).strip()
        digest = hashlib.sha256(clean_text.encode("utf-8")).hexdigest()[:16]
        excerpt = clean_text[:220]

        prev = rule.get("state") if isinstance(rule.get("state"), dict) else None
        new_state: dict[str, Any] = {
            "sha256": digest,
            "excerpt": excerpt,
            "length": len(clean_text),
            "lines": lines[:300] if diff_lines else [],
        }
        if prev is None or not prev.get("sha256"):
            return new_state, []

        if prev.get("sha256") == digest:
            return prev, []

        added: list[str] = []
        if diff_lines and isinstance(prev.get("lines"), list):
            old_set = set(prev.get("lines") or [])
            added = [ln for ln in lines if ln not in old_set][:5]

        if added:
            diff_preview = " | ".join(a[:80] for a in added)
            summary = f"新增内容：{diff_preview}"
        else:
            summary = f"哈希 {prev.get('sha256')}→{digest}（{len(clean_text)} 字符）：{excerpt}"

        event = {
            "dedup_key": f"web:{digest}",
            "title": f"[{rule['name']}] 网页正文变动",
            "summary": summary[:400],
            "url": url,
            "payload": {
                "old_sha256": prev.get("sha256"),
                "new_sha256": digest,
                "length": len(clean_text),
                "added_lines": added,
            },
        }
        return new_state, [event]

    @staticmethod
    def _normalize_lore_thread(subject: str) -> str:
        s = re.sub(r"^(?:re:\s*)+", "", (subject or "").strip(), flags=re.IGNORECASE)
        s = re.sub(r"^\[[^\]]*patch[^\]]*\]\s*", "", s, flags=re.IGNORECASE)
        return re.sub(r"\s+", " ", s).strip().lower()

    def _scan_lore_list(self, rule: dict[str, Any]) -> tuple[dict[str, Any], list[dict[str, Any]]]:
        """Monitor Linux kernel mailing lists on lore.kernel.org via Atom feed with thread dedup."""
        cfg = rule["config"]
        mlist = str(cfg.get("list") or "all").strip().strip("/")
        query = str(cfg.get("query") or "").strip()
        base_url = str(cfg.get("base_url") or "https://lore.kernel.org").rstrip("/")
        url = f"{base_url}/{mlist}/?q={urllib.parse.quote(query)}&x=A" if query else f"{base_url}/{mlist}/new.atom"
        max_items = max(1, min(60, int(cfg.get("max_items") or 25)))
        authors = [str(a).strip().lower() for a in (cfg.get("authors") or []) if str(a).strip()]
        keywords = [str(k).strip().lower() for k in (cfg.get("keywords") or []) if str(k).strip()]
        dedup_threads = bool(cfg.get("dedup_threads", True))

        prev = rule.get("state") if isinstance(rule.get("state"), dict) else None
        req_headers: dict[str, str] = {}
        if prev and prev.get("etag"):
            req_headers["If-None-Match"] = str(prev["etag"])
        status, body, resp_headers = self._fetch(url, req_headers or None, 20.0)
        if status == 304 and prev is not None:
            return prev, []
        if not (200 <= status < 300):
            raise RuntimeError(f"lore.kernel.org HTTP {status}: {body[:160]}")

        root = ET.fromstring(body.strip())
        entries: list[dict[str, str]] = []
        for elem in root:
            if elem.tag.split("}", 1)[-1].lower() != "entry":
                continue
            eid = title = link = author_name = author_email = updated = ""
            for child in elem:
                tag = child.tag.split("}", 1)[-1].lower()
                if tag == "id" and child.text:
                    eid = child.text.strip()
                elif tag == "title" and child.text:
                    title = child.text.strip()
                elif tag == "updated" and child.text:
                    updated = child.text.strip()
                elif tag == "link" and child.attrib.get("href"):
                    link = child.attrib["href"].strip()
                elif tag == "author":
                    for sub in child:
                        stag = sub.tag.split("}", 1)[-1].lower()
                        if stag == "name" and sub.text:
                            author_name = sub.text.strip()
                        elif stag == "email" and sub.text:
                            author_email = sub.text.strip()
            if eid or link or title:
                entries.append({
                    "id": eid or link or title,
                    "title": title or "(no subject)",
                    "url": link,
                    "author": author_name or author_email or "?",
                    "email": author_email,
                    "updated": updated,
                    "thread": self._normalize_lore_thread(title),
                })
            if len(entries) >= max_items:
                break

        new_etag = resp_headers.get("etag") or (prev.get("etag") if prev else None)
        seen_ids = [e["id"] for e in entries]
        seen_threads = [e["thread"] for e in entries if e["thread"]]
        if prev is None or prev.get("seen_ids") is None:
            return {"seen_ids": seen_ids, "seen_threads": list(dict.fromkeys(seen_threads))[:200], "etag": new_etag}, []

        prev_ids = set(prev.get("seen_ids") or [])
        prev_threads = set(prev.get("seen_threads") or [])
        events: list[dict[str, Any]] = []
        for e in entries:
            if e["id"] in prev_ids:
                continue
            author_blob = f"{e['author']} {e['email']}".lower()
            title_lower = e["title"].lower()
            author_hit = any(a in author_blob for a in authors) if authors else False
            if authors and not author_hit and not keywords:
                continue
            if keywords and not any(k in title_lower for k in keywords) and not author_hit:
                continue
            if dedup_threads and e["thread"] and e["thread"] in prev_threads and not author_hit:
                continue
            if e["thread"]:
                prev_threads.add(e["thread"])
            events.append(
                {
                    "dedup_key": f"lore:{hashlib.sha256(e['id'].encode('utf-8')).hexdigest()[:16]}",
                    "title": f"[lore/{mlist}] {e['title']}",
                    "summary": f"发件人：{e['author']}" + (f" <{e['email']}>" if e["email"] else ""),
                    "url": e["url"] or url,
                    "payload": {"source_kind": "lore_list", "list": mlist, **e},
                }
            )
        merged_ids = list(dict.fromkeys([*seen_ids, *(prev.get("seen_ids") or [])]))[:300]
        merged_threads = list(dict.fromkeys([*seen_threads, *(prev.get("seen_threads") or [])]))[:300]
        return {"seen_ids": merged_ids, "seen_threads": merged_threads, "etag": new_etag}, events

    def _gitlab_headers(self, cfg: dict[str, Any]) -> dict[str, str]:
        hdrs = {"Accept": "application/json"}
        tok = ""
        token_env = str(cfg.get("token_env") or "").strip()
        if token_env:
            tok = os.environ.get(token_env, "").strip()
        token_file = str(cfg.get("token_file") or "").strip()
        if not tok and token_file:
            p = pathlib.Path(token_file).expanduser()
            if p.is_file():
                tok = p.read_text(encoding="utf-8").strip()
        if tok:
            hdrs["PRIVATE-TOKEN"] = tok
        return hdrs

    def _scan_gitlab_mrs(self, rule: dict[str, Any]) -> tuple[dict[str, Any], list[dict[str, Any]]]:
        cfg = rule["config"]
        project = str(cfg.get("project") or "").strip()
        if not project:
            raise ValueError("gitlab_mrs requires config.project (e.g. 'group/repo' or numeric project id)")
        base_url = str(cfg.get("base_url") or "https://gitlab.com").rstrip("/")
        state_filter = str(cfg.get("state") or "opened").strip()
        proj_enc = urllib.parse.quote(project, safe="")
        watch_iids = [int(x) for x in (cfg.get("iids") or ([cfg["iid"]] if cfg.get("iid") is not None else [])) if str(x).strip().isdigit()]
        prev_state = rule.get("state") if isinstance(rule.get("state"), dict) else None
        prev = prev_state.get("mrs") if isinstance(prev_state, dict) else None
        gl_hdrs = self._gitlab_headers(cfg)

        raw_items: list[dict[str, Any]] = []
        if watch_iids:
            for iid_i in watch_iids:
                url = f"{base_url}/api/v4/projects/{proj_enc}/merge_requests/{iid_i}"
                status, body, _ = self._fetch(url, gl_hdrs, 15.0)
                if not (200 <= status < 300):
                    raise RuntimeError(f"GitLab MR !{iid_i} HTTP {status}: {body[:160]}")
                mr_obj = json.loads(body)
                if isinstance(mr_obj, dict):
                    raw_items.append(mr_obj)
        else:
            url = f"{base_url}/api/v4/projects/{proj_enc}/merge_requests?state={state_filter}&per_page=20"
            status, body, _ = self._fetch(url, gl_hdrs, 15.0)
            if not (200 <= status < 300):
                raise RuntimeError(f"GitLab MRs HTTP {status}: {body[:160]}")
            parsed = json.loads(body)
            if not isinstance(parsed, list):
                raise RuntimeError("Unexpected GitLab MRs payload")
            raw_items = parsed

        current: dict[str, dict[str, Any]] = {}
        for mr in raw_items:
            iid = str(mr["iid"])
            current[iid] = {
                "title": str(mr.get("title") or ""),
                "author": str((mr.get("author") or {}).get("username") or ""),
                "state": str(mr.get("state") or "opened"),
                "draft": bool(mr.get("draft") or mr.get("work_in_progress")),
                "sha": str(mr.get("sha") or "")[:10],
                "notes": int(mr.get("user_notes_count") or 0),
                "updated_at": str(mr.get("updated_at") or ""),
                "url": str(mr.get("web_url") or ""),
            }
        if prev is None:
            return {"mrs": current}, []

        events: list[dict[str, Any]] = []
        for iid, info in current.items():
            old = prev.get(iid)
            if old is None:
                events.append({
                    "dedup_key": f"glmr:{iid}:open:{info['sha']}",
                    "title": f"[GitLab {project}] 新 MR !{iid} ({info['author']})",
                    "summary": info["title"],
                    "url": info["url"],
                    "payload": {"source_kind": "gitlab_mrs", "project": project, "iid": int(iid), **info},
                })
            elif (
                old.get("sha") != info["sha"]
                or old.get("draft") != info["draft"]
                or int(old.get("notes", 0)) < info["notes"]
                or (old.get("state") and info.get("state") and old.get("state") != info.get("state"))
            ):
                parts = []
                if old.get("state") and info.get("state") and old.get("state") != info.get("state"):
                    parts.append(f"状态 {old.get('state')}→{info.get('state')}")
                if old.get("sha") != info["sha"]:
                    parts.append(f"新提交 {info['sha']}")
                if old.get("draft") and not info["draft"]:
                    parts.append("转为 Ready")
                if info["notes"] > int(old.get("notes", 0)):
                    parts.append(f"评论 {old.get('notes', 0)}→{info['notes']}")
                events.append({
                    "dedup_key": f"glmr:{iid}:upd:{info.get('state')}:{info['sha']}:{info['draft']}:{info['notes']}",
                    "title": f"[GitLab {project}] MR !{iid} 更新",
                    "summary": f"{info['title']}（{'；'.join(parts) or '有更新'}）",
                    "url": info["url"],
                    "payload": {"source_kind": "gitlab_mrs", "project": project, "iid": int(iid), **info},
                })
        return {"mrs": current}, events

    def _scan_gitlab_issues(self, rule: dict[str, Any]) -> tuple[dict[str, Any], list[dict[str, Any]]]:
        cfg = rule["config"]
        project = str(cfg.get("project") or "").strip()
        if not project:
            raise ValueError("gitlab_issues requires config.project")
        base_url = str(cfg.get("base_url") or "https://gitlab.com").rstrip("/")
        state_filter = str(cfg.get("state") or "opened").strip()
        labels = [str(lb).strip() for lb in (cfg.get("labels") or []) if str(lb).strip()]
        proj_enc = urllib.parse.quote(project, safe="")
        url = f"{base_url}/api/v4/projects/{proj_enc}/issues?state={state_filter}&per_page=20"
        if labels:
            url += "&labels=" + urllib.parse.quote(",".join(labels))
        status, body, _ = self._fetch(url, self._gitlab_headers(cfg), 15.0)
        if not (200 <= status < 300):
            raise RuntimeError(f"GitLab Issues HTTP {status}: {body[:160]}")
        raw_items = json.loads(body)
        if not isinstance(raw_items, list):
            raise RuntimeError("Unexpected GitLab Issues payload")

        current: dict[str, dict[str, Any]] = {}
        for it in raw_items:
            iid = str(it["iid"])
            current[iid] = {
                "title": str(it.get("title") or ""),
                "labels": sorted(str(x) for x in (it.get("labels") or [])),
                "notes": int(it.get("user_notes_count") or 0),
                "updated_at": str(it.get("updated_at") or ""),
                "url": str(it.get("web_url") or ""),
            }
        prev = (rule.get("state") or {}).get("issues") if isinstance(rule.get("state"), dict) else None
        if prev is None:
            return {"issues": current}, []

        events: list[dict[str, Any]] = []
        for iid, info in current.items():
            old = prev.get(iid)
            if old is None:
                events.append({
                    "dedup_key": f"glissue:{iid}:new:{info['updated_at']}",
                    "title": f"[GitLab {project}] 新 Issue #{iid}",
                    "summary": info["title"],
                    "url": info["url"],
                    "payload": {"source_kind": "gitlab_issues", "project": project, "iid": int(iid), **info},
                })
            elif old.get("labels") != info["labels"] or int(old.get("notes", 0)) < info["notes"]:
                parts = []
                if old.get("labels") != info["labels"]:
                    parts.append(f"标签: {', '.join(info['labels']) or '无'}")
                if info["notes"] > int(old.get("notes", 0)):
                    parts.append(f"评论 {old.get('notes', 0)}→{info['notes']}")
                events.append({
                    "dedup_key": f"glissue:{iid}:upd:{info['notes']}:{','.join(info['labels'])}",
                    "title": f"[GitLab {project}] Issue #{iid} 更新",
                    "summary": f"{info['title']}（{'；'.join(parts)}）",
                    "url": info["url"],
                    "payload": {"source_kind": "gitlab_issues", "project": project, "iid": int(iid), **info},
                })
        return {"issues": current}, events

    def _scan_script(self, rule: dict[str, Any]) -> tuple[dict[str, Any], list[dict[str, Any]]]:
        """Run an allowlisted probe script from <state_dir>/watchers/<script> (supports webchanges & auth_expired)."""
        cfg = rule["config"]
        if cfg.get("passive_ingest"):
            return (rule.get("state") or {}), []
        script_name = str(cfg.get("script") or "").strip()
        if not script_name or not re.fullmatch(r"[A-Za-z0-9._-]+", script_name) or script_name in (".", ".."):
            raise ValueError("script requires a safe filename in <state_dir>/watchers/ (no path separators)")
        watchers_dir = (self.store.state_dir / "watchers").resolve()
        target = (watchers_dir / script_name).resolve()
        if target.parent != watchers_dir or not target.is_file():
            raise FileNotFoundError(f"watcher script not found in allowlisted dir: {target}")

        timeout_s = max(5, min(120, int(cfg.get("timeout_s") or 30)))
        cmd = [sys.executable, str(target)] if target.suffix == ".py" else [str(target)]
        # Minimal allowlisted env: never leak bot tokens / API keys into external probe scripts
        safe_env_keys = {"PATH", "HOME", "LANG", "LC_ALL", "TZ", "HTTP_PROXY", "HTTPS_PROXY", "NO_PROXY", "http_proxy", "https_proxy", "no_proxy"}
        extra_pass = {str(k).strip() for k in (cfg.get("pass_env") or []) if str(k).strip()}
        env = {k: v for k, v in os.environ.items() if k in safe_env_keys or k in extra_pass}
        env["WAGTAIL_RULE_ID"] = rule["id"]
        env["WAGTAIL_RULE_CONFIG_JSON"] = json.dumps(cfg, ensure_ascii=False)
        proc = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, timeout=timeout_s, env=env, check=False)
        if proc.returncode != 0:
            raise RuntimeError(f"script {script_name} exited {proc.returncode}: {(proc.stderr or proc.stdout).strip()[:200]}")
        if len(proc.stdout.encode("utf-8")) > 1024 * 1024:
            raise RuntimeError(f"script {script_name} stdout exceeded 1 MiB limit")

        data = json.loads(proc.stdout.strip() or "{}")
        if not isinstance(data, dict):
            raise RuntimeError(f"script {script_name} must output a JSON object")

        prev = rule.get("state") if isinstance(rule.get("state"), dict) else None
        prev_ids = list((prev or {}).get("seen_ids") or [])

        if data.get("auth_expired"):
            day_tag = dt.datetime.now(ZoneInfo(self.tz_name)).strftime("%Y-%m-%d")
            msg = str(data.get("message") or f"{rule['name']} 登录态已过期，请刷新 Cookie/会话").strip()
            ev = {
                "dedup_key": f"auth_expired:{day_tag}",
                "title": f"🔑 [{rule['name']}] 登录态已过期",
                "summary": msg[:300],
                "url": str(data.get("url") or cfg.get("url") or "") or None,
                "payload": {"source_kind": "script", "auth_expired": True, "script": script_name},
            }
            return {"seen_ids": prev_ids, "auth_expired": True}, [ev]

        raw_items = data.get("items")
        if not isinstance(raw_items, list):
            raise RuntimeError(f"script {script_name} JSON missing 'items' list")
        items = [it for it in raw_items if isinstance(it, dict) and str(it.get("id") or "").strip()]
        seen_ids = [str(it["id"]).strip() for it in items]
        if prev is None or prev.get("seen_ids") is None:
            return {"seen_ids": seen_ids}, []

        prev_set = set(prev_ids)
        events: list[dict[str, Any]] = []
        for it in items:
            iid = str(it["id"]).strip()
            if iid in prev_set:
                continue
            title = str(it.get("title") or iid).strip()[:220]
            summary = str(it.get("summary") or title).strip()[:400]
            events.append({
                "dedup_key": f"script:{iid}",
                "title": f"[{rule['name']}] {title}",
                "summary": summary,
                "url": str(it.get("url") or cfg.get("url") or "") or None,
                "payload": {"source_kind": "script", "script": script_name, **it},
            })
        merged = list(dict.fromkeys([*seen_ids, *prev_ids]))[:300]
        return {"seen_ids": merged, "auth_expired": False}, events

    def _scan_aihot_resets(self, rule: dict[str, Any]) -> tuple[dict[str, Any], list[dict[str, Any]]]:
        """Monitor aihot.news quota reset announcements (antigravity/codex/claude/grok-bot)."""
        cfg = rule["config"]
        products = cfg.get("products")
        if not products:
            single = str(cfg.get("product") or "").strip()
            products = [single] if single else ["antigravity", "codex", "claude"]
        products = [str(p).strip().lower() for p in products if str(p).strip()]
        base_url = str(cfg.get("base_url") or "https://aihot.news").rstrip("/")

        prev = rule.get("state") if isinstance(rule.get("state"), dict) else None
        prev_seen = dict((prev or {}).get("seen") or {})
        prev_etags = dict((prev or {}).get("etags") or {})
        is_baseline = prev is None

        new_seen = dict(prev_seen)
        new_etags = dict(prev_etags)
        events: list[dict[str, Any]] = []

        for prod in products:
            url = f"{base_url}/api/v1/{prod}-resets/recent"
            hdrs: dict[str, str] = {}
            if prev_etags.get(prod):
                hdrs["If-None-Match"] = prev_etags[prod]
            status, body, resp_hdrs = self._fetch(url, hdrs, 15.0)
            if status == 304:
                continue
            if not (200 <= status < 300):
                raise RuntimeError(f"aihot {prod}-resets HTTP {status}: {body[:160]}")
            if resp_hdrs.get("etag"):
                new_etags[prod] = resp_hdrs["etag"]
            parsed = json.loads(body)
            ev_list = parsed.get("events") if isinstance(parsed, dict) else []
            if not isinstance(ev_list, list):
                continue
            for item in ev_list:
                if not isinstance(item, dict):
                    continue
                eid = str(item.get("id") or "").strip()
                if not eid:
                    continue
                ev_status = str(item.get("status") or "").strip()
                key = f"{prod}:{eid}"
                old_status = prev_seen.get(key)
                new_seen[key] = ev_status
                if is_baseline:
                    continue
                if old_status == ev_status:
                    continue
                title = str(item.get("title") or f"{prod} 额度重置更新").strip()
                pres = item.get("presentation") if isinstance(item.get("presentation"), dict) else {}
                audience = str(pres.get("audienceZh") or "").strip()
                products_zh = str(pres.get("productsZh") or "").strip()
                posts = item.get("posts") if isinstance(item.get("posts"), list) else []
                first_text = str((posts[0] or {}).get("text") or "").strip() if posts else ""
                summary_parts = [p for p in (first_text, f"对象：{audience}" if audience else "", f"产品：{products_zh}" if products_zh else "") if p]
                events.append(
                    {
                        "dedup_key": f"reset:{key}:{ev_status}",
                        "title": f"[额度重置/{prod}] {title}",
                        "summary": "；".join(summary_parts) or title,
                        "url": str(item.get("url") or f"{base_url}/{prod}-reset"),
                        "payload": {"product": prod, "event_id": eid, "status": ev_status},
                    }
                )

        # Keep recent 200 seen reset IDs
        if len(new_seen) > 200:
            new_seen = dict(list(new_seen.items())[-200:])
        return {"seen": new_seen, "etags": new_etags}, events

    def _scan_aihot_items(self, rule: dict[str, Any]) -> tuple[dict[str, Any], list[dict[str, Any]]]:
        """Monitor aihot.news selected items filtered by minimum score (for morning/midday/evening briefs)."""
        cfg = rule["config"]
        base_url = str(cfg.get("base_url") or "https://aihot.news").rstrip("/")
        min_score = int(cfg.get("min_score") if cfg.get("min_score") is not None else 78)
        limit = max(5, min(50, int(cfg.get("limit") or 30)))
        category = str(cfg.get("category") or "").strip()

        url = f"{base_url}/api/v1/items?limit={limit}"
        if category:
            url += f"&category={category}"

        prev = rule.get("state") if isinstance(rule.get("state"), dict) else None
        hdrs: dict[str, str] = {}
        if prev and prev.get("etag"):
            hdrs["If-None-Match"] = str(prev["etag"])

        status, body, resp_hdrs = self._fetch(url, hdrs, 15.0)
        if status == 304 and prev is not None:
            return prev, []
        if not (200 <= status < 300):
            raise RuntimeError(f"aihot items HTTP {status}: {body[:160]}")

        parsed = json.loads(body)
        items = parsed.get("items") if isinstance(parsed, dict) else []
        if not isinstance(items, list):
            raise RuntimeError("Unexpected aihot items payload")

        seen_ids = [str(it.get("id") or "") for it in items if isinstance(it, dict) and it.get("id")]
        new_etag = resp_hdrs.get("etag") or (prev.get("etag") if prev else None)
        if prev is None:
            return {"seen_ids": seen_ids, "etag": new_etag}, []

        prev_set = set(prev.get("seen_ids") or [])
        events: list[dict[str, Any]] = []
        for it in items:
            if not isinstance(it, dict):
                continue
            iid = str(it.get("id") or "").strip()
            if not iid or iid in prev_set:
                continue
            score = int(it.get("score") or 0)
            if score < min_score:
                continue
            title = str(it.get("title") or "").strip()
            reason = str(it.get("reason") or it.get("summary") or "").strip()
            links = it.get("links") if isinstance(it.get("links"), dict) else {}
            item_url = str(links.get("original") or links.get("aihot") or "")
            events.append(
                {
                    "dedup_key": f"aihot:{iid}",
                    "title": f"[{score}] {title}",
                    "summary": reason[:200] or title,
                    "url": item_url or None,
                    "payload": {
                        "source_kind": "aihot_items",
                        "item_id": iid,
                        "score": score,
                        "category": str(it.get("category") or ""),
                        "publishedAt": str(it.get("publishedAt") or ""),
                    },
                }
            )

        merged_ids = list(dict.fromkeys([*seen_ids, *(prev.get("seen_ids") or [])]))[:300]
        return {"seen_ids": merged_ids, "etag": new_etag}, events

    def run_rule(
        self,
        rule: dict[str, Any],
        *,
        now_ts: float | None = None,
        now_dt: dt.datetime | None = None,
    ) -> dict[str, Any]:
        rule_id = rule["id"]
        with self._get_rule_lock(rule_id):
            fresh = self.store.get_rule(rule_id)
            if fresh is not None:
                rule = fresh
            ts = _now_ts() if now_ts is None else now_ts
            kind = rule["kind"]
            try:
                if kind == "github_issues":
                    new_state, raw_events = self._scan_github_issues(rule)
                elif kind == "github_prs":
                    new_state, raw_events = self._scan_github_prs(rule)
                elif kind == "github_commits":
                    new_state, raw_events = self._scan_github_commits(rule)
                elif kind == "cluster_workers":
                    new_state, raw_events = self._scan_cluster_workers(rule)
                elif kind == "rss":
                    new_state, raw_events = self._scan_rss(rule)
                elif kind == "webpage":
                    new_state, raw_events = self._scan_webpage(rule)
                elif kind == "aihot_resets":
                    new_state, raw_events = self._scan_aihot_resets(rule)
                elif kind == "aihot_items":
                    new_state, raw_events = self._scan_aihot_items(rule)
                elif kind == "lore_list":
                    new_state, raw_events = self._scan_lore_list(rule)
                elif kind == "gitlab_mrs":
                    new_state, raw_events = self._scan_gitlab_mrs(rule)
                elif kind == "gitlab_issues":
                    new_state, raw_events = self._scan_gitlab_issues(rule)
                elif kind == "script":
                    new_state, raw_events = self._scan_script(rule)
                else:
                    raise ValueError(f"unsupported watcher kind: {kind!r}")
            except Exception as exc:
                self.store.update_rule_scan(rule["id"], state=None, checked_at=ts, error=str(exc))
                return {"rule_id": rule["id"], "ok": False, "error": str(exc), "immediate": [], "queued": []}

            quiet = is_quiet_hours(now_dt, tz_name=self.tz_name, quiet_start=self.quiet_start, quiet_end=self.quiet_end)
            last_alerted = float(rule["last_alerted_at"] or 0.0)
            in_cooldown = last_alerted > 0.0 and (ts - last_alerted) < int(rule["cooldown_s"])
            prio = rule["priority"]

            immediate: list[dict[str, Any]] = []
            queued: list[dict[str, Any]] = []
            alerted_ts: float | None = None

            for ev in raw_events:
                if prio == "digest_only":
                    dstatus = "queued_digest"
                elif prio == "urgent":
                    dstatus = "pending_immediate"
                else:
                    dstatus = "queued_digest" if (quiet or in_cooldown) else "pending_immediate"

                saved = self.store.record_event(
                    rule_id=rule["id"],
                    dedup_key=ev["dedup_key"],
                    priority=prio,
                    title=ev["title"],
                    summary=ev["summary"],
                    url=ev.get("url"),
                    payload=ev.get("payload") or {},
                    delivery_status=dstatus,
                )
                if saved is None:
                    continue
                if dstatus == "pending_immediate":
                    immediate.append(saved)
                    alerted_ts = ts
                else:
                    queued.append(saved)

            self.store.update_rule_scan(rule["id"], state=new_state, checked_at=ts, alerted_at=alerted_ts)
            return {
                "rule_id": rule["id"],
                "ok": True,
                "baseline_initialized": rule.get("state") is None,
                "immediate": immediate,
                "queued": queued,
            }

    def poll_due(
        self,
        *,
        force: bool = False,
        rule_id: str | None = None,
        now_ts: float | None = None,
        now_dt: dt.datetime | None = None,
    ) -> dict[str, Any]:
        ts = _now_ts() if now_ts is None else now_ts
        if rule_id:
            rule = self.store.get_rule(rule_id)
            if rule is None:
                raise KeyError(f"watch rule not found: {rule_id}")
            rules = [rule]
        else:
            rules = self.store.list_rules(enabled_only=True)

        results: list[dict[str, Any]] = []
        immediate_all: list[dict[str, Any]] = []
        queued_all: list[dict[str, Any]] = []

        for rule in rules:
            last_checked = float(rule["last_checked_at"] or 0.0)
            if not force and last_checked > 0 and (ts - last_checked) < int(rule["interval_s"]):
                continue
            res = self.run_rule(rule, now_ts=ts, now_dt=now_dt)
            results.append(res)
            immediate_all.extend(res.get("immediate") or [])
            queued_all.extend(res.get("queued") or [])

        return {
            "checked": len(results),
            "results": results,
            "immediate": immediate_all,
            "queued": queued_all,
        }

    def format_immediate_alert(self, events: list[dict[str, Any]]) -> str:
        if not events:
            return ""
        lines = ["**Wagtail 雷达动态**"]
        for ev in events:
            tag = "🔴" if ev["priority"] == "urgent" else "🔔"
            line = f"{tag} **{ev['title']}**\n{ev['summary']}"
            if ev.get("url"):
                line += f"\n{ev['url']}"
            lines.append(line)
        return "\n\n".join(lines)

    _BOT_LOOP_AUTHORS = frozenset({"qbot-worker", "qbot-worker[bot]", "dot-workerr", "dot-workerr[bot]"})

    def plan_auto_dispatches(
        self,
        events: list[dict[str, Any]],
        *,
        now_dt: dt.datetime | None = None,
    ) -> list[dict[str, Any]]:
        """Evaluate captured events against each rule's optional `auto_dispatch` hook with idempotency & daily cap."""
        if not events:
            return []
        tz = ZoneInfo(self.tz_name)
        today = (now_dt.astimezone(tz) if now_dt is not None else dt.datetime.now(tz)).strftime("%Y-%m-%d")
        plans: list[dict[str, Any]] = []
        rule_cache: dict[str, dict[str, Any] | None] = {}
        day_counts: dict[str, int] = {}

        for ev in events:
            rid = str(ev.get("rule_id") or "")
            if not rid:
                continue
            if rid not in rule_cache:
                rule_cache[rid] = self.store.get_rule(rid)
            rule = rule_cache[rid]
            if not rule:
                continue
            ad = (rule.get("config") or {}).get("auto_dispatch")
            if not isinstance(ad, dict) or not ad.get("workers"):
                continue

            payload = ev.get("payload") if isinstance(ev.get("payload"), dict) else {}
            ev_type = str(payload.get("event_type") or payload.get("source_kind") or "event")
            # Hard loop guard: never auto-dispatch on review/comment chatter
            if ev_type in ("pr_review", "pr_comment", "pr_open_draft"):
                continue
            on_events = [str(x) for x in (ad.get("on_events") or ["pr_open", "pr_ready", "pr_review_cmd"])]
            if on_events and ev_type not in on_events:
                continue

            author = str(payload.get("author") or "").lower()
            if author in self._BOT_LOOP_AUTHORS and not ad.get("allow_bot_prs"):
                continue

            configured_workers = [str(w).strip().lower() for w in (ad.get("workers") or []) if str(w).strip().lower() in ("qbot", "dot")]
            if ev_type == "pr_review_cmd" and payload.get("requested_workers"):
                req_set = {str(w).lower() for w in payload["requested_workers"]}
                target_workers = [w for w in configured_workers if w in req_set]
            else:
                target_workers = configured_workers
            if not target_workers:
                continue

            raw_mode = ad.get("mode")
            if raw_mode is None or not str(raw_mode).strip():
                mode = "auto"
            else:
                mode = str(raw_mode).strip().lower()
                if mode not in ("auto", "confirm"):
                    # Fail closed on unrecognized mode typo (never silently escalate to immediate auto dispatch)
                    mode = "confirm"
            max_daily = max(1, int(ad.get("max_daily") or 4))
            day_key = f"auto_disp_day:{rid}:{today}"
            if day_key not in day_counts:
                try:
                    day_counts[day_key] = int(self.store.get_meta(day_key, "0") or "0")
                except ValueError:
                    day_counts[day_key] = 0

            repo = str(payload.get("repo") or (rule.get("config") or {}).get("repo") or "").strip()
            pr_num = payload.get("pr_number")
            head_sha = str(payload.get("head_sha") or "")
            if pr_num is None or not repo:
                continue

            dedup_scope = f"cmd:{payload.get('comment_id')}" if ev_type == "pr_review_cmd" else f"pr:{pr_num}:{head_sha}"
            eligible_workers: list[str] = []
            for w in target_workers:
                dmeta = f"auto_disp:{rid}:{dedup_scope}:{w}"
                if self.store.get_meta(dmeta, ""):
                    continue
                eligible_workers.append(w)
            if not eligible_workers:
                continue
            if day_counts[day_key] >= max_daily:
                continue
            day_counts[day_key] += 1

            is_incremental = ev_type == "pr_review_cmd"
            review_round = "incremental" if is_incremental else "initial"
            trigger_comment_id = payload.get("comment_id") if is_incremental else None
            trigger_desc = "显式 /review 复审指令" if is_incremental else ("PR 转为 Ready" if ev_type == "pr_ready" else "新 PR 开启")
            if is_incremental:
                disp_msg = (
                    f"由 Wagtail Watcher 自动触发（{trigger_desc}）：请按 Worker Bus v4 增量复审 {repo} PR #{int(pr_num)}"
                    f"（HEAD {head_sha or 'latest'}）。请给 /review 评论点 👀 或删旧重建 PR 👀 静默 ACK（勿发文字 ACK 评论）；"
                    "仅用测试/探针核验上轮 P0/P1 是否已修复，并只检查新增 commit diff 是否引入新回归；"
                    "统一以 COMMENT 提交 Review（禁用 REQUEST_CHANGES），行级仅挂已复现的 P0/P1（<=4 条），"
                    "严禁将 PR 描述中的 Known trade-offs 或已关联 Issue 项翻旧账升级。"
                )
            else:
                disp_msg = (
                    f"由 Wagtail Watcher 自动触发（{trigger_desc}）：请按 Worker Bus v4 首轮盲审 {repo} PR #{int(pr_num)}"
                    f"（HEAD {head_sha or 'latest'}）。请点 PR 👀 静默 ACK（勿发文字 ACK 评论）；"
                    "本地运行测试与复现探针完成 5 维核查，统一以 COMMENT 提交 Review（禁用 REQUEST_CHANGES），"
                    "仅将本地实测复现的 P0/P1 挂行级评论（<=4 条，P2 折叠在摘要 <=3 条或省略），严格尊重 Known trade-offs。"
                )
            plans.append({
                "rule_id": rid,
                "mode": mode,
                "repo": repo,
                "pr_number": int(pr_num),
                "head_sha": head_sha,
                "event_type": ev_type,
                "review_round": review_round,
                "trigger_comment_id": trigger_comment_id,
                "trigger_desc": trigger_desc,
                "workers": eligible_workers,
                "dedup_scope": dedup_scope,
                "day_meta_key": day_key,
                "day_count_next": day_counts[day_key],
                "message": disp_msg,
            })
        return plans

    def due_brief_slots(self, now_dt: dt.datetime | None = None) -> list[tuple[str, str]]:
        """Return at most the latest due (slot_name, YYYY-MM-DD) within grace window, respecting quiet hours."""
        tz = ZoneInfo(self.tz_name)
        cur = now_dt.astimezone(tz) if now_dt is not None else dt.datetime.now(tz)
        if is_quiet_hours(cur, tz_name=self.tz_name, quiet_start=self.quiet_start, quiet_end=self.quiet_end):
            return []
        today = cur.strftime("%Y-%m-%d")
        cur_min = cur.hour * 60 + cur.minute
        slots: list[tuple[str, str | None, str]] = [
            ("morning", self.brief_time, "last_morning_brief_date"),
            ("midday", self.midday_time, "last_midday_brief_date"),
            ("evening", self.evening_time, "last_evening_brief_date"),
        ]
        in_window: list[tuple[str, str]] = []
        for slot_name, hhmm, meta_key in slots:
            if not hhmm:
                continue
            if self.store.get_meta(meta_key, "") == today:
                continue
            sh, sm = _parse_hhmm(hhmm)
            delay_min = cur_min - (sh * 60 + sm)
            if delay_min < 0:
                continue
            if delay_min > self.brief_grace_minutes:
                # Stale missed slot after restart/downtime: mark skipped so it never bursts later.
                self.store.set_meta(meta_key, today)
                continue
            in_window.append((slot_name, today))
        # Only return the latest due slot in window to avoid multi-brief bursts.
        return in_window[-1:] if in_window else []

    def mark_brief_sent(self, slot: str, date_str: str) -> None:
        self.store.set_meta(f"last_{slot}_brief_date", date_str)

    def should_send_morning_brief(self, now_dt: dt.datetime | None = None) -> tuple[bool, str]:
        tz = ZoneInfo(self.tz_name)
        cur = now_dt.astimezone(tz) if now_dt is not None else dt.datetime.now(tz)
        today = cur.strftime("%Y-%m-%d")
        due = self.due_brief_slots(now_dt=cur)
        return any(s == "morning" for s, _ in due), today

    def build_brief(
        self,
        slot: str = "morning",
        *,
        now_dt: dt.datetime | None = None,
        calendar_summary: str | None = None,
    ) -> tuple[str | None, list[str]]:
        """Build a brief for 'morning' (always sends) or 'midday'/'evening' (silent None when empty)."""
        if slot == "morning":
            return self.build_morning_brief(now_dt=now_dt, calendar_summary=calendar_summary)

        tz = ZoneInfo(self.tz_name)
        cur = now_dt.astimezone(tz) if now_dt is not None else dt.datetime.now(tz)
        weekday_cn = ("周一", "周二", "周三", "周四", "周五", "周六", "周日")[cur.weekday()]
        date_str = f"{cur.strftime('%Y-%m-%d')} {weekday_cn}"
        slot_label = "午报" if slot == "midday" else "晚报"
        slot_time = self.midday_time if slot == "midday" else self.evening_time

        queued = self.store.list_events(status="queued_digest", limit=50)
        selected: list[dict[str, Any]] = []
        aihot_kept: list[dict[str, Any]] = []
        other_kept: list[dict[str, Any]] = []

        for ev in reversed(queued):
            payload = ev.get("payload") if isinstance(ev.get("payload"), dict) else {}
            if payload.get("source_kind") == "aihot_items":
                if int(payload.get("score") or 0) >= self.midday_min_score:
                    aihot_kept.append(ev)
            else:
                other_kept.append(ev)

        aihot_kept.sort(key=lambda e: -int((e.get("payload") or {}).get("score") or 0))
        aihot_top = aihot_kept[:3]
        selected = [*other_kept, *aihot_top]
        if not selected:
            return None, []

        lines = [f"**Wagtail {slot_label}（{date_str} {slot_time or ''}）**".strip()]
        if other_kept:
            o_lines = []
            for ev in other_kept:
                item = f"- **{ev['title']}**：{ev['summary']}"
                if ev.get("url"):
                    item += f" ({ev['url']})"
                o_lines.append(item)
            lines.append("**动态提醒**\n" + "\n".join(o_lines))
        if aihot_top:
            a_lines = []
            for ev in aihot_top:
                item = f"- **{ev['title']}**：{ev['summary']}"
                if ev.get("url"):
                    item += f" ({ev['url']})"
                a_lines.append(item)
            lines.append(f"**高分精选（score ≥ {self.midday_min_score}）**\n" + "\n".join(a_lines))

        return "\n\n".join(lines), [ev["id"] for ev in selected]

    def build_morning_brief(
        self,
        *,
        now_dt: dt.datetime | None = None,
        calendar_summary: str | None = None,
    ) -> tuple[str, list[str]]:
        tz = ZoneInfo(self.tz_name)
        cur = now_dt.astimezone(tz) if now_dt is not None else dt.datetime.now(tz)
        weekday_cn = ("周一", "周二", "周三", "周四", "周五", "周六", "周日")[cur.weekday()]
        date_str = f"{cur.strftime('%Y-%m-%d')} {weekday_cn}"
        queued = self.store.list_events(status="queued_digest", limit=50)
        aihot_evs = [ev for ev in queued if (ev.get("payload") or {}).get("source_kind") == "aihot_items"]
        other_evs = [ev for ev in queued if (ev.get("payload") or {}).get("source_kind") != "aihot_items"]
        aihot_evs.sort(key=lambda e: -int((e.get("payload") or {}).get("score") or 0))
        aihot_shown = aihot_evs[:5]
        # Mark all queued items as consumed by the morning brief so stale low-score items don't pile up
        event_ids = [ev["id"] for ev in queued]

        sections = [f"**Wagtail 早报（{date_str} {self.brief_time}）**"]

        if calendar_summary:
            sections.append(f"**今日日程**\n{calendar_summary.strip()}")

        if other_evs:
            ev_lines = []
            for ev in reversed(other_evs):
                item = f"- **{ev['title']}**：{ev['summary']}"
                if ev.get("url"):
                    item += f" ({ev['url']})"
                ev_lines.append(item)
            sections.append("**雷达汇总**\n" + "\n".join(ev_lines))
        else:
            sections.append("**雷达汇总**\n- 昨夜至今无新增待处理动态。")

        if aihot_shown:
            a_lines = []
            for ev in aihot_shown:
                item = f"- **{ev['title']}**：{ev['summary']}"
                if ev.get("url"):
                    item += f" ({ev['url']})"
                a_lines.append(item)
            sections.append("**AI 精选**\n" + "\n".join(a_lines))

        if self.core_store is not None:
            try:
                idx = self.core_store.context_index()
                raw_sessions = idx.get("sessions") if "sessions" in idx else idx.get("logical_sessions")
                active_sessions = [
                    s for s in (raw_sessions or []) if s.get("status") == "active"
                ]
                if active_sessions:
                    s_lines = [
                        f"- `{s.get('session_id') or s.get('slug', '')}`"
                        + (f" (`{s['project_slug']}`)" if s.get("project_slug") else "")
                        + f"：{s.get('title', '')}（阶段：{s.get('current_phase') or '未标注'}）"
                        for s in active_sessions[:6]
                    ]
                    sections.append("**进行中的项目会话**\n" + "\n".join(s_lines))
            except Exception:
                pass

        if self.hub is not None:
            try:
                workers = self.hub.list_workers()
                online = [w["worker_id"] for w in workers if isinstance(w, dict) and w.get("online")]
                offline = [w["worker_id"] for w in workers if isinstance(w, dict) and not w.get("online")]
                sections.append(
                    f"**集群状态**\n- 在线（{len(online)}）：{', '.join(online) or '无'}\n- 离线（{len(offline)}）：{', '.join(offline) or '无'}"
                )
            except Exception:
                pass

        return "\n\n".join(sections), event_ids
