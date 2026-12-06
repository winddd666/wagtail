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
import hashlib
from html.parser import HTMLParser
import json
import os
import pathlib
import re
import sqlite3
import threading
import time
import urllib.error
import urllib.request
import uuid
import xml.etree.ElementTree as ET
from typing import Any, Callable
from zoneinfo import ZoneInfo

VALID_KINDS = ("github_issues", "github_prs", "cluster_workers", "rss", "webpage")
VALID_PRIORITIES = ("urgent", "normal", "digest_only")
DEFAULT_TZ = "Asia/Shanghai"
DEFAULT_QUIET_START = "23:30"
DEFAULT_QUIET_END = "08:00"
DEFAULT_BRIEF_TIME = "09:00"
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


def _default_http_get(url: str, headers: dict[str, str] | None = None, timeout_s: float = 15.0) -> tuple[int, str]:
    hdrs = {"User-Agent": "wagtail-watcher/1.0"}
    if headers:
        hdrs.update(headers)
    req = urllib.request.Request(url, headers=hdrs, method="GET")
    try:
        with urllib.request.urlopen(req, timeout=timeout_s) as resp:
            return int(resp.status), resp.read().decode("utf-8", errors="replace")
    except urllib.error.HTTPError as exc:
        return int(exc.code), exc.read().decode("utf-8", errors="replace")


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
        now_iso = _iso_utc()
        cfg_json = json.dumps(config, ensure_ascii=False, separators=(",", ":"))
        with self._lock:
            existing = self._conn.execute("SELECT id, config_json FROM watch_rules WHERE id = ?", (rid,)).fetchone()
            if existing is None:
                self._conn.execute(
                    """
                    INSERT INTO watch_rules
                    (id, kind, name, config_json, interval_s, cooldown_s, priority, enabled, created_at, updated_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (rid, kind, name.strip() or rid, cfg_json, interval_val, cooldown_val, priority, int(enabled), now_iso, now_iso),
                )
            else:
                # Reset baseline if config changed meaningfully
                reset_state = existing["config_json"] != cfg_json
                if reset_state:
                    self._conn.execute(
                        """
                        UPDATE watch_rules
                        SET kind=?, name=?, config_json=?, interval_s=?, cooldown_s=?, priority=?, enabled=?,
                            state_json=NULL, last_error=NULL, consecutive_errors=0, updated_at=?
                        WHERE id=?
                        """,
                        (kind, name.strip() or rid, cfg_json, interval_val, cooldown_val, priority, int(enabled), now_iso, rid),
                    )
                else:
                    self._conn.execute(
                        """
                        UPDATE watch_rules
                        SET kind=?, name=?, interval_s=?, cooldown_s=?, priority=?, enabled=?, updated_at=?
                        WHERE id=?
                        """,
                        (kind, name.strip() or rid, interval_val, cooldown_val, priority, int(enabled), now_iso, rid),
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
    ):
        self.store = store
        self.hub = hub
        self.core_store = core_store
        self._http_get = http_get or _default_http_get
        self.tz_name = tz_name
        self.quiet_start = quiet_start
        self.quiet_end = quiet_end
        self.brief_time = brief_time

    def _github_headers(self, cfg: dict[str, Any]) -> dict[str, str]:
        hdrs = {
            "Accept": "application/vnd.github+json",
            "X-GitHub-Api-Version": "2022-11-28",
        }
        token_env = str(cfg.get("token_env") or "GITHUB_TOKEN").strip()
        tok = os.environ.get(token_env, "").strip()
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

        url = f"https://api.github.com/repos/{repo}/issues?state={state_filter}&per_page=30"
        status, body = self._http_get(url, self._github_headers(cfg), 15.0)
        if not (200 <= status < 300):
            raise RuntimeError(f"GitHub issues HTTP {status}: {body[:160]}")
        raw_items = json.loads(body)
        if not isinstance(raw_items, list):
            raise RuntimeError("Unexpected GitHub issues payload")

        current: dict[str, dict[str, Any]] = {}
        for item in raw_items:
            if "pull_request" in item:
                continue
            num = str(item["number"])
            labels = sorted(str(lb.get("name") or "") for lb in (item.get("labels") or []) if isinstance(lb, dict))
            if watch_labels and not any(lb in labels for lb in watch_labels):
                continue
            current[num] = {
                "title": str(item.get("title") or ""),
                "labels": labels,
                "comments": int(item.get("comments") or 0),
                "updated_at": str(item.get("updated_at") or ""),
                "url": str(item.get("html_url") or ""),
            }

        prev = (rule.get("state") or {}).get("items") if isinstance(rule.get("state"), dict) else None
        if prev is None:
            return {"items": current}, []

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
            elif old.get("labels") != info["labels"] or int(old.get("comments", 0)) < info["comments"]:
                added = [lb for lb in info["labels"] if lb not in (old.get("labels") or [])]
                change_parts = []
                if added:
                    change_parts.append(f"新增标签: {', '.join(added)}")
                if info["comments"] > int(old.get("comments", 0)):
                    change_parts.append(f"评论 {old.get('comments', 0)}→{info['comments']}")
                events.append(
                    {
                        "dedup_key": f"issue:{num}:upd:{info['updated_at']}:{info['comments']}:{','.join(info['labels'])}",
                        "title": f"[{repo}] Issue #{num} 状态更新",
                        "summary": f"{info['title']}（{'；'.join(change_parts) or '有更新'}）",
                        "url": info["url"],
                        "payload": {"repo": repo, "issue_number": int(num), **info},
                    }
                )
        return {"items": current}, events

    def _scan_github_prs(
        self, rule: dict[str, Any]
    ) -> tuple[dict[str, Any], list[dict[str, Any]]]:
        cfg = rule["config"]
        repo = str(cfg.get("repo") or "").strip()
        if "/" not in repo:
            raise ValueError("github_prs requires config.repo='owner/repo'")
        state_filter = str(cfg.get("state") or "open").strip()
        url = f"https://api.github.com/repos/{repo}/pulls?state={state_filter}&per_page=20"
        status, body = self._http_get(url, self._github_headers(cfg), 15.0)
        if not (200 <= status < 300):
            raise RuntimeError(f"GitHub PRs HTTP {status}: {body[:160]}")
        raw_items = json.loads(body)
        if not isinstance(raw_items, list):
            raise RuntimeError("Unexpected GitHub PRs payload")

        current: dict[str, dict[str, Any]] = {}
        for pr in raw_items:
            num = str(pr["number"])
            current[num] = {
                "title": str(pr.get("title") or ""),
                "author": str((pr.get("user") or {}).get("login") or ""),
                "draft": bool(pr.get("draft")),
                "head_sha": str((pr.get("head") or {}).get("sha") or "")[:10],
                "updated_at": str(pr.get("updated_at") or ""),
                "url": str(pr.get("html_url") or ""),
            }

        prev = (rule.get("state") or {}).get("prs") if isinstance(rule.get("state"), dict) else None
        if prev is None:
            return {"prs": current}, []

        events: list[dict[str, Any]] = []
        for num, info in current.items():
            old = prev.get(num)
            if old is None:
                events.append(
                    {
                        "dedup_key": f"pr:{num}:open:{info['head_sha']}",
                        "title": f"[{repo}] 新 PR #{num} ({info['author']})",
                        "summary": info["title"],
                        "url": info["url"],
                        "payload": {"repo": repo, "pr_number": int(num), **info},
                    }
                )
            elif old.get("head_sha") != info["head_sha"] or old.get("draft") != info["draft"]:
                note = "转为 Ready" if (old.get("draft") and not info["draft"]) else f"新提交 {info['head_sha']}"
                events.append(
                    {
                        "dedup_key": f"pr:{num}:upd:{info['head_sha']}:{info['draft']}",
                        "title": f"[{repo}] PR #{num} 更新",
                        "summary": f"{info['title']}（{note}）",
                        "url": info["url"],
                        "payload": {"repo": repo, "pr_number": int(num), **info},
                    }
                )
        return {"prs": current}, events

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
        if prev is None:
            return {"workers": current}, []

        events: list[dict[str, Any]] = []
        all_ids = sorted(set(prev.keys()) | set(current.keys()))
        for wid in all_ids:
            old = prev.get(wid) or {}
            cur = current.get(wid) or {"online": False, "active_jobs": []}
            old_online = bool(old.get("online"))
            cur_online = bool(cur.get("online"))
            if old and old_online != cur_online:
                state_word = "恢复上线" if cur_online else "离线"
                events.append(
                    {
                        "dedup_key": f"worker:{wid}:online:{cur_online}:{int(_now_ts() // 300)}",
                        "title": f"[集群] 节点 {wid} {state_word}",
                        "summary": f"worker={wid} online={old_online}→{cur_online}",
                        "url": None,
                        "payload": {"worker_id": wid, "online": cur_online},
                    }
                )
            old_jobs = set(old.get("active_jobs") or [])
            cur_jobs = set(cur.get("active_jobs") or [])
            finished = sorted(old_jobs - cur_jobs)
            for jid in finished:
                events.append(
                    {
                        "dedup_key": f"worker:{wid}:job_done:{jid}",
                        "title": f"[集群] {wid} 后台任务结束",
                        "summary": f"任务 {jid} 已从 active_jobs 结束（可用 remote_job_status 查终态）",
                        "url": None,
                        "payload": {"worker_id": wid, "job_id": jid},
                    }
                )
        return {"workers": current}, events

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
        status, body = self._http_get(url, None, 15.0)
        if not (200 <= status < 300):
            raise RuntimeError(f"Webpage HTTP {status}: {body[:160]}")
        clean_text = denoise_html(body, strip_numbers=strip_numbers)
        digest = hashlib.sha256(clean_text.encode("utf-8")).hexdigest()[:16]
        excerpt = clean_text[:220]

        prev = rule.get("state") if isinstance(rule.get("state"), dict) else None
        if prev is None or not prev.get("sha256"):
            return {"sha256": digest, "excerpt": excerpt, "length": len(clean_text)}, []

        if prev.get("sha256") == digest:
            return prev, []

        event = {
            "dedup_key": f"web:{digest}",
            "title": f"[{rule['name']}] 网页正文变动",
            "summary": f"哈希 {prev.get('sha256')}→{digest}（{len(clean_text)} 字符）：{excerpt}",
            "url": url,
            "payload": {"old_sha256": prev.get("sha256"), "new_sha256": digest, "length": len(clean_text)},
        }
        return {"sha256": digest, "excerpt": excerpt, "length": len(clean_text)}, [event]

    def run_rule(
        self,
        rule: dict[str, Any],
        *,
        now_ts: float | None = None,
        now_dt: dt.datetime | None = None,
    ) -> dict[str, Any]:
        ts = _now_ts() if now_ts is None else now_ts
        kind = rule["kind"]
        try:
            if kind == "github_issues":
                new_state, raw_events = self._scan_github_issues(rule)
            elif kind == "github_prs":
                new_state, raw_events = self._scan_github_prs(rule)
            elif kind == "cluster_workers":
                new_state, raw_events = self._scan_cluster_workers(rule)
            elif kind == "rss":
                new_state, raw_events = self._scan_rss(rule)
            elif kind == "webpage":
                new_state, raw_events = self._scan_webpage(rule)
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

    def should_send_morning_brief(self, now_dt: dt.datetime | None = None) -> tuple[bool, str]:
        tz = ZoneInfo(self.tz_name)
        cur = now_dt.astimezone(tz) if now_dt is not None else dt.datetime.now(tz)
        today = cur.strftime("%Y-%m-%d")
        bh, bm = _parse_hhmm(self.brief_time)
        if (cur.hour * 60 + cur.minute) < (bh * 60 + bm):
            return False, today
        last_sent = self.store.get_meta("last_morning_brief_date", "")
        return last_sent != today, today

    def build_morning_brief(
        self,
        *,
        now_dt: dt.datetime | None = None,
        calendar_summary: str | None = None,
    ) -> tuple[str, list[str]]:
        tz = ZoneInfo(self.tz_name)
        cur = now_dt.astimezone(tz) if now_dt is not None else dt.datetime.now(tz)
        date_str = cur.strftime("%Y-%m-%d")
        queued = self.store.list_events(status="queued_digest", limit=30)
        event_ids = [ev["id"] for ev in queued]

        sections = [f"**Wagtail 早报（{date_str} {self.brief_time}）**"]

        if calendar_summary:
            sections.append(f"**今日日程**\n{calendar_summary.strip()}")

        if queued:
            ev_lines = []
            for ev in reversed(queued):
                item = f"- **{ev['title']}**：{ev['summary']}"
                if ev.get("url"):
                    item += f" ({ev['url']})"
                ev_lines.append(item)
            sections.append("**雷达汇总**\n" + "\n".join(ev_lines))
        else:
            sections.append("**雷达汇总**\n- 昨夜至今无新增待处理动态。")

        if self.core_store is not None:
            try:
                idx = self.core_store.context_index()
                active_sessions = [
                    s for s in (idx.get("logical_sessions") or []) if s.get("status") == "active"
                ]
                if active_sessions:
                    s_lines = [
                        f"- `{s['slug']}`：{s.get('title', '')}（阶段：{s.get('current_phase') or '未标注'}）"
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
