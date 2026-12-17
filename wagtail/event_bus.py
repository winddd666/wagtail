"""Unified EventBus & 0-LLM Trigger Filter Engine (Phase 3.2B).

Normalizes signals from four sources into a canonical event envelope:
    ``{event_id, topic, source, dedup_key, ts, payload}``

Standard topic families:
- ``watcher.<kind>``              (UnifiedWatcher state transitions)
- ``channel.<channel>.<type>``    (e.g. ``channel.weixin.attachment``)
- ``worker.<transition>``         (``worker.offline``, ``worker.reconnected``, ``worker.job_finished``)
- ``webhook.<source>``            (external collectors via ``POST /internal/watcher/ingest``)
"""
from __future__ import annotations

import hashlib
import json
import re
import time
from typing import Any, Callable
import uuid


def _extract_path(obj: Any, path_expr: str) -> tuple[bool, Any]:
    """Traverse a dotted path on nested dicts/lists. Returns ``(found, value)``."""
    cur = obj
    for part in (path_expr or "").split("."):
        part = part.strip()
        if not part:
            continue
        if isinstance(cur, dict) and part in cur:
            cur = cur[part]
        elif isinstance(cur, list) and part.isdigit() and int(part) < len(cur):
            cur = cur[int(part)]
        else:
            return False, None
    return True, cur


def make_event(
    topic: str,
    source: str,
    payload: dict | None = None,
    *,
    dedup_key: str | None = None,
    event_id: str | None = None,
    ts: float | None = None,
) -> dict:
    """Create a canonical EventBus envelope."""
    clean_topic = (topic or "").strip()
    if not clean_topic:
        raise ValueError("event topic must be non-empty")
    clean_source = (source or "unknown").strip()
    clean_payload = dict(payload or {})
    eff_ts = time.time() if ts is None else float(ts)
    if dedup_key and str(dedup_key).strip():
        dkey = str(dedup_key).strip()[:160]
    else:
        canon = json.dumps(
            {"topic": clean_topic, "source": clean_source, "payload": clean_payload},
            ensure_ascii=False,
            sort_keys=True,
            default=str,
        )
        dkey = f"{clean_topic}:{hashlib.sha256(canon.encode('utf-8')).hexdigest()[:20]}"
    return {
        "event_id": (event_id or "").strip() or f"evt-{uuid.uuid4().hex[:12]}",
        "topic": clean_topic,
        "source": clean_source,
        "dedup_key": dkey,
        "ts": eff_ts,
        "payload": clean_payload,
    }


def event_from_watcher(
    ev: dict,
    *,
    rule_kind: str | None = None,
    now_ts: float | None = None,
) -> dict:
    """Adapt a UnifiedWatcher event row into a ``watcher.<kind>`` EventBus envelope."""
    payload = dict(ev.get("payload") or {}) if isinstance(ev.get("payload"), dict) else {}
    kind = str(
        rule_kind
        or ev.get("kind")
        or ev.get("rule_kind")
        or payload.get("kind")
        or "generic"
    ).strip().lower()
    eid = str(ev.get("id") or ev.get("event_id") or "").strip()
    rule_id = str(ev.get("rule_id") or "").strip()
    ev_dedup = str(ev.get("dedup_key") or "").strip()
    merged = {
        **payload,
        "watcher_event_id": eid,
        "rule_id": rule_id,
        "kind": kind,
        "priority": ev.get("priority") or payload.get("priority") or "",
        "title": ev.get("title") or payload.get("title") or "",
        "summary": ev.get("summary") or payload.get("summary") or "",
        "url": ev.get("url") or payload.get("url") or "",
        "delivery_status": ev.get("delivery_status") or "",
    }
    if ev.get("score") is not None and "score" not in merged:
        merged["score"] = ev.get("score")
    return make_event(
        topic=f"watcher.{kind}",
        source=f"watcher:{rule_id or kind}",
        payload=merged,
        dedup_key=ev_dedup or eid or None,
        ts=now_ts,
    )


def event_from_channel_attachment(
    channel: str,
    *,
    filename: str,
    path: str,
    sender: str = "",
    mime_type: str = "",
    extra: dict | None = None,
    dedup_key: str | None = None,
    now_ts: float | None = None,
) -> dict:
    """Create a ``channel.<channel>.attachment`` EventBus envelope."""
    ch = (channel or "unknown").strip().lower()
    payload = {
        **(extra or {}),
        "channel": ch,
        "filename": filename,
        "path": path,
        "sender": sender,
        "mime_type": mime_type,
    }
    return make_event(
        topic=f"channel.{ch}.attachment",
        source=f"channel:{ch}",
        payload=payload,
        dedup_key=dedup_key,
        ts=now_ts,
    )


def event_from_worker(
    transition: str,
    worker_id: str,
    *,
    extra: dict | None = None,
    dedup_key: str | None = None,
    now_ts: float | None = None,
) -> dict:
    """Create a ``worker.<transition>`` EventBus envelope."""
    tr = (transition or "status").strip().lower()
    payload = {**(extra or {}), "worker_id": worker_id, "transition": tr}
    return make_event(
        topic=f"worker.{tr}",
        source=f"worker:{worker_id}",
        payload=payload,
        dedup_key=dedup_key,
        ts=now_ts,
    )


def event_from_webhook(
    source: str,
    payload: dict | None = None,
    *,
    dedup_key: str | None = None,
    now_ts: float | None = None,
) -> dict:
    """Create a ``webhook.<source>`` EventBus envelope."""
    src = (source or "generic").strip().lower()
    return make_event(
        topic=f"webhook.{src}",
        source=f"webhook:{src}",
        payload=dict(payload or {}),
        dedup_key=dedup_key,
        ts=now_ts,
    )


def _topic_matches(topic: str, pattern: str) -> bool:
    pat = (pattern or "").strip()
    if not pat or pat == "*":
        return True
    if pat.endswith(".*"):
        prefix = pat[:-1]
        return topic.startswith(prefix)
    if pat.endswith("*"):
        return topic.startswith(pat[:-1])
    return topic == pat


def _eval_predicate(found: bool, actual: Any, expected: Any) -> bool:
    if isinstance(expected, dict):
        for op, target in expected.items():
            if op == "exists":
                if bool(found) != bool(target):
                    return False
            elif not found:
                return False
            elif op == "eq":
                if actual != target:
                    return False
            elif op == "ne":
                if actual == target:
                    return False
            elif op == "in":
                if not isinstance(target, (list, tuple, set)) or actual not in target:
                    return False
            elif op == "contains":
                if str(target) not in str(actual or ""):
                    return False
            elif op == "regex":
                try:
                    if not re.search(str(target), str(actual or "")):
                        return False
                except re.error:
                    return False
            elif op in ("gte", "lte", "gt", "lt"):
                try:
                    a_num = float(actual)
                    t_num = float(target)
                except (TypeError, ValueError):
                    return False
                if op == "gte" and not (a_num >= t_num):
                    return False
                if op == "lte" and not (a_num <= t_num):
                    return False
                if op == "gt" and not (a_num > t_num):
                    return False
                if op == "lt" and not (a_num < t_num):
                    return False
            else:
                return False
        return True
    if not found:
        return False
    return actual == expected


def match_filter_spec(event: dict, trigger_spec: dict) -> tuple[bool, str]:
    """0-LLM deterministic filter matching ``topic``, ``source``, and payload predicates."""
    if not isinstance(trigger_spec, dict):
        return False, "invalid trigger_spec"
    topic = str(event.get("topic") or "").strip()
    source = str(event.get("source") or "").strip()
    payload = event.get("payload") if isinstance(event.get("payload"), dict) else {}

    # 1. Topic match (single `topic` or list `topics`)
    raw_topics = trigger_spec.get("topics")
    if isinstance(raw_topics, list) and raw_topics:
        if not any(_topic_matches(topic, str(p)) for p in raw_topics):
            return False, "topic mismatch"
    elif trigger_spec.get("topic"):
        if not _topic_matches(topic, str(trigger_spec["topic"])):
            return False, "topic mismatch"
    else:
        return False, "trigger_spec missing topic"

    # 2. Optional source match
    raw_src = trigger_spec.get("source")
    if isinstance(raw_src, list) and raw_src:
        if not any(_topic_matches(source, str(s)) for s in raw_src):
            return False, "source mismatch"
    elif isinstance(raw_src, str) and raw_src.strip():
        if not _topic_matches(source, raw_src.strip()):
            return False, "source mismatch"

    # 3. Optional payload predicates (`where` or `filter_spec` or `payload_match`)
    preds = (
        trigger_spec.get("where")
        or trigger_spec.get("filter_spec")
        or trigger_spec.get("payload_match")
        or {}
    )
    if isinstance(preds, dict):
        for path_expr, expected in preds.items():
            clean_path = str(path_expr).strip()
            if clean_path.startswith("payload."):
                clean_path = clean_path[len("payload.") :]
            found, actual = _extract_path(payload, clean_path)
            if not _eval_predicate(found, actual, expected):
                return False, f"predicate failed: {path_expr}"

    return True, f"event:{topic}"


class EventBus:
    """In-process EventBus routing normalized events to subscribers and ``AutonomousScheduler``."""

    def __init__(self, *, scheduler=None):
        self.scheduler = scheduler
        self._subscribers: list[tuple[str, Callable[[dict], None]]] = []

    def subscribe(self, topic_pattern: str, handler: Callable[[dict], None]) -> None:
        self._subscribers.append((topic_pattern, handler))

    def publish(self, event: dict, *, now_ts: float | None = None) -> list[dict]:
        """Publish an event to matching in-process subscribers and trigger tasks."""
        topic = str(event.get("topic") or "").strip()
        for pat, fn in list(self._subscribers):
            if _topic_matches(topic, pat):
                try:
                    fn(event)
                except Exception:
                    pass
        if self.scheduler is not None and hasattr(self.scheduler, "dispatch_event"):
            return self.scheduler.dispatch_event(event, now_ts=now_ts)
        return []
