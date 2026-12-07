"""Agent/MCP tool wrapper around UnifiedWatcher & WatchStore."""
from __future__ import annotations

import json
from typing import Any

from tool_registry import Parameter, Tool

from .watcher import UnifiedWatcher, VALID_KINDS, VALID_PRIORITIES


class WatchTools:
    """Provides the focused ``watch_manage`` tool for managing Unified Watcher rules and digests."""

    def __init__(self, watcher: UnifiedWatcher):
        self.watcher = watcher

    def _run_json(self, fn) -> str:
        try:
            res = fn()
        except Exception as exc:
            return json.dumps({"ok": False, "error": str(exc)}, ensure_ascii=False, indent=2)
        return json.dumps(res, ensure_ascii=False, indent=2)

    def _handle_watch_manage(
        self,
        action: str,
        rule_id: str | None = None,
        kind: str | None = None,
        name: str | None = None,
        config_json: str | None = None,
        interval_s: int | None = None,
        cooldown_s: int | None = None,
        priority: str | None = None,
        enabled: bool | None = None,
        confirm_failures: int | None = None,
        investigate_on_alert: bool | None = None,
        status: str | None = None,
        limit: int = 20,
    ) -> str:
        def _exec() -> dict[str, Any]:
            act = str(action or "").strip().lower()
            st = self.watcher.store

            if act == "list":
                rules = st.list_rules()
                return {
                    "ok": True,
                    "count": len(rules),
                    "rules": [
                        {
                            "id": r["id"],
                            "kind": r["kind"],
                            "name": r["name"],
                            "config": r["config"],
                            "interval_s": r["interval_s"],
                            "cooldown_s": r["cooldown_s"],
                            "priority": r["priority"],
                            "enabled": r["enabled"],
                            "confirm_failures": r["confirm_failures"],
                            "investigate_on_alert": r["investigate_on_alert"],
                            "has_baseline": r["state"] is not None,
                            "last_checked_at": r["last_checked_at"],
                            "last_error": r["last_error"],
                            "consecutive_errors": r["consecutive_errors"],
                        }
                        for r in rules
                    ],
                }

            if act == "upsert":
                if not rule_id or not kind:
                    raise ValueError("upsert requires rule_id and kind")
                existing = st.get_rule(rule_id)
                if config_json is not None and config_json != "":
                    cfg = json.loads(config_json)
                    if not isinstance(cfg, dict):
                        raise ValueError("config_json must decode to a JSON object")
                elif existing is not None:
                    cfg = dict(existing["config"])
                else:
                    cfg = {}
                rule = st.upsert_rule(
                    rule_id=rule_id,
                    kind=kind,
                    name=name if name else (existing["name"] if existing else rule_id),
                    config=cfg,
                    interval_s=interval_s if interval_s is not None else (existing["interval_s"] if existing else 300),
                    cooldown_s=cooldown_s if cooldown_s is not None else (existing["cooldown_s"] if existing else 1800),
                    priority=priority if priority else (existing["priority"] if existing else "normal"),
                    enabled=(existing["enabled"] if existing else True) if enabled is None else bool(enabled),
                    confirm_failures=confirm_failures if confirm_failures is not None else (existing["confirm_failures"] if existing else 1),
                    investigate_on_alert=(existing["investigate_on_alert"] if existing else False) if investigate_on_alert is None else bool(investigate_on_alert),
                )
                return {"ok": True, "rule": rule}

            if act == "enable":
                if not rule_id:
                    raise ValueError("enable requires rule_id")
                return {"ok": True, "rule": st.set_rule_enabled(rule_id, True)}

            if act == "disable":
                if not rule_id:
                    raise ValueError("disable requires rule_id")
                return {"ok": True, "rule": st.set_rule_enabled(rule_id, False)}

            if act == "delete":
                if not rule_id:
                    raise ValueError("delete requires rule_id")
                return {"ok": True, "deleted": st.delete_rule(rule_id), "rule_id": rule_id}

            if act == "run_once":
                res = self.watcher.poll_due(force=True, rule_id=rule_id)
                return {"ok": True, **res}

            if act == "events":
                evs = st.list_events(status=status, limit=limit)
                return {"ok": True, "count": len(evs), "events": evs}

            if act == "digest_preview":
                text, ids = self.watcher.build_morning_brief()
                return {"ok": True, "queued_event_count": len(ids), "brief": text}

            raise ValueError(
                f"unknown watch_manage action: {act!r}; expected one of "
                "list, upsert, enable, disable, delete, run_once, events, digest_preview"
            )

        return self._run_json(_exec)

    def tools(self) -> list[Tool]:
        return [
            Tool(
                name="watch_manage",
                description=(
                    "Manage Wagtail's 0-LLM Unified Watcher rules and inspect captured events or morning brief. "
                    f"Supported kinds: {', '.join(VALID_KINDS)}. Priorities: {', '.join(VALID_PRIORITIES)}."
                ),
                parameters={
                    "action": Parameter(
                        "Action: list, upsert, enable, disable, delete, run_once, events, digest_preview.",
                        required=True,
                    ),
                    "rule_id": Parameter(
                        "Rule slug ID (required for upsert/enable/disable/delete; optional for run_once).",
                        required=False,
                    ),
                    "kind": Parameter(
                        f"Watcher kind for upsert ({', '.join(VALID_KINDS)}).",
                        required=False,
                    ),
                    "name": Parameter("Human-readable rule title for upsert.", required=False),
                    "config_json": Parameter(
                        "JSON object string of watcher config (e.g. '{\"repo\":\"owner/repo\",\"labels\":[\"status:review\"]}').",
                        required=False,
                    ),
                    "interval_s": Parameter(
                        "Polling interval in seconds (min 60, default 300).",
                        kind="integer",
                        required=False,
                    ),
                    "cooldown_s": Parameter(
                        "Alert cooldown in seconds (default 1800).",
                        kind="integer",
                        required=False,
                    ),
                    "priority": Parameter(
                        f"Alert priority ({', '.join(VALID_PRIORITIES)}).",
                        required=False,
                    ),
                    "enabled": Parameter(
                        "Whether rule is enabled on upsert.",
                        kind="boolean",
                        required=False,
                    ),
                    "confirm_failures": Parameter(
                        "Consecutive failures required before firing (default 1; set 3 for ops debounce).",
                        kind="integer",
                        required=False,
                    ),
                    "investigate_on_alert": Parameter(
                        "If true, run resident read-only investigation + smart Critic double-check before alerting.",
                        kind="boolean",
                        required=False,
                    ),
                    "status": Parameter(
                        "Optional delivery_status filter for action='events'.",
                        required=False,
                    ),
                    "limit": Parameter(
                        "Max events to return for action='events' (default 20).",
                        kind="integer",
                        required=False,
                    ),
                },
                handler=self._handle_watch_manage,
                concurrency="exclusive",
            )
        ]
