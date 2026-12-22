"""Wagtail Autonomous Task Engine (PR-3.2A): Hot Runtime Config, Schedule & 0-LLM Poll Kernel.

Pure-stdlib implementation of:
1. Schedule parser (one-shot ISO-8601, standard 5-field Cron, aliases daily@/weekly@/every@)
   and misfire policies (catchup_once / skip);
2. 0-LLM deterministic probes (hub_job, tmux_pane, http_check, remote_cmd_probe) with
   exponential backoff, TTL expiry, and on_change snapshot diffing;
3. Code-enforced ``granted_scopes`` tool gating (L0 read-only / L1 propose:* / L2 scoped writes);
4. SQLite atomic lease scheduler (``AutonomousScheduler``) with daily brain_turn budget;
5. ``AutonomousTools`` exposing ``config_manage`` and ``task_manage`` + ``format_tasks_panel``.
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
import hashlib
import json
import os
import re
import time
from typing import Callable
import urllib.error
import urllib.request
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from tool_registry import Parameter, Tool

from .core_state import WagtailCoreStore, utc_now
from .event_bus import match_filter_spec
from .worker_agent import (
    build_worker_agent_command,
    dispatch_worker_agent_job,
    validate_worker_agent_recipe,
    worker_agent_scope_allowed,
)

DEFAULT_TZ = "Asia/Shanghai"
DEFAULT_MISFIRE_GRACE_S = 3600
DEFAULT_POLL_INTERVAL_S = 60
DEFAULT_POLL_TTL_S = 24 * 3600
MAX_POLL_TTL_S = 7 * 24 * 3600
DEFAULT_MAX_PROBE_ERRORS = 5
DEFAULT_DAILY_BRAIN_BUDGET = 30
DEFAULT_MAX_FIRES_PER_HOUR = 6
DEFAULT_TRIGGER_DEDUP_TTL_S = 86400.0
MAX_BACKOFF_S = 900

_DOW_MAP = {
    "sun": 0,
    "mon": 1,
    "tue": 2,
    "wed": 3,
    "thu": 4,
    "fri": 5,
    "sat": 6,
}

# L0 read-only tools always safe in autonomous background turns
_L0_READONLY_TOOLS: frozenset[str] = frozenset({
    "list_workers",
    "host_metrics",
    "remote_read_file",
    "remote_list_files",
    "remote_tree",
    "remote_grep",
    "remote_secret_scan",
    "remote_job_status",
    "remote_job_logs",
    "remote_job_inspect",
    "tmux_list",
    "tmux_capture",
    "context_index",
    "calendar_today",
    "calendar_upcoming",
    "calendar_free_slots",
    "skill_list",
    "skill_load",
    "read_tool_result",
    "worker_list",
    "worker_check_ack",
})
_L1_PROPOSE_TOOLS: frozenset[str] = frozenset({
    "propose_remote_action",
    "propose_tmux_action",
    "propose_worker_dispatch",
})
_CALENDAR_WRITE_TOOLS: frozenset[str] = frozenset({
    "calendar_create_event",
    "calendar_update_event",
    "calendar_delete_event",
})


# ── Schedule & Cron helpers ─────────────────────────────────────────────────


def _get_tz(tz_name: str | None) -> ZoneInfo:
    name = (tz_name or DEFAULT_TZ).strip() or DEFAULT_TZ
    try:
        return ZoneInfo(name)
    except (ZoneInfoNotFoundError, KeyError, ValueError) as exc:
        raise ValueError(f"invalid timezone: {name!r}") from exc


def _parse_cron_field(expr: str, lo: int, hi: int, *, map_7_to_0: bool = False) -> set[int]:
    out: set[int] = set()
    for part in expr.split(","):
        part = part.strip()
        if not part:
            raise ValueError(f"empty cron field part in {expr!r}")
        step = 1
        if "/" in part:
            base, step_s = part.split("/", 1)
            step = int(step_s)
            if step <= 0:
                raise ValueError(f"cron step must be > 0 in {expr!r}")
        else:
            base = part
        if base == "*":
            start, end = lo, hi
        elif "-" in base:
            a_s, b_s = base.split("-", 1)
            start, end = int(a_s), int(b_s)
        else:
            val = int(base)
            start, end = val, val
        hi_eff = 7 if map_7_to_0 else hi
        if start < lo or end > hi_eff or start > end:
            raise ValueError(f"cron range {base!r} out of [{lo}, {hi_eff}]")
        for v in range(start, end + 1, step):
            out.add(0 if (map_7_to_0 and v == 7) else v)
    if not out:
        raise ValueError(f"empty cron match set for {expr!r}")
    return out


def _expand_alias_to_spec(expr: str, tz_name: str) -> dict:
    raw = expr.strip()
    m_daily = re.fullmatch(r"daily@(\d{1,2}):(\d{2})", raw, re.IGNORECASE)
    if m_daily:
        hh, mm = int(m_daily.group(1)), int(m_daily.group(2))
        if not (0 <= hh <= 23 and 0 <= mm <= 59):
            raise ValueError(f"invalid daily@ time: {raw!r}")
        return {"mode": "cron", "expr": f"{mm} {hh} * * *", "tz": tz_name}

    m_weekly = re.fullmatch(r"weekly@([a-z]{3}),(\d{1,2}):(\d{2})", raw, re.IGNORECASE)
    if m_weekly:
        dow = _DOW_MAP.get(m_weekly.group(1).lower())
        hh, mm = int(m_weekly.group(2)), int(m_weekly.group(3))
        if dow is None or not (0 <= hh <= 23 and 0 <= mm <= 59):
            raise ValueError(f"invalid weekly@ spec: {raw!r}")
        return {"mode": "cron", "expr": f"{mm} {hh} * * {dow}", "tz": tz_name}

    m_every = re.fullmatch(r"every@(\d+)([smhd])", raw, re.IGNORECASE)
    if m_every:
        n = int(m_every.group(1))
        unit = m_every.group(2).lower()
        mult = {"s": 1, "m": 60, "h": 3600, "d": 86400}[unit]
        sec = n * mult
        if sec < 15:
            raise ValueError("every@ interval must be >= 15s")
        return {"mode": "interval", "interval_s": sec, "tz": tz_name}

    return {"mode": "cron", "expr": raw, "tz": tz_name}


def compute_next_run(schedule_spec: dict, *, after_ts: float) -> float | None:
    """Compute the next UTC epoch timestamp strictly after ``after_ts``."""
    if not isinstance(schedule_spec, dict) or not schedule_spec:
        return None
    mode = str(schedule_spec.get("mode") or "").strip().lower()
    tz_name = str(schedule_spec.get("tz") or DEFAULT_TZ).strip() or DEFAULT_TZ
    tz = _get_tz(tz_name)

    if mode == "once":
        run_at_raw = schedule_spec.get("run_at")
        if isinstance(run_at_raw, (int, float)):
            return float(run_at_raw)
        if not isinstance(run_at_raw, str) or not run_at_raw.strip():
            raise ValueError("schedule mode='once' requires ISO-8601 run_at")
        dt = datetime.fromisoformat(run_at_raw.strip())
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=tz)
        return dt.timestamp()

    if mode == "interval":
        interval_s = int(schedule_spec.get("interval_s") or 0)
        if interval_s < 15:
            raise ValueError("schedule mode='interval' requires interval_s >= 15")
        return float(after_ts) + float(interval_s)

    if mode == "cron":
        raw_expr = str(schedule_spec.get("expr") or schedule_spec.get("cron") or "").strip()
        if not raw_expr:
            raise ValueError("schedule mode='cron' requires expr")
        expanded = _expand_alias_to_spec(raw_expr, tz_name)
        if expanded["mode"] == "interval":
            return float(after_ts) + float(expanded["interval_s"])
        fields = expanded["expr"].split()
        if len(fields) != 5:
            raise ValueError(f"cron expr must have 5 fields (min hour dom mon dow), got {raw_expr!r}")
        mins = _parse_cron_field(fields[0], 0, 59)
        hours = _parse_cron_field(fields[1], 0, 23)
        doms = _parse_cron_field(fields[2], 1, 31)
        mons = _parse_cron_field(fields[3], 1, 12)
        dows = _parse_cron_field(fields[4], 0, 6, map_7_to_0=True)
        dom_wild = fields[2] == "*"
        dow_wild = fields[4] == "*"

        cur = datetime.fromtimestamp(float(after_ts), tz=timezone.utc).astimezone(tz)
        # Advance to next whole minute strictly after after_ts
        cur = (cur.replace(second=0, microsecond=0) + timedelta(minutes=1))
        limit_dt = cur + timedelta(days=366)
        while cur <= limit_dt:
            if cur.month not in mons:
                # Jump to 1st of next month
                if cur.month == 12:
                    cur = cur.replace(year=cur.year + 1, month=1, day=1, hour=0, minute=0)
                else:
                    cur = cur.replace(month=cur.month + 1, day=1, hour=0, minute=0)
                continue
            # Python weekday(): Mon=0..Sun=6 -> cron Sun=0, Mon=1..Sat=6
            cron_dow = (cur.weekday() + 1) % 7
            dom_ok = cur.day in doms
            dow_ok = cron_dow in dows
            day_match = (dom_ok and dow_ok) if (dom_wild or dow_wild) else (dom_ok or dow_ok)
            if not day_match:
                cur = (cur + timedelta(days=1)).replace(hour=0, minute=0)
                continue
            if cur.hour not in hours:
                cur = (cur + timedelta(hours=1)).replace(minute=0)
                continue
            if cur.minute not in mins:
                cur = cur + timedelta(minutes=1)
                continue
            return cur.timestamp()
        return None

    raise ValueError(f"unsupported schedule mode: {mode!r}")


# ── 0-LLM Probe Engine ──────────────────────────────────────────────────────


def _extract_json_path(obj, path_expr: str):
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
            return None
    return cur


def _eval_text_match(
    text: str,
    probe_spec: dict,
    *,
    last_state: dict,
    now_ts: float,
    exit_code: int | None = None,
    http_status: int | None = None,
) -> tuple[bool, str, dict]:
    digest = hashlib.sha256(text.encode("utf-8", errors="replace")).hexdigest()[:16]
    prev_hash = last_state.get("hash")
    unchanged_since = float(last_state.get("unchanged_since", now_ts)) if prev_hash == digest else now_ts
    new_state = {"hash": digest, "unchanged_since": unchanged_since, "sample": text[:240]}
    if exit_code is not None:
        new_state["exit_code"] = exit_code
    if http_status is not None:
        new_state["http_status"] = http_status

    trigger_mode = str(probe_spec.get("trigger_mode") or "until_match").strip().lower()
    if trigger_mode == "on_change":
        if prev_hash is not None and prev_hash != digest:
            return True, f"output hash changed ({prev_hash} -> {digest})", new_state
        return False, "unchanged", new_state

    stalled_s = probe_spec.get("stalled_s")
    if stalled_s is not None and (now_ts - unchanged_since) >= float(stalled_s):
        return True, f"output stalled for >= {int(stalled_s)}s", new_state

    expect_status = probe_spec.get("expect_status")
    if expect_status is not None and http_status is not None and int(http_status) == int(expect_status):
        return True, f"http_status == {expect_status}", new_state

    expect_exit = probe_spec.get("expect_exit_code")
    if expect_exit is not None and exit_code is not None and int(exit_code) == int(expect_exit):
        return True, f"exit_code == {expect_exit}", new_state

    regex = probe_spec.get("stdout_regex") or probe_spec.get("regex_match")
    if regex and re.search(str(regex), text):
        return True, f"matched regex {regex!r}", new_state

    json_path = probe_spec.get("json_path")
    if json_path:
        try:
            parsed = json.loads(text)
            val = _extract_json_path(parsed, str(json_path))
            new_state["json_value"] = val
            if "expect_value" in probe_spec:
                if val == probe_spec["expect_value"]:
                    return True, f"json {json_path} == {val!r}", new_state
            elif val:
                return True, f"json {json_path} is truthy ({val!r})", new_state
        except json.JSONDecodeError:
            pass

    return False, "condition not met", new_state


def run_probe(
    probe_spec: dict,
    *,
    hub=None,
    http_fetch: Callable[[str, float], tuple[int, str]] | None = None,
    last_state: dict | None = None,
    now_ts: float | None = None,
) -> dict:
    """Execute one deterministic 0-LLM probe. Returns ``{ok, matched, reason, state, error}``."""
    ts = time.time() if now_ts is None else float(now_ts)
    prev = dict(last_state or {})
    ptype = str(probe_spec.get("type") or "").strip().lower()

    try:
        if ptype == "hub_job":
            if hub is None:
                return {"ok": False, "matched": False, "reason": "", "state": prev, "error": "hub unavailable"}
            wid = str(probe_spec["worker_id"]).strip()
            jid = str(probe_spec["job_id"]).strip()
            res = hub.run_readonly_task(wid, "job_status", {"job_id": jid})
            if res.get("status") != "completed":
                return {"ok": False, "matched": False, "reason": "", "state": prev, "error": str(res.get("error") or res.get("status"))}
            job = res.get("result") or {}
            jstatus = str(job.get("status") or "")
            targets = set(probe_spec.get("target_statuses") or ["succeeded", "failed", "cancelled"])
            new_state = {"job_status": jstatus, "exit_code": job.get("exit_code")}
            matched = jstatus in targets
            return {
                "ok": True,
                "matched": matched,
                "reason": f"hub_job {jid} reached status={jstatus}" if matched else f"job still {jstatus}",
                "state": new_state,
                "error": "",
            }

        if ptype == "tmux_pane":
            if hub is None:
                return {"ok": False, "matched": False, "reason": "", "state": prev, "error": "hub unavailable"}
            wid = str(probe_spec["worker_id"]).strip()
            target = str(probe_spec["target"]).strip()
            lines = int(probe_spec.get("lines", 60))
            res = hub.run_readonly_task(wid, "tmux_capture", {"target": target, "lines": lines})
            if res.get("status") != "completed":
                return {"ok": False, "matched": False, "reason": "", "state": prev, "error": str(res.get("error") or res.get("status"))}
            content = str((res.get("result") or {}).get("content") or "")
            matched, reason, new_state = _eval_text_match(content, probe_spec, last_state=prev, now_ts=ts)
            return {"ok": True, "matched": matched, "reason": reason, "state": new_state, "error": ""}

        if ptype == "remote_cmd_probe":
            if hub is None:
                return {"ok": False, "matched": False, "reason": "", "state": prev, "error": "hub unavailable"}
            wid = str(probe_spec["worker_id"]).strip()
            cmd = str(probe_spec["command"]).strip()
            params = {"command": cmd, "timeout_s": min(20, max(1, int(probe_spec.get("timeout_s", 10))))}
            if probe_spec.get("cwd"):
                params["cwd"] = str(probe_spec["cwd"]).strip()
            res = hub.run_approved_task(wid, "shell_exec", params, wait_s=float(params["timeout_s"]) + 5.0)
            if res.get("status") != "completed":
                return {"ok": False, "matched": False, "reason": "", "state": prev, "error": str(res.get("error") or res.get("status"))}
            r = res.get("result") or {}
            text = str(r.get("stdout") or "")
            exit_code = r.get("exit_code")
            matched, reason, new_state = _eval_text_match(
                text, probe_spec, last_state=prev, now_ts=ts, exit_code=exit_code
            )
            return {"ok": True, "matched": matched, "reason": reason, "state": new_state, "error": ""}

        if ptype == "http_check":
            url = str(probe_spec["url"]).strip()
            timeout_s = min(15.0, max(1.0, float(probe_spec.get("timeout_s", 8.0))))
            if http_fetch is not None:
                status_code, body = http_fetch(url, timeout_s)
            else:
                req = urllib.request.Request(url, method="GET")
                try:
                    with urllib.request.urlopen(req, timeout=timeout_s) as resp:
                        status_code = int(resp.status)
                        body = resp.read(65536).decode("utf-8", errors="replace")
                except urllib.error.HTTPError as he:
                    status_code = int(he.code)
                    body = he.read(65536).decode("utf-8", errors="replace")
            matched, reason, new_state = _eval_text_match(
                body, probe_spec, last_state=prev, now_ts=ts, http_status=status_code
            )
            return {"ok": True, "matched": matched, "reason": reason, "state": new_state, "error": ""}

        return {"ok": False, "matched": False, "reason": "", "state": prev, "error": f"unsupported probe type: {ptype!r}"}
    except Exception as exc:
        return {"ok": False, "matched": False, "reason": "", "state": prev, "error": f"{type(exc).__name__}: {exc}"}


# ── Code-enforced granted_scopes tool gating ────────────────────────────────


def filter_tools_by_granted_scopes(tools: list[Tool], granted_scopes: list[str] | None) -> list[Tool]:
    """Hard-filter & wrap tools according to L0/L1/L2 ``granted_scopes`` tokens."""
    scopes = [str(s).strip() for s in (granted_scopes or []) if str(s).strip()]
    allow_propose = "propose:*" in scopes
    allow_cal_write = "calendar:personal" in scopes or "calendar:*" in scopes
    config_prefixes = [s[len("config:") :] for s in scopes if s.startswith("config:") and len(s) > len("config:")]
    named_task_grants = {
        tuple(s[len("named_task:") :].split(":", 1))
        for s in scopes
        if s.startswith("named_task:") and ":" in s[len("named_task:") :]
    }
    shell_workers = {s[len("shell:") :] for s in scopes if s.startswith("shell:") and len(s) > len("shell:")}

    out: list[Tool] = []
    for t in tools:
        name = t.name
        if name in _L0_READONLY_TOOLS:
            out.append(t)
            continue
        if name in _L1_PROPOSE_TOOLS:
            if allow_propose or f"propose:{name}" in scopes:
                out.append(t)
            continue
        if name in _CALENDAR_WRITE_TOOLS:
            if allow_cal_write:
                out.append(t)
            continue
        if name == "memory_manage":
            orig = t.handler

            def _scoped_mem(orig_fn=orig, **kw):
                act = str(kw.get("action") or "").strip().lower()
                if act in ("forget", "upsert_project"):
                    return "错误：granted_scopes 拒绝：后台任务仅允许只读查询或写入 pull_only 记忆。"
                if act == "remember":
                    if str(kw.get("load_policy") or "pull_only").strip().lower() != "pull_only":
                        return "错误：granted_scopes 拒绝：后台任务禁止写入 always 规则。"
                    if kw.get("supersede_ids"):
                        return "错误：granted_scopes 拒绝：后台任务禁止通过 supersede_ids 替换或归档已有记忆。"
                return orig_fn(**kw)

            out.append(Tool(t.name, t.description, t.parameters, _scoped_mem, concurrency=t.concurrency))
            continue
        if name == "config_manage":
            orig = t.handler

            def _scoped_cfg(orig_fn=orig, allowed_prefixes=tuple(config_prefixes), **kw):
                act = str(kw.get("action") or "").strip().lower()
                if act in ("get", "list"):
                    return orig_fn(**kw)
                key = str(kw.get("key") or "").strip()
                if not any(key == p or key.startswith(p) for p in allowed_prefixes):
                    return f"错误：granted_scopes 拒绝：未授权修改 runtime_config 键 {key!r}。"
                return orig_fn(**kw)

            out.append(Tool(t.name, t.description, t.parameters, _scoped_cfg, concurrency=t.concurrency))
            continue
        if name == "run_remote_task" and named_task_grants:
            orig = t.handler

            def _scoped_task(orig_fn=orig, grants=frozenset(named_task_grants), **kw):
                pair = (str(kw.get("worker_id") or "").strip(), str(kw.get("task_name") or "").strip())
                if pair not in grants and (pair[0], "*") not in grants:
                    return f"错误：granted_scopes 拒绝：未授权在 {pair[0]} 运行白名单任务 {pair[1]}。"
                return orig_fn(**kw)

            out.append(Tool(t.name, t.description, t.parameters, _scoped_task, concurrency=t.concurrency))
            continue
        if name == "remote_shell" and shell_workers:
            orig = t.handler

            def _scoped_shell(orig_fn=orig, workers=frozenset(shell_workers), **kw):
                wid = str(kw.get("worker_id") or "").strip()
                if wid not in workers and "*" not in workers:
                    return f"错误：granted_scopes 拒绝：未授权在 {wid} 执行 remote_shell。"
                return orig_fn(**kw)

            out.append(Tool(t.name, t.description, t.parameters, _scoped_shell, concurrency=t.concurrency))
            continue
    return out


# ── Autonomous Scheduler ────────────────────────────────────────────────────


class _DispatchNotStarted(Exception):
    """A known preflight refusal; no executor or notification was attempted."""


class AutonomousScheduler:
    """In-process scheduler driving ``schedule`` and ``poll`` autonomous tasks."""

    def __init__(
        self,
        store: WagtailCoreStore,
        *,
        hub=None,
        brain_turn_fn: Callable[[str, str, list[str]], tuple[str, int]] | None = None,
        notify_fn: Callable[[str, str, str], None] | None = None,
        http_fetch: Callable[[str, float], tuple[int, str]] | None = None,
        lease_owner: str | None = None,
        lease_s: float = 120.0,
    ):
        self.store = store
        self.hub = hub
        self.brain_turn_fn = brain_turn_fn
        self.notify_fn = notify_fn
        self.http_fetch = http_fetch
        self.lease_owner = lease_owner or f"sched-{os.getpid()}"
        self.lease_s = float(lease_s)

    def recover(self, now_ts: float | None = None) -> dict:
        ts = time.time() if now_ts is None else float(now_ts)
        res = self.store.recover_expired_leases(ts)
        if res["paused"] and self.notify_fn:
            msg = "⚠️ 自主任务崩溃恢复：以下含 L2 写权限的一次性任务已暂停待确认：" + ", ".join(res["paused"])
            self.notify_fn("telegram", msg, "urgent")
        return res

    def _daily_budget(self) -> int:
        raw = self.store.get_runtime_config("auto_tasks.daily_brain_budget", DEFAULT_DAILY_BRAIN_BUDGET)
        try:
            return max(1, int(raw))
        except (TypeError, ValueError):
            return DEFAULT_DAILY_BRAIN_BUDGET

    def _notify(self, channel: str, text: str, priority: str = "normal", *, pending_approval: dict | None = None) -> None:
        if not self.notify_fn:
            return
        if pending_approval is not None:
            try:
                self.notify_fn(channel, text, priority, pending_approval=pending_approval)
                return
            except TypeError:
                pass
        self.notify_fn(channel, text, priority)

    def _dispatch_executor(
        self,
        task: dict,
        trigger_reason: str,
        snapshot: dict,
        *,
        now_ts: float | None = None,
    ) -> tuple[str, int, str]:
        executor = task["executor"]
        if executor == "direct_nudge":
            text = task["goal_prompt"] or f"⏰ 定时提醒：{task['title']}"
            self._notify(task["notify_channel"], text, task["priority"])
            return text, 0, ""

        if executor == "brain_turn":
            budget = self._daily_budget()
            used = self.store.count_daily_brain_runs()
            if used >= budget:
                raise _DispatchNotStarted(f"daily_brain_budget_exceeded ({used}/{budget})")
            if self.brain_turn_fn is None:
                raise _DispatchNotStarted("brain_turn_fn not configured")
            prompt = (
                f"[自主任务执行 task_id={task['task_id']}]\n"
                f"标题：{task['title']}\n"
                f"触发原因：{trigger_reason}\n"
                f"任务目标：{task['goal_prompt']}\n"
                f"固化配方 recipe：{json.dumps(task['recipe'], ensure_ascii=False)}\n"
                f"触发快照：{json.dumps(snapshot, ensure_ascii=False)}"
            )
            turn_res = self.brain_turn_fn(f"auto-{task['task_id']}", prompt, list(task["granted_scopes"]))
            if isinstance(turn_res, tuple) and len(turn_res) >= 3:
                out_md, model_calls, pending_approval = turn_res[0], turn_res[1], turn_res[2]
            else:
                out_md, model_calls = turn_res
                pending_approval = None
            if out_md or pending_approval:
                self._notify(
                    task["notify_channel"],
                    out_md or "已生成待确认操作，请点击下方按钮批准或拒绝。",
                    task["priority"],
                    pending_approval=pending_approval,
                )
            return out_md, int(model_calls), ""

        if executor == "worker_agent":
            budget = self._daily_budget()
            used = self.store.count_daily_brain_runs()
            if used >= budget:
                raise _DispatchNotStarted(f"daily_brain_budget_exceeded ({used}/{budget})")
            res = dispatch_worker_agent_job(self.store, self.hub, task, now_ts=now_ts)
            summary = res.get("summary_md") or ""
            if summary:
                self._notify(task["notify_channel"], summary, task["priority"])
            if not res.get("ok"):
                return summary, 1, f"worker_agent failed (exit_code={res.get('exit_code')})"
            return summary, 1, ""

        return "", 0, f"unsupported executor: {executor!r}"

    def _handle_schedule_task(self, task: dict, now_ts: float) -> dict:
        tid = task["task_id"]
        spec = task["schedule_spec"] or {}
        mode = str(spec.get("mode") or "once").lower()
        raw_grace = spec.get("misfire_grace_s")
        grace_s = float(DEFAULT_MISFIRE_GRACE_S if raw_grace is None else raw_grace)
        scheduled_at = float(task["next_run_at"] or now_ts)
        lag = max(0.0, now_ts - scheduled_at)

        if task["expires_at"] is not None and now_ts >= float(task["expires_at"]):
            self.store.update_autonomous_task(tid, status="expired", lease_owner="", lease_until=None)
            return {"task_id": tid, "outcome": "expired"}

        if lag > grace_s:
            self.store.record_autonomous_task_run(
                task_id=tid,
                trigger_reason=f"misfire (lag={int(lag)}s > grace={int(grace_s)}s)",
                status="missed",
                input_snapshot={"scheduled_at": scheduled_at, "now_ts": now_ts},
            )
            nxt = None if mode == "once" else compute_next_run(spec, after_ts=now_ts)
            new_status = "completed" if nxt is None else "active"
            self.store.update_autonomous_task(
                tid,
                status=new_status,
                next_run_at=nxt,
                lease_owner="",
                lease_until=None,
                last_result_md=f"missed window ({int(lag)}s late)",
            )
            return {"task_id": tid, "outcome": "missed"}

        started = utc_now()
        try:
            out_md, calls, err = self._dispatch_executor(task, "schedule_due", {"scheduled_at": scheduled_at}, now_ts=now_ts)
        except _DispatchNotStarted as exc:
            out_md, calls, err = "", 0, str(exc)
        except Exception as exc:
            out_md, calls, err = "", 0, f"{type(exc).__name__}: {exc}"

        run_status = "failed" if err else "succeeded"
        self.store.record_autonomous_task_run(
            task_id=tid,
            trigger_reason="schedule_due",
            status=run_status,
            input_snapshot={"scheduled_at": scheduled_at},
            model_calls=calls,
            output_md=out_md,
            error_text=err,
            started_at=started,
            finished_at=utc_now(),
        )

        new_fires = int(task["fire_count"]) + (0 if err else 1)
        nxt = None if mode == "once" else compute_next_run(spec, after_ts=now_ts)
        reached_max = int(task["max_fires"]) > 0 and new_fires >= int(task["max_fires"])
        new_status = "completed" if (mode == "once" or reached_max or nxt is None) else "active"
        if err and mode == "once":
            new_status = "failed"

        self.store.update_autonomous_task(
            tid,
            status=new_status,
            next_run_at=None if new_status in ("completed", "failed") else nxt,
            fire_count=new_fires,
            error_streak=int(task["error_streak"]) + 1 if err else 0,
            last_result_md=err or out_md,
            lease_owner="",
            lease_until=None,
        )
        return {"task_id": tid, "outcome": run_status, "next_status": new_status}

    def _handle_poll_task(self, task: dict, now_ts: float) -> dict:
        tid = task["task_id"]
        if task["expires_at"] is not None and now_ts >= float(task["expires_at"]):
            self.store.update_autonomous_task(tid, status="expired", lease_owner="", lease_until=None)
            return {"task_id": tid, "outcome": "expired"}

        pspec = task["probe_spec"] or {}
        raw_interval = pspec.get("interval_s")
        interval_s = max(15, int(DEFAULT_POLL_INTERVAL_S if raw_interval is None else raw_interval))
        raw_max_err = pspec.get("max_probe_errors")
        max_errors = max(1, int(DEFAULT_MAX_PROBE_ERRORS if raw_max_err is None else raw_max_err))

        probe_res = run_probe(
            pspec,
            hub=self.hub,
            http_fetch=self.http_fetch,
            last_state=task["last_probe_state"],
            now_ts=now_ts,
        )

        if not probe_res["ok"]:
            streak = int(task["error_streak"]) + 1
            if streak >= max_errors:
                self.store.record_autonomous_task_run(
                    task_id=tid,
                    trigger_reason="probe_error_limit",
                    status="failed",
                    error_text=probe_res["error"],
                )
                self.store.update_autonomous_task(
                    tid,
                    status="failed",
                    error_streak=streak,
                    last_result_md=f"探针连续失败 {streak} 次：{probe_res['error']}",
                    lease_owner="",
                    lease_until=None,
                )
                if self.notify_fn:
                    self.notify_fn(
                        task["notify_channel"],
                        f"⚠️ 轮询任务失败 [{task['title']}]：{probe_res['error']}",
                        "urgent",
                    )
                return {"task_id": tid, "outcome": "failed"}
            backoff = min(MAX_BACKOFF_S, interval_s * (2 ** min(streak, 5)))
            self.store.update_autonomous_task(
                tid,
                status="active",
                error_streak=streak,
                next_run_at=now_ts + backoff,
                last_result_md=f"probe error ({streak}/{max_errors}): {probe_res['error']}",
                lease_owner="",
                lease_until=None,
            )
            return {"task_id": tid, "outcome": "probe_retry", "backoff_s": backoff}

        if not probe_res["matched"]:
            self.store.update_autonomous_task(
                tid,
                status="active",
                error_streak=0,
                next_run_at=now_ts + interval_s,
                last_probe_state=probe_res["state"],
                lease_owner="",
                lease_until=None,
            )
            return {"task_id": tid, "outcome": "probe_unmatched"}

        # Matched! Dispatch executor
        started = utc_now()
        not_started = False
        try:
            out_md, calls, err = self._dispatch_executor(task, probe_res["reason"], probe_res["state"], now_ts=now_ts)
        except _DispatchNotStarted as exc:
            not_started = True
            out_md, calls, err = "", 0, str(exc)
        except Exception as exc:
            out_md, calls, err = "", 0, f"{type(exc).__name__}: {exc}"

        run_status = "failed" if err else "succeeded"
        self.store.record_autonomous_task_run(
            task_id=tid,
            trigger_reason=probe_res["reason"],
            status=run_status,
            input_snapshot=probe_res["state"],
            model_calls=calls,
            output_md=out_md,
            error_text=err,
            started_at=started,
            finished_at=utc_now(),
        )
        new_fires = int(task["fire_count"]) + (0 if err else 1)
        tmode = str(pspec.get("trigger_mode") or "until_match").lower()
        reached_max = int(task["max_fires"]) > 0 and new_fires >= int(task["max_fires"])
        done = (tmode == "until_match" and not err) or reached_max
        new_status = "completed" if done else "active"
        self.store.update_autonomous_task(
            tid,
            status=new_status,
            next_run_at=None if done else (now_ts + interval_s),
            fire_count=new_fires,
            error_streak=int(task["error_streak"]) + 1 if err else 0,
            # A preflight refusal must not consume an on-change observation.
            # Retry against the old baseline if the changed output persists.
            # Other executor failures can have had side effects: don't replay
            # those solely on the basis of an error.
            last_probe_state=(
                task["last_probe_state"] if not_started and tmode.strip() == "on_change"
                else probe_res["state"]
            ),
            last_result_md=err or out_md,
            lease_owner="",
            lease_until=None,
        )
        return {"task_id": tid, "outcome": run_status, "next_status": new_status}

    def dispatch_event(self, event: dict, *, now_ts: float | None = None) -> list[dict]:
        """Match an EventBus envelope against active ``kind='trigger'`` tasks (0-LLM filter + dedup/cooldown/rate-limit)."""
        ts = time.time() if now_ts is None else float(now_ts)
        results: list[dict] = []
        candidates = self.store.list_autonomous_tasks(status="active", kind="trigger", limit=200)
        one_hour_ago_iso = datetime.fromtimestamp(ts - 3600.0, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

        for task in candidates:
            tid = task["task_id"]
            tspec = task["trigger_spec"] or {}
            claimed = None
            try:
                matched, reason = match_filter_spec(event, tspec)
                if not matched:
                    continue

                # 1. TTL check
                if task["expires_at"] is not None and ts >= float(task["expires_at"]):
                    self.store.update_autonomous_task(tid, status="expired", lease_owner="", lease_until=None)
                    results.append({"task_id": tid, "outcome": "expired"})
                    continue

                # 2. Cooldown check
                if task["cooldown_until"] is not None and ts < float(task["cooldown_until"]):
                    results.append({"task_id": tid, "outcome": "cooldown_skipped"})
                    continue

                # 3. Rate-limit circuit breaker (max_fires_per_hour)
                raw_mph = tspec.get("max_fires_per_hour")
                max_per_hour = max(1, int(DEFAULT_MAX_FIRES_PER_HOUR if raw_mph is None else raw_mph))
                recent_cnt = self.store.count_recent_task_runs(tid, one_hour_ago_iso)
                if recent_cnt >= max_per_hour:
                    self.store.update_autonomous_task(
                        tid,
                        status="paused",
                        lease_owner="",
                        lease_until=None,
                        last_result_md=f"速率熔断：过去 1 小时已触发 {recent_cnt}/{max_per_hour} 次，已自动暂停",
                    )
                    self._notify(
                        task["notify_channel"],
                        f"⚠️ 触发器速率熔断已暂停 [{task['title']}]（{recent_cnt}/{max_per_hour} 次/小时）",
                        "urgent",
                    )
                    results.append({"task_id": tid, "outcome": "rate_limited_paused"})
                    continue

                # 4. Atomic lease claim BEFORE consuming dedup_key so failed claims never drop events
                claimed = self.store.claim_trigger_autonomous_task(
                    tid,
                    ts,
                    lease_owner=self.lease_owner,
                    lease_s=self.lease_s,
                )
                if claimed is None:
                    results.append({"task_id": tid, "outcome": "claim_skipped"})
                    continue

                # 5. Idempotent dedup check (release lease back to active if duplicate)
                dedup_key = str(event.get("dedup_key") or event.get("event_id") or "").strip()
                raw_dedup_ttl = tspec.get("dedup_ttl_s")
                dedup_ttl = float(DEFAULT_TRIGGER_DEDUP_TTL_S if raw_dedup_ttl is None else raw_dedup_ttl)
                if dedup_key and not self.store.record_event_dedup(tid, dedup_key, ts, ttl_s=dedup_ttl):
                    self.store.release_autonomous_task_lease(tid, lease_owner=self.lease_owner)
                    results.append({"task_id": tid, "outcome": "dedup_skipped"})
                    continue

                started = datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
                try:
                    out_md, calls, err = self._dispatch_executor(claimed, reason, event, now_ts=ts)
                except _DispatchNotStarted as exc:
                    out_md, calls, err = "", 0, str(exc)
                except Exception as exc:
                    out_md, calls, err = "", 0, f"{type(exc).__name__}: {exc}"

                run_status = "failed" if err else "succeeded"
                self.store.record_autonomous_task_run(
                    task_id=tid,
                    trigger_reason=reason,
                    status=run_status,
                    input_snapshot=event,
                    model_calls=calls,
                    output_md=out_md,
                    error_text=err,
                    started_at=started,
                    finished_at=utc_now(),
                )
                new_fires = int(claimed["fire_count"]) + (0 if err else 1)
                reached_max = int(claimed["max_fires"]) > 0 and new_fires >= int(claimed["max_fires"])
                new_status = "completed" if reached_max else "active"
                raw_cd = tspec.get("cooldown_s")
                cooldown_s = max(0.0, float(0.0 if raw_cd is None else raw_cd))
                next_cooldown = (ts + cooldown_s) if (cooldown_s > 0 and new_status == "active") else None
                self.store.update_autonomous_task(
                    tid,
                    status=new_status,
                    cooldown_until=next_cooldown,
                    fire_count=new_fires,
                    error_streak=int(claimed["error_streak"]) + 1 if err else 0,
                    last_result_md=err or out_md,
                    lease_owner="",
                    lease_until=None,
                )
                results.append({"task_id": tid, "outcome": run_status, "next_status": new_status})
            except Exception as exc:
                err_msg = f"{type(exc).__name__}: {exc}"
                if claimed is not None:
                    self.store.record_autonomous_task_run(
                        task_id=tid,
                        trigger_reason="trigger_error",
                        status="failed",
                        error_text=err_msg,
                    )
                    self.store.update_autonomous_task(
                        tid,
                        status="failed",
                        lease_owner="",
                        lease_until=None,
                        last_result_md=err_msg,
                    )
                results.append({"task_id": tid, "outcome": "failed", "error": err_msg})

        return results

    def tick(self, now_ts: float | None = None, *, max_tasks: int = 10) -> list[dict]:
        ts = time.time() if now_ts is None else float(now_ts)
        results: list[dict] = []
        for _ in range(max(1, int(max_tasks))):
            task = self.store.claim_due_autonomous_task(
                ts,
                lease_owner=self.lease_owner,
                lease_s=self.lease_s,
                kinds=("schedule", "poll"),
            )
            if task is None:
                break
            try:
                if task["kind"] == "schedule":
                    results.append(self._handle_schedule_task(task, ts))
                elif task["kind"] == "poll":
                    results.append(self._handle_poll_task(task, ts))
            except Exception as exc:
                err_msg = f"{type(exc).__name__}: {exc}"
                self.store.record_autonomous_task_run(
                    task_id=task["task_id"],
                    trigger_reason="scheduler_error",
                    status="failed",
                    error_text=err_msg,
                )
                self.store.update_autonomous_task(
                    task["task_id"],
                    status="failed",
                    lease_owner="",
                    lease_until=None,
                    last_result_md=err_msg,
                )
                results.append({"task_id": task["task_id"], "outcome": "failed", "error": err_msg})
        return results


# ── Tools & Telegram /tasks panel formatter ─────────────────────────────────


def format_tasks_panel(store: WagtailCoreStore, *, limit: int = 15) -> str:
    tasks = store.list_autonomous_tasks(limit=limit)
    if not tasks:
        return "📋 当前没有自主任务（可通过对话创建定时/轮询任务）。"
    lines = ["📋 **Wagtail 自主任务面板**"]
    tz = ZoneInfo(DEFAULT_TZ)
    for t in tasks:
        nxt = "—"
        if t["next_run_at"] is not None:
            nxt = datetime.fromtimestamp(float(t["next_run_at"]), tz=timezone.utc).astimezone(tz).strftime("%m-%d %H:%M")
        lines.append(
            f"- `{t['task_id']}` [{t['kind']}/{t['status']}] **{t['title']}** "
            f"(exec={t['executor']}, fires={t['fire_count']}/{t['max_fires']}, next={nxt})"
        )
    return "\n".join(lines)


class AutonomousTools:
    """Exposes ``config_manage`` and ``task_manage`` tools to WagtailBrain / MCP."""

    def __init__(self, store: WagtailCoreStore, *, actor: str = "wagtail-brain"):
        self.store = store
        self.actor = actor

    def _handle_config_manage(
        self,
        action: str,
        key: str | None = None,
        value_json: str | None = None,
        reason: str = "",
        prefix: str = "",
    ) -> str:
        act = (action or "").strip().lower()
        try:
            if act == "list":
                items = self.store.list_runtime_config(prefix=prefix)
                return json.dumps({"ok": True, "configs": items}, ensure_ascii=False)
            if act == "get":
                if not key:
                    return json.dumps({"ok": False, "error": "key is required for action='get'"}, ensure_ascii=False)
                val = self.store.get_runtime_config(key)
                return json.dumps({"ok": True, "key": key, "value": val}, ensure_ascii=False)
            if act == "set":
                if not key or value_json is None:
                    return json.dumps({"ok": False, "error": "key and value_json are required for action='set'"}, ensure_ascii=False)
                try:
                    parsed = json.loads(value_json)
                except json.JSONDecodeError:
                    parsed = value_json
                rec = self.store.set_runtime_config(key, parsed, updated_by=self.actor, reason=reason)
                return json.dumps({"ok": True, "config": rec}, ensure_ascii=False)
            if act == "rollback":
                if not key:
                    return json.dumps({"ok": False, "error": "key is required for action='rollback'"}, ensure_ascii=False)
                rec = self.store.rollback_runtime_config(key, updated_by=self.actor, reason=reason or "rollback")
                return json.dumps({"ok": True, "config": rec}, ensure_ascii=False)
            return json.dumps({"ok": False, "error": f"unknown action: {action!r}"}, ensure_ascii=False)
        except Exception as exc:
            return json.dumps({"ok": False, "error": str(exc)}, ensure_ascii=False)

    def _handle_task_manage(
        self,
        action: str,
        task_id: str | None = None,
        title: str | None = None,
        kind: str | None = None,
        executor: str = "brain_turn",
        schedule_spec_json: str | None = None,
        probe_spec_json: str | None = None,
        trigger_spec_json: str | None = None,
        recipe_json: str | None = None,
        granted_scopes: list[str] | None = None,
        goal_prompt: str = "",
        notify_channel: str = "telegram",
        priority: str = "normal",
        max_fires: int | None = None,
        ttl_s: int | None = None,
        status_filter: str | None = None,
    ) -> str:
        act = (action or "").strip().lower()
        try:
            if act == "list":
                items = self.store.list_autonomous_tasks(status=status_filter, kind=kind)
                return json.dumps({"ok": True, "tasks": items}, ensure_ascii=False)
            if act == "get":
                if not task_id:
                    return json.dumps({"ok": False, "error": "task_id is required"}, ensure_ascii=False)
                t = self.store.get_autonomous_task(task_id)
                if t is None:
                    return json.dumps({"ok": False, "error": f"unknown task_id: {task_id}"}, ensure_ascii=False)
                return json.dumps({"ok": True, "task": t}, ensure_ascii=False)
            if act == "runs":
                if not task_id:
                    return json.dumps({"ok": False, "error": "task_id is required"}, ensure_ascii=False)
                runs = self.store.list_autonomous_task_runs(task_id)
                return json.dumps({"ok": True, "runs": runs}, ensure_ascii=False)
            if act in ("pause", "resume", "cancel"):
                if not task_id:
                    return json.dumps({"ok": False, "error": "task_id is required"}, ensure_ascii=False)
                target_st = {"pause": "paused", "resume": "active", "cancel": "cancelled"}[act]
                updated = self.store.update_autonomous_task(task_id, status=target_st, lease_owner="", lease_until=None)
                return json.dumps({"ok": True, "task": updated}, ensure_ascii=False)
            if act == "create":
                if not title or not kind:
                    return json.dumps({"ok": False, "error": "title and kind are required for action='create'"}, ensure_ascii=False)
                now_ts = time.time()
                sched = json.loads(schedule_spec_json) if schedule_spec_json else {}
                probe = json.loads(probe_spec_json) if probe_spec_json else {}
                trig = json.loads(trigger_spec_json) if trigger_spec_json else {}
                recipe = json.loads(recipe_json) if recipe_json else {}
                next_run: float | None = None
                expires_at: float | None = None
                eff_max_fires = max_fires

                if kind == "schedule":
                    next_run = compute_next_run(sched, after_ts=now_ts)
                    if next_run is None:
                        return json.dumps({"ok": False, "error": "could not compute next_run_at from schedule_spec"}, ensure_ascii=False)
                    if eff_max_fires is None:
                        eff_max_fires = 1 if str(sched.get("mode", "once")).lower() == "once" else 0
                    if ttl_s is not None and int(ttl_s) > 0:
                        expires_at = now_ts + int(ttl_s)
                elif kind == "poll":
                    interval_s = max(15, int(probe.get("interval_s", DEFAULT_POLL_INTERVAL_S)))
                    next_run = now_ts + interval_s
                    eff_ttl = max(60, min(MAX_POLL_TTL_S, int(ttl_s or DEFAULT_POLL_TTL_S)))
                    expires_at = now_ts + eff_ttl
                    if eff_max_fires is None:
                        eff_max_fires = 1 if str(probe.get("trigger_mode", "until_match")).lower() == "until_match" else 0
                elif kind == "trigger":
                    if not (isinstance(trig, dict) and (trig.get("topic") or trig.get("topics"))):
                        return json.dumps({"ok": False, "error": "trigger_spec_json requires topic or topics"}, ensure_ascii=False)
                    if ttl_s is not None and int(ttl_s) > 0:
                        expires_at = now_ts + int(ttl_s)
                    if eff_max_fires is None:
                        eff_max_fires = 0
                else:
                    if eff_max_fires is None:
                        eff_max_fires = 0

                if executor == "worker_agent":
                    cfg = validate_worker_agent_recipe(recipe)
                    if not worker_agent_scope_allowed(granted_scopes, cfg["worker_id"]):
                        return json.dumps(
                            {
                                "ok": False,
                                "error": f"worker_agent requires granted_scopes to include 'worker_agent:{cfg['worker_id']}' or 'worker_agent:*'",
                            },
                            ensure_ascii=False,
                        )
                    build_worker_agent_command(cfg, goal_prompt or title or "")

                task = self.store.create_autonomous_task(
                    title=title,
                    kind=kind,
                    executor=executor,
                    granted_scopes=granted_scopes or [],
                    schedule_spec=sched,
                    probe_spec=probe,
                    trigger_spec=trig,
                    recipe=recipe,
                    goal_prompt=goal_prompt,
                    notify_channel=notify_channel,
                    priority=priority,
                    next_run_at=next_run,
                    expires_at=expires_at,
                    max_fires=eff_max_fires,
                    created_by=self.actor,
                )
                return json.dumps({"ok": True, "task": task}, ensure_ascii=False)
            return json.dumps({"ok": False, "error": f"unknown action: {action!r}"}, ensure_ascii=False)
        except Exception as exc:
            return json.dumps({"ok": False, "error": str(exc)}, ensure_ascii=False)

    def tools(self) -> list[Tool]:
        return [
            Tool(
                "config_manage",
                "免重启热加载运行时配置（wagtail_core.db runtime_config 表）：支持 get / set / rollback / list，每次修改保留 prev_value 支持一键回滚。",
                {
                    "action": Parameter("操作类型：get、set、rollback 或 list。"),
                    "key": Parameter("配置键名，如 llm_schedule.night_smart 或 auto_tasks.daily_brain_budget。", required=False),
                    "value_json": Parameter("action='set' 时的新值（JSON 字符串或纯字符串）。", required=False),
                    "reason": Parameter("本次修改或回滚的简短理由。", required=False),
                    "prefix": Parameter("action='list' 时的可选键名前缀过滤。", required=False),
                },
                self._handle_config_manage,
                concurrency="exclusive",
            ),
            Tool(
                "task_manage",
                "管理自主定时与 0-LLM 轮询任务（autonomous_tasks）：支持 create / list / get / pause / resume / cancel / runs；独立于个人 CalDAV 日历，支持 Cron/别名、misfire 策略与 granted_scopes 权限委托。",
                {
                    "action": Parameter("操作类型：create、list、get、pause、resume、cancel 或 runs。"),
                    "task_id": Parameter("目标任务 ID（get/pause/resume/cancel/runs 时必填）。", required=False),
                    "title": Parameter("任务标题（create 时必填）。", required=False),
                    "kind": Parameter("任务类型：schedule（定时）、poll（0-LLM 轮询）或 trigger（EventBus 事件触发）。", required=False),
                    "executor": Parameter("执行器：direct_nudge（0-LLM 直推）、brain_turn（大脑自驱回合，默认）或 worker_agent（主力机无头 CLI Agent 委派）。", required=False),
                    "schedule_spec_json": Parameter("schedule 配置 JSON，如 {\"mode\":\"once\",\"run_at\":\"...\"} 或 {\"mode\":\"cron\",\"expr\":\"daily@09:50\"}。", required=False),
                    "probe_spec_json": Parameter("poll 0-LLM 探针配置 JSON（hub_job / tmux_pane / http_check / remote_cmd_probe）。", required=False),
                    "trigger_spec_json": Parameter("trigger 0-LLM 事件过滤配置 JSON（topic/topics、where、cooldown_s、max_fires_per_hour）。", required=False),
                    "recipe_json": Parameter("接单期 Preflight 验证固化的执行配方 JSON。", required=False),
                    "granted_scopes": Parameter("委托权限令牌列表（空=L0只读，propose:*=L1提案，config:<prefix>/calendar:personal/named_task:w:t/worker_agent:<worker_id>=L2）。", "string_array", required=False),
                    "goal_prompt": Parameter("唤醒后的任务目标或提醒文案。", required=False),
                    "notify_channel": Parameter("投递通道：telegram（默认）或 weixin。", required=False),
                    "priority": Parameter("优先级：normal（默认）或 urgent。", required=False),
                    "max_fires": Parameter("最大触发次数（0 表示无上限）。", "integer", required=False),
                    "ttl_s": Parameter("任务过期 TTL 秒数（poll 默认 86400s，最长 7 天）。", "integer", required=False),
                    "status_filter": Parameter("list 时可选按状态过滤：active / paused / completed / failed / expired。", required=False),
                },
                self._handle_task_manage,
                concurrency="exclusive",
            ),
        ]
