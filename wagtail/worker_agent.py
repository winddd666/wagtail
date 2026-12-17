"""Tier-C ``worker_agent`` Headless CLI Agent Delegation Bridge (Phase 3.2C).

Delegates heavy engineering tasks (multi-file refactors, test suites) to headless
``codexp`` / ``agyp`` runs on dev hosts (``laptop-arch`` / ``nju-beast``) inside an
isolated git branch/workspace, and automatically attaches a 0-LLM ``hub_job`` poll
task (``depth = parent.depth + 1``) to track completion and deliver results.
"""
from __future__ import annotations

import os
import re
import shlex
import time

from .core_state import WagtailCoreStore

SUPPORTED_CLI_AGENTS = frozenset({"codexp", "agyp", "codex", "agy"})
_SAFE_BRANCH_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._/-]{0,79}$")
MAX_SHELL_COMMAND_LEN = 4096
DEFAULT_POLL_INTERVAL_S = 60
DEFAULT_POLL_TTL_S = 6 * 3600
MAX_POLL_TTL_S = 24 * 3600


def validate_worker_agent_recipe(recipe: dict) -> dict:
    """Validate and normalize a ``worker_agent`` recipe dict. Raises ``ValueError`` on invalid fields."""
    if not isinstance(recipe, dict):
        raise ValueError("worker_agent requires recipe_json object")
    worker_id = str(recipe.get("worker_id") or "").strip()
    if not worker_id:
        raise ValueError("worker_agent recipe requires worker_id")
    agent = str(recipe.get("agent") or "codexp").strip().lower()
    if agent not in SUPPORTED_CLI_AGENTS:
        raise ValueError(f"unsupported worker_agent cli: {agent!r} (allowed: {sorted(SUPPORTED_CLI_AGENTS)})")
    cwd = str(recipe.get("cwd") or "").strip()
    if not cwd or not os.path.isabs(cwd) or any(ch in cwd for ch in ("\n", "\r", "\x00")):
        raise ValueError("worker_agent recipe requires an absolute cwd without control characters")
    branch = str(recipe.get("branch") or "").strip()
    if branch:
        if ".." in branch or not _SAFE_BRANCH_RE.fullmatch(branch):
            raise ValueError(f"invalid isolated branch name: {branch!r}")
    raw_interval = recipe.get("poll_interval_s")
    poll_interval_s = max(15, min(600, int(DEFAULT_POLL_INTERVAL_S if raw_interval is None else raw_interval)))
    raw_ttl = recipe.get("poll_ttl_s")
    poll_ttl_s = max(300, min(MAX_POLL_TTL_S, int(DEFAULT_POLL_TTL_S if raw_ttl is None else raw_ttl)))
    return {
        "worker_id": worker_id,
        "agent": agent,
        "cwd": cwd,
        "branch": branch,
        "poll_interval_s": poll_interval_s,
        "poll_ttl_s": poll_ttl_s,
    }


def worker_agent_scope_allowed(granted_scopes: list[str] | None, worker_id: str) -> bool:
    """Check whether ``granted_scopes`` explicitly authorizes Tier-C ``worker_agent`` on ``worker_id``."""
    scopes = {str(s).strip() for s in (granted_scopes or []) if str(s).strip()}
    return "worker_agent:*" in scopes or f"worker_agent:{worker_id}" in scopes


def build_worker_agent_command(cfg: dict, goal_prompt: str) -> str:
    """Build a shell-quoted headless CLI agent command with optional isolated git branch setup."""
    prompt = (goal_prompt or "").strip()
    if not prompt:
        raise ValueError("worker_agent requires non-empty goal_prompt")
    agent = cfg["agent"]
    branch = cfg.get("branch") or ""
    parts: list[str] = []
    if branch:
        parts.append(f"git checkout -B {shlex.quote(branch)}")
    if agent in ("codexp", "codex"):
        parts.append(f"{shlex.quote(agent)} exec --full-auto {shlex.quote(prompt)}")
    else:
        parts.append(f"{shlex.quote(agent)} -p {shlex.quote(prompt)}")
    cmd = " && ".join(parts)
    if len(cmd) > MAX_SHELL_COMMAND_LEN:
        raise ValueError(
            f"worker_agent command length ({len(cmd)}) exceeds shell_exec limit ({MAX_SHELL_COMMAND_LEN}); shorten goal_prompt"
        )
    return cmd


def dispatch_worker_agent_job(
    store: WagtailCoreStore,
    hub,
    task: dict,
    *,
    now_ts: float | None = None,
) -> dict:
    """Launch a controlled headless CLI agent job and attach an auto-poll task if promoted to async job."""
    if hub is None:
        raise RuntimeError("hub unavailable for worker_agent")
    depth = int(task.get("depth") or 0)
    if depth >= 1:
        raise PermissionError(f"worker_agent recursion blocked (depth={depth} >= 1)")

    cfg = validate_worker_agent_recipe(task.get("recipe") or {})
    wid = cfg["worker_id"]
    if not worker_agent_scope_allowed(task.get("granted_scopes"), wid):
        raise PermissionError(f"granted_scopes 拒绝：未授权在 {wid} 启动 worker_agent（需 worker_agent:{wid}）")

    cmd = build_worker_agent_command(cfg, task.get("goal_prompt") or task.get("title") or "")
    idem_key = (
        f"wa:{task['task_id']}:{int(task.get('fire_count') or 0)}:{int(task.get('error_streak') or 0)}"
    )
    res = hub.run_approved_task(
        wid,
        "shell_exec",
        {
            "command": cmd,
            "cwd": cfg["cwd"],
            "timeout_s": 25,
            "persist_on_timeout": True,
            "idempotency_key": idem_key,
        },
        wait_s=30.0,
    )
    if res.get("status") != "completed":
        raise RuntimeError(f"worker_agent launch failed on {wid}: {res.get('error') or res.get('status')}")

    result = res.get("result") or {}
    persisted = bool(result.get("persisted"))
    job_id = str(result.get("job_id") or "").strip()
    if persisted and not job_id:
        raise RuntimeError(f"worker_agent persisted on {wid} without job_id")

    if persisted and job_id:
        ts = time.time() if now_ts is None else float(now_ts)
        poll_task = store.create_autonomous_task(
            title=f"盯住 {cfg['agent']}@{wid} ({task['title']})",
            kind="poll",
            executor="brain_turn",
            granted_scopes=[],
            probe_spec={
                "type": "hub_job",
                "worker_id": wid,
                "job_id": job_id,
                "interval_s": cfg["poll_interval_s"],
                "trigger_mode": "until_match",
                "target_statuses": ["succeeded", "failed", "cancelled"],
            },
            recipe={
                "parent_task_id": task["task_id"],
                "worker_id": wid,
                "agent": cfg["agent"],
                "cwd": cfg["cwd"],
                "branch": cfg["branch"],
                "job_id": job_id,
            },
            goal_prompt=(
                f"主力机 `{wid}` 上的无头 `{cfg['agent']}` 作业 `{job_id}` 已结束。"
                f"请用只读工具 `remote_job_logs` 查看末尾日志并向用户简洁汇报执行结果与退出码。"
            ),
            notify_channel=task.get("notify_channel") or "telegram",
            priority=task.get("priority") or "normal",
            project_slug=task.get("project_slug") or "",
            session_id=task.get("session_id") or "",
            depth=depth + 1,
            next_run_at=ts + cfg["poll_interval_s"],
            expires_at=ts + cfg["poll_ttl_s"],
            max_fires=1,
            created_by=f"worker_agent:{task['task_id']}",
        )
        summary = (
            f"🚀 已在 `{wid}` 启动无头 `{cfg['agent']}` 作业 `{job_id}`"
            + (f"（隔离分支 `{cfg['branch']}`）" if cfg["branch"] else "")
            + f"，已自动挂接 0-LLM 轮询任务 `{poll_task['task_id']}` 盯完验收。"
        )
        return {
            "ok": True,
            "mode": "async_polled",
            "worker_id": wid,
            "agent": cfg["agent"],
            "job_id": job_id,
            "poll_task_id": poll_task["task_id"],
            "summary_md": summary,
        }

    # Completed synchronously within 25s
    exit_code = result.get("exit_code")
    ok = exit_code in (0, None)
    stdout_tail = str(result.get("stdout") or "").strip()[-800:]
    stderr_tail = str(result.get("stderr") or "").strip()[-400:]
    header = (
        f"✅ `{wid}` 无头 `{cfg['agent']}` 作业已同步完成（exit_code={exit_code}）"
        if ok
        else f"❌ `{wid}` 无头 `{cfg['agent']}` 作业执行失败（exit_code={exit_code}）"
    )
    lines = [header]
    if stdout_tail:
        lines.append(f"```text\n{stdout_tail}\n```")
    if stderr_tail:
        lines.append(f"stderr:\n```text\n{stderr_tail}\n```")
    return {
        "ok": ok,
        "mode": "sync_completed",
        "worker_id": wid,
        "agent": cfg["agent"],
        "job_id": job_id,
        "poll_task_id": "",
        "exit_code": exit_code,
        "summary_md": "\n".join(lines),
    }
