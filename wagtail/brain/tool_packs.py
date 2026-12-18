"""Progressive Tool & Skill Exposure for WagtailBrain (Phase 3.0 PR-3.0C).

Keeps the default tool prompt compact (~8 core tools) for casual chat and single-step
queries, while mounting domain tool packs (cluster, tmux, calendar, watch, worker_bus)
on demand via:
1. Deterministic 0ms intent pre-routing on the user turn;
2. Explicit ``tool_pack_load`` calls from the model;
3. Automatic pack mounting when ``skill_load`` loads a domain skill.
"""
from __future__ import annotations

import json
import re
from typing import Iterable

from tool_registry import Parameter, Tool

CORE_TOOL_NAMES: frozenset[str] = frozenset({
    "context_index",
    "session_manage",
    "memory_manage",
    "plan_manage",
    "list_workers",
    "skill_list",
    "skill_load",
    "tool_pack_load",
    "read_tool_result",
    # Optional legacy memory tools when expose_legacy_memory_tools=True
    "memory_read",
    "memory_write",
    "memory_append",
})

TOOL_PACKS: dict[str, frozenset[str]] = {
    "cluster": frozenset({
        "host_metrics",
        "remote_read_file",
        "remote_write_file",
        "remote_edit_file",
        "remote_list_files",
        "remote_tree",
        "remote_grep",
        "remote_secret_scan",
        "remote_transfer",
        "remote_job_status",
        "remote_job_logs",
        "remote_job_inspect",
        "remote_shell",
        "run_remote_task",
        "cancel_remote_job",
        "propose_remote_action",
    }),
    "tmux": frozenset({
        "tmux_list",
        "tmux_capture",
        "propose_tmux_action",
    }),
    "calendar": frozenset({
        "calendar_today",
        "calendar_upcoming",
        "calendar_free_slots",
        "calendar_create_event",
        "calendar_update_event",
        "calendar_delete_event",
    }),
    "watch": frozenset({
        "watch_manage",
    }),
    "worker_bus": frozenset({
        "worker_list",
        "propose_worker_dispatch",
        "worker_check_ack",
    }),
    "autonomous": frozenset({
        "config_manage",
        "task_manage",
    }),
    "web": frozenset({
        "web_fetch",
        "web_search",
    }),
}

TOOL_PACK_DESCRIPTIONS: dict[str, str] = {
    "cluster": "集群单机指标、远端文件/搜索、日志与任务启停",
    "tmux": "主力机交互式 tmux 终端查看与 agyp/codexp 会话托管",
    "calendar": "个人 CalDAV 日历与课表查询、空档检查和日程增删改",
    "watch": "主动雷达规则（GitHub/RSS/网页/集群）与简报管理",
    "worker_bus": "外部 QBot/Dot 审查派单与 ACK 状态查询",
    "autonomous": "后台定时任务、0-LLM 轮询守卫与运行期热配置（runtime_config）管理",
    "web": "联网搜索（web_search）与公网网页正文抓取（web_fetch）",
}

SKILL_TO_PACKS: dict[str, tuple[str, ...]] = {
    "cluster-ops": ("cluster",),
    "gpu-health": ("cluster",),
}

_PACK_ROUTE_PATTERNS: dict[str, re.Pattern[str]] = {
    "calendar": re.compile(
        r"(日程|日历|课表|空档|空闲|预约|提醒|起床|几点|明[天早晚]|后天|下周|本周|周[一二三四五六日天]|星期[一二三四五六日天]|calendar|caldav|schedule|event|free\s*slot)",
        re.IGNORECASE,
    ),
    "tmux": re.compile(
        r"(tmux|窗格|终端|pane|agyp|codexp|\bagy\b|\bcodex\b|会话托管|开个会话|关掉会话|/tmux|/bind|/send|/key)",
        re.IGNORECASE,
    ),
    "cluster": re.compile(
        r"(集群|节点|机器|显存|显卡|内存|负载|日志|调用栈|进程|文件|代码|目录|搜索|磁盘|跑个|任务|取消任务|"
        r"gpu|vram|nvidia|cpu|rss|load|metrics|log|stack|grep|shell|job|worker|vps|dmit|hytron|aliyun|nju-beast|laptop-arch)",
        re.IGNORECASE,
    ),
    "watch": re.compile(
        r"(雷达|监控|早报|午报|晚报|简报|订阅|网页变动|watch|watcher|brief|rss|digest|lore|gitlab)",
        re.IGNORECASE,
    ),
    "worker_bus": re.compile(
        r"(qbot|dot|盲审|派单|审查|复审|ack|worker[_ -]?bus|/review|\bpr\s*#?\d+)",
        re.IGNORECASE,
    ),
    "autonomous": re.compile(
        r"(定时|周期|每隔|每周|每天|cron|轮询|盯住|守卫|热配置|回滚配置|自主任务|后台任务|/tasks|autonomous|task_manage|config_manage|runtime_config)",
        re.IGNORECASE,
    ),
    "web": re.compile(
        r"(https?://|搜一下|查一下|网上查|联网|查资料|总结这[个篇]链接|读一下这[个篇]|web_search|web_fetch|论文|文档链接)",
        re.IGNORECASE,
    ),
}


def route_initial_tool_packs(user_text: str, *, bound_tmux: dict | None = None) -> set[str]:
    """Deterministically select domain tool packs to mount for the first model step."""
    active: set[str] = set()
    text = user_text or ""
    for pack_name, pattern in _PACK_ROUTE_PATTERNS.items():
        if pattern.search(text):
            active.add(pack_name)
    if bound_tmux:
        active.add("tmux")
    return active


def packs_for_skill(skill_name: str) -> tuple[str, ...]:
    """Return tool packs that should auto-mount when a given skill is loaded."""
    return SKILL_TO_PACKS.get((skill_name or "").strip(), ())


def allowed_tool_names_for_packs(active_packs: Iterable[str]) -> set[str]:
    """Compute the full set of exposed tool names for core + active packs."""
    names = set(CORE_TOOL_NAMES)
    for pack in active_packs:
        names.update(TOOL_PACKS.get(pack, ()))
    return names


def filter_schemas_for_packs(all_schemas: list[dict], active_packs: Iterable[str]) -> list[dict]:
    """Filter OpenAI tool schema list down to core + active domain packs."""
    allowed = allowed_tool_names_for_packs(active_packs)
    out: list[dict] = []
    for schema in all_schemas:
        fn = schema.get("function") if isinstance(schema, dict) else None
        name = fn.get("name") if isinstance(fn, dict) else None
        if name in allowed:
            out.append(schema)
    return out


def format_tool_pack_catalog_hint(active_packs: Iterable[str]) -> str:
    """Short system-prompt hint listing unloaded domain tool packs available via tool_pack_load."""
    active = set(active_packs)
    unloaded = [
        f"`{name}`({desc})"
        for name, desc in TOOL_PACK_DESCRIPTIONS.items()
        if name not in active
    ]
    if not unloaded:
        return ""
    return (
        "5. 按需工具包（渐进暴露）：未在当前工具列表中的领域工具可先调 `tool_pack_load(packs=...)` 挂载后再使用："
        + "、".join(unloaded)
        + "。"
    )


def make_tool_pack_loader_tool(active_packs: set[str], available_tool_names: set[str]) -> Tool:
    """Create a per-turn ``tool_pack_load`` tool that mutates ``active_packs`` in place."""

    def _load_packs(packs: str) -> str:
        raw_items = [p.strip().lower() for p in re.split(r"[\s,;，]+", packs or "") if p.strip()]
        if not raw_items:
            return json.dumps(
                {
                    "ok": False,
                    "error": "请提供至少一个工具包名称。",
                    "available_packs": TOOL_PACK_DESCRIPTIONS,
                },
                ensure_ascii=False,
            )
        unknown = [p for p in raw_items if p not in TOOL_PACKS]
        if unknown:
            return json.dumps(
                {
                    "ok": False,
                    "error": f"未知工具包：{', '.join(unknown)}",
                    "available_packs": TOOL_PACK_DESCRIPTIONS,
                },
                ensure_ascii=False,
            )
        mounted: dict[str, list[str]] = {}
        for p in raw_items:
            active_packs.add(p)
            mounted[p] = sorted(TOOL_PACKS[p] & available_tool_names)
        return json.dumps(
            {
                "ok": True,
                "mounted_packs": mounted,
                "active_packs": sorted(active_packs),
            },
            ensure_ascii=False,
        )

    return Tool(
        "tool_pack_load",
        "按领域按需挂载扩展工具包（cluster/tmux/calendar/watch/worker_bus），挂载后下一轮立即可调用对应工具。",
        {
            "packs": Parameter(
                "逗号分隔的工具包名，可选：cluster, tmux, calendar, watch, worker_bus。"
            )
        },
        _load_packs,
        concurrency="shared",
    )
