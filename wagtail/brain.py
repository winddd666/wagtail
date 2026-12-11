"""Wagtail orchestration brain built on nano-agent ToolRegistry, ToolScheduler, RequestContext, and model.chat."""
from __future__ import annotations

from dataclasses import dataclass
import argparse
import json
import pathlib
import re
import sys
from typing import Any

ROOT_DIR = pathlib.Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from context import DEFAULT_TOOL_OUTPUT_CHARS, RequestContext  # noqa: E402
from events import EventSink  # noqa: E402
from model import chat as default_chat  # noqa: E402
from scheduler import ToolScheduler  # noqa: E402
from tool_registry import ToolRegistry  # noqa: E402

from .calendar_tools import configured_calendar_tools  # noqa: E402
from .core_state import WagtailCoreStore, resolve_deepseek_key  # noqa: E402
from .core_tools import CoreStateTools  # noqa: E402
from .hub_tools import DEFAULT_CLUSTER_DIR, HubClient, MultiMachineTools  # noqa: E402
from .llm import LLMProfile, OpenAICompatClient, resolve_llm_profile, resolve_scheduled_model  # noqa: E402
from .protocol import load_token_file  # noqa: E402
from .session import MemoryStore, SessionStore  # noqa: E402
from .skills import SkillStore  # noqa: E402
from .watch_tools import WatchTools  # noqa: E402
from .watcher import UnifiedWatcher, WatchStore  # noqa: E402
from .worker_tools import ExternalWorkerTools  # noqa: E402

DEFAULT_SKILLS_DIR = pathlib.Path(__file__).resolve().parent / "skills"

_CALENDAR_ROUTINE_RE = re.compile(
    r"(日程|提醒|课表|日历|预约|空档|空闲|起床|睡觉|作息|睡眠|运动|早上|上午|中午|下午|晚上|几点|明天|后天|下周|本周|周[一二三四五六日天]|星期[一二三四五六日天]|calendar|schedule|remind|routine)",
    re.IGNORECASE,
)
_ROUTINE_MEMORY_TAGS = frozenset({"calendar", "routine", "reminder", "health", "sleep"})

_CLAIM_MUTATION_RE = re.compile(
    r"(已修改|改好了|都改好了|已更新|已创建|已添加|已设置|已删除|已移除|已取消|已写入|已保存|已安排|已记住|拆好了|已经改好|已经修改|已经创建|已经更新|已经删除|已经设置|已经添加|统一落在|改为.*✅|提醒.*✅)"
)
_DIRECT_WRITE_TOOLS = frozenset({
    "calendar_create_event",
    "calendar_update_event",
    "calendar_delete_event",
    "plan_manage",
    "run_remote_task",
    "cancel_remote_job",
    "worker_dispatch",
    "memory_write",
    "memory_append",
})
_ACTION_WRITE_TOOLS: dict[str, frozenset[str]] = {
    "memory_manage": frozenset({"remember", "forget", "upsert_project"}),
    "session_manage": frozenset({"create", "fork", "pause", "close", "archive", "sync"}),
    "watch_manage": frozenset({"upsert", "enable", "disable", "delete"}),
}


def _claims_mutation(text: str) -> bool:
    return bool(_CLAIM_MUTATION_RE.search(text or ""))


def _successful_write_records(tool_trace: list[dict]) -> list[dict]:
    records: list[dict] = []
    for item in tool_trace or []:
        name = str(item.get("name") or "")
        preview = str(item.get("preview") or "").strip()
        if preview.startswith("错误：") or '"ok": false' in preview.lower():
            continue
        try:
            args = json.loads(item.get("arguments") or "{}")
            if not isinstance(args, dict):
                args = {}
        except (TypeError, ValueError):
            args = {}
        try:
            parsed_res = json.loads(preview)
            result = parsed_res if isinstance(parsed_res, dict) else {}
        except (TypeError, ValueError):
            result = {}
        is_write = False
        if name in _DIRECT_WRITE_TOOLS:
            is_write = True
        elif name in _ACTION_WRITE_TOOLS:
            action = str(args.get("action") or "").strip().lower()
            if action in _ACTION_WRITE_TOOLS[name]:
                is_write = True
            elif name == "session_manage" and action == "resume" and str(args.get("status") or "").strip():
                is_write = True
        if is_write:
            records.append({"name": name, "args": args, "result": result, "preview": preview})
    return records


def _successful_write_tools(tool_trace: list[dict]) -> set[str]:
    return {rec["name"] for rec in _successful_write_records(tool_trace)}


def _has_successful_write_tool(tool_trace: list[dict]) -> bool:
    return bool(_successful_write_records(tool_trace))


_CALENDAR_CLAIM_RE = re.compile(r"(日历|日程|课表|calendar|caldav)", re.IGNORECASE)
_WATCH_CLAIM_RE = re.compile(r"(监控规则|雷达规则|watch_manage|监控项)", re.IGNORECASE)
_CALENDAR_WRITE_TOOLS = frozenset({"calendar_create_event", "calendar_update_event", "calendar_delete_event"})
_CAL_UID_RE = re.compile(r"(?:\buid\b)\s*(?:[:=：]|为|是)?\s*['\"`]?([A-Za-z0-9][A-Za-z0-9_.@:-]*)", re.IGNORECASE)
_CAL_NAME_RE = re.compile(r"(?:calendar|日历)\s*(?:[:=：]|为|是)\s*['\"`]?([^\s,，。;；)）'\"`]+)", re.IGNORECASE)
_CAL_REMINDER_MIN_RE = re.compile(r"(?:提前|提醒[^\d]{0,8}|-PT)(\d+)\s*(?:分钟|分|min|m\b)", re.IGNORECASE)


def _text_overlaps_title(user_text: str, title: str) -> bool:
    low_user = (user_text or "").lower()
    low_title = (title or "").strip().lower()
    if not low_title:
        return False
    if low_title in low_user:
        return True
    # Match any 2+ char contiguous CJK/alphanumeric token from title
    for tok in re.findall(r"[\u4e00-\u9fff]{2,}|[a-z0-9]{2,}", low_title):
        if tok in low_user:
            return True
        if len(tok) >= 3:
            for i in range(len(tok) - 1):
                if tok[i : i + 2] in low_user:
                    return True
    return False


def _calendar_receipt_matches(user_text: str, reply_text: str, records: list[dict]) -> bool:
    cal_recs = [r for r in records if r["name"] in _CALENDAR_WRITE_TOOLS]
    if not cal_recs:
        return False
    utext = user_text or ""
    rtext = reply_text or ""
    combined = f"{utext}\n{rtext}"
    wants_clear_rem = bool(
        re.search(r"(清除提醒|取消提醒|去掉提醒|关闭提醒|不要提醒|(?:删除|删掉|移除).{0,24}(?:提醒|闹钟))", utext)
    )
    wants_keep_event = bool(re.search(r"(保留(?:日程|事件|日历)|不删(?:日程|事件)|不要删(?:日程|事件))", utext))
    wants_delete = (
        not wants_clear_rem
        and not wants_keep_event
        and bool(re.search(r"(删除|删掉|移除|取消.{0,6}(?:日程|事件|日历)|\bdelete\b)", utext, re.IGNORECASE))
    )
    wants_update = (
        wants_clear_rem
        or wants_keep_event
        or bool(
            re.search(
                r"(修改|改成|改为|调整|更新|改到|提前|推迟|延后|取消提醒|删除提醒|清除提醒|\bupdate\b)",
                utext,
                re.IGNORECASE,
            )
        )
    )
    wants_create = bool(re.search(r"(新建|创建|添加|加一个|新增|\bcreate\b)", utext, re.IGNORECASE))

    if wants_clear_rem or wants_keep_event:
        cal_recs = [r for r in cal_recs if r["name"] == "calendar_update_event"]
    elif wants_delete and not wants_update and not wants_create:
        cal_recs = [r for r in cal_recs if r["name"] == "calendar_delete_event"]
    elif wants_update and not wants_create and not wants_delete:
        cal_recs = [r for r in cal_recs if r["name"] == "calendar_update_event"]
    elif wants_create and not wants_update and not wants_delete:
        cal_recs = [r for r in cal_recs if r["name"] == "calendar_create_event"]
    else:
        return False
    if not cal_recs:
        return False

    explicit_uids = {u.lower() for u in _CAL_UID_RE.findall(utext)}
    explicit_cals = {c.lower() for c in _CAL_NAME_RE.findall(utext)}
    for known_cal in ("个人日历", "南大课表"):
        if known_cal in utext:
            explicit_cals.add(known_cal.lower())
    rem_mins = _CAL_REMINDER_MIN_RE.findall(utext)
    target_rem_min = int(rem_mins[-1]) if rem_mins else None

    required_fields: set[str] = set()
    if re.search(r"(地点|位置|教室|地址|房间|\blocation\b)", combined, re.IGNORECASE):
        required_fields.add("location")
    if re.search(r"(标题|名称|主题|改名|重命名|\btitle\b|\bsummary\b)", combined, re.IGNORECASE):
        required_fields.add("title")
    if re.search(r"(备注|说明|描述|详情|\bnotes?\b|\bdescription\b)", combined, re.IGNORECASE):
        required_fields.add("description")
    if re.search(r"(改到.{0,6}\d|时间|推迟|延后|提前到|开始时间|结束时间|\bstart\b|\bend\b|\d{1,2}:\d{2}|\d{4}-\d{2}-\d{2})", combined, re.IGNORECASE):
        required_fields.add("time")
    if re.search(r"(全天|\ball_day\b)", combined, re.IGNORECASE):
        required_fields.add("all_day")
    if wants_clear_rem or target_rem_min is not None or re.search(r"(提醒|闹钟|\breminder\b|\bvalarm\b)", combined, re.IGNORECASE):
        required_fields.add("reminder_minutes")

    utext_low = utext.lower()
    for rec in cal_recs:
        args = rec["args"]
        res = rec["result"]
        rec_uid = str(res.get("uid") or args.get("uid") or "").strip()
        rec_cal = str(res.get("calendar") or args.get("calendar") or "个人日历").strip()
        rec_title = str(res.get("title") or args.get("title") or "").strip()

        if explicit_uids:
            if not rec_uid or rec_uid.lower() not in explicit_uids:
                continue
        elif rec["name"] in ("calendar_update_event", "calendar_delete_event"):
            uid_hit = bool(rec_uid and rec_uid.lower() in utext_low)
            title_hit = _text_overlaps_title(utext, rec_title)
            if (rec_uid or rec_title) and not (uid_hit or title_hit):
                continue

        if explicit_cals and rec_cal.lower() not in explicit_cals:
            continue

        if rec["name"] == "calendar_update_event":
            if not required_fields:
                continue
            field_mismatch = False
            for fkey in ("location", "title", "description"):
                if fkey in required_fields:
                    val = args.get(fkey)
                    if val is None:
                        field_mismatch = True
                        break
                    val_s = str(val).strip().lower()
                    if val_s and val_s not in utext_low:
                        field_mismatch = True
                        break
            if field_mismatch:
                continue
            if "time" in required_fields and args.get("start") is None and args.get("end") is None:
                continue
            if "all_day" in required_fields and args.get("all_day") is None:
                continue
            if "reminder_minutes" in required_fields:
                if args.get("reminder_minutes") is None:
                    continue
                if wants_clear_rem:
                    res_rems = res.get("reminders")
                    if args.get("reminder_minutes") != -1 or (res_rems is not None and res_rems != []):
                        continue
                elif target_rem_min is not None:
                    res_rems = [str(x).upper() for x in (res.get("reminders") or [])]
                    expected_triggers = {f"-PT{target_rem_min}M"}
                    if target_rem_min == 0:
                        expected_triggers.add("PT0M")
                    if args.get("reminder_minutes") != target_rem_min or (res_rems and not (expected_triggers & set(res_rems))):
                        continue

        return True
    return False


def _write_receipt_matches_target(user_text: str, reply_text: str, tool_trace: list[dict]) -> bool:
    records = _successful_write_records(tool_trace)
    if not records:
        return False
    written = {r["name"] for r in records}
    combined = f"{user_text or ''}\n{reply_text or ''}"
    if _CALENDAR_CLAIM_RE.search(combined) and not _calendar_receipt_matches(user_text, reply_text, records):
        return False
    if _WATCH_CLAIM_RE.search(combined) and "watch_manage" not in written:
        return False
    return True

_APPROVAL_PROMPT_STRICT = """3. 变更审批边界（铁律）：
   - 任何启动或取消远程任务（`job_start` / `job_cancel`）都只能调用 `propose_remote_action` 提交待确认申请，绝不会立即执行。
   - 任何修改主力机 `tmux` 会话的操作（`tmux_new` / `tmux_send` / `tmux_interrupt` / `tmux_kill`）都只能调用 `propose_tmux_action` 提交待确认申请。
   - 提交后立即结束工具调用，向用户列出待确认动作并请用户回复 `ok`（或 `cancel` 取消）。只有收到系统返回的真实执行结果后，才能说明操作已执行。"""

_APPROVAL_PROMPT_DIRECT = """3. 远程命令与变更边界：
   - 在 `sandbox_exec` 节点（如 `nju-beast`、`laptop-arch`）做只读诊断、查进程、跑状态/额度 CLI（如 `magpie`、`nvidia-smi`、`ps`）时，直接调用 `remote_shell` 执行，不要反复向用户索要 `ok`；本地安全墙会自动拦截危险或读取凭据的命令。
   - 查看 `nju-beast` / `laptop-arch` 上的交互式终端状态直接调用只读 `tmux_list` 与 `tmux_capture`（Tier-0 VPS 不支持 tmux）；但任何新建 `tmux` 会话、向窗格发命令（`tmux_send`）、发 `C-c` 中断（`tmux_interrupt`）或关闭窗格/会话（`tmux_kill`）**必须**调用 `propose_tmux_action` 走人工确认（`remote_shell` 会硬性拦截写操作 tmux 命令）。
   - 在 Tier-0 VPS 节点上直接使用 `host_metrics` 和白名单 `run_remote_task`。
   - 仅对高风险破坏性变更或用户明确要求先确认的操作才需停下来请用户确认。"""

_BASE_SYSTEM_PROMPT = """你是个人多机助手 Wagtail（运行于自研 nano-agent 控制内核之上），统一用中文回复。
核心原则：
1. 事实纪律：只陈述工具实际返回的在线状态、指标、日志、调用栈和文件内容；严禁编造数字或未调用工具的内容。声称已创建、修改、更新或删除日程、记忆、任务或任何外部状态前，必须先实际调用对应写工具并确认返回成功，严禁只读查询后编造“已修改/改好了”回执。
2. 工具使用：
   - 查集群概览用 `list_workers`，查单机指标/GPU/服务用 `host_metrics`（多个只读调用会并发执行）。
   - 查任务状态用 `remote_job_status`，读增量日志用 `remote_job_logs`，看卡死原因或 Python 实时调用栈用 `remote_job_inspect`；查主力机（`nju-beast` / `laptop-arch`）上的活跃 `tmux` 终端与本地 CLI Agent（固定仅使用 **`agyp`** 与 **`codexp`** 两个 Plus 隔离账号预设）用 `tmux_list` / `tmux_capture`，托管控制用 `propose_tmux_action`。
   - 极速托管 CLI Agent 守则（减少来回等待）：
     * Agent 预设固定仅允许 `agyp` 和 `codexp`（用户口头说“开个 agy / codex”一律填 `agent="agyp"` 或 `agent="codexp"`，严禁启动裸 `agy` 或裸 `codex`）。
     * 用户要求开会话、发指令或关会话时：**直接一步调用 `propose_tmux_action`**（仅在未知现有会话名时可先调一次 `tmux_list`，**严禁**在提案前调 `remote_shell` 跑 `ls / stat / date / ps` 做冗余前置核查，Worker 执行时会自动校验目录与重名）；待确认回复保持 **5 行以内**的极简卡片，禁止写长篇核查报告。
     * `tmux_new(agent=...)` 在批准执行时会自动跳过升级提示并自动确认该目录的 `modal_trust` 信任弹窗；若用户开会话时已说明首条任务，直接把任务填进 `tmux_new` 的 `prompt` 参数一次批准完成。若需重建同名会话，可在同一轮依次调用 `tmux_kill` 与 `tmux_new`（系统会在一次批准后按序依次执行）。
     * 向已有窗格发长文本前若不确定状态，看 `tui_state`：若处于 `modal_approval` / `modal_trust`，先用 `tmux_interrupt` 发按键确认后再 `tmux_send`。
   - 读白名单机器文件用 `remote_read_file`；搜文件前先用 `context_index` / `remote_list_files` 锁定具体子目录再 `remote_grep`，避免直接对大根目录全盘正则扫描；若节点返回 `worker_busy` 勿反复重试。
   - 需要操作规范时先 `skill_list` 再按需 `skill_load`；长工具输出若被节选，可用 `read_tool_result` 按字符偏移取回原文。
   - 管理主动雷达监控（GitHub Issue/PR、集群节点、RSS、网页变动与早报）用 `watch_manage`。
{approval_section}
4. Logical Session 与按需记忆（三层 LCM 变焦与防唠叨纪律）：
   - 需要跨会话衔接时先用 `context_index` 看轻量元数据，再用 `session_manage(action="resume")` 取回常驻默契、近期现场与折叠章节目录；若用户追问刚在开发机 `agyp`/`codexp` 聊到哪了，先调 `session_manage(action="sync")` 拉齐最新增量；需要翻看某段已折叠的历史章节细节时调 `session_manage(action="expand", episode_id=...)`。闲聊或单步问答绝不手动建 Session。
   - 取回的背景记忆与旧会话摘要仅作静默参考：当前话题无关时绝不主动提及或反复复述；不记录密钥或瞬时监控读数；修改 `always` 规则或 `forget` 前必须先获用户明确确认。"""


@dataclass(frozen=True)
class BrainReply:
    session_id: str
    text: str
    pending_approval: dict | None
    tool_trace: list[dict]
    model_calls: int


class WagtailBrain:
    """Stateful multi-turn Wagtail loop integrating Hub tools, Memory, Skills, Session compaction, and HITL."""

    def __init__(
        self,
        hub: HubClient,
        state_dir: str | pathlib.Path,
        *,
        skills_dir: str | pathlib.Path | None = None,
        chat_fn=None,
        smart_chat_fn=None,
        llm_profile: LLMProfile | None = None,
        smart_llm_profile: LLMProfile | None = None,
        extra_system_prompt: str = "",
        allow_direct_named_tasks: bool = False,
        expose_legacy_memory_tools: bool = False,
        max_calls: int = 16,
        tool_output_chars: int = DEFAULT_TOOL_OUTPUT_CHARS,
        worker_tools_factory=None,
    ):
        if max_calls < 1:
            raise ValueError("max_calls must be >= 1")
        self.hub = hub
        self.state_dir = pathlib.Path(state_dir)
        self.state_dir.mkdir(parents=True, exist_ok=True)
        self.core = WagtailCoreStore(self.state_dir)
        self.watch_store = WatchStore(self.state_dir)
        self.watcher = UnifiedWatcher(self.watch_store, hub=self.hub, core_store=self.core)
        self.memory = MemoryStore(self.state_dir)
        self.sessions = SessionStore(self.state_dir)
        self.skills = SkillStore(skills_dir or DEFAULT_SKILLS_DIR)
        self.llm_profile = llm_profile
        self.smart_llm_profile = smart_llm_profile
        self.extra_system_prompt = (extra_system_prompt or "").strip()
        self.allow_direct_named_tasks = bool(allow_direct_named_tasks)
        self.expose_legacy_memory_tools = bool(expose_legacy_memory_tools)
        self.chat_fn = chat_fn
        self.smart_chat_fn = smart_chat_fn
        self._scheduled_client_cache: dict[tuple[str, str, str], OpenAICompatClient] = {}
        self.max_calls = max_calls
        self.tool_output_chars = tool_output_chars
        self._worker_tools_factory = worker_tools_factory or (lambda: ExternalWorkerTools(self.state_dir))

    def close(self) -> None:
        self.watch_store.close()
        self.core.close()

    def _load_on_demand_routine_context(self, user_text: str) -> str:
        if not _CALENDAR_ROUTINE_RE.search(user_text or ""):
            return ""
        try:
            items = self.core.list_memories(load_policy="pull_only", limit=50)
        except Exception:
            return ""
        matched: list[str] = []
        for item in items:
            raw_tags = item.get("tags") or []
            tags = {str(t).strip().lower() for t in raw_tags if str(t).strip()}
            if not (tags & _ROUTINE_MEMORY_TAGS):
                continue
            title = str(item.get("title") or "").strip()
            content = str(item.get("content") or "").strip()
            if title and content:
                matched.append(f"- **{title}**：{content}")
            elif content:
                matched.append(f"- {content}")
            if len(matched) >= 6:
                break
        return "\n".join(matched)

    def _build_system_prompt(
        self,
        session_summary: str,
        *,
        bound_tmux: dict | None = None,
        on_demand_context: str = "",
    ) -> str:
        approval_section = _APPROVAL_PROMPT_DIRECT if self.allow_direct_named_tasks else _APPROVAL_PROMPT_STRICT
        parts = [_BASE_SYSTEM_PROMPT.format(approval_section=approval_section)]
        if self.extra_system_prompt:
            parts.append("\n## 渠道与格式要求\n" + self.extra_system_prompt)
        always_rules = self.core.load_always_rules_block()
        if always_rules:
            parts.append("\n## 核心行为规则（always）\n" + always_rules)
        if on_demand_context:
            parts.append("\n## 按需加载的日程与作息偏好（pull_only）\n" + on_demand_context)
        if isinstance(bound_tmux, dict) and bound_tmux.get("worker_id") and bound_tmux.get("target"):
            parts.append(
                "\n## 当前绑定的 tmux 终端窗格\n"
                f"- 默认目标：`{bound_tmux['worker_id']}` → `{bound_tmux['target']}`\n"
                "- 当用户提到“看看终端/跑到哪了/发条命令/停掉它”且未另指其他机器或窗格时，默认对该绑定窗格调用 `tmux_capture` 或 `propose_tmux_action`。"
            )
        if session_summary:
            parts.append("\n## 本会话较早轮次压缩摘要\n" + session_summary)
        return "\n".join(parts)

    def _resolve_chat_fn(self, tier: str = "resident"):
        if tier == "smart" and self.smart_chat_fn is not None:
            return self.smart_chat_fn
        if tier != "smart" and self.chat_fn is not None:
            return self.chat_fn

        # Respect injected resident chat_fn when no independent smart tier is explicitly configured
        if tier == "smart" and self.chat_fn is not None and not self._has_independent_smart_tier():
            return self.chat_fn

        sched_model = resolve_scheduled_model("smart" if tier == "smart" else "resident")
        if sched_model:
            base_prof = (
                (self.smart_llm_profile or self.llm_profile or resolve_llm_profile("smart") or resolve_llm_profile("resident"))
                if tier == "smart"
                else (self.llm_profile or resolve_llm_profile("resident"))
            )
            if base_prof is not None:
                cache_key = (base_prof.base_url, sched_model, "smart" if tier == "smart" else "resident")
                client = self._scheduled_client_cache.get(cache_key)
                if client is None:
                    dyn_prof = LLMProfile(
                        base_url=base_prof.base_url,
                        model=sched_model,
                        api_key=base_prof.api_key,
                        timeout_s=base_prof.timeout_s,
                        temperature=base_prof.temperature,
                        role="smart" if tier == "smart" else "resident",
                    )
                    client = OpenAICompatClient(dyn_prof)
                    self._scheduled_client_cache[cache_key] = client
                return client.chat

        if tier == "smart":
            prof = self.smart_llm_profile or resolve_llm_profile("smart")
            if prof is not None:
                self.smart_llm_profile = prof
                self.smart_chat_fn = OpenAICompatClient(prof).chat
                return self.smart_chat_fn
            if self.chat_fn is not None:
                return self.chat_fn
        prof = self.llm_profile or resolve_llm_profile("resident")
        if prof is not None:
            self.llm_profile = prof
            self.chat_fn = OpenAICompatClient(prof).chat
            return self.chat_fn
        resolve_deepseek_key()
        return default_chat

    def _call_model(self, messages: list[dict], schemas: list[dict] | None, *, tier: str = "resident") -> dict:
        fn = self._resolve_chat_fn(tier=tier)
        return fn(messages, tools=schemas)

    def polish_notification(self, raw_text: str, *, kind: str = "alert") -> str:
        """Pass a 0-LLM alert/brief through one lightweight resident-LLM polish step; fallback to raw_text on any error."""
        text = (raw_text or "").strip()
        if not text:
            return text
        prompt_map = {
            "alert": "下面是一条 0-LLM 雷达捕获的即时事件原文。请用极简、自然的中文重新组织成易读短提醒（合并同类项、突出行动点），严禁编造任何未出现的数字/时间/链接，必须保留所有关键 URL。",
            "morning": "下面是一份 0-LLM 拼接的 09:00 早报原文。请整理成一份清爽、有重点的中文早报（严格保留原文给出的日期与星期、全部课程时间/地点、活跃会话和关键链接，禁止自行推算或改写星期，去掉机械措辞，控制在 12 行以内），严禁编造事实。",
            "midday": "下面是一份 0-LLM 拼接的 12:30 午报增量原文。请精炼成 3–6 行高信号中文简报，保留原文关键链接，严禁编造事实。",
            "evening": "下面是一份 0-LLM 拼接的 18:30 晚报增量原文。请精炼成 3–6 行高信号中文简报，保留原文关键链接，严禁编造事实。",
        }
        sys_parts = [
            "你是个人助手 Wagtail 的消息编辑。原则：简洁克制、不唠叨、只基于提供的原文改写、绝不编造事实或丢弃链接。"
        ]
        if self.extra_system_prompt:
            sys_parts.append(self.extra_system_prompt)
        always_rules = self.core.load_always_rules_block()
        if always_rules:
            sys_parts.append(always_rules)
        msgs = [
            {"role": "system", "content": "\n\n".join(sys_parts)},
            {"role": "user", "content": f"{prompt_map.get(kind, prompt_map['alert'])}\n\n---\n{text}"},
        ]
        try:
            resp = self._call_model(msgs, None, tier="resident")
            polished = str(resp.get("content") or "").strip()
            return polished if polished else text
        except Exception:
            return text

    def _has_independent_smart_tier(self) -> bool:
        if self.smart_chat_fn is not None:
            return True
        if self.smart_llm_profile is not None:
            return True
        if resolve_scheduled_model("smart") is not None:
            return True
        return resolve_llm_profile("smart") is not None

    def _review_unverified_mutation(
        self,
        user_text: str,
        tool_trace: list[dict],
        draft_reply: str,
    ) -> tuple[bool, str]:
        """Use the smart tier as a lightweight Reviewer when a resident draft claims a mutation with 0 write tools."""
        if not self._has_independent_smart_tier():
            return False, "回复声称已完成修改，但本轮未成功调用任何写工具。"
        trace_summary = "\n".join(
            f"- {t['name']}({str(t.get('arguments') or '')[:120]}) -> {str(t.get('preview') or '')[:120]}"
            for t in tool_trace[-8:]
        ) or "（本轮未调用任何工具）"
        review_msgs = [
            {
                "role": "system",
                "content": (
                    "你是严格的事实复核官（Reviewer）。判断助手草稿是否存在“未真正执行对应写工具却声称已修改/已创建/已删除/已设置”的幻觉。\n"
                    "只输出一行 JSON：{\"pass\": true/false, \"reason\": \"一句话原因\"}。\n"
                    "硬性核验规则：必须核对工具轨迹里实际调用的具体工具名和参数是否与草稿声称完成的操作目标一致；"
                    "若草稿声称修改了日历/日程但轨迹里只有无关写工具（如 plan_manage）或待审批提案（propose_*），必须输出 pass=false。"
                ),
            },
            {
                "role": "user",
                "content": (
                    f"【用户请求】\n{user_text}\n\n"
                    f"【本轮实际工具轨迹】\n{trace_summary}\n\n"
                    f"【助手草稿回复】\n{draft_reply}"
                ),
            },
        ]
        try:
            resp = self._call_model(review_msgs, None, tier="smart")
            raw = str(resp.get("content") or "").strip()
            m = re.search(r"\{.*\}", raw, re.DOTALL)
            if m:
                parsed = json.loads(m.group(0))
                if isinstance(parsed, dict) and isinstance(parsed.get("pass"), bool):
                    return parsed["pass"], str(parsed.get("reason") or "").strip()
        except Exception:
            pass
        return False, "Reviewer 复核未通过：草稿声称已完成写操作但未见对应写工具调用。"

    def investigate_ops_incident(
        self,
        incident_text: str,
        *,
        session_id: str = "ops-triage",
        double_check: bool = True,
    ) -> tuple[str, dict | None]:
        """Run strictly read-only ops investigation via resident brain, then double-check via smart Critic tier."""
        raw = (incident_text or "").strip()
        if not raw:
            return raw, None
        triage_prompt = (
            "收到一条经防抖确认的运维事件：\n"
            f"{raw}\n\n"
            "请你作为一级运维执行严格只读排查：\n"
            "1. 先调用 list_workers 确认实时状态；若目标节点已显示 online=false，不要再向该离线节点调用 host_metrics/remote_job_status（避免等待超时），直接基于 list_workers 与在线节点信息汇总；仅限只读工具，严禁直接修改生产状态；\n"
            "2. 给出 3 行以内的初步根因、关键证据与建议的下一步动作（若需变更只给建议，不擅自执行）。"
        )
        try:
            reply = self.turn(session_id, triage_prompt, tier="resident", readonly_ops=True)
            draft = (reply.text or "").strip()
            pending = reply.pending_approval
        except Exception:
            return raw, None

        if not draft:
            return raw, pending

        if not double_check:
            return draft, pending

        # Second-opinion Critic review on smart tier (heterogeneous model double-check when configured)
        independent_smart = self._has_independent_smart_tier()
        critic_msgs = [
            {
                "role": "system",
                "content": (
                    "你是保守派 SRE 复核官（Critic）。请审阅一级运维的排查结论，输出给不熟悉运维细节的机主看：\n"
                    "1. 核对结论是否有真实证据支撑，标出任何推测或不确定处；\n"
                    "2. 给出风险评级（低风险可观测 / 中风险可逆 / 高风险需人工拍板）；\n"
                    "3. 用不超过 6 行简洁中文输出最终交接卡，包含：现象、已查证据、风险评级与建议动作。"
                ),
            },
            {
                "role": "user",
                "content": f"【原始告警】\n{raw}\n\n【一级排查草稿】\n{draft}",
            },
        ]
        try:
            critic_resp = self._call_model(critic_msgs, None, tier="smart")
            reviewed = str(critic_resp.get("content") or "").strip()
            if reviewed:
                heading = "**Wagtail 双模型运维会诊**" if independent_smart else "**Wagtail 运维复核（单模型同档复检）**"
                return f"{heading}\n{reviewed}", pending
        except Exception:
            pass
        return f"**Wagtail 运维初判（单模型）**\n{draft}", pending

    READONLY_OPS_TOOLS = frozenset({
        "list_workers",
        "host_metrics",
        "remote_job_status",
        "remote_job_logs",
        "remote_job_inspect",
        "remote_read_file",
        "tmux_list",
        "tmux_capture",
        "read_tool_result",
    })

    def _build_registry(
        self,
        ctx: RequestContext,
        *,
        readonly_ops: bool = False,
        allow_calendar: bool = True,
    ) -> tuple[ToolRegistry, MultiMachineTools, ExternalWorkerTools]:
        mm_tools = MultiMachineTools(
            self.hub,
            allow_direct_named_tasks=False if readonly_ops else self.allow_direct_named_tasks,
        )
        worker_tools = self._worker_tools_factory()
        if readonly_ops:
            allowed = [t for t in [*mm_tools.tools(), ctx.result_tool()] if t.name in self.READONLY_OPS_TOOLS]
            return ToolRegistry(allowed), mm_tools, worker_tools
        core_tools = CoreStateTools(
            self.core,
            hub=self.hub,
            actor="wagtail-brain",
            export_dir=self.state_dir / "markdown-view",
            sync_chat_fn=self.smart_chat_fn or self.chat_fn,
        )
        watch_tools = WatchTools(self.watcher)
        calendar_tools = configured_calendar_tools() if allow_calendar else []
        return ToolRegistry([
            *mm_tools.tools(),
            *core_tools.tools(),
            *watch_tools.tools(),
            *worker_tools.tools(),
            *calendar_tools,
            *self.skills.tools(),
            *(self.memory.tools() if self.expose_legacy_memory_tools else ()),
            ctx.result_tool(),
        ]), mm_tools, worker_tools

    def turn(
        self,
        session_id: str,
        user_text: str,
        *,
        tier: str = "resident",
        readonly_ops: bool = False,
        allow_calendar: bool = True,
        max_calls_override: int | None = None,
    ) -> BrainReply:
        eff_tier = tier
        eff_text = user_text
        for prefix in ("/think ", "/smart "):
            if eff_text.startswith(prefix):
                eff_tier = "smart"
                eff_text = eff_text[len(prefix):].strip()
                break

        state = self.sessions.load(session_id)
        sid = state["session_id"]
        self.sessions.append_raw_event(sid, "user", {"content": eff_text, "tier": eff_tier})

        ctx = RequestContext(self.tool_output_chars)
        registry, mm_tools, worker_tools = self._build_registry(
            ctx, readonly_ops=readonly_ops, allow_calendar=allow_calendar
        )
        schemas = registry.schemas()
        events = EventSink()

        on_demand_ctx = self._load_on_demand_routine_context(eff_text)
        messages: list[dict] = [
            {
                "role": "system",
                "content": self._build_system_prompt(
                    state.get("summary") or "",
                    bound_tmux=state.get("bound_tmux"),
                    on_demand_context=on_demand_ctx,
                ),
            },
            *list(state.get("recent_turns") or []),
            {"role": "user", "content": eff_text},
        ]

        tool_trace: list[dict] = []
        model_calls = 0
        final_text = ""
        busy_streak = 0
        error_sig_counts: dict[tuple[str, str], int] = {}

        eff_max_calls = max(1, int(max_calls_override)) if max_calls_override is not None else self.max_calls
        for step in range(eff_max_calls):
            is_final_step = step == eff_max_calls - 1
            has_pending = bool(mm_tools.pending_approvals or worker_tools.pending_approvals)
            use_schemas = None if (has_pending or is_final_step) else schemas
            model_calls += 1
            request_msgs = ctx.build(messages)
            if is_final_step and tool_trace and not has_pending:
                request_msgs = [
                    *request_msgs,
                    {
                        "role": "system",
                        "content": "已到达本轮工具调用收口步骤，请直接基于已获取的工具结果用中文给出清晰总结，不要再调用工具。",
                    },
                ]
            assistant_msg = self._call_model(request_msgs, use_schemas, tier=eff_tier)
            messages.append(assistant_msg)
            self.sessions.append_raw_event(sid, "assistant", {"message": assistant_msg})

            calls = assistant_msg.get("tool_calls") or []
            if not calls:
                final_text = (assistant_msg.get("content") or "").strip()
                break

            if mm_tools.pending_approvals or worker_tools.pending_approvals:
                # Defensive guard: do not run extra tools after any approval proposal is staged.
                final_text = (assistant_msg.get("content") or "").strip()
                break

            if is_final_step:
                # Model emitted tool_calls even without tool schemas on the final step; do not execute dead-end calls.
                final_text = (assistant_msg.get("content") or "").strip()
                break

            scheduler = ToolScheduler(registry, events)
            results = scheduler.run(calls)
            batch_had_busy = False
            doom_triggered = False
            for call, res in zip(calls, results):
                fn = call.get("function") or {}
                tname = fn.get("name", "")
                targs = fn.get("arguments", "")
                tool_trace.append({"name": tname, "arguments": targs, "preview": res[:200]})
                tool_msg = {"role": "tool", "tool_call_id": call["id"], "content": res}
                messages.append(tool_msg)
                self.sessions.append_raw_event(
                    sid,
                    "tool",
                    {"tool_call_id": call["id"], "name": tname, "arguments": targs, "content": res},
                )
                if "worker_busy" in res or res.strip() in ("错误：queued", "错误：dispatched"):
                    batch_had_busy = True
                if res.startswith("错误："):
                    sig = (tname, targs)
                    error_sig_counts[sig] = error_sig_counts.get(sig, 0) + 1
                    if error_sig_counts[sig] >= 2:
                        doom_triggered = True
            if batch_had_busy:
                busy_streak += 1
                if busy_streak >= 2:
                    doom_triggered = True
            else:
                busy_streak = 0
            if doom_triggered:
                messages.append(
                    {
                        "role": "system",
                        "content": (
                            "[DOOM-LOOP GUARD] 检测到连续重复失败或同一节点持续繁忙（worker_busy）。"
                            "请立即停止重复相同调用，缩小搜索路径/换用其他工具，或直接基于已有结果向用户说明。"
                        ),
                    }
                )
        all_pending = [*mm_tools.pending_approvals, *worker_tools.pending_approvals]
        # 0ms deterministic mutation-hallucination guard -> Reviewer -> auto-escalate to smart tier
        if (
            eff_tier == "resident"
            and not readonly_ops
            and not all_pending
            and final_text
            and _claims_mutation(final_text)
            and not _has_successful_write_tool(tool_trace)
        ):
            model_calls += 1 if self._has_independent_smart_tier() else 0
            review_ok, review_reason = self._review_unverified_mutation(eff_text, tool_trace, final_text)
            if not review_ok:
                # Immediately discard the rejected hallucinated draft so fail-open can never leak it
                final_text = ""
                eff_tier = "smart"
                messages.append(
                    {
                        "role": "system",
                        "content": (
                            f"[REVIEWER REJECTED] 上一轮草稿未通过事实复核：{review_reason or '未调用写工具却声称已完成修改'}。\n"
                            "现在已升级到高阶模型接管：请基于已有只读结果立即真正调用所需的写工具完成用户请求，并在收到工具成功返回后再如实回复。"
                        ),
                    }
                )
                escalated_text = ""
                for esc_step in range(4):
                    esc_final = esc_step == 3
                    esc_pending = bool(mm_tools.pending_approvals or worker_tools.pending_approvals)
                    esc_schemas = None if (esc_pending or esc_final) else schemas
                    model_calls += 1
                    esc_msg = self._call_model(ctx.build(messages), esc_schemas, tier="smart")
                    messages.append(esc_msg)
                    self.sessions.append_raw_event(sid, "assistant", {"message": esc_msg, "tier": "smart", "escalated": True})
                    esc_calls = esc_msg.get("tool_calls") or []
                    if not esc_calls or esc_pending or esc_final:
                        escalated_text = (esc_msg.get("content") or "").strip()
                        break
                    esc_scheduler = ToolScheduler(registry, events)
                    esc_results = esc_scheduler.run(esc_calls)
                    for call, res in zip(esc_calls, esc_results):
                        fn = call.get("function") or {}
                        tname = fn.get("name", "")
                        targs = fn.get("arguments", "")
                        tool_trace.append({"name": tname, "arguments": targs, "preview": res[:200]})
                        tool_msg = {"role": "tool", "tool_call_id": call["id"], "content": res}
                        messages.append(tool_msg)
                        self.sessions.append_raw_event(
                            sid,
                            "tool",
                            {"tool_call_id": call["id"], "name": tname, "arguments": targs, "content": res},
                        )
                all_pending = [*mm_tools.pending_approvals, *worker_tools.pending_approvals]
                esc_verified = False
                if escalated_text:
                    if not _claims_mutation(escalated_text):
                        esc_verified = True
                    elif _write_receipt_matches_target(eff_text, escalated_text, tool_trace):
                        if self._has_independent_smart_tier():
                            model_calls += 1
                            recheck_ok, _ = self._review_unverified_mutation(eff_text, tool_trace, escalated_text)
                            esc_verified = recheck_ok
                        else:
                            esc_verified = True
                if esc_verified:
                    final_text = escalated_text
                else:
                    final_text = (
                        "⚠️ 本轮未能核验到与请求目标匹配的写工具成功回执（复核未通过），并未确认修改落盘；"
                        "请核实参数后重试。"
                    )

        if not final_text and tool_trace and not all_pending:
            # Force one clean text-only synthesis pass with NO tool_calls in history so findings are never discarded.
            trace_lines = [
                f"- {t['name']}({t['arguments'][:120]}): {t['preview']}"
                for t in tool_trace[-12:]
            ]
            synth_msgs = [
                {
                    "role": "system",
                    "content": self._build_system_prompt(
                        state.get("summary") or "",
                        bound_tmux=state.get("bound_tmux"),
                    ),
                },
                {
                    "role": "user",
                    "content": (
                        f"用户原问题：{eff_text}\n\n"
                        "本轮已收集到的工具结果摘要如下（已达工具步数上限，请勿再调用任何工具）：\n"
                        + "\n".join(trace_lines)
                        + "\n\n请直接用中文汇总目前已查到的关键结论，并简短说明还缺哪部分信息（如有）。"
                    ),
                },
            ]
            try:
                model_calls += 1
                synth_msg = self._call_model(synth_msgs, None, tier=eff_tier)
                final_text = (synth_msg.get("content") or "").strip()
            except Exception:
                final_text = ""

        if not final_text:
            final_text = "（已达到本轮工具调用上限，请缩小问题范围后重试。）"

        if len(all_pending) > 1 and all(p.get("kind") != "worker_dispatch" for p in all_pending):
            pending = dict(all_pending[0])
            pending["steps"] = [dict(p) for p in all_pending]
            step_lines = [
                f"{idx}. {p.get('action')} @ {p.get('worker_id')} {json.dumps(p.get('params') or {}, ensure_ascii=False)}"
                for idx, p in enumerate(all_pending, 1)
            ]
            final_text = (final_text + "\n\n📋 本次批准将按顺序依次执行：\n" + "\n".join(step_lines)).strip()
        else:
            pending = all_pending[-1] if all_pending else None
            if len(all_pending) > 1:
                skipped_labels = ", ".join(f"{p.get('action')}({p.get('approval_id')})" for p in all_pending[:-1])
                final_text = (final_text + f"\n\n（注：本轮仅保留最新待审批项，其余未入队项需单独申请：{skipped_labels}）").strip()
        if pending is not None and not final_text:
            final_text = (
                f"已生成待确认操作（{pending['action']} @ {pending['worker_id']}），"
                "请确认是否执行（ok / cancel）。"
            )
        if pending is not None:
            state["pending_approval"] = pending
            self.sessions.append_raw_event(sid, "approval.pending", {"approval": pending})
        else:
            # Preserve any background pending_approval written concurrently while LLM was running
            try:
                latest_state = self.sessions.load(sid)
                if isinstance(latest_state, dict) and latest_state.get("pending_approval") and not state.get("pending_approval"):
                    state["pending_approval"] = latest_state["pending_approval"]
            except Exception:
                pass

        state["recent_turns"].append({"role": "user", "content": user_text})
        state["recent_turns"].append({"role": "assistant", "content": final_text})
        self.sessions.compact_if_needed(state)
        self.sessions.save(state)
        return BrainReply(
            session_id=sid,
            text=final_text,
            pending_approval=pending,
            tool_trace=tool_trace,
            model_calls=model_calls,
        )

    def resolve_approval(self, session_id: str, approve: bool, *, approval_id: str | None = None) -> BrainReply:
        state = self.sessions.load(session_id)
        sid = state["session_id"]
        pending = state.get("pending_approval")
        if not pending:
            return BrainReply(
                session_id=sid,
                text="当前会话没有待确认的远程操作。",
                pending_approval=None,
                tool_trace=[],
                model_calls=0,
            )

        aid = pending["approval_id"]
        batch_steps = list(pending.get("steps") or [pending])
        valid_aids = {str(s.get("approval_id") or "") for s in batch_steps} | {str(aid)}
        if approval_id is not None and approval_id.strip() and approval_id.strip() not in valid_aids:
            return BrainReply(
                session_id=sid,
                text=f"该审批按钮（{approval_id.strip()}）已过期，当前待确认项为 {aid}，请操作最新的审批卡片。",
                pending_approval=pending,
                tool_trace=[],
                model_calls=0,
            )

        if not approve:
            state["pending_approval"] = None
            self.sessions.save(state)
            if pending.get("kind") == "worker_dispatch":
                p = pending.get("params") or {}
                w_label = ", ".join(p["workers"]) if isinstance(p.get("workers"), list) and p.get("workers") else str(p.get("worker") or "?")
                msg = f"已取消外部派单申请：{w_label} → {p.get('dispatch_repo')}。"
            else:
                inflight_steps = [s for s in batch_steps if str(s.get("task_id") or "").strip()]
                unrun_steps = [s for s in batch_steps if not str(s.get("task_id") or "").strip()]
                rej_errs: list[str] = []
                for s_item in unrun_steps:
                    try:
                        self.hub.reject(str(s_item["approval_id"]))
                    except Exception as exc:
                        rej_errs.append(str(exc))
                if inflight_steps:
                    inf_label = "、".join(
                        f"{s['action']}@{s['worker_id']}(task_id={s['task_id']})" for s in inflight_steps
                    )
                    unrun_label = " → ".join(f"{s['action']}@{s['worker_id']}" for s in unrun_steps)
                    parts = [f"以下已派发步骤仍在后台执行中，无法撤回：{inf_label}。"]
                    if unrun_label:
                        parts.append(
                            f"已取消其余未执行步骤（{unrun_label}；远端 reject 提示：{'; '.join(rej_errs)}）。"
                            if rej_errs
                            else f"已取消其余未执行步骤：{unrun_label}。"
                        )
                    msg = "".join(parts)
                else:
                    label = " → ".join(f"{s['action']}@{s['worker_id']}" for s in batch_steps)
                    msg = (
                        f"已取消本地待确认操作（{label}；远端 reject 提示：{'; '.join(rej_errs)}）。"
                        if rej_errs
                        else f"已取消待确认操作：{label}。"
                    )
            self.sessions.append_raw_event(sid, "approval.rejected", {"approval_id": aid})
            state["recent_turns"].append({"role": "user", "content": "cancel"})
            state["recent_turns"].append({"role": "assistant", "content": msg})
            self.sessions.save(state)
            return BrainReply(
                session_id=sid,
                text=msg,
                pending_approval=None,
                tool_trace=[],
                model_calls=0,
            )

        if pending.get("kind") == "worker_dispatch":
            p = dict(pending.get("params") or {})
            raw_workers = p.get("workers")
            is_multi = isinstance(raw_workers, list) and len(raw_workers) > 0
            workers_to_run = [str(w).strip().lower() for w in raw_workers if str(w).strip()] if is_multi else [str(p.get("worker") or "").strip().lower()]
            try:
                wt = self._worker_tools_factory()
            except Exception as exc:
                return BrainReply(
                    session_id=sid,
                    text=f"外部派单执行异常（审批仍保留，可重试或取消）：{exc}",
                    pending_approval=pending,
                    tool_trace=[],
                    model_calls=0,
                )

            ok_results: list[dict[str, Any]] = []
            failed_workers: list[str] = []
            failed_details: list[str] = []
            for w in workers_to_run:
                call_params = dict(p)
                call_params["worker"] = w
                if is_multi and len(workers_to_run) > 1:
                    call_params.pop("task_id", None)
                try:
                    exec_res = wt.execute_dispatch(call_params)
                except Exception as exc:
                    failed_workers.append(w)
                    failed_details.append(f"{w}: {exc}")
                    continue
                if not exec_res.get("ok"):
                    err_detail = str(exec_res.get("error") or exec_res.get("body") or f"HTTP {exec_res.get('status')}")[:240]
                    failed_workers.append(w)
                    failed_details.append(f"{w}: {err_detail}")
                else:
                    ok_results.append(exec_res)

            if failed_workers:
                if is_multi:
                    pending["params"]["workers"] = list(failed_workers)
                    pending["params"]["worker"] = failed_workers[0]
                    pending["worker_id"] = f"external:{','.join(failed_workers)}"
                    state["pending_approval"] = pending
                    self.sessions.save(state)
                ok_prefix = (
                    f"部分外部派单已成功（{', '.join(r.get('worker', '?') for r in ok_results)}），"
                    if ok_results
                    else ""
                )
                return BrainReply(
                    session_id=sid,
                    text=f"{ok_prefix}外部派单唤醒失败（审批仍保留失败项，可重试或取消）：{'; '.join(failed_details)}",
                    pending_approval=pending,
                    tool_trace=[],
                    model_calls=0,
                )

            state["pending_approval"] = None
            self.sessions.save(state)
            res_payload: Any = ok_results[0] if (not is_multi and len(ok_results) == 1) else ok_results
            self.sessions.append_raw_event(sid, "approval.approved", {"approval_id": aid, "result": res_payload})
            followup = (
                "[系统已执行你刚才提议并经用户确认的外部 Worker 派单]\n"
                f"目标 Worker：{', '.join(workers_to_run)}\n"
                f"派单参数：{json.dumps(pending['params'], ensure_ascii=False)}\n"
                f"实际唤醒返回：{json.dumps(res_payload, ensure_ascii=False)}\n"
                "请向用户简明汇报实际唤醒结果（如状态码、task_id、以及几分钟后可用 worker_check_ack 检查 ACK）。"
            )
            return self.turn(sid, followup)

        executed_steps: list[dict] = []
        skipped_notes: list[str] = []
        for idx, step_item in enumerate(batch_steps):
            s_aid = str(step_item["approval_id"])
            existing_tid = str(step_item.get("task_id") or "").strip()
            try:
                if existing_tid:
                    exec_res = self.hub.get_task(existing_tid, wait_s=20.0)
                else:
                    try:
                        exec_res = self.hub.approve(s_aid, wait_s=20.0)
                    except Exception as appr_exc:
                        a_code = getattr(appr_exc, "http_status", None)
                        a_payload = getattr(appr_exc, "payload", None)
                        recovered_tid = (
                            str(a_payload.get("task_id") or "").strip()
                            if (a_code == 409 and isinstance(a_payload, dict))
                            else ""
                        )
                        if recovered_tid:
                            # Approval was already consumed on Hub (e.g. lost HTTP response); recover via original task_id
                            step_item = dict(step_item)
                            step_item["task_id"] = recovered_tid
                            batch_steps[idx] = step_item
                            existing_tid = recovered_tid
                            exec_res = self.hub.get_task(recovered_tid, wait_s=20.0)
                        else:
                            raise
            except Exception as exc:
                rem_steps = [dict(s) for s in batch_steps[idx:]]
                rem_pending = dict(rem_steps[0])
                if len(rem_steps) > 1:
                    rem_pending["steps"] = rem_steps
                else:
                    rem_pending.pop("steps", None)
                code = getattr(exc, "http_status", None)
                if not isinstance(code, int):
                    m = re.search(r"\bHTTP\s+(\d{3})\b", str(exc))
                    code = int(m.group(1)) if m else None
                if code in (404, 410) and not existing_tid:
                    renewed_steps: list[dict] = []
                    try:
                        for rs in rem_steps:
                            fresh = self.hub.request_approval(
                                rs["worker_id"],
                                rs["action"],
                                rs.get("params") or {},
                            )
                            new_rs = dict(rs)
                            new_rs["approval_id"] = str(fresh["approval_id"])
                            if "expires_at" in fresh:
                                new_rs["expires_at"] = fresh["expires_at"]
                            new_rs.pop("steps", None)
                            new_rs.pop("task_id", None)
                            renewed_steps.append(new_rs)
                    except Exception as renew_exc:
                        r_code = getattr(renew_exc, "http_status", None)
                        if not isinstance(r_code, int):
                            rm = re.search(r"\bHTTP\s+(\d{3})\b", str(renew_exc))
                            r_code = int(rm.group(1)) if rm else None
                        if r_code in (400, 403, 404):
                            done_prefix = (
                                self._format_tmux_approval_result(state, executed_steps) + "\n\n"
                                if (executed_steps and all(str(s.get("action", "")).startswith("tmux_") for s in executed_steps))
                                else ""
                            )
                            state["pending_approval"] = None
                            self.sessions.save(state)
                            return BrainReply(
                                session_id=sid,
                                text=f"{done_prefix}原审批单（{s_aid}）已失效且无法自动续期，已清理待确认状态：{renew_exc}",
                                pending_approval=None,
                                tool_trace=[],
                                model_calls=0,
                            )
                        state["pending_approval"] = rem_pending
                        self.sessions.save(state)
                        return BrainReply(
                            session_id=sid,
                            text=f"原审批单（{s_aid}）已超时，尝试续期时控制面暂不可达（审批仍保留，稍后可重试或取消）：{renew_exc}",
                            pending_approval=rem_pending,
                            tool_trace=[],
                            model_calls=0,
                        )
                    new_pending = dict(renewed_steps[0])
                    if len(renewed_steps) > 1:
                        new_pending["steps"] = renewed_steps
                    new_aid = str(new_pending["approval_id"])
                    done_prefix = (
                        self._format_tmux_approval_result(state, executed_steps) + "\n\n"
                        if (executed_steps and all(str(s.get("action", "")).startswith("tmux_") for s in executed_steps))
                        else ""
                    )
                    state["pending_approval"] = new_pending
                    self.sessions.save(state)
                    self.sessions.append_raw_event(
                        sid,
                        "approval.renewed",
                        {"old_approval_id": s_aid, "approval_id": new_aid},
                    )
                    desc_lines = [
                        f"- {rs['worker_id']}: {rs['action']} {json.dumps(rs.get('params') or {}, ensure_ascii=False)}"
                        for rs in renewed_steps
                    ]
                    done_note = f"（前 {len(executed_steps)} 步已完成）" if executed_steps else ""
                    return BrainReply(
                        session_id=sid,
                        text=(
                            f"{done_prefix}原审批单（{s_aid}）已超时或因控制面重启失效{done_note}，已自动为你续期生成新确认卡（{new_aid}）：\n"
                            + "\n".join(desc_lines)
                            + "\n请再点一次下方【✅ 批准执行】（或回复 ok）即可立即执行。"
                        ),
                        pending_approval=new_pending,
                        tool_trace=[],
                        model_calls=0,
                    )
                if code in (400, 403, 409) or (existing_tid and code == 404):
                    done_prefix = ""
                    if executed_steps:
                        if all(str(s.get("action", "")).startswith("tmux_") for s in executed_steps):
                            done_prefix = self._format_tmux_approval_result(state, executed_steps) + "\n\n"
                        else:
                            done_labels = ", ".join(f"{s['action']}@{s['worker_id']}" for s in executed_steps)
                            done_prefix = f"已完成前序步骤：{done_labels}\n\n"
                    dup_hint = "（若为重复点击请勿再次提交）" if code == 409 else ""
                    state["pending_approval"] = None
                    self.sessions.save(state)
                    return BrainReply(
                        session_id=sid,
                        text=f"{done_prefix}远程操作审批已终结{dup_hint}，已清理本地待确认状态：{exc}",
                        pending_approval=None,
                        tool_trace=[],
                        model_calls=0,
                    )
                done_prefix = (
                    self._format_tmux_approval_result(state, executed_steps) + "\n\n"
                    if (executed_steps and all(str(s.get("action", "")).startswith("tmux_") for s in executed_steps))
                    else ""
                )
                state["pending_approval"] = rem_pending
                self.sessions.save(state)
                return BrainReply(
                    session_id=sid,
                    text=f"{done_prefix}远程操作审批执行异常（剩余步骤仍保留，可重试或取消）：{exc}",
                    pending_approval=rem_pending,
                    tool_trace=[],
                    model_calls=0,
                )

            task_status = str(exec_res.get("status") or "")
            if task_status in ("queued", "dispatched") and idx + 1 < len(batch_steps):
                # Do NOT advance to dependent subsequent steps while this step is still running/queued on Worker.
                inflight_step = dict(step_item)
                if exec_res.get("task_id"):
                    inflight_step["task_id"] = str(exec_res["task_id"])
                rem_steps = [inflight_step, *[dict(s) for s in batch_steps[idx + 1:]]]
                rem_pending = dict(rem_steps[0])
                rem_pending["steps"] = rem_steps
                done_prefix = (
                    self._format_tmux_approval_result(state, executed_steps) + "\n\n"
                    if (executed_steps and all(str(s.get("action", "")).startswith("tmux_") for s in executed_steps))
                    else ""
                )
                state["pending_approval"] = rem_pending
                self.sessions.save(state)
                tid_note = f"（task_id={inflight_step.get('task_id')}）" if inflight_step.get("task_id") else ""
                return BrainReply(
                    session_id=sid,
                    text=(
                        f"{done_prefix}⏳ 步骤 `{step_item['action']}` @ `{step_item['worker_id']}` 仍在执行中"
                        f"（状态 `{task_status}`{tid_note}），已暂停执行后续 {len(batch_steps) - idx - 1} 个依赖步骤。\n"
                        "请稍候再点一次【✅ 批准执行】（或回复 `ok`）继续查询进度并推进后续步骤，不会重复批准该步。"
                    ),
                    pending_approval=rem_pending,
                    tool_trace=[],
                    model_calls=0,
                )

            executed_steps.append({
                "approval_id": s_aid,
                "worker_id": step_item["worker_id"],
                "action": step_item["action"],
                "params": step_item.get("params") or {},
                "result": exec_res,
            })
            if task_status != "completed":
                for unrun in batch_steps[idx + 1:]:
                    u_aid = str(unrun["approval_id"])
                    u_label = f"`{unrun['action']}` @ `{unrun['worker_id']}` ({u_aid})"
                    try:
                        self.hub.reject(u_aid)
                        skipped_notes.append(f"⏭ 已跳过并取消后续步骤 {u_label}（前置步骤未完成）")
                    except Exception as rej_exc:
                        skipped_notes.append(
                            f"⚠️ 已跳过后续步骤 {u_label}，但远端自动取消失败（请勿在控制面手动批准）：{rej_exc}"
                        )
                break

        state["pending_approval"] = None
        if executed_steps and all(str(s.get("action", "")).startswith("tmux_") for s in executed_steps):
            summary_text = self._format_tmux_approval_result(state, executed_steps, skipped_notes=skipped_notes)
            state["recent_turns"].append({"role": "user", "content": "批准"})
            state["recent_turns"].append({"role": "assistant", "content": summary_text})
            self.sessions.compact_if_needed(state)
            self.sessions.save(state)
            self.sessions.append_raw_event(sid, "approval.approved", {"approval_id": aid, "steps": executed_steps})
            return BrainReply(
                session_id=sid,
                text=summary_text,
                pending_approval=None,
                tool_trace=[],
                model_calls=0,
            )

        self.sessions.save(state)
        self.sessions.append_raw_event(sid, "approval.approved", {"approval_id": aid, "steps": executed_steps})
        skip_suffix = ("\n后续步骤处理：" + "；".join(skipped_notes)) if skipped_notes else ""
        if len(executed_steps) == 1 and not skipped_notes:
            only = executed_steps[0]
            followup = (
                "[系统已执行你刚才提议并经用户确认的远程操作]\n"
                f"目标机器：{only['worker_id']}\n"
                f"操作类型：{only['action']}\n"
                f"参数：{json.dumps(only['params'], ensure_ascii=False)}\n"
                f"控制面实际返回：{json.dumps(only['result'], ensure_ascii=False)}\n"
                "请直接基于上述返回（含 status、tui_state 与终端 preview）向用户简明汇报实际执行结果与下一步操作提示；禁止在汇报前连续发起多轮 remote_shell 深度排查让用户干等。"
            )
        else:
            followup = (
                "[系统已按顺序执行你刚才提议并经用户确认的多步远程操作]\n"
                f"执行明细：{json.dumps(executed_steps, ensure_ascii=False)}{skip_suffix}\n"
                "请直接基于上述返回（含各步 status、tui_state 与终端 preview）向用户简明汇报实际执行结果；禁止在汇报前连续发起多轮 remote_shell 深度排查让用户干等。"
            )
        return self.turn(sid, followup, max_calls_override=2)

    @staticmethod
    def _format_tmux_approval_result(
        state: dict,
        executed_steps: list[dict],
        *,
        skipped_notes: list[str] | None = None,
    ) -> str:
        """Render tmux HITL execution results immediately with 0 LLM round-trip latency and auto-maintain pane binding."""
        lines: list[str] = []
        last_preview = ""
        had_tmux_new = False
        cur_bound = state.get("bound_tmux") if isinstance(state.get("bound_tmux"), dict) else None

        for step in executed_steps:
            wid = str(step.get("worker_id") or "?")
            act = str(step.get("action") or "?")
            params = step.get("params") or {}
            res = step.get("result") or {}
            st = res.get("status")
            if st != "completed":
                if st in ("queued", "dispatched"):
                    tid_s = f"，task_id={res['task_id']}" if res.get("task_id") else ""
                    lines.append(f"⏳ `{wid}` · `{act}` 仍在后台执行中（状态 `{st}`{tid_s}），稍后发 `/tmux` 查看结果。")
                else:
                    err = res.get("error") or st or "unknown error"
                    lines.append(f"❌ `{wid}` · `{act}` 执行未完成：{err}")
                continue
            r_data = res.get("result") or {}
            tstate = r_data.get("tui_state") or "active"
            if isinstance(r_data.get("preview"), str) and r_data["preview"].strip():
                last_preview = r_data["preview"].strip()

            if act == "tmux_new":
                tgt = str(r_data.get("target") or f"{params.get('session', '?')}:0.0")
                ag = r_data.get("agent")
                ag_tag = f" `[{ag}]`" if ag else ""
                p_tag = " · 已提交首条指令" if r_data.get("prompt_sent") else ""
                s_err = f" · 启动命令异常：{r_data['startup_error']}" if r_data.get("startup_error") else ""
                lines.append(
                    f"✅ 已创建 `{wid}` → `{tgt}`{ag_tag}（目录 `{r_data.get('cwd', '')}`，状态 `{tstate}`{p_tag}{s_err}）"
                )
                cur_bound = {"worker_id": wid, "target": tgt}
                state["bound_tmux"] = cur_bound
                had_tmux_new = True
            elif act == "tmux_send":
                tgt = str(r_data.get("target") or params.get("target") or "?")
                lines.append(f"✅ 已发送到 `{wid}` → `{tgt}`（状态 `{tstate}`）")
            elif act == "tmux_interrupt":
                tgt = str(r_data.get("target") or params.get("target") or "?")
                k = r_data.get("key") or params.get("key") or "C-c"
                lines.append(f"✅ 已发送按键 `{k}` 到 `{wid}` → `{tgt}`（状态 `{tstate}`）")
            elif act == "tmux_kill":
                tgt = str(r_data.get("target") or params.get("target") or "?")
                sc = r_data.get("scope") or params.get("scope") or "session"
                lines.append(f"✅ 已关闭 `{wid}` → `{tgt}`（{sc}）")
                if cur_bound and cur_bound.get("worker_id") == wid:
                    b_tgt = str(cur_bound.get("target") or "")
                    if b_tgt == tgt or (sc == "session" and b_tgt.split(":", 1)[0] == tgt):
                        cur_bound = None
                        state["bound_tmux"] = None

        for note in (skipped_notes or []):
            lines.append(note)
        if last_preview:
            lines.append(f"```text\n{last_preview[-1800:]}\n```")
        final_bound = state.get("bound_tmux") if isinstance(state.get("bound_tmux"), dict) else None
        if had_tmux_new and final_bound and final_bound.get("worker_id") and final_bound.get("target"):
            lines.append(
                f"📌 已自动绑定 `{final_bound['worker_id']}:{final_bound['target']}`：发 `/send <内容>` 零延迟直发消息，`/key <Enter|Escape|C-c|BTab>` 发按键，`/tmux` 看实时画面。"
            )
        return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Wagtail Resident Brain CLI (Magpie / OpenAI-compatible)")
    parser.add_argument("--state-dir", default=str(pathlib.Path.home() / ".local" / "state" / "wagtail-brain"))
    parser.add_argument("--cluster-dir", default=str(DEFAULT_CLUSTER_DIR))
    parser.add_argument("--hub-urls", default=None)
    parser.add_argument("--admin-token-file", default=None)
    parser.add_argument("--ca-cert", default=None)
    parser.add_argument("--session", default="cli-default")
    parser.add_argument("--tier", choices=("resident", "smart"), default="resident")
    parser.add_argument("--base-url", default=None, help="Override resident LLM base_url (e.g. http://127.0.0.1:3425/v1)")
    parser.add_argument("--model", default=None, help="Override resident LLM model (e.g. qoder-team/qfmodel)")
    parser.add_argument("--once", default=None, help="Run a single user turn and exit")
    args = parser.parse_args(argv)

    urls = [u.strip() for u in args.hub_urls.split(",") if u.strip()] if args.hub_urls else None
    if args.admin_token_file:
        if not urls:
            raise ValueError("--hub-urls must be provided with --admin-token-file")
        hub = HubClient(urls, load_token_file(args.admin_token_file), ca_cert=args.ca_cert)
    else:
        hub = HubClient.from_cluster_dir(args.cluster_dir, hub_urls=urls)

    llm_profile = None
    if args.base_url or args.model:
        base_prof = resolve_llm_profile("resident")
        llm_profile = LLMProfile(
            base_url=args.base_url or (base_prof.base_url if base_prof else "http://127.0.0.1:3425/v1"),
            model=args.model or (base_prof.model if base_prof else "qoder-team/qfmodel"),
            api_key=(base_prof.api_key if base_prof else "magpie-local"),
            role="resident",
        )

    brain = WagtailBrain(hub=hub, state_dir=args.state_dir, llm_profile=llm_profile)
    try:
        if args.once:
            reply = brain.turn(args.session, args.once, tier=args.tier)
            print(reply.text)
            return 0
        prof = brain.llm_profile or resolve_llm_profile(args.tier)
        print(f"[wagtail.brain] session={args.session} profile={prof}", file=sys.stderr)
        while True:
            try:
                line = input("you> ").strip()
            except (EOFError, KeyboardInterrupt):
                print()
                break
            if not line:
                continue
            if line.lower() in ("exit", "quit", "/quit"):
                break
            if line.lower() in ("ok", "cancel") and brain.sessions.load(args.session).get("pending_approval"):
                reply = brain.resolve_approval(args.session, approve=(line.lower() == "ok"))
            else:
                reply = brain.turn(args.session, line, tier=args.tier)
            print(f"wagtail> {reply.text}\n")
        return 0
    finally:
        brain.close()


if __name__ == "__main__":
    raise SystemExit(main())
