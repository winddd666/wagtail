"""Mutation hallucination guards, write-receipt verification, and prompt templates."""
from __future__ import annotations

import json
import re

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
    "config_manage": frozenset({"set", "rollback"}),
    "task_manage": frozenset({"create", "pause", "resume", "cancel", "run_now"}),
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

