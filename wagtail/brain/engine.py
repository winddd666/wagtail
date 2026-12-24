"""Core WagtailBrain orchestration loop, tool registration, and session turn execution."""
from __future__ import annotations

import json
import pathlib
import sys

ROOT_DIR = pathlib.Path(__file__).resolve().parent.parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from context import DEFAULT_TOOL_OUTPUT_CHARS, RequestContext  # noqa: E402
from events import EventSink  # noqa: E402
from scheduler import ToolScheduler  # noqa: E402
from tool_registry import ToolRegistry  # noqa: E402

from ..autonomous import (  # noqa: E402
    AutonomousScheduler,
    AutonomousTools,
    filter_tools_by_granted_scopes,
)
from ..calendar_tools import configured_calendar_tools  # noqa: E402
from ..core_state import WagtailCoreStore  # noqa: E402
from ..core_tools import CoreStateTools  # noqa: E402
from ..hub_tools import HubClient, MultiMachineTools  # noqa: E402
from ..llm import LLMProfile, OpenAICompatClient  # noqa: E402
from ..session import MemoryStore, SessionStore  # noqa: E402
from ..skills import SkillStore  # noqa: E402
from ..watch_tools import WatchTools  # noqa: E402
from ..watcher import UnifiedWatcher, WatchStore  # noqa: E402
from ..web_tools import WebTools  # noqa: E402
from ..worker_tools import ExternalWorkerTools  # noqa: E402
from .approvals import BrainApprovalsMixin  # noqa: E402
from .guards import (  # noqa: E402
    _APPROVAL_PROMPT_DIRECT,
    _APPROVAL_PROMPT_STRICT,
    _BASE_SYSTEM_PROMPT,
    _CALENDAR_ROUTINE_RE,
    _ROUTINE_MEMORY_TAGS,
    _claims_mutation,
    _has_successful_write_tool,
    _write_receipt_matches_target,
)
from .ops import BrainOpsMixin  # noqa: E402
from .tool_packs import (  # noqa: E402
    filter_schemas_for_packs,
    format_tool_pack_catalog_hint,
    make_tool_pack_loader_tool,
    packs_for_skill,
    route_initial_tool_packs,
)
from .types import BrainReply  # noqa: E402

DEFAULT_SKILLS_DIR = pathlib.Path(__file__).resolve().parent.parent / "skills"


class WagtailBrain(BrainOpsMixin, BrainApprovalsMixin):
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
        progressive_tools: bool = True,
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
        self.progressive_tools = bool(progressive_tools)
        self.chat_fn = chat_fn
        self.smart_chat_fn = smart_chat_fn
        # Keep internally constructed fallback callables distinguishable from
        # explicit overrides, even though existing callers use the same attributes.
        self._static_resident_chat_fn = None
        self._static_smart_chat_fn = None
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
        tool_pack_hint: str = "",
    ) -> str:
        approval_section = _APPROVAL_PROMPT_DIRECT if self.allow_direct_named_tasks else _APPROVAL_PROMPT_STRICT
        parts = [_BASE_SYSTEM_PROMPT.format(approval_section=approval_section)]
        if tool_pack_hint:
            parts.append(tool_pack_hint)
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


    def make_autonomous_scheduler(
        self,
        *,
        notify_fn=None,
        http_fetch=None,
        lease_owner: str | None = None,
    ) -> AutonomousScheduler:
        """Build an AutonomousScheduler wired to this WagtailBrain's core store, hub, and scoped turn()."""

        def _brain_turn_fn(sid: str, prompt: str, scopes: list[str]) -> tuple[str, int, dict | None]:
            reply = self.turn(
                sid,
                prompt,
                tier="resident",
                allow_calendar=True,
                granted_scopes=scopes,
            )
            return reply.text, reply.model_calls, reply.pending_approval

        return AutonomousScheduler(
            self.core,
            hub=self.hub,
            brain_turn_fn=_brain_turn_fn,
            notify_fn=notify_fn,
            http_fetch=http_fetch,
            lease_owner=lease_owner,
        )

    def _build_registry(
        self,
        ctx: RequestContext,
        *,
        readonly_ops: bool = False,
        allow_calendar: bool = True,
        active_packs: set[str] | None = None,
        granted_scopes: list[str] | None = None,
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
        auto_tools = AutonomousTools(self.core, actor="wagtail-brain")
        web_tools = WebTools()
        calendar_tools = configured_calendar_tools() if allow_calendar else []
        all_tools = [
            *mm_tools.tools(),
            *core_tools.tools(),
            *watch_tools.tools(),
            *auto_tools.tools(),
            *web_tools.tools(),
            *worker_tools.tools(),
            *calendar_tools,
            *self.skills.tools(),
            *(self.memory.tools() if self.expose_legacy_memory_tools else ()),
            ctx.result_tool(),
        ]
        if granted_scopes is not None:
            all_tools = filter_tools_by_granted_scopes(all_tools, granted_scopes)
        elif self.progressive_tools and active_packs is not None:
            available_names = {t.name for t in all_tools}
            all_tools.append(make_tool_pack_loader_tool(active_packs, available_names))
        return ToolRegistry(all_tools), mm_tools, worker_tools

    def turn(
        self,
        session_id: str,
        user_text: str,
        *,
        tier: str = "resident",
        readonly_ops: bool = False,
        allow_calendar: bool = True,
        max_calls_override: int | None = None,
        granted_scopes: list[str] | None = None,
        image_urls: list[str] | None = None,
    ) -> BrainReply:
        eff_tier = tier
        eff_text = user_text
        for prefix in ("/think ", "/smart "):
            if eff_text.startswith(prefix):
                eff_tier = "smart"
                eff_text = eff_text[len(prefix):].strip()
                break

        clean_images = [
            str(u).strip()
            for u in (image_urls or [])
            if isinstance(u, str) and str(u).strip().startswith(("data:image/", "https://"))
        ][:4]

        state = self.sessions.load(session_id)
        sid = state["session_id"]
        # Never persist raw base64 image payloads into session history; keep compact text summary only
        history_text = (
            f"{eff_text}\n[附 {len(clean_images)} 张图片]".strip() if clean_images else eff_text
        )
        self.sessions.append_raw_event(sid, "user", {"content": history_text, "tier": eff_tier})

        ctx = RequestContext(self.tool_output_chars)
        use_progressive = self.progressive_tools and not readonly_ops and granted_scopes is None
        active_packs: set[str] = (
            route_initial_tool_packs(eff_text, bound_tmux=state.get("bound_tmux"))
            if use_progressive
            else set()
        )
        registry, mm_tools, worker_tools = self._build_registry(
            ctx,
            readonly_ops=readonly_ops,
            allow_calendar=allow_calendar,
            active_packs=active_packs if use_progressive else None,
            granted_scopes=granted_scopes,
        )
        all_schemas = registry.schemas()
        events = EventSink()

        on_demand_ctx = self._load_on_demand_routine_context(eff_text)
        tool_pack_hint = format_tool_pack_catalog_hint(active_packs) if use_progressive else ""
        user_message_content: str | list[dict]
        if clean_images:
            user_message_content = [
                {"type": "text", "text": eff_text or "请查看图片并回复。"},
                *[{"type": "image_url", "image_url": {"url": url}} for url in clean_images],
            ]
        else:
            user_message_content = eff_text

        messages: list[dict] = [
            {
                "role": "system",
                "content": self._build_system_prompt(
                    state.get("summary") or "",
                    bound_tmux=state.get("bound_tmux"),
                    on_demand_context=on_demand_ctx,
                    tool_pack_hint=tool_pack_hint,
                ),
            },
            *list(state.get("recent_turns") or []),
            {"role": "user", "content": user_message_content},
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
            current_schemas = filter_schemas_for_packs(all_schemas, active_packs) if use_progressive else all_schemas
            use_schemas = None if (has_pending or is_final_step) else current_schemas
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
                if use_progressive and tname == "skill_load" and not res.startswith("错误："):
                    try:
                        sargs = json.loads(targs) if isinstance(targs, str) and targs.strip() else {}
                    except Exception:
                        sargs = {}
                    for auto_pack in packs_for_skill(str(sargs.get("name") or "")):
                        active_packs.add(auto_pack)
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
                    esc_schemas = None if (esc_pending or esc_final) else all_schemas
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
            self.sessions.append_raw_event(sid, "approval.pending", {"approval": pending})

        def _commit_turn(cur_state: dict) -> None:
            if pending is not None:
                cur_state["pending_approval"] = pending
            elif state.get("pending_approval") and not cur_state.get("pending_approval"):
                cur_state["pending_approval"] = state["pending_approval"]
            turns = cur_state.setdefault("recent_turns", [])
            turns.append({"role": "user", "content": user_text})
            turns.append({"role": "assistant", "content": final_text})
            self.sessions.compact_if_needed(cur_state)

        if hasattr(self.sessions, "mutate"):
            self.sessions.mutate(sid, _commit_turn)
        else:
            _commit_turn(state)
            self.sessions.save(state)
        return BrainReply(
            session_id=sid,
            text=final_text,
            pending_approval=pending,
            tool_trace=tool_trace,
            model_calls=model_calls,
        )

