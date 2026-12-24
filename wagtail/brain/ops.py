"""LLM routing, notification polishing, unverified-mutation review, and ops triage."""
from __future__ import annotations

import json
import pathlib
import re
import sys

ROOT_DIR = pathlib.Path(__file__).resolve().parent.parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from model import chat as default_chat  # noqa: E402
from ..core_state import resolve_deepseek_key  # noqa: E402
from ..llm import LLMProfile, OpenAICompatClient, resolve_llm_profile as _default_resolve_llm_profile, resolve_scheduled_model as _default_resolve_scheduled_model  # noqa: E402


def _pkg_resolve_llm_profile(role: str = "resident", **kwargs):
    pkg = sys.modules.get("wagtail.brain")
    fn = getattr(pkg, "resolve_llm_profile", _default_resolve_llm_profile) if pkg is not None else _default_resolve_llm_profile
    return fn(role, **kwargs)


def _pkg_resolve_scheduled_model(role: str = "resident", **kwargs):
    pkg = sys.modules.get("wagtail.brain")
    fn = getattr(pkg, "resolve_scheduled_model", _default_resolve_scheduled_model) if pkg is not None else _default_resolve_scheduled_model
    return fn(role, **kwargs)


class BrainOpsMixin:
    """Model resolution, notification polish, reviewer, and read-only ops triage."""

    def _resolve_chat_fn(self, tier: str = "resident"):
        # An injected callback is an override; a cached fallback is not.
        # Always recheck the schedule before reusing a generated fallback.
        resident_override = (
            self.chat_fn if self.chat_fn is not self._static_resident_chat_fn else None
        )
        smart_override = (
            self.smart_chat_fn if self.smart_chat_fn is not self._static_smart_chat_fn else None
        )
        if tier == "smart" and smart_override is not None:
            return smart_override
        if tier != "smart" and resident_override is not None:
            return resident_override
        if tier == "smart" and resident_override is not None and not self._has_independent_smart_tier():
            return resident_override

        sched_model = _pkg_resolve_scheduled_model("smart" if tier == "smart" else "resident")
        if sched_model:
            base_prof = (
                (self.smart_llm_profile or self.llm_profile or _pkg_resolve_llm_profile("smart") or _pkg_resolve_llm_profile("resident"))
                if tier == "smart"
                else (self.llm_profile or _pkg_resolve_llm_profile("resident"))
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
            if self.smart_chat_fn is not None:
                return self.smart_chat_fn
            prof = self.smart_llm_profile or _pkg_resolve_llm_profile("smart")
            if prof is not None:
                self.smart_llm_profile = prof
                self._static_smart_chat_fn = self.smart_chat_fn = OpenAICompatClient(prof).chat
                return self.smart_chat_fn
        if self.chat_fn is not None:
            return self.chat_fn
        prof = self.llm_profile or _pkg_resolve_llm_profile("resident")
        if prof is not None:
            self.llm_profile = prof
            self._static_resident_chat_fn = self.chat_fn = OpenAICompatClient(prof).chat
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
        if _pkg_resolve_scheduled_model("smart") is not None:
            return True
        return _pkg_resolve_llm_profile("smart") is not None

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

