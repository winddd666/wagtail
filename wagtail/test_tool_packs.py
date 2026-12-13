"""Unit and integration tests for Progressive Tool & Skill Exposure (PR-3.0C)."""
from __future__ import annotations

import json
import tempfile
import unittest

from wagtail.brain import WagtailBrain
from wagtail.brain.tool_packs import (
    CORE_TOOL_NAMES,
    TOOL_PACKS,
    route_initial_tool_packs,
)


class _StubHub:
    def list_workers(self):
        return {"workers": []}


class ProgressiveToolExposureTests(unittest.TestCase):
    def test_casual_chat_exposes_compact_core_and_cuts_schema_size_over_40_percent(self):
        seen_progressive: list[list[dict]] = []
        seen_full: list[list[dict]] = []

        def cap_prog(messages, tools=None):
            if tools is not None:
                seen_progressive.append(list(tools))
            return {"role": "assistant", "content": "你好，我在。"}

        def cap_full(messages, tools=None):
            if tools is not None:
                seen_full.append(list(tools))
            return {"role": "assistant", "content": "你好，我在。"}

        with tempfile.TemporaryDirectory() as tmp1, tempfile.TemporaryDirectory() as tmp2:
            b_prog = WagtailBrain(hub=_StubHub(), state_dir=tmp1, chat_fn=cap_prog, progressive_tools=True)
            b_full = WagtailBrain(hub=_StubHub(), state_dir=tmp2, chat_fn=cap_full, progressive_tools=False)
            try:
                b_prog.turn("chat-1", "你好，帮我总结一下今天的主要目标")
                b_full.turn("chat-1", "你好，帮我总结一下今天的主要目标")
            finally:
                b_prog.close()
                b_full.close()

        self.assertEqual(len(seen_progressive), 1)
        self.assertEqual(len(seen_full), 1)
        prog_names = {t["function"]["name"] for t in seen_progressive[0]}
        full_names = {t["function"]["name"] for t in seen_full[0]}

        # Only core tools exposed for casual chat
        self.assertTrue(prog_names.issubset(CORE_TOOL_NAMES))
        self.assertIn("tool_pack_load", prog_names)
        self.assertNotIn("host_metrics", prog_names)
        self.assertNotIn("propose_tmux_action", prog_names)
        self.assertNotIn("watch_manage", prog_names)
        self.assertGreater(len(full_names), len(prog_names) + 10)

        prog_chars = len(json.dumps(seen_progressive[0], ensure_ascii=False))
        full_chars = len(json.dumps(seen_full[0], ensure_ascii=False))
        reduction = 1.0 - (prog_chars / full_chars)
        self.assertGreaterEqual(
            reduction,
            0.40,
            f"expected >=40% schema reduction, got {reduction:.1%} ({prog_chars} vs {full_chars})",
        )

    def test_intent_pre_routing_selects_matching_domain_packs(self):
        self.assertEqual(route_initial_tool_packs("随便聊聊，今天天气不错"), set())
        self.assertIn("calendar", route_initial_tool_packs("明天下午有什么课表或日程？"))
        self.assertIn("tmux", route_initial_tool_packs("帮我开个 agyp 会话"))
        self.assertIn("tmux", route_initial_tool_packs("看看跑到哪了", bound_tmux={"worker_id": "lap", "target": "w:0.0"}))
        self.assertIn("cluster", route_initial_tool_packs("查一下 nju-beast 的 GPU 显存和负载"))
        self.assertIn("watch", route_initial_tool_packs("看一下雷达监控规则和早报"))
        self.assertIn("worker_bus", route_initial_tool_packs("请 QBot 和 Dot 盲审 PR #18"))

    def test_tool_pack_load_dynamically_mounts_tools_for_next_step(self):
        step_tool_names: list[set[str]] = []

        def two_step_chat(messages, tools=None):
            names = {t["function"]["name"] for t in (tools or [])}
            step_tool_names.append(names)
            if len(step_tool_names) == 1:
                return {
                    "role": "assistant",
                    "content": "",
                    "tool_calls": [
                        {
                            "id": "call-pack-1",
                            "type": "function",
                            "function": {
                                "name": "tool_pack_load",
                                "arguments": '{"packs": "watch, worker_bus"}',
                            },
                        }
                    ],
                }
            return {"role": "assistant", "content": "已按需挂载扩展工具包。"}

        with tempfile.TemporaryDirectory() as tmp:
            brain = WagtailBrain(hub=_StubHub(), state_dir=tmp, chat_fn=two_step_chat, progressive_tools=True)
            try:
                reply = brain.turn("dyn-1", "你好")
            finally:
                brain.close()

        self.assertEqual(reply.text, "已按需挂载扩展工具包。")
        self.assertEqual(len(step_tool_names), 2)
        self.assertNotIn("watch_manage", step_tool_names[0])
        self.assertNotIn("propose_worker_dispatch", step_tool_names[0])
        self.assertIn("watch_manage", step_tool_names[1])
        self.assertIn("worker_list", step_tool_names[1])
        self.assertIn("propose_worker_dispatch", step_tool_names[1])
        self.assertIn("worker_check_ack", step_tool_names[1])

    def test_skill_load_auto_mounts_associated_domain_pack(self):
        step_tool_names: list[set[str]] = []

        def skill_then_done(messages, tools=None):
            names = {t["function"]["name"] for t in (tools or [])}
            step_tool_names.append(names)
            if len(step_tool_names) == 1:
                return {
                    "role": "assistant",
                    "content": "",
                    "tool_calls": [
                        {
                            "id": "call-skill-1",
                            "type": "function",
                            "function": {
                                "name": "skill_load",
                                "arguments": '{"name": "cluster-ops"}',
                            },
                        }
                    ],
                }
            return {"role": "assistant", "content": "已读取 cluster-ops 指南。"}

        with tempfile.TemporaryDirectory() as tmp:
            brain = WagtailBrain(hub=_StubHub(), state_dir=tmp, chat_fn=skill_then_done, progressive_tools=True)
            try:
                brain.turn("skill-1", "你好")
            finally:
                brain.close()

        self.assertEqual(len(step_tool_names), 2)
        self.assertNotIn("host_metrics", step_tool_names[0])
        self.assertTrue(TOOL_PACKS["cluster"].intersection(step_tool_names[1]))
        self.assertIn("host_metrics", step_tool_names[1])

    def test_tool_pack_load_rejects_unknown_pack_gracefully(self):
        tool_outputs: list[str] = []

        def bad_pack_chat(messages, tools=None):
            tool_msgs = [m["content"] for m in messages if m.get("role") == "tool"]
            if not tool_msgs:
                return {
                    "role": "assistant",
                    "content": "",
                    "tool_calls": [
                        {
                            "id": "call-bad-1",
                            "type": "function",
                            "function": {
                                "name": "tool_pack_load",
                                "arguments": '{"packs": "nonexistent_pack"}',
                            },
                        }
                    ],
                }
            tool_outputs.extend(tool_msgs)
            return {"role": "assistant", "content": "收到错误提示。"}

        with tempfile.TemporaryDirectory() as tmp:
            brain = WagtailBrain(hub=_StubHub(), state_dir=tmp, chat_fn=bad_pack_chat, progressive_tools=True)
            try:
                brain.turn("bad-1", "你好")
            finally:
                brain.close()

        self.assertEqual(len(tool_outputs), 1)
        payload = json.loads(tool_outputs[0])
        self.assertFalse(payload["ok"])
        self.assertIn("nonexistent_pack", payload["error"])

    def test_every_registered_tool_is_covered_by_core_or_packs(self):
        from context import RequestContext

        with tempfile.TemporaryDirectory() as tmp:
            brain = WagtailBrain(
                hub=_StubHub(),
                state_dir=tmp,
                chat_fn=lambda msgs, tools=None: {"role": "assistant", "content": "ok"},
                progressive_tools=True,
                expose_legacy_memory_tools=True,
            )
            try:
                ctx = RequestContext(brain.tool_output_chars)
                registry, _, _ = brain._build_registry(ctx, active_packs=set())
                registered = {s["function"]["name"] for s in registry.schemas()}
                covered = set(CORE_TOOL_NAMES)
                for pack_tools in TOOL_PACKS.values():
                    covered.update(pack_tools)
                orphans = registered - covered
                self.assertEqual(orphans, set(), f"orphan tools not in CORE or TOOL_PACKS: {sorted(orphans)}")
            finally:
                brain.close()


if __name__ == "__main__":
    unittest.main()
