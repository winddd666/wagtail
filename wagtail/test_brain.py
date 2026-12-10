"""Offline deterministic tests for WagtailBrain, Session compaction, Memory, Skills, and HITL."""
from __future__ import annotations

import json
import pathlib
import sys
import tempfile
import threading
import time
import unittest

ROOT = pathlib.Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from wagtail.brain import WagtailBrain
from wagtail.control_plane import ControlPlaneServer, ControlPlaneState
from wagtail.hub_tools import HubClient
from wagtail.worker_py import PythonWorker


class _ScriptedChat:
    """Deterministic fake model matching model.chat(messages, tools=...) contract."""

    def __init__(self, steps):
        self._steps = list(steps)
        self.seen_messages = []
        self.seen_tools = []

    def __call__(self, messages, tools=None):
        self.seen_messages.append(messages)
        self.seen_tools.append(tools)
        fn = self._steps.pop(0)
        return fn(messages, tools)


class BrainIntegrationTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.tmp_path = pathlib.Path(self.tmp.name)
        self.notes_dir = self.tmp_path / "notes"
        self.notes_dir.mkdir()
        (self.notes_dir / "cluster.md").write_text("Cluster note: nju-beast owns RTX 5060 Ti.\n", encoding="utf-8")

        self.cp_state = ControlPlaneState(state_dir=self.tmp_path / "cp")
        self.tok = self.cp_state.enroll_worker("beast-sim")
        self.server = ControlPlaneServer("127.0.0.1", 0, state=self.cp_state).start()

        self.worker = PythonWorker(
            server_url=self.server.base_url,
            worker_id="beast-sim",
            token=self.tok,
            tier="tier1",
            policy_mode="named_tasks",
            named_tasks={
                "echo_ok": [sys.executable, "-c", "print('TASK_RAN_OK', flush=True)"],
            },
            allowed_roots=[self.notes_dir],
            workspace_dir=self.tmp_path,
            poll_timeout_s=2,
            allow_insecure_http=True,
        )
        self.stop_ev = threading.Event()
        self.worker_thread = threading.Thread(target=self.worker.run_forever, args=(self.stop_ev,), daemon=True)
        self.worker_thread.start()

        for _ in range(50):
            if any(w["online"] for w in self.cp_state.list_workers()):
                break
            time.sleep(0.05)

        self.hub = HubClient([self.server.base_url], self.cp_state.admin_token)
        self.brain_dir = self.tmp_path / "brain_state"

    def tearDown(self):
        self.stop_ev.set()
        self.worker_thread.join(timeout=4.0)
        self.server.close()
        self.tmp.cleanup()

    def test_readonly_parallel_tools_skills_and_memory(self):
        chat = _ScriptedChat([
            lambda m, t: {
                "role": "assistant",
                "content": None,
                "tool_calls": [
                    {"id": "c1", "type": "function", "function": {"name": "list_workers", "arguments": "{}"}},
                    {"id": "c2", "type": "function", "function": {"name": "skill_list", "arguments": "{}"}},
                    {"id": "c3", "type": "function", "function": {"name": "remote_read_file", "arguments": json.dumps({"worker_id": "beast-sim", "path": "cluster.md"})}},
                    {"id": "c4", "type": "function", "function": {"name": "memory_append", "arguments": json.dumps({"note": "beast-sim 挂载测试笔记目录", "category": "cluster"})}},
                ],
            },
            lambda m, t: {
                "role": "assistant",
                "content": None,
                "tool_calls": [
                    {"id": "c5", "type": "function", "function": {"name": "skill_load", "arguments": json.dumps({"name": "cluster-ops"})}},
                    {"id": "c6", "type": "function", "function": {"name": "host_metrics", "arguments": json.dumps({"worker_id": "beast-sim"})}},
                ],
            },
            lambda m, t: {
                "role": "assistant",
                "content": "已核查 beast-sim 在线，已加载 cluster-ops 规范并记录记忆。",
            },
        ])
        brain = WagtailBrain(self.hub, self.brain_dir, chat_fn=chat, expose_legacy_memory_tools=True)
        rep = brain.turn("s1", "检查集群、读笔记并记住配置")
        brain.close()

        self.assertEqual(rep.model_calls, 3)
        self.assertIsNone(rep.pending_approval)
        self.assertEqual(len(rep.tool_trace), 6)
        self.assertIn("已核查 beast-sim", rep.text)
        # Verify tool outputs actually returned live worker & file content
        previews = {item["name"]: item["preview"] for item in rep.tool_trace}
        self.assertIn("beast-sim", previews["list_workers"])
        self.assertIn("RTX 5060 Ti", previews["remote_read_file"])
        self.assertIn("五机集群巡检", previews["skill_load"])
        # Verify memory persisted across fresh WagtailBrain instance & legacy tools are hidden by default
        brain2 = WagtailBrain(self.hub, self.brain_dir, chat_fn=chat)
        try:
            self.assertIn("beast-sim 挂载测试笔记目录", brain2.memory.load_prompt_block())
            from context import RequestContext
            reg, _, _ = brain2._build_registry(RequestContext(4000))
            tool_names = {s["function"]["name"] for s in reg.schemas()}
            self.assertNotIn("memory_append", tool_names)
            self.assertIn("memory_manage", tool_names)
        finally:
            brain2.close()

    def test_session_persistence_and_compaction_keeps_raw_events(self):
        def _echo_chat(messages, tools=None):
            last_user = [m["content"] for m in messages if m["role"] == "user"][-1]
            return {"role": "assistant", "content": f"收到：{last_user} " + ("x" * 100)}

        brain = WagtailBrain(self.hub, self.brain_dir, chat_fn=_echo_chat)
        for i in range(8):
            brain.turn("s-compact", f"第{i}轮问题 " + ("y" * 200))

        # Re-open from disk and check state compacted while raw_events retained all turns
        brain2 = WagtailBrain(self.hub, self.brain_dir, chat_fn=_echo_chat)
        st = brain2.sessions.load("s-compact")
        self.assertLessEqual(len(st["recent_turns"]), 12)
        self.assertTrue(st["summary"])
        raw = brain2.sessions.read_raw_events("s-compact")
        kinds = [e["kind"] for e in raw]
        self.assertIn("compaction", kinds)
        self.assertEqual(kinds.count("user"), 8)

    def test_hitl_approval_suspend_and_resume_executes_real_task(self):
        chat = _ScriptedChat([
            # Turn 1: model proposes job_start
            lambda m, t: {
                "role": "assistant",
                "content": None,
                "tool_calls": [
                    {
                        "id": "p1",
                        "type": "function",
                        "function": {
                            "name": "propose_remote_action",
                            "arguments": json.dumps({
                                "worker_id": "beast-sim",
                                "action": "job_start",
                                "task_name": "echo_ok",
                                "reason": "运行测试任务",
                            }),
                        },
                    }
                ],
            },
            # Turn 1 summary with tools=None
            lambda m, t: {
                "role": "assistant",
                "content": "我已申请在 beast-sim 启动 echo_ok，请回复 ok 确认。",
            },
            # Turn 2 (resume after user approves): model inspects logs or directly summarizes
            lambda m, t: {
                "role": "assistant",
                "content": None,
                "tool_calls": [
                    {
                        "id": "l1",
                        "type": "function",
                        "function": {
                            "name": "remote_job_logs",
                            "arguments": json.dumps({"worker_id": "beast-sim", "job_id": "job-1", "offset": 0}),
                        },
                    }
                ],
            },
            lambda m, t: {
                "role": "assistant",
                "content": "echo_ok 已实际执行完成，日志包含 TASK_RAN_OK。",
            },
        ])
        brain = WagtailBrain(self.hub, self.brain_dir, chat_fn=chat)
        r1 = brain.turn("s-hitl", "请在 beast-sim 跑 echo_ok")
        self.assertIsNotNone(r1.pending_approval)
        self.assertEqual(r1.pending_approval["action"], "job_start")
        # Next model call after proposal had tools=None (preventing extra mutations)
        self.assertIsNone(chat.seen_tools[1])

        # Wait briefly so job finishes once approved, then approve
        r2 = brain.resolve_approval("s-hitl", True)
        self.assertIsNone(r2.pending_approval)
        self.assertIn("TASK_RAN_OK", r2.text)

        # Also test rejection path
        chat_rej = _ScriptedChat([
            lambda m, t: {
                "role": "assistant",
                "content": None,
                "tool_calls": [
                    {
                        "id": "p2",
                        "type": "function",
                        "function": {
                            "name": "propose_remote_action",
                            "arguments": json.dumps({
                                "worker_id": "beast-sim",
                                "action": "job_start",
                                "task_name": "echo_ok",
                                "reason": "待取消测试",
                            }),
                        },
                    }
                ],
            },
            lambda m, t: {"role": "assistant", "content": "请确认是否执行。"},
        ])
        brain_rej = WagtailBrain(self.hub, self.brain_dir, chat_fn=chat_rej)
        r3 = brain_rej.turn("s-rej", "再跑一次")
        self.assertIsNotNone(r3.pending_approval)
        r4 = brain_rej.resolve_approval("s-rej", False)
        self.assertIsNone(r4.pending_approval)
        self.assertIn("已取消", r4.text)


if __name__ == "__main__":
    unittest.main()
