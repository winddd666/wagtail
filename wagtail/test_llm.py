"""Unit tests for wagtail.llm (OpenAI-compatible client, profile resolution, and dual-tier routing)."""

from __future__ import annotations

from http.server import BaseHTTPRequestHandler, HTTPServer
import json
import os
import pathlib
import sys
import tempfile
import threading
import unittest

ROOT_DIR = pathlib.Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from wagtail.brain import WagtailBrain
from wagtail.hub_tools import MultiMachineTools
from wagtail.llm import LLMProfile, OpenAICompatClient, resolve_llm_profile


class _StubHub:
    def list_workers(self):
        return []

    def run_readonly_task(self, worker_id, task_type, params=None, wait_s=12.0):
        return {"status": "queued", "worker_id": worker_id, "type": task_type, "error": ""}


class LLMClientUnitTests(unittest.TestCase):
    def test_profile_redacts_api_key_and_resolves_dual_tier_from_env_file(self):
        with tempfile.TemporaryDirectory() as tmp:
            env_file = pathlib.Path(tmp) / "llm.env"
            env_file.write_text(
                "\n".join([
                    "WAGTAIL_LLM_BASE_URL=http://127.0.0.1:3425/v1",
                    "WAGTAIL_LLM_MODEL=qoder-team/qfmodel",
                    "WAGTAIL_LLM_API_KEY=secret-resident-token",
                    "WAGTAIL_SMART_LLM_MODEL=qoder-team/qmodel_latest",
                ]),
                encoding="utf-8",
            )
            saved = {k: os.environ.pop(k) for k in list(os.environ) if k.startswith(("WAGTAIL_LLM_", "WAGTAIL_SMART_LLM_", "JARVIS_LLM_", "JARVIS_SMART_LLM_"))}
            try:
                res = resolve_llm_profile("resident", env_files=[env_file], probe_local_magpie=False)
                smart = resolve_llm_profile("smart", env_files=[env_file], probe_local_magpie=False)
            finally:
                os.environ.update(saved)

            self.assertIsNotNone(res)
            self.assertIsNotNone(smart)
            self.assertEqual(res.model, "qoder-team/qfmodel")
            self.assertEqual(smart.model, "qoder-team/qmodel_latest")
            self.assertEqual(smart.base_url, "http://127.0.0.1:3425/v1")
            self.assertNotIn("secret-resident-token", repr(res))
            self.assertNotIn("secret-resident-token", json.dumps(res.to_public_dict()))

    def test_openai_compat_client_normalizes_reasoning_and_tool_calls(self):
        captured = {}

        class _Handler(BaseHTTPRequestHandler):
            def log_message(self, fmt, *args):
                return

            def do_POST(self):
                length = int(self.headers.get("Content-Length", "0"))
                captured["auth"] = self.headers.get("Authorization")
                captured["body"] = json.loads(self.rfile.read(length).decode("utf-8"))
                resp = {
                    "id": "chatcmpl-test",
                    "model": "qoder-team/qfmodel",
                    "choices": [
                        {
                            "index": 0,
                            "message": {
                                "role": "assistant",
                                "content": None,
                                "reasoning_content": "internal thought",
                                "tool_calls": [
                                    {
                                        "id": "call_1",
                                        "type": "function",
                                        "function": {"name": "context_index", "arguments": {"project_slug": "wagtail"}},
                                    }
                                ],
                            },
                        }
                    ],
                }
                raw = json.dumps(resp).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

        httpd = HTTPServer(("127.0.0.1", 0), _Handler)
        port = httpd.server_address[1]
        t = threading.Thread(target=httpd.serve_forever, daemon=True)
        t.start()
        try:
            client = OpenAICompatClient(
                LLMProfile(
                    base_url=f"http://127.0.0.1:{port}/v1",
                    model="qoder-team/qfmodel",
                    api_key="magpie-local",
                )
            )
            msg = client.chat([{"role": "user", "content": "hi"}], tools=[{"type": "function", "function": {"name": "context_index"}}])
            self.assertEqual(captured["auth"], "Bearer magpie-local")
            self.assertEqual(captured["body"]["model"], "qoder-team/qfmodel")
            self.assertEqual(msg["role"], "assistant")
            self.assertEqual(msg["content"], "")
            self.assertNotIn("reasoning_content", msg)
            self.assertEqual(msg["tool_calls"][0]["function"]["name"], "context_index")
            self.assertEqual(json.loads(msg["tool_calls"][0]["function"]["arguments"]), {"project_slug": "wagtail"})
        finally:
            httpd.shutdown()
            httpd.server_close()
            t.join(timeout=2.0)

    def test_wagtail_brain_dual_tier_routing(self):
        calls = []

        def resident_fn(messages, tools=None):
            calls.append(("resident", messages[-1]["content"]))
            return {"role": "assistant", "content": "resident reply"}

        def smart_fn(messages, tools=None):
            calls.append(("smart", messages[-1]["content"]))
            return {"role": "assistant", "content": "smart reply"}

        with tempfile.TemporaryDirectory() as tmp:
            brain = WagtailBrain(
                hub=_StubHub(),
                state_dir=tmp,
                chat_fn=resident_fn,
                smart_chat_fn=smart_fn,
            )
            try:
                r1 = brain.turn("s1", "hello daily")
                r2 = brain.turn("s1", "/think design phase 2")
                self.assertEqual(r1.text, "resident reply")
                self.assertEqual(r2.text, "smart reply")
                self.assertEqual(calls, [("resident", "hello daily"), ("smart", "design phase 2")])
            finally:
                brain.close()

    def test_actionable_worker_busy_error_and_doom_loop_guard(self):
        msg = MultiMachineTools._format_task_error("laptop-arch", "grep_files", {"status": "queued"})
        self.assertIn("worker_busy (queued)", msg)
        self.assertIn("laptop-arch", msg)

        seen_guard = False
        step = 0

        def looping_model(messages, tools=None):
            nonlocal step, seen_guard
            step += 1
            if any("[DOOM-LOOP GUARD]" in str(m.get("content", "")) for m in messages if m.get("role") == "system"):
                seen_guard = True
                return {"role": "assistant", "content": "stopped retrying"}
            return {
                "role": "assistant",
                "content": "",
                "tool_calls": [
                    {
                        "id": f"c{step}",
                        "type": "function",
                        "function": {"name": "host_metrics", "arguments": '{"worker_id":"laptop-arch"}'},
                    }
                ],
            }

        with tempfile.TemporaryDirectory() as tmp:
            brain = WagtailBrain(hub=_StubHub(), state_dir=tmp, chat_fn=looping_model, max_calls=6)
            try:
                reply = brain.turn("doom-1", "check laptop")
                self.assertTrue(seen_guard)
                self.assertEqual(reply.text, "stopped retrying")
                self.assertEqual(reply.model_calls, 3)
            finally:
                brain.close()

    def test_brain_forces_text_synthesis_if_model_emits_tool_calls_on_final_step(self):
        calls = 0

        def stubborn_model(messages, tools=None):
            nonlocal calls
            calls += 1
            if tools is None and any("本轮已收集到的工具结果摘要如下" in str(m.get("content", "")) for m in messages):
                return {"role": "assistant", "content": "已汇总前两步结果：节点处于 queued。"}
            return {
                "role": "assistant",
                "content": "",
                "tool_calls": [
                    {
                        "id": f"s{calls}",
                        "type": "function",
                        "function": {"name": "host_metrics", "arguments": '{"worker_id":"laptop-arch"}'},
                    }
                ],
            }

        with tempfile.TemporaryDirectory() as tmp:
            brain = WagtailBrain(hub=_StubHub(), state_dir=tmp, chat_fn=stubborn_model, max_calls=2)
            try:
                reply = brain.turn("synth-1", "check status")
                self.assertIn("已汇总前两步结果", reply.text)
                self.assertNotIn("达到本轮工具调用上限", reply.text)
            finally:
                brain.close()


if __name__ == "__main__":
    unittest.main()
