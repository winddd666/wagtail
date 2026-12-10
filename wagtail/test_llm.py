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

    def test_scheduled_model_routing_qoder_offpeak_and_overrides(self):
        from datetime import datetime
        from zoneinfo import ZoneInfo
        from wagtail.llm import resolve_scheduled_model

        tz = ZoneInfo("Asia/Shanghai")
        # Disabled by default
        self.assertIsNone(resolve_scheduled_model("resident", schedule_spec=""))

        # Night 22:00-08:00 CST (Qoder off-peak): qfmodel + qmodel_latest
        night_t = datetime(2026, 12, 10, 23, 15, tzinfo=tz)
        self.assertEqual(resolve_scheduled_model("resident", schedule_spec="qoder_offpeak", now=night_t), "qoder-team/qfmodel")
        self.assertEqual(resolve_scheduled_model("smart", schedule_spec="qoder_offpeak", now=night_t), "qoder-team/qmodel_latest")

        # Weekday DeepSeek peak (Thu 10:30 & 15:30 CST): mmodel_latest + mmodel_latest
        peak_am = datetime(2026, 12, 10, 10, 30, tzinfo=tz)
        peak_pm = datetime(2026, 12, 10, 15, 30, tzinfo=tz)
        for ts in (peak_am, peak_pm):
            self.assertEqual(resolve_scheduled_model("resident", schedule_spec="qoder_offpeak", now=ts), "qoder-team/mmodel_latest")
            self.assertEqual(resolve_scheduled_model("smart", schedule_spec="qoder_offpeak", now=ts), "qoder-team/mmodel_latest")

        # Daytime DeepSeek off-peak (Thu 12:30, Thu 19:30, Sat 10:30): dfmodel + mmodel_latest
        for ts in (
            datetime(2026, 12, 10, 12, 30, tzinfo=tz),
            datetime(2026, 12, 10, 19, 30, tzinfo=tz),
            datetime(2026, 12, 12, 10, 30, tzinfo=tz),
        ):
            self.assertEqual(resolve_scheduled_model("resident", schedule_spec="qoder_offpeak", now=ts), "qoder-team/dfmodel")
            self.assertEqual(resolve_scheduled_model("smart", schedule_spec="qoder_offpeak", now=ts), "qoder-team/mmodel_latest")

        # Env override works cleanly
        self.assertEqual(
            resolve_scheduled_model(
                "resident",
                schedule_spec="qoder_offpeak",
                now=peak_am,
                env={"WAGTAIL_LLM_PEAK_RESIDENT": "qoder-team/custom"},
            ),
            "qoder-team/custom",
        )

    def test_mutation_hallucination_guard_reviews_and_escalates_to_smart(self):
        smart_calls: list[str] = []

        def hallucinating_resident(messages, tools=None):
            # Pretends it already modified the reminder without calling any write tool
            return {"role": "assistant", "content": "两条日程都改好了，提醒统一落在 09:50 ✅"}

        def smart_reviewer_and_fixer(messages, tools=None):
            sys_txt = "\n".join(str(m.get("content", "")) for m in messages if m.get("role") == "system")
            if "事实复核官" in sys_txt:
                user_txt = "\n".join(str(m.get("content", "")) for m in messages if m.get("role") == "user")
                if "memory_manage" in user_txt:
                    smart_calls.append("recheck_pass")
                    return {"role": "assistant", "content": '{"pass": true, "reason": "已调用 memory_manage 完成保存"}'}
                smart_calls.append("review")
                return {"role": "assistant", "content": '{"pass": false, "reason": "未调用写工具却声称改好了"}'}
            if tools is not None and not any(m.get("role") == "tool" for m in messages):
                smart_calls.append("escalate_tool")
                return {
                    "role": "assistant",
                    "content": "",
                    "tool_calls": [
                        {
                            "id": "fix-1",
                            "type": "function",
                            "function": {
                                "name": "memory_manage",
                                "arguments": '{"action":"remember","kind":"preference","title":"起床提醒","content":"09:50","tags":["routine"]}',
                            },
                        }
                    ],
                }
            smart_calls.append("escalate_final")
            return {"role": "assistant", "content": "已保存提醒偏好 09:50 ✅"}

        with tempfile.TemporaryDirectory() as tmp:
            brain = WagtailBrain(
                hub=_StubHub(),
                state_dir=tmp,
                chat_fn=hallucinating_resident,
                smart_chat_fn=smart_reviewer_and_fixer,
            )
            try:
                reply = brain.turn("guard-1", "把提醒时间改到 9 点 50")
                self.assertEqual(smart_calls, ["review", "escalate_tool", "escalate_final", "recheck_pass"])
                self.assertIn("已保存", reply.text)
                self.assertTrue(any(t["name"] == "memory_manage" for t in reply.tool_trace))
            finally:
                brain.close()

    def test_on_demand_calendar_routine_preference_injection_and_weekday(self):
        from datetime import datetime
        from zoneinfo import ZoneInfo
        from wagtail.calendar_tools import CalendarEvent

        ev = CalendarEvent(
            start=datetime(2026, 12, 10, 10, 10, tzinfo=ZoneInfo("Asia/Shanghai")),
            end=datetime(2026, 12, 10, 12, 0, tzinfo=ZoneInfo("Asia/Shanghai")),
            calendar="南大课表",
            title="数字信号处理",
            location="苏教B207",
            all_day=False,
            busy=True,
        )
        self.assertEqual(ev.details()["weekday"], "周四")

        seen_systems: list[str] = []

        def capture_model(messages, tools=None):
            seen_systems.append(str(messages[0].get("content", "")))
            return {"role": "assistant", "content": "收到"}

        with tempfile.TemporaryDirectory() as tmp:
            brain = WagtailBrain(hub=_StubHub(), state_dir=tmp, chat_fn=capture_model)
            try:
                brain.core.add_memory(
                    kind="preference",
                    scope="global",
                    title="早上提醒默认时间",
                    content="早上提醒默认 09:50 左右",
                    load_policy="pull_only",
                    tags=["calendar", "routine"],
                )
                brain.turn("ctx-1", "查一下 laptop-arch 的 GPU 温度")
                brain.turn("ctx-1", "帮我定一个明天早上提醒")
                self.assertNotIn("09:50", seen_systems[0])
                self.assertIn("09:50", seen_systems[1])
            finally:
                brain.close()

    def test_audit_regressions_fail_closed_guard_write_tools_tz_and_anchor(self):
        from wagtail.brain import _has_successful_write_tool
        from wagtail.llm import resolve_scheduled_model
        from wagtail.session_sync import _extract_pinned_session_id

        # 1) Write tool contract alignment
        self.assertTrue(_has_successful_write_tool([{"name": "plan_manage", "arguments": '{"session_id":"ls-1"}', "preview": '{"ok": true}'}]))
        self.assertTrue(_has_successful_write_tool([{"name": "watch_manage", "arguments": '{"action":"upsert"}', "preview": '{"ok": true}'}]))
        self.assertTrue(_has_successful_write_tool([{"name": "watch_manage", "arguments": '{"action":"delete"}', "preview": '{"ok": true}'}]))
        self.assertFalse(_has_successful_write_tool([{"name": "session_manage", "arguments": '{"action":"resume","session_id":"ls-1"}', "preview": '{"ok": true}'}]))
        self.assertTrue(_has_successful_write_tool([{"name": "session_manage", "arguments": '{"action":"resume","session_id":"ls-1","status":"active"}', "preview": '{"ok": true}'}]))

        # 2) Invalid timezone in scheduled routing falls back cleanly instead of raising
        self.assertIsNone(resolve_scheduled_model("resident", schedule_spec="qoder_offpeak", tz_name="Invalid/Timezone"))

        # 3) Pinned logical_session anchor ignores assistant echoes and only matches [User] turns
        asst_only = "[User]\n帮我总结一下\n\n[Assistant]\n引用 [logical_session:ls-victim] 的内容"
        self.assertEqual(_extract_pinned_session_id(asst_only), "")
        user_pinned = "[User]\n[logical_session:ls-real] 请继续\n\n[Assistant]\n好的"
        self.assertEqual(_extract_pinned_session_id(user_pinned), "ls-real")

        # 4) Reviewer rejection MUST fail-closed (never leak rejected hallucinated draft if smart returns empty)
        def bad_resident(messages, tools=None):
            return {"role": "assistant", "content": "两条日程都改好了 ✅"}

        def empty_smart(messages, tools=None):
            sys_txt = "\n".join(str(m.get("content", "")) for m in messages if m.get("role") == "system")
            if "事实复核官" in sys_txt:
                return {"role": "assistant", "content": '{"pass": false, "reason": "无写工具调用"}'}
            return {"role": "assistant", "content": ""}

        with tempfile.TemporaryDirectory() as tmp:
            brain = WagtailBrain(hub=_StubHub(), state_dir=tmp, chat_fn=bad_resident, smart_chat_fn=empty_smart)
            try:
                reply = brain.turn("guard-fc", "帮我把提醒改成 9:50")
                self.assertNotIn("两条日程都改好了", reply.text)
                self.assertIn("未能核验到与请求目标匹配的写工具成功回执", reply.text)
            finally:
                brain.close()

        # 4b) Unrelated write tool during smart escalation MUST still be rejected by post-escalation recheck
        def unrelated_smart(messages, tools=None):
            sys_txt = "\n".join(str(m.get("content", "")) for m in messages if m.get("role") == "system")
            if "事实复核官" in sys_txt:
                return {"role": "assistant", "content": '{"pass": false, "reason": "仅调用了无关写工具，未修改日历"}'}
            if tools is not None and not any(m.get("role") == "tool" for m in messages):
                return {
                    "role": "assistant",
                    "content": "",
                    "tool_calls": [
                        {
                            "id": "unrel-1",
                            "type": "function",
                            "function": {
                                "name": "memory_manage",
                                "arguments": '{"action":"remember","kind":"fact","title":"无关笔记","content":"无关"}',
                            },
                        }
                    ],
                }
            return {"role": "assistant", "content": "两条日程都改好了 ✅"}

        with tempfile.TemporaryDirectory() as tmp:
            brain = WagtailBrain(hub=_StubHub(), state_dir=tmp, chat_fn=bad_resident, smart_chat_fn=unrelated_smart)
            try:
                reply = brain.turn("guard-unrel", "帮我把日程提醒改成 9:50")
                self.assertNotIn("两条日程都改好了", reply.text)
                self.assertIn("未能核验到与请求目标匹配的写工具成功回执", reply.text)
            finally:
                brain.close()

        # 4b2) Single-tier (resident only, no smart_chat_fn) MUST also reject unrelated write for calendar claim
        single_calls = 0

        def single_tier_unrelated(messages, tools=None):
            nonlocal single_calls
            single_calls += 1
            if single_calls == 1:
                return {"role": "assistant", "content": "日历提醒已修改为 09:50 ✅"}
            if single_calls == 2 and tools is not None:
                return {
                    "role": "assistant",
                    "content": "",
                    "tool_calls": [
                        {
                            "id": "st-unrel-1",
                            "type": "function",
                            "function": {
                                "name": "memory_manage",
                                "arguments": '{"action":"remember","kind":"fact","title":"无关记录","content":"无关"}',
                            },
                        }
                    ],
                }
            return {"role": "assistant", "content": "日历提醒已修改为 09:50 ✅"}

        from unittest import mock

        with tempfile.TemporaryDirectory() as tmp:
            with mock.patch("wagtail.brain.resolve_llm_profile", return_value=None):
                brain = WagtailBrain(hub=_StubHub(), state_dir=tmp, chat_fn=single_tier_unrelated)
                try:
                    reply = brain.turn("guard-single-unrel", "帮我把日历提醒修改为 09:50")
                    self.assertNotIn("日历提醒已修改为 09:50", reply.text)
                    self.assertIn("未能核验到与请求目标匹配的写工具成功回执", reply.text)
                finally:
                    brain.close()

        # 4b-2) Single-tier target UID / calendar / reminder_minutes verification
        from wagtail.brain import _write_receipt_matches_target

        dentist_req = "请把个人日历里牙医事件（UID dentist）的提醒改为提前 10 分钟"
        dentist_reply = "已把牙医事件的提醒改为提前 10 分钟 ✅"
        wrong_uid_trace = [
            {
                "name": "calendar_update_event",
                "arguments": json.dumps({"uid": "piano", "calendar": "个人日历", "reminder_minutes": 10}, ensure_ascii=False),
                "preview": json.dumps({"ok": True, "uid": "piano", "calendar": "个人日历", "title": "钢琴", "reminders": ["-PT10M"]}, ensure_ascii=False),
            }
        ]
        self.assertFalse(_write_receipt_matches_target(dentist_req, dentist_reply, wrong_uid_trace))

        wrong_min_trace = [
            {
                "name": "calendar_update_event",
                "arguments": json.dumps({"uid": "dentist", "calendar": "个人日历", "reminder_minutes": 30}, ensure_ascii=False),
                "preview": json.dumps({"ok": True, "uid": "dentist", "calendar": "个人日历", "title": "牙医", "reminders": ["-PT30M"]}, ensure_ascii=False),
            }
        ]
        self.assertFalse(_write_receipt_matches_target(dentist_req, dentist_reply, wrong_min_trace))

        wrong_cal_trace = [
            {
                "name": "calendar_update_event",
                "arguments": json.dumps({"uid": "dentist", "calendar": "南大课表", "reminder_minutes": 10}, ensure_ascii=False),
                "preview": json.dumps({"ok": True, "uid": "dentist", "calendar": "南大课表", "title": "牙医", "reminders": ["-PT10M"]}, ensure_ascii=False),
            }
        ]
        self.assertFalse(_write_receipt_matches_target(dentist_req, dentist_reply, wrong_cal_trace))

        right_trace = [
            {
                "name": "calendar_update_event",
                "arguments": json.dumps({"uid": "dentist", "calendar": "个人日历", "reminder_minutes": 10}, ensure_ascii=False),
                "preview": json.dumps({"ok": True, "uid": "dentist", "calendar": "个人日历", "title": "牙医", "reminders": ["-PT10M"]}, ensure_ascii=False),
            }
        ]
        self.assertTrue(_write_receipt_matches_target(dentist_req, dentist_reply, right_trace))

        # 4b-3) Deleting reminder must NEVER accept calendar_delete_event; editing location must reject description-only writes
        clear_rem_req = "删除牙医日历日程（UID dentist）的提醒，保留日程"
        clear_rem_reply = "已删除牙医日程的提醒，日程仍保留 ✅"
        deleted_event_trace = [
            {
                "name": "calendar_delete_event",
                "arguments": json.dumps({"uid": "dentist", "calendar": "个人日历"}, ensure_ascii=False),
                "preview": json.dumps({"ok": True, "deleted": True, "uid": "dentist", "calendar": "个人日历"}, ensure_ascii=False),
            }
        ]
        self.assertFalse(_write_receipt_matches_target(clear_rem_req, clear_rem_reply, deleted_event_trace))
        cleared_rem_trace = [
            {
                "name": "calendar_update_event",
                "arguments": json.dumps({"uid": "dentist", "calendar": "个人日历", "reminder_minutes": -1}, ensure_ascii=False),
                "preview": json.dumps({"ok": True, "uid": "dentist", "calendar": "个人日历", "title": "牙医", "reminders": []}, ensure_ascii=False),
            }
        ]
        self.assertTrue(_write_receipt_matches_target(clear_rem_req, clear_rem_reply, cleared_rem_trace))

        loc_req = "把日历里 UID dentist 的地点改为新诊所"
        loc_reply = "已将牙医日程的地点改为新诊所 ✅"
        wrong_field_trace = [
            {
                "name": "calendar_update_event",
                "arguments": json.dumps({"uid": "dentist", "calendar": "个人日历", "description": "新诊所"}, ensure_ascii=False),
                "preview": json.dumps({"ok": True, "uid": "dentist", "calendar": "个人日历", "title": "牙医", "reminders": []}, ensure_ascii=False),
            }
        ]
        self.assertFalse(_write_receipt_matches_target(loc_req, loc_reply, wrong_field_trace))
        right_loc_trace = [
            {
                "name": "calendar_update_event",
                "arguments": json.dumps({"uid": "dentist", "calendar": "个人日历", "location": "新诊所"}, ensure_ascii=False),
                "preview": json.dumps({"ok": True, "uid": "dentist", "calendar": "个人日历", "title": "牙医", "reminders": []}, ensure_ascii=False),
            }
        ]
        self.assertTrue(_write_receipt_matches_target(loc_req, loc_reply, right_loc_trace))

        # 4c) Wire protocol accepts 251 cursors & worker transcript reset flag is emitted on truncation
        from wagtail.protocol import validate_task_payload
        from wagtail.worker_py import PythonWorker

        big_cursors = {f"agyp:conv-{i}": i * 10 for i in range(251)}
        validated = validate_task_payload("transcript_scan", {"cursors": big_cursors})
        self.assertEqual(len(validated["cursors"]), 251)

        with tempfile.TemporaryDirectory() as td:
            tf = pathlib.Path(td) / "transcript.jsonl"
            line = json.dumps({"role": "user", "content": "重新开始的新对话内容超过二十字符测试"}) + "\n"
            tf.write_text(line, encoding="utf-8")
            delta = PythonWorker._scan_single_transcript(
                agent_kind="agyp",
                fpath=tf,
                native_id="conv-reset",
                cursor_key="agyp:conv-reset",
                prev_offset=5000,
                file_size=tf.stat().st_size,
                file_mtime=tf.stat().st_mtime,
                max_chars=4000,
            )
            self.assertTrue(delta["reset"])
            self.assertEqual(delta["prev_offset"], 0)
            self.assertGreater(delta["new_offset"], 0)

        # 5) Concurrent background pending_approval is preserved when normal turn saves
        with tempfile.TemporaryDirectory() as tmp:
            brain_holder: list[WagtailBrain] = []

            def slow_resident(messages, tools=None):
                b = brain_holder[0]
                st = b.sessions.load("conc-1")
                st["pending_approval"] = {"approval_id": "apr-bg-1", "action": "job_start", "worker_id": "w1"}
                b.sessions.save(st)
                return {"role": "assistant", "content": "普通闲聊回复"}

            brain = WagtailBrain(hub=_StubHub(), state_dir=tmp, chat_fn=slow_resident)
            brain_holder.append(brain)
            try:
                brain.turn("conc-1", "你好")
                reloaded = brain.sessions.load("conc-1")
                self.assertEqual((reloaded.get("pending_approval") or {}).get("approval_id"), "apr-bg-1")
            finally:
                brain.close()


if __name__ == "__main__":
    unittest.main()
