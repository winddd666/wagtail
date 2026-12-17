"""Tests for Phase 3.2A Autonomous Task Engine (core_state, autonomous, brain, telegram_bot)."""
from __future__ import annotations

from datetime import datetime
import json
import pathlib
import sys
import tempfile
import unittest
from zoneinfo import ZoneInfo

ROOT_DIR = pathlib.Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from tool_registry import Parameter, Tool  # noqa: E402

from wagtail.autonomous import (  # noqa: E402
    AutonomousScheduler,
    AutonomousTools,
    compute_next_run,
    filter_tools_by_granted_scopes,
    format_tasks_panel,
    run_probe,
)
from wagtail.brain import WagtailBrain  # noqa: E402
from wagtail.core_state import WagtailCoreStore  # noqa: E402
from wagtail.telegram_bot import WagtailTelegramBot  # noqa: E402


class _FakeHub:
    def __init__(self):
        self.job_status_map: dict[tuple[str, str], dict] = {}
        self.readonly_responses: list[dict] = []
        self.called_readonly: list[tuple[str, str, dict]] = []
        self.called_named: list[tuple[str, str, dict]] = []

    def list_workers(self):
        return [{"worker_id": "nju-beast", "online": True}]

    def get_task(self, worker_id: str, job_id: str, wait_s: float = 0.0):
        return self.job_status_map.get((worker_id, job_id), {"status": "running"})

    def run_readonly_task(self, worker_id: str, task_name: str, params: dict, wait_s: float = 15.0):
        self.called_readonly.append((worker_id, task_name, dict(params)))
        if self.readonly_responses:
            return self.readonly_responses.pop(0)
        return {"status": "completed", "result": {"content": "idle", "stdout": "ok", "exit_code": 0}}

    def run_approved_task(self, worker_id: str, task_name: str, params: dict, wait_s: float = 15.0):
        self.called_named.append((worker_id, task_name, dict(params)))
        if self.readonly_responses:
            return self.readonly_responses.pop(0)
        return {"status": "completed", "result": {"ok": True}}

    def request_approval(self, worker_id: str, action: str, params: dict, reason: str = ""):
        return {
            "approval_id": "appr-test-001",
            "worker_id": worker_id,
            "action": action,
            "params": params,
            "reason": reason,
        }


class _FakeTGAPI:
    def __init__(self):
        self.sent: list[tuple[int, str]] = []
        self.sent_markups: list[dict | None] = []

    def send_message(self, chat_id: int, text: str, **kwargs):
        self.sent.append((chat_id, text))
        self.sent_markups.append(kwargs.get("reply_markup"))
        return {"message_id": len(self.sent)}


class RuntimeConfigTests(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.store = WagtailCoreStore(self._tmp.name)

    def tearDown(self):
        self.store.close()
        self._tmp.cleanup()

    def test_set_get_list_and_rollback(self):
        self.assertEqual(self.store.get_runtime_config("missing.key", "fallback"), "fallback")

        r1 = self.store.set_runtime_config("llm_schedule.peak_model", "qoder-team/dfmodel", updated_by="xzq")
        self.assertEqual(r1["value"], "qoder-team/dfmodel")
        self.assertIsNone(r1["prev_value"])
        # Rollback before any overwrite must raise ValueError (no previous value)
        with self.assertRaises(ValueError):
            self.store.rollback_runtime_config("llm_schedule.peak_model", updated_by="xzq")

        r2 = self.store.set_runtime_config("llm_schedule.peak_model", "qoder-team/qfmodel", updated_by="auto")
        self.assertEqual(r2["value"], "qoder-team/qfmodel")
        self.assertEqual(r2["prev_value"], "qoder-team/dfmodel")
        self.assertEqual(self.store.get_runtime_config("llm_schedule.peak_model"), "qoder-team/qfmodel")

        items = self.store.list_runtime_config("llm_schedule.")
        self.assertEqual(len(items), 1)
        self.assertEqual(items[0]["key"], "llm_schedule.peak_model")

        rb = self.store.rollback_runtime_config("llm_schedule.peak_model", updated_by="xzq")
        self.assertEqual(rb["value"], "qoder-team/dfmodel")
        self.assertEqual(self.store.get_runtime_config("llm_schedule.peak_model"), "qoder-team/dfmodel")


class ScheduleCalculationTests(unittest.TestCase):
    def test_once_and_interval(self):
        ts = 1_700_000_000.0
        self.assertEqual(compute_next_run({"mode": "once", "run_at": ts + 60}, after_ts=ts), ts + 60)
        self.assertEqual(compute_next_run({"mode": "once", "run_at": ts - 10}, after_ts=ts), ts - 10)
        self.assertEqual(compute_next_run({"mode": "interval", "interval_s": 300}, after_ts=ts), ts + 300)

    def test_cron_and_aliases_with_timezone(self):
        tz = ZoneInfo("Asia/Shanghai")
        # 2026-04-12 is Sunday
        base = datetime(2026, 4, 12, 10, 0, tzinfo=tz).timestamp()

        nxt_daily = compute_next_run({"mode": "cron", "cron": "daily@20:30", "tz": "Asia/Shanghai"}, after_ts=base)
        self.assertIsNotNone(nxt_daily)
        dt_daily = datetime.fromtimestamp(nxt_daily, tz=tz)
        self.assertEqual((dt_daily.year, dt_daily.month, dt_daily.day, dt_daily.hour, dt_daily.minute), (2026, 4, 12, 20, 30))

        nxt_weekly = compute_next_run({"mode": "cron", "cron": "weekly@mon,08:15", "tz": "Asia/Shanghai"}, after_ts=base)
        self.assertIsNotNone(nxt_weekly)
        dt_weekly = datetime.fromtimestamp(nxt_weekly, tz=tz)
        self.assertEqual((dt_weekly.year, dt_weekly.month, dt_weekly.day, dt_weekly.hour, dt_weekly.minute), (2026, 4, 13, 8, 15))

        nxt_raw = compute_next_run({"mode": "cron", "cron": "30 20 * * 0", "tz": "Asia/Shanghai"}, after_ts=base)
        self.assertIsNotNone(nxt_raw)
        self.assertEqual(nxt_raw, nxt_daily)

        nxt_every = compute_next_run({"mode": "cron", "cron": "every@15m"}, after_ts=base)
        self.assertEqual(nxt_every, base + 900)

        # Regression (P2): dow range 5-7 (Fri/Sat/Sun) and 0-7 must parse without error
        nxt_wknd = compute_next_run({"mode": "cron", "expr": "0 12 * * 5-7", "tz": "Asia/Shanghai"}, after_ts=base)
        self.assertIsNotNone(nxt_wknd)
        dt_wknd = datetime.fromtimestamp(nxt_wknd, tz=tz)
        self.assertEqual((dt_wknd.year, dt_wknd.month, dt_wknd.day, dt_wknd.hour), (2026, 4, 12, 12))


class ProbeTests(unittest.TestCase):
    def test_hub_job_probe(self):
        hub = _FakeHub()
        spec = {"type": "hub_job", "worker_id": "nju-beast", "job_id": "job-1"}
        hub.readonly_responses = [
            {"status": "completed", "result": {"status": "running"}},
            {"status": "completed", "result": {"status": "succeeded", "exit_code": 0}},
        ]
        res1 = run_probe(spec, hub=hub, last_state={}, now_ts=100.0)
        self.assertTrue(res1["ok"])
        self.assertFalse(res1["matched"])
        self.assertEqual(res1["error"], "")

        res2 = run_probe(spec, hub=hub, last_state=res1["state"], now_ts=130.0)
        self.assertTrue(res2["matched"])
        self.assertIn("succeeded", res2["reason"])

    def test_tmux_pane_regex_and_stalled(self):
        hub = _FakeHub()
        spec = {"type": "tmux_pane", "worker_id": "nju-beast", "target": "dev:0.0", "regex_match": "DONE", "stalled_s": 60}
        hub.readonly_responses = [
            {"status": "completed", "result": {"content": "epoch 1/10"}},
            {"status": "completed", "result": {"content": "epoch 1/10"}},
            {"status": "completed", "result": {"content": "epoch 10/10 DONE"}},
        ]
        r1 = run_probe(spec, hub=hub, last_state={}, now_ts=1000.0)
        self.assertFalse(r1["matched"])
        r2 = run_probe(spec, hub=hub, last_state=r1["state"], now_ts=1070.0)
        self.assertTrue(r2["matched"])
        self.assertIn("stalled", r2["reason"])
        r3 = run_probe(spec, hub=hub, last_state={}, now_ts=1080.0)
        self.assertTrue(r3["matched"])
        self.assertIn("matched regex", r3["reason"])

    def test_http_check_json_path_and_on_change(self):
        responses = [
            (200, json.dumps({"status": "pending", "version": 1})),
            (200, json.dumps({"status": "ready", "version": 2})),
            (200, json.dumps({"status": "ready", "version": 2})),
        ]

        def _fetch(url: str, timeout_s: float):
            return responses.pop(0)

        spec = {"type": "http_check", "url": "https://example.test/api", "json_path": "status", "expect_value": "ready"}
        r1 = run_probe(spec, http_fetch=_fetch, last_state={}, now_ts=10.0)
        self.assertFalse(r1["matched"])
        r2 = run_probe(spec, http_fetch=_fetch, last_state=r1["state"], now_ts=20.0)
        self.assertTrue(r2["matched"])

        # on_change mode: baseline first, then unchanged -> no trigger, then changed -> trigger
        change_resps = [(200, "v1"), (200, "v1"), (200, "v2")]
        spec_chg = {"type": "http_check", "url": "https://example.test/v", "trigger_mode": "on_change"}
        c1 = run_probe(spec_chg, http_fetch=lambda u, t: change_resps.pop(0), last_state={}, now_ts=1.0)
        self.assertFalse(c1["matched"])
        c2 = run_probe(spec_chg, http_fetch=lambda u, t: change_resps.pop(0), last_state=c1["state"], now_ts=2.0)
        self.assertFalse(c2["matched"])
        c3 = run_probe(spec_chg, http_fetch=lambda u, t: change_resps.pop(0), last_state=c2["state"], now_ts=3.0)
        self.assertTrue(c3["matched"])

    def test_remote_cmd_probe(self):
        hub = _FakeHub()
        hub.readonly_responses = [
            {"status": "completed", "result": {"stdout": "building...", "exit_code": 1}},
            {"status": "completed", "result": {"stdout": "ALL GREEN", "exit_code": 0}},
        ]
        spec = {
            "type": "remote_cmd_probe",
            "worker_id": "nju-beast",
            "command": "echo check",
            "expect_exit_code": 0,
            "stdout_regex": "ALL GREEN",
        }
        r1 = run_probe(spec, hub=hub, last_state={}, now_ts=1.0)
        self.assertFalse(r1["matched"])
        r2 = run_probe(spec, hub=hub, last_state=r1["state"], now_ts=2.0)
        self.assertTrue(r2["matched"])


class SchedulerAndScopeTests(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.store = WagtailCoreStore(self._tmp.name)

    def tearDown(self):
        self.store.close()
        self._tmp.cleanup()

    def test_schedule_direct_nudge_and_misfire_skip(self):
        notified: list[tuple[str, str, str]] = []
        sched = AutonomousScheduler(
            self.store,
            notify_fn=lambda ch, txt, prio: notified.append((ch, txt, prio)),
        )
        t1 = self.store.create_autonomous_task(
            kind="schedule",
            title="喝水提醒",
            goal_prompt="记得喝水",
            executor="direct_nudge",
            schedule_spec={"mode": "once", "run_at": 1000.0},
            next_run_at=1000.0,
        )
        res = sched.tick(now_ts=1005.0)
        self.assertEqual(len(res), 1)
        self.assertEqual(res[0]["outcome"], "succeeded")
        self.assertEqual(notified, [("telegram", "记得喝水", "normal")])
        self.assertEqual(self.store.get_autonomous_task(t1["task_id"])["status"], "completed")

        # Misfire skip test: lag > misfire_grace_s
        t2 = self.store.create_autonomous_task(
            kind="schedule",
            title="迟到跳过任务",
            goal_prompt="should skip",
            executor="direct_nudge",
            schedule_spec={"mode": "interval", "interval_s": 3600, "misfire_policy": "skip", "misfire_grace_s": 60},
            next_run_at=1000.0,
        )
        res2 = sched.tick(now_ts=1500.0)
        self.assertEqual(res2[0]["outcome"], "missed")
        t2_after = self.store.get_autonomous_task(t2["task_id"])
        self.assertEqual(t2_after["status"], "active")
        self.assertEqual(t2_after["next_run_at"], 5100.0)

        # Regression (P1-1): catchup_once over grace must ONLY record missed, NOT execute schedule_due
        t3 = self.store.create_autonomous_task(
            kind="schedule",
            title="catchup超宽限期",
            goal_prompt="must not run",
            executor="direct_nudge",
            schedule_spec={"mode": "interval", "interval_s": 3600, "misfire_policy": "catchup_once", "misfire_grace_s": 60},
            next_run_at=1000.0,
            max_fires=0,
        )
        notified.clear()
        res3 = sched.tick(now_ts=1600.0)
        self.assertEqual(res3[0]["outcome"], "missed")
        self.assertEqual(notified, [])
        t3_after = self.store.get_autonomous_task(t3["task_id"])
        self.assertEqual(t3_after["fire_count"], 0)
        self.assertEqual(t3_after["status"], "active")
        runs3 = self.store.list_autonomous_task_runs(t3["task_id"])
        self.assertEqual(len(runs3), 1)
        self.assertEqual(runs3[0]["status"], "missed")

        # Regression (P2): null misfire_grace_s must not crash or leave task stuck in running
        t4 = self.store.create_autonomous_task(
            kind="schedule",
            title="null宽限期兜底",
            goal_prompt="ok",
            executor="direct_nudge",
            schedule_spec={"mode": "once", "run_at": 2000.0, "misfire_grace_s": None},
            next_run_at=2000.0,
        )
        res4 = sched.tick(now_ts=2005.0)
        self.assertEqual(res4[0]["outcome"], "succeeded")
        self.assertEqual(self.store.get_autonomous_task(t4["task_id"])["status"], "completed")

    def test_poll_backoff_failure_and_ttl_expiry(self):
        hub = _FakeHub()
        notified: list[tuple[str, str, str]] = []
        sched = AutonomousScheduler(
            self.store,
            hub=hub,
            http_fetch=lambda u, t: (_ for _ in ()).throw(RuntimeError("conn refused")),
            notify_fn=lambda ch, txt, prio: notified.append((ch, txt, prio)),
        )
        t_err = self.store.create_autonomous_task(
            kind="poll",
            title="失败退避测试",
            goal_prompt="notify",
            executor="direct_nudge",
            probe_spec={"type": "http_check", "url": "https://bad.local", "interval_s": 10, "max_probe_errors": 2},
            next_run_at=100.0,
        )
        r1 = sched.tick(now_ts=100.0)
        self.assertEqual(r1[0]["outcome"], "probe_retry")
        mid = self.store.get_autonomous_task(t_err["task_id"])
        self.assertEqual(mid["status"], "active")
        self.assertEqual(mid["error_streak"], 1)
        self.assertGreaterEqual(mid["next_run_at"], 120.0)

        r2 = sched.tick(now_ts=mid["next_run_at"] + 1)
        self.assertEqual(r2[0]["outcome"], "failed")
        after = self.store.get_autonomous_task(t_err["task_id"])
        self.assertEqual(after["status"], "failed")
        self.assertTrue(any("轮询任务失败" in m for _, m, _ in notified))

        t_exp = self.store.create_autonomous_task(
            kind="poll",
            title="TTL 过期测试",
            goal_prompt="notify",
            executor="direct_nudge",
            probe_spec={"type": "http_check", "url": "https://bad.local"},
            next_run_at=200.0,
            expires_at=250.0,
        )
        r_exp = sched.tick(now_ts=260.0)
        self.assertEqual(r_exp[0]["outcome"], "expired")
        self.assertEqual(self.store.get_autonomous_task(t_exp["task_id"])["status"], "expired")

    def test_daily_brain_budget_and_crash_recovery(self):
        self.store.set_runtime_config("auto_tasks.daily_brain_budget", 1, updated_by="test")
        calls: list[tuple[str, str, list[str]]] = []

        def _fake_turn(sid: str, prompt: str, scopes: list[str]) -> tuple[str, int]:
            calls.append((sid, prompt, scopes))
            return "执行完成", 2

        notified: list[tuple[str, str, str]] = []
        sched = AutonomousScheduler(
            self.store,
            brain_turn_fn=_fake_turn,
            notify_fn=lambda ch, txt, prio: notified.append((ch, txt, prio)),
        )
        t1 = self.store.create_autonomous_task(
            kind="schedule",
            title="巡检1",
            goal_prompt="巡检",
            executor="brain_turn",
            schedule_spec={"mode": "once", "run_at": 100.0},
            next_run_at=100.0,
        )
        t2 = self.store.create_autonomous_task(
            kind="schedule",
            title="巡检2",
            goal_prompt="巡检",
            executor="brain_turn",
            schedule_spec={"mode": "once", "run_at": 101.0},
            next_run_at=101.0,
        )
        sched.tick(now_ts=105.0, max_tasks=4)
        self.assertEqual(len(calls), 1)
        self.assertEqual(self.store.get_autonomous_task(t1["task_id"])["status"], "completed")
        self.assertEqual(self.store.get_autonomous_task(t2["task_id"])["status"], "failed")
        self.assertIn("daily_brain_budget_exceeded", self.store.get_autonomous_task(t2["task_id"])["last_result_md"])

        # Crash recovery: one-shot L2 write task -> paused; L0 task -> active
        t_l2 = self.store.create_autonomous_task(
            kind="schedule",
            title="一次性写操作",
            goal_prompt="写配置",
            executor="brain_turn",
            schedule_spec={"mode": "once", "run_at": 200.0},
            granted_scopes=["config:llm_schedule."],
            next_run_at=200.0,
        )
        t_l0 = self.store.create_autonomous_task(
            kind="schedule",
            title="只读巡检",
            goal_prompt="巡检",
            executor="brain_turn",
            schedule_spec={"mode": "once", "run_at": 200.0},
            granted_scopes=[],
            next_run_at=200.0,
        )
        self.store.claim_due_autonomous_task(205.0, lease_owner="dead-worker", lease_s=10.0)
        self.store.claim_due_autonomous_task(205.0, lease_owner="dead-worker", lease_s=10.0)
        rec = sched.recover(now_ts=250.0)
        self.assertIn(t_l2["task_id"], rec["paused"])
        self.assertIn(t_l0["task_id"], rec["recovered"])
        self.assertEqual(self.store.get_autonomous_task(t_l2["task_id"])["status"], "paused")
        self.assertEqual(self.store.get_autonomous_task(t_l0["task_id"])["status"], "active")

    def test_granted_scopes_hard_wall(self):
        called: list[tuple[str, dict]] = []
        raw_tools = [
            Tool("list_workers", "ro", [], lambda: "ok"),
            Tool("propose_remote_action", "l1", [], lambda **kw: "staged"),
            Tool("run_remote_task", "l2", [Parameter("worker_id", "string", ""), Parameter("task_name", "string", "")],
                 lambda **kw: (called.append(("run_remote_task", kw)), "ran")[1]),
            Tool("remote_shell", "l2", [Parameter("worker_id", "string", "")],
                 lambda **kw: (called.append(("remote_shell", kw)), "shell")[1]),
            Tool("config_manage", "cfg", [Parameter("action", "string", ""), Parameter("key", "string", "")],
                 lambda **kw: (called.append(("config_manage", kw)), "cfg_ok")[1]),
            Tool("memory_manage", "mem", [Parameter("action", "string", ""), Parameter("load_policy", "string", "")],
                 lambda **kw: (called.append(("memory_manage", kw)), "mem_ok")[1]),
            Tool("task_manage", "tasks", [Parameter("action", "string", "")], lambda **kw: "task_ok"),
        ]

        # L0: no writes, no propose, no task_manage
        l0 = {t.name: t for t in filter_tools_by_granted_scopes(raw_tools, [])}
        self.assertIn("list_workers", l0)
        self.assertNotIn("propose_remote_action", l0)
        self.assertNotIn("run_remote_task", l0)
        self.assertNotIn("remote_shell", l0)
        self.assertNotIn("task_manage", l0)
        self.assertIn("拒绝", l0["config_manage"].handler(action="set", key="llm_schedule.x"))
        self.assertEqual(l0["config_manage"].handler(action="get", key="llm_schedule.x"), "cfg_ok")
        self.assertIn("拒绝", l0["memory_manage"].handler(action="remember", load_policy="always"))
        self.assertIn("拒绝", l0["memory_manage"].handler(action="remember", load_policy="pull_only", supersede_ids=["mem-always"]))
        self.assertIn("拒绝", l0["memory_manage"].handler(action="forget"))
        self.assertEqual(l0["memory_manage"].handler(action="remember", load_policy="pull_only"), "mem_ok")

        # L1 + L2 config prefix + specific named_task
        l2 = {
            t.name: t
            for t in filter_tools_by_granted_scopes(
                raw_tools,
                ["propose:*", "config:llm_schedule.", "named_task:nju-beast:restart_vllm"],
            )
        }
        self.assertIn("propose_remote_action", l2)
        self.assertEqual(l2["config_manage"].handler(action="set", key="llm_schedule.peak"), "cfg_ok")
        self.assertIn("拒绝", l2["config_manage"].handler(action="set", key="auto_tasks.daily_brain_budget"))
        self.assertEqual(l2["run_remote_task"].handler(worker_id="nju-beast", task_name="restart_vllm"), "ran")
        self.assertIn("拒绝", l2["run_remote_task"].handler(worker_id="dmit-hk", task_name="restart_vllm"))


class BrainAndTelegramIntegrationTests(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.hub = _FakeHub()

    def tearDown(self):
        self._tmp.cleanup()

    def test_autonomous_tools_and_telegram_tasks_panel(self):
        seen_tool_names: list[set[str]] = []

        def _fake_chat(messages, tools):
            seen_tool_names.append({t["function"]["name"] for t in (tools or [])})
            return {"role": "assistant", "content": "后台巡检正常"}

        brain = WagtailBrain(self.hub, self._tmp.name, chat_fn=_fake_chat)
        try:
            # Test AutonomousTools directly
            at = AutonomousTools(brain.core, actor="test")
            tmap = {t.name: t for t in at.tools()}
            created = json.loads(
                tmap["task_manage"].handler(
                    action="create",
                    kind="schedule",
                    title="周日晚间巡检",
                    goal_prompt="检查五机状态",
                    executor="brain_turn",
                    schedule_spec_json=json.dumps({"mode": "cron", "expr": "weekly@sun,20:30", "tz": "Asia/Shanghai"}),
                )
            )
            self.assertTrue(created["ok"])
            tid = created["task"]["task_id"]

            # Test brain.turn with granted_scopes=[] hard wall
            reply = brain.turn("auto-test", "请执行后台巡检", granted_scopes=[])
            self.assertEqual(reply.text, "后台巡检正常")
            self.assertNotIn("task_manage", seen_tool_names[0])
            self.assertNotIn("remote_shell", seen_tool_names[0])
            self.assertIn("list_workers", seen_tool_names[0])

            # Test Telegram /tasks command
            api = _FakeTGAPI()
            bot = WagtailTelegramBot(api, brain, allowed_user_ids={1001})
            handled = bot.handle_update(
                {"update_id": 1, "message": {"chat": {"id": 1001, "type": "private"}, "from": {"id": 1001}, "text": "/tasks"}}
            )
            self.assertTrue(handled)
            self.assertTrue(api.sent)
            self.assertIn(tid, api.sent[-1][1])
            self.assertIn("周日晚间巡检", api.sent[-1][1])

            # Pause & cancel via tool
            paused = json.loads(tmap["task_manage"].handler(action="pause", task_id=tid))
            self.assertEqual(paused["task"]["status"], "paused")
            self.assertIn("paused", format_tasks_panel(brain.core))
        finally:
            brain.close()

    def test_l1_propose_delivers_pending_approval_to_telegram_chat_session(self):
        # Regression (P1-3): L1 propose:* background turn must forward pending_approval + inline buttons to TG chat
        step = {"n": 0}

        def _fake_chat(messages, tools):
            step["n"] += 1
            if step["n"] == 1:
                return {
                    "role": "assistant",
                    "content": "",
                    "tool_calls": [
                        {
                            "id": "call_1",
                            "type": "function",
                            "function": {
                                "name": "propose_remote_action",
                                "arguments": json.dumps(
                                    {
                                        "worker_id": "nju-beast",
                                        "action": "job_start",
                                        "task_name": "restart_vllm",
                                        "reason": "OOM recovery",
                                    }
                                ),
                            },
                        }
                    ],
                }
            return {"role": "assistant", "content": "已生成重启 vllm 的待审批操作，请确认。"}

        brain = WagtailBrain(self.hub, self._tmp.name, chat_fn=_fake_chat)
        try:
            api = _FakeTGAPI()
            bot = WagtailTelegramBot(api, brain, allowed_user_ids={1001})
            brain.core.create_autonomous_task(
                kind="schedule",
                title="L1 巡检提案",
                goal_prompt="发现异常时提案重启",
                executor="brain_turn",
                granted_scopes=["propose:*"],
                schedule_spec={"mode": "once", "run_at": 100.0},
                next_run_at=100.0,
            )
            res = bot.autonomous_scheduler.tick(now_ts=105.0)
            self.assertEqual(res[0]["outcome"], "succeeded")
            self.assertTrue(api.sent)
            self.assertIsNotNone(api.sent_markups[-1])
            self.assertIn("inline_keyboard", api.sent_markups[-1])
            chat_state = brain.sessions.load("tg-1001")
            self.assertIsNotNone(chat_state.get("pending_approval"))
            self.assertEqual(chat_state["pending_approval"]["worker_id"], "nju-beast")
        finally:
            brain.close()


if __name__ == "__main__":
    unittest.main()
