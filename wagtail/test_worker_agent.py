"""Tests for Phase 3.2C Tier-C worker_agent Headless CLI Agent Delegation Bridge."""
from __future__ import annotations

import json
import pathlib
import sys
import tempfile
import unittest

ROOT_DIR = pathlib.Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from wagtail.autonomous import AutonomousScheduler, AutonomousTools  # noqa: E402
from wagtail.core_state import WagtailCoreStore  # noqa: E402
from wagtail.worker_agent import (  # noqa: E402
    build_worker_agent_command,
    dispatch_worker_agent_job,
    validate_worker_agent_recipe,
)


class _FakeWorkerHub:
    def __init__(self):
        self.approved_calls: list[tuple[str, str, dict]] = []
        self.readonly_calls: list[tuple[str, str, dict]] = []
        self.approved_responses: list[dict] = []
        self.readonly_responses: list[dict] = []

    def run_approved_task(self, worker_id: str, task_name: str, params: dict, wait_s: float = 30.0):
        self.approved_calls.append((worker_id, task_name, dict(params)))
        if self.approved_responses:
            return self.approved_responses.pop(0)
        return {"status": "completed", "result": {"exit_code": 0, "stdout": "done"}}

    def run_readonly_task(self, worker_id: str, task_name: str, params: dict, wait_s: float = 15.0):
        self.readonly_calls.append((worker_id, task_name, dict(params)))
        if self.readonly_responses:
            return self.readonly_responses.pop(0)
        return {"status": "completed", "result": {"status": "running"}}


class WorkerAgentTests(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.store = WagtailCoreStore(self._tmp.name)

    def tearDown(self):
        self.store.close()
        self._tmp.cleanup()

    def test_recipe_validation_and_command_quoting(self):
        cfg = validate_worker_agent_recipe(
            {"worker_id": "laptop-arch", "agent": "codexp", "cwd": "/home/xzq/projects/wagtail", "branch": "auto/fix-1"}
        )
        cmd = build_worker_agent_command(cfg, "run pytest && echo 'hi'")
        self.assertIn("git checkout -B auto/fix-1", cmd)
        self.assertIn("codexp exec --full-auto", cmd)
        self.assertIn("'run pytest && echo '\"'\"'hi'\"'\"''", cmd)

        cfg_agy = validate_worker_agent_recipe({"worker_id": "laptop-arch", "agent": "agyp", "cwd": "/tmp/work"})
        self.assertIn("agyp -p", build_worker_agent_command(cfg_agy, "fix bug"))

        with self.assertRaises(ValueError):
            validate_worker_agent_recipe({"worker_id": "laptop-arch", "agent": "bash", "cwd": "/tmp/work"})
        with self.assertRaises(ValueError):
            validate_worker_agent_recipe({"worker_id": "laptop-arch", "agent": "codexp", "cwd": "relative/path"})
        with self.assertRaises(ValueError):
            validate_worker_agent_recipe({"worker_id": "laptop-arch", "agent": "codexp", "cwd": "/tmp/work", "branch": "../bad"})

    def test_scope_wall_and_recursion_guard(self):
        hub = _FakeWorkerHub()
        at = AutonomousTools(self.store, actor="test")
        tmap = {t.name: t for t in at.tools()}

        # Creating worker_agent without explicit worker_agent:<worker> scope must fail at creation time
        bad = json.loads(
            tmap["task_manage"].handler(
                action="create",
                kind="schedule",
                title="未授权派单",
                executor="worker_agent",
                schedule_spec_json=json.dumps({"mode": "once", "run_at": 1000.0}),
                recipe_json=json.dumps({"worker_id": "laptop-arch", "agent": "codexp", "cwd": "/tmp/repo"}),
                granted_scopes=[],
                goal_prompt="fix tests",
            )
        )
        self.assertFalse(bad["ok"])
        self.assertIn("worker_agent:laptop-arch", bad["error"])

        # Runtime guard also rejects depth >= 1 recursion and missing scope
        t_rec = self.store.create_autonomous_task(
            title="递归阻止",
            kind="schedule",
            executor="worker_agent",
            granted_scopes=["worker_agent:laptop-arch"],
            recipe={"worker_id": "laptop-arch", "agent": "codexp", "cwd": "/tmp/repo"},
            goal_prompt="fix",
            depth=1,
            next_run_at=1000.0,
        )
        with self.assertRaises(PermissionError):
            dispatch_worker_agent_job(self.store, hub, t_rec, now_ts=1000.0)

    def test_async_persisted_job_attaches_poll_and_collects_completion(self):
        hub = _FakeWorkerHub()
        hub.approved_responses = [
            {"status": "completed", "result": {"persisted": True, "job_id": "job-wa-99", "status": "running"}}
        ]
        hub.readonly_responses = [
            {"status": "completed", "result": {"status": "running"}},
            {"status": "completed", "result": {"status": "succeeded", "exit_code": 0}},
        ]
        notified: list[tuple[str, str, str]] = []
        brain_calls: list[tuple[str, str, list[str]]] = []

        def _fake_turn(sid: str, prompt: str, scopes: list[str]):
            brain_calls.append((sid, prompt, scopes))
            return "作业 job-wa-99 已成功完成（exit_code=0）。", 1, None

        sched = AutonomousScheduler(
            self.store,
            hub=hub,
            brain_turn_fn=_fake_turn,
            notify_fn=lambda ch, txt, prio: notified.append((ch, txt, prio)),
        )
        parent = self.store.create_autonomous_task(
            title="夜间重构",
            kind="schedule",
            executor="worker_agent",
            granted_scopes=["worker_agent:laptop-arch"],
            schedule_spec={"mode": "once", "run_at": 1000.0},
            recipe={
                "worker_id": "laptop-arch",
                "agent": "codexp",
                "cwd": "/home/xzq/projects/wagtail",
                "branch": "auto/refactor-1",
                "poll_interval_s": 30,
            },
            goal_prompt="重构并跑通全部单测",
            next_run_at=1000.0,
        )

        # 1. Tick launches worker_agent -> persists job-wa-99 -> auto-attaches depth=1 hub_job poll task
        r1 = sched.tick(now_ts=1005.0)
        self.assertEqual(r1[0]["outcome"], "succeeded")
        self.assertEqual(self.store.get_autonomous_task(parent["task_id"])["status"], "completed")
        self.assertTrue(any("job-wa-99" in m for _, m, _ in notified))

        polls = self.store.list_autonomous_tasks(kind="poll", status="active")
        self.assertEqual(len(polls), 1)
        poll_task = polls[0]
        self.assertEqual(poll_task["depth"], 1)
        self.assertEqual(poll_task["granted_scopes"], [])
        self.assertEqual(poll_task["probe_spec"]["job_id"], "job-wa-99")

        # 2. First poll at 1036 -> still running (0 LLM calls)
        r2 = sched.tick(now_ts=1036.0)
        self.assertEqual(r2[0]["outcome"], "probe_unmatched")
        self.assertEqual(len(brain_calls), 0)

        # 3. Second poll at 1070 -> succeeded -> wakes brain_turn (L0) and completes poll task
        r3 = sched.tick(now_ts=1070.0)
        self.assertEqual(r3[0]["outcome"], "succeeded")
        self.assertEqual(len(brain_calls), 1)
        self.assertEqual(brain_calls[0][2], [])
        self.assertEqual(self.store.get_autonomous_task(poll_task["task_id"])["status"], "completed")
        self.assertTrue(any("exit_code=0" in m for _, m, _ in notified))

    def test_sync_completed_job_does_not_create_poll(self):
        hub = _FakeWorkerHub()
        hub.approved_responses = [
            {"status": "completed", "result": {"persisted": False, "exit_code": 0, "stdout": "ALL TESTS OK"}}
        ]
        notified: list[tuple[str, str, str]] = []
        sched = AutonomousScheduler(
            self.store,
            hub=hub,
            notify_fn=lambda ch, txt, prio: notified.append((ch, txt, prio)),
        )
        self.store.create_autonomous_task(
            title="快速格式化",
            kind="schedule",
            executor="worker_agent",
            granted_scopes=["worker_agent:laptop-arch"],
            schedule_spec={"mode": "once", "run_at": 1000.0},
            recipe={"worker_id": "laptop-arch", "agent": "agyp", "cwd": "/tmp/repo"},
            goal_prompt="format code",
            next_run_at=1000.0,
        )
        res = sched.tick(now_ts=1002.0)
        self.assertEqual(res[0]["outcome"], "succeeded")
        self.assertEqual(self.store.list_autonomous_tasks(kind="poll"), [])
        self.assertTrue(any("ALL TESTS OK" in m for _, m, _ in notified))

    def test_sync_failure_retry_rotates_idempotency_key_and_marks_failed(self):
        # Regression (P1 + P2-2): recurring worker_agent failure increments error_streak -> new idempotency_key on retry
        hub = _FakeWorkerHub()
        hub.approved_responses = [
            {"status": "completed", "result": {"persisted": False, "exit_code": 128, "stderr": "fatal: repo dirty"}},
            {"status": "completed", "result": {"persisted": False, "exit_code": 0, "stdout": "RETRY OK"}},
        ]
        notified: list[tuple[str, str, str]] = []
        sched = AutonomousScheduler(
            self.store,
            hub=hub,
            notify_fn=lambda ch, txt, prio: notified.append((ch, txt, prio)),
        )
        t = self.store.create_autonomous_task(
            title="周期重构",
            kind="schedule",
            executor="worker_agent",
            granted_scopes=["worker_agent:laptop-arch"],
            schedule_spec={"mode": "interval", "interval_s": 60},
            recipe={"worker_id": "laptop-arch", "agent": "codexp", "cwd": "/tmp/repo"},
            goal_prompt="fix build",
            next_run_at=1000.0,
            max_fires=0,
        )
        r1 = sched.tick(now_ts=1002.0)
        self.assertEqual(r1[0]["outcome"], "failed")
        self.assertTrue(notified[-1][1].startswith("❌"))
        after1 = self.store.get_autonomous_task(t["task_id"])
        self.assertEqual(after1["error_streak"], 1)

        r2 = sched.tick(now_ts=after1["next_run_at"] + 1)
        self.assertEqual(r2[0]["outcome"], "succeeded")
        k1 = hub.approved_calls[0][2]["idempotency_key"]
        k2 = hub.approved_calls[1][2]["idempotency_key"]
        self.assertNotEqual(k1, k2)
        self.assertTrue(k1.endswith(":0:0"))
        self.assertTrue(k2.endswith(":0:1"))

    def test_overlong_command_rejected_at_create_time(self):
        # Regression (P2-1): command exceeding 4096-char shell_exec limit rejected upfront
        at = AutonomousTools(self.store, actor="test")
        tmap = {t.name: t for t in at.tools()}
        bad = json.loads(
            tmap["task_manage"].handler(
                action="create",
                kind="schedule",
                title="超长提示词",
                executor="worker_agent",
                schedule_spec_json=json.dumps({"mode": "once", "run_at": 1000.0}),
                recipe_json=json.dumps({"worker_id": "laptop-arch", "agent": "codexp", "cwd": "/tmp/repo"}),
                granted_scopes=["worker_agent:laptop-arch"],
                goal_prompt="'" * 1000,
            )
        )
        self.assertFalse(bad["ok"])
        self.assertIn("4096", bad["error"])


if __name__ == "__main__":
    unittest.main()
