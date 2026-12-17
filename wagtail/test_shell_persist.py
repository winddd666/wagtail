"""Unit and integration tests for PR-3.1B shell_exec persist_on_timeout and idempotency_key."""
from __future__ import annotations

import json
import pathlib
import tempfile
import threading
import time
import unittest

from wagtail.control_plane import ControlPlaneServer, ControlPlaneState
from wagtail.hub_tools import HubClient, MultiMachineTools
from wagtail.protocol import validate_task_payload
from wagtail.worker_py import PythonWorker


def _make_worker(root: pathlib.Path, *, policy_mode: str = "sandbox_exec") -> PythonWorker:
    return PythonWorker(
        server_url="http://127.0.0.1:19999",
        worker_id="w-shell",
        token="tok-shell",
        tier="tier1",
        policy_mode=policy_mode,
        allowed_roots=[root],
        workspace_dir=root,
        allow_insecure_http=True,
    )


class ShellPersistProtocolTests(unittest.TestCase):
    def test_validate_persist_and_idempotency_params(self):
        p = validate_task_payload(
            "shell_exec",
            {"command": "echo hi", "persist_on_timeout": True, "idempotency_key": "build-pr-31b:run_1"},
        )
        self.assertTrue(p["persist_on_timeout"])
        self.assertEqual(p["idempotency_key"], "build-pr-31b:run_1")

        p2 = validate_task_payload("shell_exec", {"command": "echo hi", "idempotency_key": "   "})
        self.assertFalse(p2["persist_on_timeout"])
        self.assertIsNone(p2["idempotency_key"])

        with self.assertRaises(ValueError):
            validate_task_payload("shell_exec", {"command": "echo hi", "persist_on_timeout": "yes"})
        with self.assertRaises(ValueError):
            validate_task_payload("shell_exec", {"command": "echo hi", "idempotency_key": "bad key with space"})
        with self.assertRaises(ValueError):
            validate_task_payload("shell_exec", {"command": "echo hi", "persist_on_timeout": True, "timeout_s": 30})
        with self.assertRaises(ValueError):
            validate_task_payload("shell_exec", {"command": "echo hi", "idempotency_key": "k" * 129})


class ShellPersistWorkerTests(unittest.TestCase):
    def test_persist_on_timeout_fast_command_returns_inline(self):
        with tempfile.TemporaryDirectory() as tmp:
            w = _make_worker(pathlib.Path(tmp))
            res = w._safe_shell_exec("echo FAST_OK", None, 5, 4096, persist_on_timeout=True)
            self.assertEqual(res["exit_code"], 0)
            self.assertFalse(res["timed_out"])
            self.assertFalse(res["persisted"])
            self.assertIn("FAST_OK", res["stdout"])
            self.assertTrue(res["job_id"])

    def test_persist_on_timeout_promotes_slow_command_to_tracked_job(self):
        with tempfile.TemporaryDirectory() as tmp:
            w = _make_worker(pathlib.Path(tmp))
            cmd = "echo STEP1; sleep 1.6; echo STEP2"
            res = w._safe_shell_exec(cmd, None, 1, 4096, persist_on_timeout=True, idempotency_key="slow-1")
            self.assertTrue(res["timed_out"])
            self.assertTrue(res["persisted"])
            self.assertIsNone(res["exit_code"])
            self.assertEqual(res["status"], "running")
            jid = res["job_id"]
            self.assertTrue(jid)

            # Retry with same idempotency_key does not spawn a second process
            dup = w._safe_shell_exec(cmd, None, 1, 4096, persist_on_timeout=True, idempotency_key="slow-1")
            self.assertTrue(dup["deduplicated"])
            self.assertEqual(dup["job_id"], jid)

            # Poll existing job_status / job_logs until completion
            final_status = "running"
            for _ in range(40):
                ok, st, _ = w.execute_task({"type": "job_status", "params": {"job_id": jid}})
                self.assertTrue(ok)
                final_status = st["status"]
                if final_status != "running":
                    break
                time.sleep(0.1)
            self.assertEqual(final_status, "succeeded")

            ok, logs, _ = w.execute_task({"type": "job_logs", "params": {"job_id": jid, "offset": 0, "max_bytes": 4096}})
            self.assertTrue(ok)
            self.assertIn("STEP1", logs["chunk"])
            self.assertIn("STEP2", logs["chunk"])

    def test_idempotency_key_deduplicates_sequential_and_concurrent_calls(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            counter = root / "runs.log"
            w = _make_worker(root)
            cmd = f"sleep 0.3; echo run >> {counter}"

            results: list[dict] = []
            errors: list[Exception] = []

            def run_once():
                try:
                    results.append(w._safe_shell_exec(cmd, None, 5, 4096, idempotency_key="once-only-1"))
                except Exception as exc:
                    errors.append(exc)

            t1 = threading.Thread(target=run_once)
            t2 = threading.Thread(target=run_once)
            t1.start()
            t2.start()
            t1.join(timeout=10)
            t2.join(timeout=10)

            self.assertEqual(errors, [])
            self.assertEqual(len(results), 2)
            self.assertEqual(len(counter.read_text(encoding="utf-8").splitlines()), 1)
            self.assertTrue(any(r.get("deduplicated") for r in results))

            # Sequential retry also deduplicates
            third = w._safe_shell_exec(cmd, None, 5, 4096, idempotency_key="once-only-1")
            self.assertTrue(third.get("deduplicated"))
            self.assertEqual(len(counter.read_text(encoding="utf-8").splitlines()), 1)

    def test_idempotency_ttl_expires_even_after_lru_move_to_end(self):
        import wagtail.worker.fs_ops as fs_ops_mod

        orig_ttl = fs_ops_mod._IDEMPOTENCY_TTL_S
        fs_ops_mod._IDEMPOTENCY_TTL_S = 0.35
        try:
            with tempfile.TemporaryDirectory() as tmp:
                root = pathlib.Path(tmp)
                counter = root / "ttl.log"
                w = _make_worker(root)
                cmd = f"echo tick >> {counter}"

                w._safe_shell_exec(cmd, None, 5, 4096, idempotency_key="kA")
                time.sleep(0.20)
                w._safe_shell_exec(cmd, None, 5, 4096, idempotency_key="kB")
                # Hit kA so LRU moves kA behind newer kB without refreshing kA's timestamp
                hit_a = w._safe_shell_exec(cmd, None, 5, 4096, idempotency_key="kA")
                self.assertTrue(hit_a.get("deduplicated"))
                self.assertEqual(len(counter.read_text(encoding="utf-8").splitlines()), 2)

                # Wait until kA is expired (>0.35s) while kB is still fresh (<0.35s)
                time.sleep(0.20)
                rerun_a = w._safe_shell_exec(cmd, None, 5, 4096, idempotency_key="kA")
                self.assertFalse(rerun_a.get("deduplicated", False))
                self.assertEqual(len(counter.read_text(encoding="utf-8").splitlines()), 3)
        finally:
            fs_ops_mod._IDEMPOTENCY_TTL_S = orig_ttl

    def test_security_guardrails_still_apply_with_persist_on_timeout(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            w_ro = _make_worker(root, policy_mode="named_tasks")
            with self.assertRaises(PermissionError):
                w_ro._safe_shell_exec("echo hi", None, 2, 1024, persist_on_timeout=True)

            w = _make_worker(root, policy_mode="sandbox_exec")
            with self.assertRaises(PermissionError):
                w._safe_shell_exec("rm -rf /", None, 2, 1024, persist_on_timeout=True)
            with self.assertRaises(PermissionError):
                w._safe_shell_exec("tmux new-session -s bad", None, 2, 1024, persist_on_timeout=True)


class ShellPersistEndToEndTests(unittest.TestCase):
    def test_hub_remote_shell_persist_and_cancel_roundtrip(self):
        with tempfile.TemporaryDirectory() as state_tmp, tempfile.TemporaryDirectory() as ws_tmp:
            ws = pathlib.Path(ws_tmp)
            state = ControlPlaneState(state_dir=state_tmp)
            worker_token = state.enroll_worker("dev-b")
            server = ControlPlaneServer("127.0.0.1", 0, state=state).start()

            worker = PythonWorker(
                server_url=server.base_url,
                worker_id="dev-b",
                token=worker_token,
                tier="tier1",
                policy_mode="sandbox_exec",
                allowed_roots=[ws],
                workspace_dir=ws,
                poll_timeout_s=1,
                allow_insecure_http=True,
            )
            stop_ev = threading.Event()
            w_thread = threading.Thread(target=worker.run_forever, kwargs={"stop_event": stop_ev}, daemon=True)
            w_thread.start()

            try:
                hub = HubClient([server.base_url], state.admin_token)
                for _ in range(40):
                    if any(w["worker_id"] == "dev-b" and w["online"] for w in hub.list_workers()):
                        break
                    time.sleep(0.05)

                mt = MultiMachineTools(hub, allow_direct_named_tasks=True)
                tools = {t.name: t for t in mt.tools()}

                # Launch a long command with persist_on_timeout=True
                out = json.loads(
                    tools["remote_shell"].handler(
                        worker_id="dev-b",
                        command="echo BG_START; sleep 30",
                        timeout_s=1,
                        persist_on_timeout=True,
                        idempotency_key="e2e-bg-1",
                    )
                )
                self.assertTrue(out["persisted"])
                self.assertTrue(out["timed_out"])
                jid = out["job_id"]

                # Cancel via existing cancel_remote_job tool
                cancel_out = json.loads(tools["cancel_remote_job"].handler(worker_id="dev-b", job_id=jid))
                self.assertIn(cancel_out["status"], ("cancelled", "failed", "succeeded"))
            finally:
                stop_ev.set()
                server.close()
                w_thread.join(timeout=3.0)


if __name__ == "__main__":
    unittest.main()
