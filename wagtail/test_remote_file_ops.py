"""Unit and integration tests for PR-3.1A remote file write/edit/paged-read/tree/secret-scan."""
from __future__ import annotations

import json
import pathlib
import tempfile
import threading
import time
import unittest

from wagtail.control_plane import ControlPlaneServer, ControlPlaneState
from wagtail.hub_tools import HubClient, MultiMachineTools
from wagtail.protocol import MAX_WRITE_FILE_BYTES, validate_task_payload
from wagtail.worker_py import PythonWorker


def _make_worker(root: pathlib.Path, *, policy_mode: str = "sandbox_exec") -> PythonWorker:
    return PythonWorker(
        server_url="http://127.0.0.1:19999",
        worker_id="w-test",
        token="tok-test",
        tier="tier1",
        policy_mode=policy_mode,
        allowed_roots=[root],
        workspace_dir=root,
        allow_insecure_http=True,
    )


class RemoteFileOpsProtocolTests(unittest.TestCase):
    def test_read_file_line_range_validation(self):
        p = validate_task_payload("read_file", {"path": "a.py", "start_line": 10, "end_line": 20})
        self.assertEqual(p["start_line"], 10)
        self.assertEqual(p["end_line"], 20)
        with self.assertRaises(ValueError):
            validate_task_payload("read_file", {"path": "a.py", "start_line": 0})
        with self.assertRaises(ValueError):
            validate_task_payload("read_file", {"path": "a.py", "start_line": 10, "end_line": 5})

    def test_write_file_validation(self):
        p = validate_task_payload("write_file", {"path": "sub/a.txt", "content": "hello", "overwrite": True})
        self.assertTrue(p["overwrite"])
        self.assertFalse(p["append"])
        with self.assertRaises(ValueError):
            validate_task_payload("write_file", {"path": "a.txt", "content": "x", "overwrite": True, "append": True})
        with self.assertRaises(ValueError):
            validate_task_payload("write_file", {"path": "a.txt", "content": "x" * (MAX_WRITE_FILE_BYTES + 1)})
        with self.assertRaises(ValueError):
            validate_task_payload("write_file", {"path": "a.txt", "content": "bad\x00nul"})

    def test_edit_file_validation(self):
        p = validate_task_payload("edit_file", {"path": "a.py", "target": "foo", "replacement": "bar"})
        self.assertEqual(p["edits"], [{"target": "foo", "replacement": "bar"}])
        with self.assertRaises(ValueError):
            validate_task_payload("edit_file", {"path": "a.py", "edits": []})
        with self.assertRaises(ValueError):
            validate_task_payload(
                "edit_file",
                {"path": "a.py", "target": "a", "replacement": "b", "expected_sha256": "not-a-sha"},
            )


class RemoteFileOpsWorkerTests(unittest.TestCase):
    def test_write_read_paged_and_edit_lifecycle(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            w = _make_worker(root)

            # 1. Create file with auto parent dirs
            res = w._safe_write_file("pkg/demo.py", "line1\nline2\nline3\nline4\n", overwrite=False)
            self.assertTrue(res["created"])
            self.assertEqual(res["mode"], "create")
            sha1 = res["sha256"]

            # 2. Refuses overwrite when overwrite=False
            with self.assertRaises(FileExistsError):
                w._safe_write_file("pkg/demo.py", "nope", overwrite=False)

            # 3. Append mode
            res_app = w._safe_write_file("pkg/demo.py", "line5\n", append=True)
            self.assertEqual(res_app["mode"], "append")
            sha2 = res_app["sha256"]
            self.assertNotEqual(sha1, sha2)

            # 4. Paged read with line range + sha256
            page = w._safe_read_file("pkg/demo.py", 4096, start_line=2, end_line=4)
            self.assertEqual(page["content"], "line2\nline3\nline4\n")
            self.assertEqual(page["start_line"], 2)
            self.assertEqual(page["end_line"], 4)
            self.assertEqual(page["total_lines"], 5)
            self.assertEqual(page["sha256"], sha2)
            self.assertFalse(page["truncated"])

            # 4b. Long-line paged read strictly respects max_bytes cap (no multi-line overflow)
            long_file = root / "long_lines.txt"
            long_file.write_text(("A" * 20000 + "\n") * 10, encoding="utf-8")
            capped = w._safe_read_file("long_lines.txt", 4096, start_line=1, end_line=10)
            self.assertTrue(capped["truncated"])
            self.assertLessEqual(len(capped["content"].encode("utf-8")), 4096)
            self.assertEqual(capped["total_lines"], 10)

            # 5. Optimistic lock mismatch rejected
            with self.assertRaises(ValueError):
                w._safe_edit_file("pkg/demo.py", [{"target": "line3", "replacement": "LINE3"}], expected_sha256=sha1)

            # 6. Exact edit with matching sha256 returns unified diff
            ed = w._safe_edit_file(
                "pkg/demo.py",
                [{"target": "line3", "replacement": "LINE3"}],
                expected_sha256=sha2,
            )
            self.assertEqual(ed["replacements"], 1)
            self.assertEqual(ed["before_sha256"], sha2)
            self.assertNotEqual(ed["after_sha256"], sha2)
            self.assertIn("-line3", ed["diff"])
            self.assertIn("+LINE3", ed["diff"])
            self.assertIn("LINE3", (root / "pkg" / "demo.py").read_text(encoding="utf-8"))

    def test_edit_ambiguity_and_replace_all(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            w = _make_worker(root)
            w._safe_write_file("dup.txt", "alpha\nbeta\nalpha\n")

            with self.assertRaises(ValueError):
                w._safe_edit_file("dup.txt", [{"target": "alpha", "replacement": "gamma"}], replace_all=False)

            ed = w._safe_edit_file("dup.txt", [{"target": "alpha", "replacement": "gamma"}], replace_all=True)
            self.assertEqual(ed["replacements"], 2)
            self.assertEqual((root / "dup.txt").read_text(encoding="utf-8"), "gamma\nbeta\ngamma\n")

    def test_tree_and_secret_scan_masking(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            w = _make_worker(root)
            (root / "src").mkdir()
            (root / "src" / "app.py").write_text("print('ok')\n", encoding="utf-8")
            fake_ghp = "ghp_" + "A1b2C3d4E5f6G7h8I9j0K1l2"
            (root / "src" / "leak.txt").write_text(f"token = '{fake_ghp}'\n", encoding="utf-8")
            (root / ".env").write_text("SECRET=should_be_skipped\n", encoding="utf-8")

            tree_res = w._safe_tree_files(".", max_depth=3, max_entries=100)
            self.assertIn("src/", tree_res["tree"])
            self.assertIn("app.py", tree_res["tree"])
            self.assertNotIn(".env", tree_res["tree"])

            scan_res = w._safe_secret_scan(".", max_results=50)
            self.assertEqual(len(scan_res["findings"]), 1)
            f0 = scan_res["findings"][0]
            self.assertEqual(f0["rule"], "github_pat")
            self.assertEqual(f0["line"], 1)
            # Never leak full raw secret in scan output
            self.assertNotIn(fake_ghp, json.dumps(scan_res))
            self.assertTrue(f0["masked_preview"].startswith("ghp_"))
            self.assertIn("...", f0["masked_preview"])

    def test_security_boundaries_block_escape_symlinks_sensitive_and_non_sandbox(self):
        with tempfile.TemporaryDirectory() as tmp, tempfile.TemporaryDirectory() as outside_tmp:
            root = pathlib.Path(tmp)
            outside = pathlib.Path(outside_tmp)
            (outside / "secret.txt").write_text("outside", encoding="utf-8")
            (root / "link.txt").symlink_to(outside / "secret.txt")

            w_ro = _make_worker(root, policy_mode="named_tasks")
            with self.assertRaises(PermissionError):
                w_ro._safe_write_file("a.txt", "x")
            with self.assertRaises(PermissionError):
                w_ro._safe_edit_file("a.txt", [{"target": "a", "replacement": "b"}])

            w = _make_worker(root, policy_mode="sandbox_exec")
            with self.assertRaises(ValueError):
                w._safe_write_file("../escape.txt", "x")
            with self.assertRaises(PermissionError):
                w._safe_write_file(str(outside / "escape.txt"), "x")
            with self.assertRaises(PermissionError):
                w._safe_write_file("link.txt", "x", overwrite=True)
            with self.assertRaises(PermissionError):
                w._safe_write_file(".env", "A=1", overwrite=True)
            with self.assertRaises(PermissionError):
                w._safe_write_file(".env.local", "A=1", overwrite=True)
            with self.assertRaises(PermissionError):
                w._safe_write_file(".git/config", "[core]", overwrite=True)
            with self.assertRaises(PermissionError):
                w._safe_write_file(".ssh/id_ed25519", "key", overwrite=True)


class RemoteFileOpsEndToEndTests(unittest.TestCase):
    def test_hub_and_multimachine_tools_roundtrip(self):
        with tempfile.TemporaryDirectory() as state_tmp, tempfile.TemporaryDirectory() as ws_tmp:
            ws = pathlib.Path(ws_tmp)
            state = ControlPlaneState(state_dir=state_tmp)
            worker_token = state.enroll_worker("dev-1")
            server = ControlPlaneServer("127.0.0.1", 0, state=state).start()

            worker = PythonWorker(
                server_url=server.base_url,
                worker_id="dev-1",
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
                # Wait until worker registers
                for _ in range(40):
                    if any(w["worker_id"] == "dev-1" and w["online"] for w in hub.list_workers()):
                        break
                    time.sleep(0.05)

                mt = MultiMachineTools(hub, allow_direct_named_tasks=True)
                tools = {t.name: t for t in mt.tools()}

                # Write -> paged read -> edit -> tree -> secret_scan
                w_out = json.loads(
                    tools["remote_write_file"].handler(
                        worker_id="dev-1",
                        path="notes/todo.md",
                        content="# Plan\n- step 1\n- step 2\n",
                    )
                )
                self.assertTrue(w_out["created"])
                sha = w_out["sha256"]

                r_out = json.loads(
                    tools["remote_read_file"].handler(
                        worker_id="dev-1",
                        path="notes/todo.md",
                        start_line=2,
                        end_line=3,
                    )
                )
                self.assertEqual(r_out["content"], "- step 1\n- step 2\n")
                self.assertEqual(r_out["sha256"], sha)

                e_out = json.loads(
                    tools["remote_edit_file"].handler(
                        worker_id="dev-1",
                        path="notes/todo.md",
                        target="- step 1",
                        replacement="- [x] step 1",
                        expected_sha256=sha,
                    )
                )
                self.assertEqual(e_out["replacements"], 1)
                self.assertIn("+- [x] step 1", e_out["diff"])

                t_out = json.loads(tools["remote_tree"].handler(worker_id="dev-1", path="."))
                self.assertIn("todo.md", t_out["tree"])

                s_out = json.loads(tools["remote_secret_scan"].handler(worker_id="dev-1", path="."))
                self.assertEqual(s_out["findings"], [])
            finally:
                stop_ev.set()
                server.close()
                w_thread.join(timeout=3.0)


if __name__ == "__main__":
    unittest.main()
