"""End-to-end tests for ControlPlane, Tier-1 Python worker, and Tier-0 Rust micro-worker."""
from __future__ import annotations

import json
import pathlib
import shutil
import ssl
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from wagtail.control_plane import ControlPlaneServer, ControlPlaneState
from wagtail.protocol import MAX_BODY_BYTES, validate_server_url, write_token_file
from wagtail.ring_buffer import RingBuffer
from wagtail.worker_py import PythonWorker

RUST_BIN = ROOT / "edge_worker" / "target" / "release" / "wagtail-edge-worker"


def _http_req(
    method: str,
    url: str,
    *,
    token: str | None = None,
    payload: dict | bytes | None = None,
    headers: dict[str, str] | None = None,
    ca_cert: str | pathlib.Path | None = None,
) -> tuple[int, dict]:
    data = None
    req_headers = dict(headers or {})
    if payload is not None:
        if isinstance(payload, bytes):
            data = payload
        else:
            data = json.dumps(payload).encode("utf-8")
            req_headers.setdefault("Content-Type", "application/json")
    if token is not None:
        req_headers["Authorization"] = f"Bearer {token}"
    ctx = ssl.create_default_context(cafile=str(ca_cert)) if ca_cert else None
    req = urllib.request.Request(url, data=data, method=method, headers=req_headers)
    try:
        with urllib.request.urlopen(req, timeout=15, context=ctx) as resp:
            raw = resp.read().decode("utf-8")
            return resp.status, json.loads(raw) if raw else {}
    except urllib.error.HTTPError as exc:
        try:
            raw = exc.read().decode("utf-8", errors="replace")
            return exc.code, json.loads(raw) if raw else {}
        finally:
            exc.close()


class RingBufferTests(unittest.TestCase):
    def test_wraparound_and_utf8_safety(self):
        rb = RingBuffer(capacity=10)
        rb.append("你好世界".encode("utf-8"))  # 12 bytes -> keeps last 10 bytes
        res = rb.read_from(0, max_bytes=32)
        self.assertEqual(res["dropped_bytes"], 2)
        self.assertEqual(res["offset"], 2)
        self.assertEqual(res["next_offset"], 12)
        self.assertEqual(res["total_bytes"], 12)
        self.assertIsInstance(res["chunk"], str)


class SecurityAndApprovalTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.tmp_path = pathlib.Path(self.tmp.name)
        self.state = ControlPlaneState(state_dir=self.tmp_path / "cp_state")
        self.w_token = self.state.enroll_worker("edge-1")
        self.server = ControlPlaneServer("127.0.0.1", 0, state=self.state).start()

    def tearDown(self):
        self.server.close()
        self.tmp.cleanup()

    def test_plaintext_non_loopback_rejected(self):
        with self.assertRaises(ValueError):
            validate_server_url("http://192.168.1.50:8780")
        scheme, host, _, _ = validate_server_url("https://192.168.1.50:8780")
        self.assertEqual((scheme, host), ("https", "192.168.1.50"))

    def test_auth_oversize_revocation_and_secret_free_audit(self):
        # Missing/wrong admin token -> 401
        code, _ = _http_req("GET", f"{self.server.base_url}/api/v1/workers", token="wrong")
        self.assertEqual(code, 401)

        # Oversized body -> 413 (or immediate server disconnect BrokenPipe/ConnectionReset on Python 3.14)
        try:
            code, _ = _http_req(
                "POST",
                f"{self.server.base_url}/api/v1/worker/register",
                token=self.w_token,
                payload=b"x" * (MAX_BODY_BYTES + 10),
                headers={"Content-Type": "application/json"},
            )
            self.assertEqual(code, 413)
        except urllib.error.URLError as exc:
            self.assertIsInstance(exc.reason, (BrokenPipeError, ConnectionResetError))

        # Revoke worker -> 401
        self.assertTrue(self.state.revoke_worker("edge-1"))
        code, _ = _http_req(
            "POST",
            f"{self.server.base_url}/api/v1/worker/register",
            token=self.w_token,
            payload={"tier": "tier0"},
        )
        self.assertEqual(code, 401)

        audit_text = (self.tmp_path / "cp_state" / "audit.jsonl").read_text(encoding="utf-8")
        self.assertNotIn(self.w_token, audit_text)
        self.assertNotIn(self.state.admin_token, audit_text)

    def test_approval_one_time_and_expiry(self):
        code, res = _http_req(
            "POST",
            f"{self.server.base_url}/api/v1/workers/edge-1/tasks",
            token=self.state.admin_token,
            payload={"type": "job_start", "params": {"task_name": "demo"}},
        )
        self.assertEqual(code, 202)
        aid = res["approval_id"]

        code2, task = _http_req(
            "POST",
            f"{self.server.base_url}/api/v1/approvals/{aid}/approve",
            token=self.state.admin_token,
            payload={},
        )
        self.assertEqual(code2, 201)
        self.assertEqual(task["status"], "queued")

        # Second approve fails with 409 Conflict
        code3, _ = _http_req(
            "POST",
            f"{self.server.base_url}/api/v1/approvals/{aid}/approve",
            token=self.state.admin_token,
            payload={},
        )
        self.assertEqual(code3, 409)

        # Expired approval -> 410 Gone
        code4, res4 = _http_req(
            "POST",
            f"{self.server.base_url}/api/v1/workers/edge-1/tasks",
            token=self.state.admin_token,
            payload={"type": "job_start", "params": {"task_name": "demo"}},
        )
        self.assertEqual(code4, 202)
        aid2 = res4["approval_id"]
        self.state.approvals[aid2]["expires_at"] = time.time() - 1
        code5, _ = _http_req(
            "POST",
            f"{self.server.base_url}/api/v1/approvals/{aid2}/approve",
            token=self.state.admin_token,
            payload={},
        )
        self.assertEqual(code5, 410)


class PythonWorkerIntegrationTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.tmp_path = pathlib.Path(self.tmp.name)
        self.allowed_dir = self.tmp_path / "notes"
        self.allowed_dir.mkdir()
        (self.allowed_dir / "hello.md").write_text("# Hello Wagtail\nsecret-free note\n", encoding="utf-8")
        (self.tmp_path / "outside.txt").write_text("do not read\n", encoding="utf-8")
        (self.allowed_dir / "link.txt").symlink_to(self.tmp_path / "outside.txt")

        # Long-running Python script for live SIGUSR2 leaf-stack inspection & graceful SIGINT cancel
        self.busy_script = self.tmp_path / "busy_job.py"
        self.busy_script.write_text(
            "import sys, time\n"
            "def inner_loop():\n"
            "    for i in range(200):\n"
            "        print(f'tick-{i}', flush=True)\n"
            "        time.sleep(0.05)\n"
            "inner_loop()\n",
            encoding="utf-8",
        )

        self.state = ControlPlaneState(state_dir=self.tmp_path / "cp_state")
        self.server = ControlPlaneServer("127.0.0.1", 0, state=self.state).start()

    def tearDown(self):
        self.server.close()
        self.tmp.cleanup()

    def _run_task(self, worker_id: str, ttype: str, params: dict | None = None, *, approved: bool = True) -> dict:
        code, res = _http_req(
            "POST",
            f"{self.server.base_url}/api/v1/workers/{worker_id}/tasks",
            token=self.state.admin_token,
            payload={
                "type": ttype,
                "params": params or {},
                "approved": approved,
                "wait_s": 10.0,
            },
        )
        self.assertIn(code, (201, 202), msg=f"unexpected status {code}: {res}")
        return res

    def test_observe_only_blocks_mutations_and_path_traversal(self):
        tok = self.state.enroll_worker("obs-py")
        worker = PythonWorker(
            server_url=self.server.base_url,
            worker_id="obs-py",
            token=tok,
            tier="tier1",
            policy_mode="observe_only",
            named_tasks={"busy": [sys.executable, str(self.busy_script)]},
            allowed_roots=[self.allowed_dir],
            workspace_dir=self.tmp_path,
            poll_timeout_s=2,
            allow_insecure_http=True,
        )
        stop = threading.Event()
        t = threading.Thread(target=worker.run_forever, args=(stop,), daemon=True)
        t.start()
        try:
            # Wait for registration
            for _ in range(40):
                _, wdata = _http_req("GET", f"{self.server.base_url}/api/v1/workers", token=self.state.admin_token)
                if wdata["workers"] and wdata["workers"][0]["online"]:
                    break
                time.sleep(0.05)

            res = self._run_task("obs-py", "job_start", {"task_name": "busy"})
            self.assertEqual(res["status"], "failed")
            self.assertIn("policy_denied", res["error"])

            # Allowed read
            ok_read = self._run_task("obs-py", "read_file", {"path": "hello.md"})
            self.assertEqual(ok_read["status"], "completed")
            self.assertIn("Hello Wagtail", ok_read["result"]["content"])

            # Traversal & symlink blocked
            bad_trav = self._run_task("obs-py", "read_file", {"path": "../outside.txt"})
            self.assertEqual(bad_trav["status"], "failed")
            bad_sym = self._run_task("obs-py", "read_file", {"path": "link.txt"})
            self.assertEqual(bad_sym["status"], "failed")
        finally:
            stop.set()
            t.join(timeout=4.0)

    def test_named_tasks_live_stack_inspect_and_graceful_cancel(self):
        tok = self.state.enroll_worker("exec-py")
        worker = PythonWorker(
            server_url=self.server.base_url,
            worker_id="exec-py",
            token=tok,
            tier="tier1",
            policy_mode="named_tasks",
            named_tasks={"busy": [sys.executable, str(self.busy_script)]},
            workspace_dir=self.tmp_path,
            poll_timeout_s=2,
            allow_insecure_http=True,
        )
        stop = threading.Event()
        t = threading.Thread(target=worker.run_forever, args=(stop,), daemon=True)
        t.start()
        try:
            for _ in range(40):
                _, wdata = _http_req("GET", f"{self.server.base_url}/api/v1/workers", token=self.state.admin_token)
                if any(w["worker_id"] == "exec-py" and w["online"] for w in wdata["workers"]):
                    break
                time.sleep(0.05)

            # Unknown task rejected by worker policy
            bad = self._run_task("exec-py", "job_start", {"task_name": "rm_rf"})
            self.assertEqual(bad["status"], "failed")
            self.assertIn("policy_denied", bad["error"])

            # Start valid named task
            started = self._run_task("exec-py", "job_start", {"task_name": "busy"})
            self.assertEqual(started["status"], "completed")
            job_id = started["result"]["job_id"]

            # Give Python process a moment to import sitecustomize and enter inner_loop
            time.sleep(0.35)

            logs = self._run_task("exec-py", "job_logs", {"job_id": job_id, "offset": 0})
            self.assertEqual(logs["status"], "completed")
            self.assertIn("tick-0", logs["result"]["chunk"])

            inspected = self._run_task("exec-py", "job_inspect", {"job_id": job_id})
            self.assertEqual(inspected["status"], "completed")
            diag = inspected["result"]["live_diag"]
            self.assertIsNotNone(diag)
            self.assertIn("inner_loop", diag["current_stack"])

            cancelled = self._run_task("exec-py", "job_cancel", {"job_id": job_id})
            self.assertEqual(cancelled["status"], "completed")
            self.assertEqual(cancelled["result"]["status"], "cancelled")

            # named_tasks refuses shell_exec
            denied_sh = self._run_task("exec-py", "shell_exec", {"command": "echo nope"})
            self.assertEqual(denied_sh["status"], "failed")
            self.assertIn("policy_denied", denied_sh["error"])
        finally:
            stop.set()
            t.join(timeout=4.0)

    def test_sandbox_exec_shell_list_and_grep_guardrails(self):
        tok = self.state.enroll_worker("sbx-py")
        worker = PythonWorker(
            server_url=self.server.base_url,
            worker_id="sbx-py",
            token=tok,
            tier="tier2",
            policy_mode="sandbox_exec",
            role="Test GPU Sandbox Node",
            allowed_roots=[self.allowed_dir],
            workspace_dir=self.tmp_path,
            poll_timeout_s=2,
            allow_insecure_http=True,
        )
        stop = threading.Event()
        t = threading.Thread(target=worker.run_forever, args=(stop,), daemon=True)
        t.start()
        try:
            for _ in range(40):
                _, wdata = _http_req("GET", f"{self.server.base_url}/api/v1/workers", token=self.state.admin_token)
                if any(w["worker_id"] == "sbx-py" and w["online"] for w in wdata["workers"]):
                    break
                time.sleep(0.05)

            wview = next(w for w in self.state.list_workers() if w["worker_id"] == "sbx-py")
            self.assertEqual(wview["role"], "Test GPU Sandbox Node")
            self.assertIn("shell_exec", wview["capabilities"])

            listed = self._run_task("sbx-py", "list_files", {"path": "."})
            self.assertEqual(listed["status"], "completed")
            self.assertTrue(any(e.endswith("hello.md") for e in listed["result"]["entries"]))

            grepped = self._run_task("sbx-py", "grep_files", {"pattern": "Wagtail", "path": "."})
            self.assertEqual(grepped["status"], "completed")
            self.assertTrue(any("Hello Wagtail" in m["text"] for m in grepped["result"]["matches"]))

            trav_ls = self._run_task("sbx-py", "list_files", {"path": "../"})
            self.assertEqual(trav_ls["status"], "failed")

            ok_sh = self._run_task("sbx-py", "shell_exec", {"command": "echo SHELL_OK"})
            self.assertEqual(ok_sh["status"], "completed")
            self.assertEqual(ok_sh["result"]["exit_code"], 0)
            self.assertIn("SHELL_OK", ok_sh["result"]["stdout"])

            bad_rm = self._run_task("sbx-py", "shell_exec", {"command": "rm -rf /"})
            self.assertEqual(bad_rm["status"], "failed")
            self.assertIn("policy_denied", bad_rm["error"])

            bad_ssh = self._run_task("sbx-py", "shell_exec", {"command": "cat ~/.ssh/id_rsa"})
            self.assertEqual(bad_ssh["status"], "failed")
            self.assertIn("policy_denied", bad_ssh["error"])
        finally:
            stop.set()
            t.join(timeout=4.0)


@unittest.skipUnless(RUST_BIN.is_file(), "Rust edge_worker release binary not built")
class RustTier0WorkerIntegrationTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.tmp_path = pathlib.Path(self.tmp.name)
        self.state = ControlPlaneState(state_dir=self.tmp_path / "cp_state")
        self.server = ControlPlaneServer("127.0.0.1", 0, state=self.state).start()

    def tearDown(self):
        self.server.close()
        self.tmp.cleanup()

    def _run_task(self, worker_id: str, ttype: str, params: dict | None = None) -> dict:
        code, res = _http_req(
            "POST",
            f"{self.server.base_url}/api/v1/workers/{worker_id}/tasks",
            token=self.state.admin_token,
            payload={"type": ttype, "params": params or {}, "approved": True, "wait_s": 10.0},
        )
        self.assertEqual(code, 201, msg=f"unexpected status {code}: {res}")
        return res

    def test_rust_tier0_metrics_ring_wraparound_and_policy(self):
        tok = self.state.enroll_worker("edge-rs")
        tok_file = write_token_file(self.tmp_path / "edge.token", tok)
        cfg_file = self.tmp_path / "edge.json"
        cfg_file.write_text(
            json.dumps({
                "policy_mode": "named_tasks",
                "ring_bytes": 65536,
                "poll_timeout_s": 2,
                "allow_insecure_loopback": True,
                "named_tasks": {
                    "flood": [sys.executable, "-c", "print('A' * 150000, flush=True)"],
                    "sleeper": [sys.executable, "-c", "import time; print('ready', flush=True); time.sleep(20)"],
                },
            }),
            encoding="utf-8",
        )

        proc = subprocess.Popen(
            [
                str(RUST_BIN),
                "--server",
                self.server.base_url,
                "--worker-id",
                "edge-rs",
                "--token-file",
                str(tok_file),
                "--config",
                str(cfg_file),
            ],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        try:
            for _ in range(50):
                _, wdata = _http_req("GET", f"{self.server.base_url}/api/v1/workers", token=self.state.admin_token)
                if any(w["worker_id"] == "edge-rs" and w["online"] for w in wdata["workers"]):
                    break
                time.sleep(0.05)

            m = self._run_task("edge-rs", "host_metrics")
            self.assertEqual(m["status"], "completed")
            self.assertGreater(m["result"]["rss_kb"], 500)

            # Policy denies unknown task
            bad = self._run_task("edge-rs", "job_start", {"task_name": "evil"})
            self.assertEqual(bad["status"], "failed")
            self.assertIn("policy_denied", bad["error"])

            # Flood task exceeds 64 KiB RingBuffer -> dropped_bytes > 0
            flood = self._run_task("edge-rs", "job_start", {"task_name": "flood"})
            jid = flood["result"]["job_id"]
            for _ in range(30):
                st = self._run_task("edge-rs", "job_status", {"job_id": jid})
                if st["result"]["status"] != "running":
                    break
                time.sleep(0.05)
            logs = self._run_task("edge-rs", "job_logs", {"job_id": jid, "offset": 0, "max_bytes": 4096})
            self.assertGreater(logs["result"]["dropped_bytes"], 80000)

            # Start sleeper, inspect, and cancel
            slp = self._run_task("edge-rs", "job_start", {"task_name": "sleeper"})
            slp_id = slp["result"]["job_id"]
            time.sleep(0.2)
            insp = self._run_task("edge-rs", "job_inspect", {"job_id": slp_id})
            self.assertEqual(insp["status"], "completed")
            self.assertIsNotNone(insp["result"]["live_diag"])
            can = self._run_task("edge-rs", "job_cancel", {"job_id": slp_id})
            self.assertEqual(can["result"]["status"], "cancelled")
        finally:
            proc.terminate()
            try:
                proc.wait(timeout=3.0)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()


@unittest.skipUnless(
    RUST_BIN.is_file() and shutil.which("openssl") is not None,
    "Requires built Rust edge_worker binary and openssl",
)
class MultiHubTlsFailoverTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.tmp_path = pathlib.Path(self.tmp.name)

        # Ephemeral private CA + localhost cert
        ca_key = self.tmp_path / "ca.key"
        self.ca_crt = self.tmp_path / "ca.crt"
        srv_key = self.tmp_path / "srv.key"
        srv_csr = self.tmp_path / "srv.csr"
        srv_crt = self.tmp_path / "srv.crt"
        ca_ext = self.tmp_path / "ca_ext.cnf"
        ca_ext.write_text(
            "[v3_ca]\n"
            "basicConstraints=critical,CA:TRUE\n"
            "keyUsage=critical,keyCertSign,cRLSign\n"
            "subjectKeyIdentifier=hash\n",
            encoding="utf-8",
        )
        ext = self.tmp_path / "ext.cnf"
        ext.write_text(
            "basicConstraints=CA:FALSE\n"
            "keyUsage=critical,digitalSignature,keyEncipherment\n"
            "extendedKeyUsage=serverAuth\n"
            "subjectKeyIdentifier=hash\n"
            "authorityKeyIdentifier=keyid,issuer\n"
            "subjectAltName=IP:127.0.0.1,DNS:localhost\n",
            encoding="utf-8",
        )

        subprocess.run(["openssl", "genrsa", "-out", str(ca_key), "2048"], check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        subprocess.run(
            ["openssl", "req", "-x509", "-new", "-nodes", "-key", str(ca_key), "-sha256", "-days", "2", "-subj", "/CN=nano-test-ca", "-config", str(ca_ext), "-extensions", "v3_ca", "-out", str(self.ca_crt)],
            check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        )
        subprocess.run(["openssl", "genrsa", "-out", str(srv_key), "2048"], check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        subprocess.run(
            ["openssl", "req", "-new", "-key", str(srv_key), "-subj", "/CN=127.0.0.1", "-out", str(srv_csr)],
            check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        )
        subprocess.run(
            ["openssl", "x509", "-req", "-in", str(srv_csr), "-CA", str(self.ca_crt), "-CAkey", str(ca_key), "-CAcreateserial", "-out", str(srv_crt), "-days", "2", "-sha256", "-extfile", str(ext)],
            check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        )

        self.admin_token = "admin-failover-test-secret"
        self.state_a = ControlPlaneState(admin_token=self.admin_token, state_dir=self.tmp_path / "hub_a")
        self.state_b = ControlPlaneState(admin_token=self.admin_token, state_dir=self.tmp_path / "hub_b")
        self.tok_rs = self.state_a.enroll_worker("failover-rs")
        self.state_b.enroll_worker("failover-rs", token=self.tok_rs)
        self.tok_py = self.state_a.enroll_worker("failover-py")
        self.state_b.enroll_worker("failover-py", token=self.tok_py)

        self.hub_a = ControlPlaneServer("127.0.0.1", 0, state=self.state_a, tls_cert=srv_crt, tls_key=srv_key).start()
        self.hub_b = ControlPlaneServer("127.0.0.1", 0, state=self.state_b, tls_cert=srv_crt, tls_key=srv_key).start()

    def tearDown(self):
        self.hub_a.close()
        self.hub_b.close()
        self.tmp.cleanup()

    def test_tls_failover_preserves_running_job(self):
        code_h, health = _http_req("GET", f"{self.hub_a.base_url}/api/v1/health", ca_cert=self.ca_crt)
        self.assertEqual(code_h, 200)
        self.assertTrue(health["ok"])

        servers = f"{self.hub_a.base_url},{self.hub_b.base_url}"
        tok_rs_file = write_token_file(self.tmp_path / "rs.token", self.tok_rs)
        cfg_rs = self.tmp_path / "rs.json"
        cfg_rs.write_text(
            json.dumps({
                "policy_mode": "named_tasks",
                "poll_timeout_s": 2,
                "named_tasks": {
                    "sleeper": [sys.executable, "-c", "import time; print('ready-over-tls', flush=True); time.sleep(30)"],
                },
            }),
            encoding="utf-8",
        )
        proc = subprocess.Popen(
            [
                str(RUST_BIN),
                "--servers", servers,
                "--worker-id", "failover-rs",
                "--token-file", str(tok_rs_file),
                "--ca-cert", str(self.ca_crt),
                "--config", str(cfg_rs),
            ],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )

        py_worker = PythonWorker(
            server_urls=[self.hub_a.base_url, self.hub_b.base_url],
            worker_id="failover-py",
            token=self.tok_py,
            tier="tier1",
            policy_mode="observe_only",
            workspace_dir=self.tmp_path,
            poll_timeout_s=2,
            ca_cert=self.ca_crt,
        )
        py_stop = threading.Event()
        py_thread = threading.Thread(target=py_worker.run_forever, args=(py_stop,), daemon=True)
        py_thread.start()

        try:
            # Both workers register on Hub A over TLS
            for _ in range(60):
                _, wdata = _http_req("GET", f"{self.hub_a.base_url}/api/v1/workers", token=self.admin_token, ca_cert=self.ca_crt)
                online_ids = {w["worker_id"] for w in wdata["workers"] if w["online"]}
                if {"failover-rs", "failover-py"} <= online_ids:
                    break
                time.sleep(0.05)
            else:
                self.fail("workers failed to register on Hub A over TLS")

            # Start sleeper job on Hub A
            c1, started = _http_req(
                "POST",
                f"{self.hub_a.base_url}/api/v1/workers/failover-rs/tasks",
                token=self.admin_token,
                payload={"type": "job_start", "params": {"task_name": "sleeper"}, "approved": True, "wait_s": 10.0},
                ca_cert=self.ca_crt,
            )
            self.assertEqual(c1, 201)
            job_id = started["result"]["job_id"]
            time.sleep(0.2)

            # Kill Hub A -> workers must fail over to Hub B and preserve active job
            self.hub_a.close()

            for _ in range(80):
                _, wb = _http_req("GET", f"{self.hub_b.base_url}/api/v1/workers", token=self.admin_token, ca_cert=self.ca_crt)
                online_b = {w["worker_id"]: w for w in wb["workers"] if w["online"]}
                if "failover-rs" in online_b and "failover-py" in online_b:
                    active_ids = [j["job_id"] for j in online_b["failover-rs"].get("active_jobs") or []]
                    if job_id in active_ids:
                        break
                time.sleep(0.1)
            else:
                self.fail(f"workers or active job did not fail over to Hub B: {wb}")

            # Hub B reads logs & cancels the job originally started on Hub A
            c2, logs = _http_req(
                "POST",
                f"{self.hub_b.base_url}/api/v1/workers/failover-rs/tasks",
                token=self.admin_token,
                payload={"type": "job_logs", "params": {"job_id": job_id, "offset": 0}, "approved": True, "wait_s": 10.0},
                ca_cert=self.ca_crt,
            )
            self.assertEqual(c2, 201)
            self.assertIn("ready-over-tls", logs["result"]["chunk"])

            c3, cancelled = _http_req(
                "POST",
                f"{self.hub_b.base_url}/api/v1/workers/failover-rs/tasks",
                token=self.admin_token,
                payload={"type": "job_cancel", "params": {"job_id": job_id}, "approved": True, "wait_s": 10.0},
                ca_cert=self.ca_crt,
            )
            self.assertEqual(c3, 201)
            self.assertEqual(cancelled["result"]["status"], "cancelled")
        finally:
            py_stop.set()
            py_thread.join(timeout=4.0)
            proc.terminate()
            try:
                proc.wait(timeout=3.0)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()


@unittest.skipUnless(shutil.which("openssl"), "Requires openssl")
class TlsAcceptIsolationTests(unittest.TestCase):
    def test_stalled_raw_tcp_probe_does_not_block_tls_hub(self):
        import socket

        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = pathlib.Path(tmp)
            key = tmp_path / "srv.key"
            crt = tmp_path / "srv.crt"
            subprocess.run(
                [
                    "openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes",
                    "-keyout", str(key), "-out", str(crt), "-days", "1",
                    "-subj", "/CN=127.0.0.1", "-addext", "subjectAltName=IP:127.0.0.1",
                ],
                check=True,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            state = ControlPlaneState(admin_token="adm-tls-iso", state_dir=tmp_path / "hub")
            hub = ControlPlaneServer("127.0.0.1", 0, state=state, tls_cert=crt, tls_key=key).start()
            hub.httpd.tls_handshake_timeout_s = 1.5
            stalled_socks = []
            try:
                # Open multiple raw TCP connections that NEVER send a TLS ClientHello
                for _ in range(3):
                    stalled_socks.append(socket.create_connection((hub.host, hub.port), timeout=2.0))

                # A legitimate HTTPS request must still succeed immediately without blocking
                t0 = time.monotonic()
                code, body = _http_req(
                    "GET",
                    f"{hub.base_url}/api/v1/workers",
                    token="adm-tls-iso",
                    ca_cert=crt,
                )
                elapsed = time.monotonic() - t0
                self.assertEqual(code, 200)
                self.assertIn("workers", body)
                self.assertLess(elapsed, 2.0)
            finally:
                for s in stalled_socks:
                    try:
                        s.close()
                    except OSError:
                        pass
                hub.close()


    def test_http_connect_proxy_resolution_and_loopback_bypass(self):
        from wagtail.worker_py import _resolve_http_proxy

        self.assertIsNone(_resolve_http_proxy("https", "127.0.0.1", proxy_url="http://127.0.0.1:7897"))
        self.assertIsNone(_resolve_http_proxy("https", "localhost", proxy_url="http://127.0.0.1:7897"))
        self.assertIsNone(_resolve_http_proxy("http", "198.51.100.10", proxy_url="http://127.0.0.1:7897"))
        self.assertEqual(
            _resolve_http_proxy("https", "198.51.100.10", proxy_url="http://127.0.0.1:7897"),
            ("127.0.0.1", 7897),
        )
        self.assertIsNone(_resolve_http_proxy("https", "198.51.100.10", proxy_url="socks5://127.0.0.1:7897"))

    def test_approvals_persist_across_restart_and_requeue_dispatched(self):
        with tempfile.TemporaryDirectory() as td:
            cp1 = ControlPlaneState(state_dir=td)
            tok = cp1.enroll_worker("edge-persist")
            cp1.register_worker("edge-persist", {"tier": "tier1", "policy_mode": "named_tasks", "named_tasks": ["echo_ok"]})
            code, resp = cp1.request_task("edge-persist", "job_start", {"task_name": "echo_ok"}, require_approval=True)
            self.assertEqual(code, 202)
            aid = resp["approval_id"]

            # Simulate Hub restart from the same state_dir BEFORE approval
            cp2 = ControlPlaneState(state_dir=td)
            self.assertIn(aid, cp2.approvals)
            code2, approved = cp2.approve(aid)
            self.assertEqual(code2, 201)
            tid = approved["task_id"]

            # Simulate Hub restart AFTER approval but BEFORE worker polls -> task must recover into queue
            cp3 = ControlPlaneState(state_dir=td)
            recovered = cp3.get_task(tid)
            self.assertIsNotNone(recovered)
            self.assertEqual(recovered["status"], "queued")

            # Simulate HTTP handler poll path where headers flush OK (write #1) and body write fails (write #2 -> BrokenPipeError)
            import io
            from wagtail.control_plane import _ControlPlaneHandler

            class _FailingBodyWfile:
                def __init__(self):
                    self.writes = 0
                def write(self, data):
                    self.writes += 1
                    if self.writes >= 2:
                        raise BrokenPipeError("peer disconnected before body")
                    return len(data)
                def flush(self):
                    pass

            class _FakeServer:
                cp_state = cp3

            h = _ControlPlaneHandler.__new__(_ControlPlaneHandler)
            h.server = _FakeServer()
            h.path = "/api/v1/worker/poll"
            h.request_version = "HTTP/1.1"
            h.requestline = "POST /api/v1/worker/poll HTTP/1.1"
            h.command = "POST"
            h.close_connection = False
            h.wfile = _FailingBodyWfile()
            h._headers_buffer = []
            h.headers = {"Authorization": f"Bearer {tok}", "Content-Length": "2"}
            h.rfile = io.BytesIO(b"{}")
            h.send_response = lambda code, message=None: None
            h.send_header = lambda k, v: None
            h.end_headers = lambda: h.wfile.write(b"HTTP/1.1 200 OK\r\n\r\n")
            h.do_POST()
            # Body BrokenPipeError must have triggered requeue_dispatched -> status back to queued & undispatched
            self.assertEqual(cp3.tasks[tid]["status"], "queued")
            self.assertIn(tid, cp3.worker_queues["edge-persist"])
            self.assertFalse(cp3.approvals[aid]["dispatched"])

            # Simulate Hub crash AFTER poll_worker dequeues task but BEFORE HTTP response is sent:
            # dispatched must still be False on disk so restart recovers the task!
            dequeued_before_crash = cp3.poll_worker("edge-persist", {}, timeout_s=0.1)
            self.assertEqual([t["task_id"] for t in dequeued_before_crash], [tid])
            self.assertFalse(cp3.approvals[aid]["dispatched"])
            cp4 = ControlPlaneState(state_dir=td)
            self.assertIsNotNone(cp4.get_task(tid))
            self.assertIn(tid, cp4.worker_queues["edge-persist"])

            # Now simulate a complete HTTP poll write -> mark_dispatched persists dispatched=True
            h2 = _ControlPlaneHandler.__new__(_ControlPlaneHandler)
            h2.server = type("_S", (), {"cp_state": cp4})()
            h2.path = "/api/v1/worker/poll"
            h2.request_version = "HTTP/1.1"
            h2.requestline = "POST /api/v1/worker/poll HTTP/1.1"
            h2.command = "POST"
            h2.close_connection = False
            h2.wfile = io.BytesIO()
            h2._headers_buffer = []
            h2.headers = {"Authorization": f"Bearer {tok}", "Content-Length": "2"}
            h2.rfile = io.BytesIO(b"{}")
            h2.send_response = lambda code, message=None: None
            h2.send_header = lambda k, v: None
            h2.end_headers = lambda: None
            h2.do_POST()
            self.assertTrue(cp4.approvals[aid]["dispatched"])

            # Restarting again after successful HTTP response delivery must NOT re-enqueue
            cp5 = ControlPlaneState(state_dir=td)
            self.assertEqual(cp5.poll_worker("edge-persist", {}, timeout_s=0.05), [])

            # Verify PythonWorker deduplicates redelivered task_id and reuses cached result
            reported: list[dict] = []

            class _StubClient:
                def post_json(self, path, payload, token=""):
                    reported.append(dict(payload))
                    return 200, {"ok": True}
                def close(self):
                    pass

            w = PythonWorker(
                server_url="http://127.0.0.1:18780",
                worker_id="edge-persist",
                token=tok,
                policy_mode="named_tasks",
                named_tasks={"echo_ok": [sys.executable, "-c", "print('ok')"]},
                workspace_dir=td,
                allow_insecure_http=True,
            )
            try:
                exec_count = 0
                orig_exec = w.execute_task

                def counting_exec(t):
                    nonlocal exec_count
                    exec_count += 1
                    return orig_exec(t)

                w.execute_task = counting_exec  # type: ignore[method-assign]
                dup_task = {"task_id": tid, "type": "job_start", "params": {"task_name": "echo_ok"}}
                stub = _StubClient()
                w._run_and_report(dup_task, client=stub)
                w._run_and_report(dup_task, client=stub)
                self.assertEqual(exec_count, 1)
                self.assertEqual(len(reported), 2)
                self.assertEqual(reported[0]["data"]["job_id"], reported[1]["data"]["job_id"])
            finally:
                w.close()

    def test_python_worker_detailed_host_metrics_and_user_unit_fallback(self):
        from unittest import mock

        with tempfile.TemporaryDirectory() as td:
            w = PythonWorker(
                server_url="http://127.0.0.1:18780",
                worker_id="dev-py",
                token="tok",
                policy_mode="observe_only",
                workspace_dir=td,
                allow_insecure_http=True,
            )
            try:
                ok_basic, basic, _ = w.execute_task({"type": "host_metrics", "params": {}})
                self.assertTrue(ok_basic)
                self.assertNotIn("disk_total", basic)

                ok_det, det, _ = w.execute_task({"type": "host_metrics", "params": {"detailed": True}})
                self.assertTrue(ok_det)
                self.assertGreater(det["disk_total"], 0)
                self.assertGreater(det["memory_total"], 0)
                self.assertGreaterEqual(det["cores"], 1)
                self.assertIsInstance(det["network"], dict)
                self.assertEqual(det["services"], {})

                def fake_query(valid_units, *, user=False):
                    if not user:
                        return {
                            "wagtail-worker.service": {
                                "Id": "wagtail-worker.service",
                                "LoadState": "not-found",
                                "ActiveState": "inactive",
                            }
                        }
                    return {
                        "wagtail-worker.service": {
                            "Id": "wagtail-worker.service",
                            "LoadState": "loaded",
                            "ActiveState": "active",
                            "SubState": "running",
                        }
                    }

                with mock.patch("wagtail.protocol._query_systemctl_units", side_effect=fake_query) as m_q:
                    ok_u, res_u, _ = w.execute_task(
                        {"type": "host_metrics", "params": {"units": ["wagtail-worker", "-bad-flag"]}}
                    )
                    self.assertTrue(ok_u)
                    self.assertEqual(
                        res_u["services"]["wagtail-worker.service"]["ActiveState"],
                        "active",
                    )
                    # Verify invalid flag-like unit name was stripped before querying systemctl
                    first_call_units = m_q.call_args_list[0].args[0]
                    self.assertEqual(first_call_units, ["wagtail-worker"])
            finally:
                w.close()

    def test_control_plane_readonly_queue_ttl_cap_and_completed_task_gc(self):
        cp = ControlPlaneState(
            readonly_queue_ttl_s=1.0,
            max_queued_readonly_per_worker=4,
            task_retention_s=60.0,
            max_completed_tasks=16,
        )
        tok = cp.enroll_worker("edge-avalanche")
        cp.register_worker(
            "edge-avalanche",
            {
                "tier": "tier0",
                "policy_mode": "named_tasks",
                "capabilities": ["host_metrics", "job_start"],
                "named_tasks": ["echo_ok"],
            },
        )
        self.assertTrue(tok)

        # 1. Enqueue 6 read-only tasks while worker is offline -> capped at 4, oldest 2 expire immediately
        ro_ids = []
        for _ in range(6):
            _, view = cp.request_task("edge-avalanche", "host_metrics", {"detailed": True}, require_approval=False)
            ro_ids.append(view["task_id"])
        self.assertEqual(len(cp.worker_queues["edge-avalanche"]), 4)
        self.assertEqual(cp.get_task(ro_ids[0])["status"], "failed")
        self.assertEqual(cp.get_task(ro_ids[0])["error"], "expired_in_queue")
        self.assertTrue(cp.task_events[ro_ids[0]].is_set())

        # 2. Age remaining 4 read-only tasks past TTL, while also staging an approved mutating task
        for tid in ro_ids[2:]:
            cp.tasks[tid]["created_at"] -= 5.0
        _, apr_req = cp.request_task(
            "edge-avalanche",
            "job_start",
            {"task_name": "echo_ok"},
            require_approval=True,
        )
        _, apr_task = cp.approve(apr_req["approval_id"])
        cp.tasks[apr_task["task_id"]]["created_at"] -= 5.0

        # Reconnecting worker must NOT receive stale read-only tasks, ONLY the approved mutating task
        dispatched = cp.poll_worker("edge-avalanche", {}, timeout_s=0.05)
        self.assertEqual([t["task_id"] for t in dispatched], [apr_task["task_id"]])
        for tid in ro_ids[2:]:
            self.assertEqual(cp.get_task(tid)["error"], "expired_in_queue")
        cp.submit_result("edge-avalanche", {"task_id": apr_task["task_id"], "ok": True, "data": {"job_id": "j1"}})

        # 3. Complete 25 read-only tasks -> completed tasks pruned to max_completed_tasks (+1 protected approval task)
        for _ in range(25):
            _, t_view = cp.request_task("edge-avalanche", "host_metrics", {}, require_approval=False)
            pulled = cp.poll_worker("edge-avalanche", {}, timeout_s=0.05)
            self.assertEqual(len(pulled), 1)
            cp.submit_result("edge-avalanche", {"task_id": t_view["task_id"], "ok": True, "data": {"rss_kb": 100}})
        self.assertLessEqual(len(cp.tasks), 17)
        self.assertLessEqual(len(cp.task_events), 17)
        # Protected approval task remains queryable
        self.assertIsNotNone(cp.get_task(apr_task["task_id"]))


if __name__ == "__main__":
    unittest.main()
