"""End-to-end integration tests for Remote MCP Streamable HTTP + OAuth 2.0 + HITL approval web UI."""
from __future__ import annotations

import base64
import hashlib
import http.client
import json
import pathlib
import re
import secrets
import sys
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.parse
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from wagtail.control_plane import ControlPlaneServer, ControlPlaneState
from wagtail.hub_tools import HubClient
from wagtail.mcp_server import MCPGatewayServer
from wagtail.worker_py import PythonWorker


class _NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


_NO_REDIRECT_OPENER = urllib.request.build_opener(_NoRedirectHandler())


def _http_call(
    method: str,
    url: str,
    *,
    body: bytes | None = None,
    headers: dict[str, str] | None = None,
    follow_redirects: bool = True,
) -> tuple[int, dict[str, str], bytes]:
    req = urllib.request.Request(url, data=body, method=method, headers=headers or {})
    open_fn = urllib.request.urlopen if follow_redirects else _NO_REDIRECT_OPENER.open
    try:
        with open_fn(req, timeout=10.0) as resp:
            hdrs = {k.lower(): v for k, v in resp.headers.items()}
            return resp.status, hdrs, resp.read()
    except urllib.error.HTTPError as exc:
        hdrs = {k.lower(): v for k, v in exc.headers.items()}
        data = exc.read()
        exc.close()
        return exc.code, hdrs, data


def _extract_hidden_inputs(html_text: str) -> dict[str, str]:
    fields: dict[str, str] = {}
    for m in re.finditer(r'<input[^>]*type=["\']hidden["\'][^>]*>', html_text):
        tag = m.group(0)
        name_m = re.search(r'name=["\']([^"\']*)["\']', tag)
        val_m = re.search(r'value=["\']([^"\']*)["\']', tag)
        if name_m and val_m:
            fields[name_m.group(1)] = val_m.group(1)
    return fields


class MCPGatewayIntegrationTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.tmp_path = pathlib.Path(self.tmp.name)
        self.notes_dir = self.tmp_path / "notes"
        self.notes_dir.mkdir()
        (self.notes_dir / "cluster.md").write_text("Cluster note: RTX 5060 Ti online.\n", encoding="utf-8")

        self.cp_state = ControlPlaneState(state_dir=self.tmp_path / "cp")
        self.w_tok = self.cp_state.enroll_worker("beast-mcp")
        self.cp_server = ControlPlaneServer("127.0.0.1", 0, state=self.cp_state).start()

        self.worker = PythonWorker(
            server_url=self.cp_server.base_url,
            worker_id="beast-mcp",
            token=self.w_tok,
            tier="tier2",
            policy_mode="sandbox_exec",
            role="MCP Sandbox Test Node",
            named_tasks={
                "echo_ok": [sys.executable, "-c", "print('MCP_HITL_TASK_OK', flush=True)"],
                "sleep_job": [sys.executable, "-c", "import time; time.sleep(30)"],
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

        self.hub = HubClient([self.cp_server.base_url], self.cp_state.admin_token)
        self.owner_passphrase = "test-owner-passphrase-!@#"
        self.mcp_state_dir = self.tmp_path / "mcp_state"
        self.mcp_server = MCPGatewayServer(
            self.hub,
            host="127.0.0.1",
            port=0,
            state_dir=self.mcp_state_dir,
            passphrase=self.owner_passphrase,
        ).serve_in_background()

    def tearDown(self):
        self.mcp_server.close()
        self.stop_ev.set()
        self.worker_thread.join(timeout=4.0)
        self.cp_server.close()
        self.tmp.cleanup()

    def _obtain_oauth_tokens(self) -> tuple[dict, dict]:
        base = self.mcp_server.base_url
        redirect_uri = "https://chatgpt.com/connector_platform_oauth_redirect"
        code, _, raw = _http_call(
            "POST",
            f"{base}/oauth/register",
            body=json.dumps({
                "client_name": "Test Web Connector",
                "redirect_uris": [redirect_uri],
                "token_endpoint_auth_method": "client_secret_post",
            }).encode("utf-8"),
            headers={"Content-Type": "application/json"},
        )
        self.assertEqual(code, 201)
        client = json.loads(raw)

        verifier = secrets.token_urlsafe(48)
        challenge = base64.urlsafe_b64encode(
            hashlib.sha256(verifier.encode("ascii")).digest()
        ).rstrip(b"=").decode("ascii")
        state = "oauth-state-xyz"

        auth_qs = urllib.parse.urlencode({
            "client_id": client["client_id"],
            "redirect_uri": redirect_uri,
            "response_type": "code",
            "code_challenge": challenge,
            "code_challenge_method": "S256",
            "state": state,
            "scope": "mcp:tools",
        })
        code, _, form_html = _http_call("GET", f"{base}/oauth/authorize?{auth_qs}")
        self.assertEqual(code, 200)
        hidden = _extract_hidden_inputs(form_html.decode("utf-8"))

        form_body = urllib.parse.urlencode({
            **hidden,
            "passphrase": self.owner_passphrase,
            "decision": "approve",
        }).encode("utf-8")
        code, hdrs, _ = _http_call(
            "POST",
            f"{base}/oauth/authorize",
            body=form_body,
            headers={"Content-Type": "application/x-www-form-urlencoded"},
            follow_redirects=False,
        )
        self.assertEqual(code, 302)
        self.last_owner_cookie = hdrs.get("set-cookie", "").split(";", 1)[0]
        loc = urllib.parse.urlparse(hdrs["location"])
        q = urllib.parse.parse_qs(loc.query)
        self.assertEqual(q["state"][0], state)
        auth_code = q["code"][0]

        tok_body = urllib.parse.urlencode({
            "grant_type": "authorization_code",
            "code": auth_code,
            "redirect_uri": redirect_uri,
            "client_id": client["client_id"],
            "client_secret": client["client_secret"],
            "code_verifier": verifier,
        }).encode("utf-8")
        code, _, tok_raw = _http_call(
            "POST",
            f"{base}/oauth/token",
            body=tok_body,
            headers={"Content-Type": "application/x-www-form-urlencoded"},
        )
        self.assertEqual(code, 200)
        return client, json.loads(tok_raw)

    def _mcp_rpc(
        self,
        token: str,
        payload: dict,
        *,
        session_id: str | None = None,
    ) -> tuple[int, dict[str, str], dict | None]:
        headers = {
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
            "Accept": "application/json, text/event-stream",
        }
        if session_id:
            headers["Mcp-Session-Id"] = session_id
        code, hdrs, raw = _http_call(
            "POST",
            f"{self.mcp_server.base_url}/mcp",
            body=json.dumps(payload).encode("utf-8"),
            headers=headers,
        )
        return code, hdrs, (json.loads(raw) if raw else None)

    def test_unauthenticated_mcp_and_oauth_discovery(self):
        base = self.mcp_server.base_url
        code, hdrs, _ = _http_call(
            "POST",
            f"{base}/mcp",
            body=json.dumps({"jsonrpc": "2.0", "id": 1, "method": "ping"}).encode("utf-8"),
            headers={"Content-Type": "application/json"},
        )
        self.assertEqual(code, 401)
        self.assertIn("www-authenticate", hdrs)
        self.assertIn(f"{base}/.well-known/oauth-protected-resource", hdrs["www-authenticate"])

        for ep in ("/.well-known/oauth-protected-resource", "/.well-known/oauth-protected-resource/mcp"):
            c, _, raw = _http_call("GET", f"{base}{ep}")
            self.assertEqual(c, 200)
            data = json.loads(raw)
            self.assertEqual(data["resource"], f"{base}/mcp")
            self.assertEqual(data["authorization_servers"], [base])

        for ep in ("/.well-known/oauth-authorization-server", "/.well-known/openid-configuration"):
            c, _, raw = _http_call("GET", f"{base}{ep}")
            self.assertEqual(c, 200)
            meta = json.loads(raw)
            self.assertEqual(meta["authorization_endpoint"], f"{base}/oauth/authorize")
            self.assertEqual(meta["token_endpoint"], f"{base}/oauth/token")
            self.assertEqual(meta["registration_endpoint"], f"{base}/oauth/register")
            self.assertIn("S256", meta["code_challenge_methods_supported"])

    def test_oauth_pkce_dcr_refresh_and_secret_hygiene(self):
        base = self.mcp_server.base_url
        redirect_uri = "https://gemini.google.com/oauth/callback"
        code, _, raw = _http_call(
            "POST",
            f"{base}/oauth/register",
            body=json.dumps({
                "client_name": "Gemini Spark",
                "redirect_uris": [redirect_uri],
                "token_endpoint_auth_method": "none",
            }).encode("utf-8"),
            headers={"Content-Type": "application/json"},
        )
        self.assertEqual(code, 201)
        client = json.loads(raw)
        self.assertNotIn("client_secret", client)

        verifier = secrets.token_urlsafe(48)
        challenge = base64.urlsafe_b64encode(
            hashlib.sha256(verifier.encode("ascii")).digest()
        ).rstrip(b"=").decode("ascii")

        auth_qs = urllib.parse.urlencode({
            "client_id": client["client_id"],
            "redirect_uri": redirect_uri,
            "response_type": "code",
            "code_challenge": challenge,
            "code_challenge_method": "S256",
            "state": "st-1",
        })
        code, _, form_html = _http_call("GET", f"{base}/oauth/authorize?{auth_qs}")
        self.assertEqual(code, 200)
        hidden = _extract_hidden_inputs(form_html.decode("utf-8"))

        # Wrong passphrase -> 403
        code, _, bad_html = _http_call(
            "POST",
            f"{base}/oauth/authorize",
            body=urllib.parse.urlencode({**hidden, "passphrase": "wrong", "decision": "approve"}).encode("utf-8"),
            headers={"Content-Type": "application/x-www-form-urlencoded"},
            follow_redirects=False,
        )
        self.assertEqual(code, 403)
        hidden = _extract_hidden_inputs(bad_html.decode("utf-8"))

        # Good passphrase -> 302 with code
        code, hdrs, _ = _http_call(
            "POST",
            f"{base}/oauth/authorize",
            body=urllib.parse.urlencode({
                **hidden,
                "passphrase": self.owner_passphrase,
                "decision": "approve",
            }).encode("utf-8"),
            headers={"Content-Type": "application/x-www-form-urlencoded"},
            follow_redirects=False,
        )
        self.assertEqual(code, 302)
        auth_code = urllib.parse.parse_qs(urllib.parse.urlparse(hdrs["location"]).query)["code"][0]

        # Wrong PKCE verifier -> 400 (and consumes code)
        code, _, _ = _http_call(
            "POST",
            f"{base}/oauth/token",
            body=urllib.parse.urlencode({
                "grant_type": "authorization_code",
                "code": auth_code,
                "redirect_uri": redirect_uri,
                "client_id": client["client_id"],
                "code_verifier": "x" * 50,
            }).encode("utf-8"),
            headers={"Content-Type": "application/x-www-form-urlencoded"},
        )
        self.assertEqual(code, 400)

        # Replay consumed code -> 400
        code, _, _ = _http_call(
            "POST",
            f"{base}/oauth/token",
            body=urllib.parse.urlencode({
                "grant_type": "authorization_code",
                "code": auth_code,
                "redirect_uri": redirect_uri,
                "client_id": client["client_id"],
                "code_verifier": verifier,
            }).encode("utf-8"),
            headers={"Content-Type": "application/x-www-form-urlencoded"},
        )
        self.assertEqual(code, 400)

        # Full fresh confidential client exchange + refresh rotation
        c2, tok_data = self._obtain_oauth_tokens()
        access_1 = tok_data["access_token"]
        refresh_1 = tok_data["refresh_token"]

        code, _, rot_raw = _http_call(
            "POST",
            f"{base}/oauth/token",
            body=urllib.parse.urlencode({
                "grant_type": "refresh_token",
                "refresh_token": refresh_1,
                "client_id": c2["client_id"],
                "client_secret": c2["client_secret"],
            }).encode("utf-8"),
            headers={"Content-Type": "application/x-www-form-urlencoded"},
        )
        self.assertEqual(code, 200)
        rot = json.loads(rot_raw)
        self.assertNotEqual(rot["refresh_token"], refresh_1)

        # Replaying rotated old refresh token fails
        code, _, _ = _http_call(
            "POST",
            f"{base}/oauth/token",
            body=urllib.parse.urlencode({
                "grant_type": "refresh_token",
                "refresh_token": refresh_1,
                "client_id": c2["client_id"],
                "client_secret": c2["client_secret"],
            }).encode("utf-8"),
            headers={"Content-Type": "application/x-www-form-urlencoded"},
        )
        self.assertEqual(code, 400)

        # Verify zero plaintext secrets/tokens on disk
        oauth_disk = (self.mcp_state_dir / "oauth_state.json").read_text(encoding="utf-8")
        for secret in (access_1, refresh_1, rot["access_token"], rot["refresh_token"], c2["client_secret"], self.owner_passphrase):
            self.assertNotIn(secret, oauth_disk)
        hash_disk = (self.mcp_state_dir / "owner_passphrase.hash").read_text(encoding="utf-8")
        self.assertNotIn(self.owner_passphrase, hash_disk)

    def test_mcp_tools_list_and_readonly_calls(self):
        _, tok = self._obtain_oauth_tokens()
        access = tok["access_token"]

        code, hdrs, init_resp = self._mcp_rpc(
            access,
            {
                "jsonrpc": "2.0",
                "id": 1,
                "method": "initialize",
                "params": {"protocolVersion": "2025-03-26", "capabilities": {}, "clientInfo": {"name": "test"}},
            },
        )
        self.assertEqual(code, 200)
        sid = hdrs["mcp-session-id"]
        self.assertEqual(init_resp["result"]["protocolVersion"], "2025-03-26")

        code, _, notif_resp = self._mcp_rpc(
            access,
            {"jsonrpc": "2.0", "method": "notifications/initialized"},
            session_id=sid,
        )
        self.assertEqual(code, 202)
        self.assertIsNone(notif_resp)

        code, _, ping_resp = self._mcp_rpc(access, {"jsonrpc": "2.0", "id": 2, "method": "ping"}, session_id=sid)
        self.assertEqual(code, 200)
        self.assertEqual(ping_resp["result"], {})

        code, _, list_resp = self._mcp_rpc(access, {"jsonrpc": "2.0", "id": 3, "method": "tools/list"}, session_id=sid)
        self.assertEqual(code, 200)
        tools = {t["name"]: t for t in list_resp["result"]["tools"]}
        self.assertEqual(
            set(tools),
            {
                "list_workers",
                "host_metrics",
                "remote_read_file",
                "remote_write_file",
                "remote_edit_file",
                "remote_list_files",
                "remote_tree",
                "remote_grep",
                "remote_secret_scan",
                "remote_job_status",
                "remote_job_logs",
                "remote_job_inspect",
                "tmux_list",
                "tmux_capture",
                "run_remote_task",
                "cancel_remote_job",
                "remote_transfer",
                "remote_shell",
                "propose_remote_action",
                "propose_tmux_action",
                "context_index",
                "session_manage",
                "plan_manage",
                "memory_manage",
                "link_create",
                "link_revoke",
            },
        )
        self.assertTrue(tools["list_workers"]["annotations"]["readOnlyHint"])
        self.assertTrue(tools["remote_list_files"]["annotations"]["readOnlyHint"])
        self.assertTrue(tools["remote_tree"]["annotations"]["readOnlyHint"])
        self.assertTrue(tools["remote_grep"]["annotations"]["readOnlyHint"])
        self.assertTrue(tools["remote_secret_scan"]["annotations"]["readOnlyHint"])
        self.assertTrue(tools["tmux_list"]["annotations"]["readOnlyHint"])
        self.assertTrue(tools["tmux_capture"]["annotations"]["readOnlyHint"])
        self.assertTrue(tools["context_index"]["annotations"]["readOnlyHint"])
        self.assertFalse(tools["remote_write_file"]["annotations"]["readOnlyHint"])
        self.assertFalse(tools["remote_edit_file"]["annotations"]["readOnlyHint"])
        self.assertFalse(tools["remote_shell"]["annotations"]["readOnlyHint"])
        self.assertFalse(tools["propose_remote_action"]["annotations"]["readOnlyHint"])
        self.assertFalse(tools["propose_tmux_action"]["annotations"]["readOnlyHint"])
        self.assertFalse(tools["session_manage"]["annotations"]["readOnlyHint"])

        code, _, w_resp = self._mcp_rpc(
            access,
            {"jsonrpc": "2.0", "id": 4, "method": "tools/call", "params": {"name": "list_workers", "arguments": {}}},
            session_id=sid,
        )
        self.assertEqual(code, 200)
        w_text = w_resp["result"]["content"][0]["text"]
        self.assertIn("beast-mcp", w_text)

        code, _, m_resp = self._mcp_rpc(
            access,
            {
                "jsonrpc": "2.0",
                "id": 5,
                "method": "tools/call",
                "params": {"name": "host_metrics", "arguments": {"worker_id": "beast-mcp"}},
            },
            session_id=sid,
        )
        self.assertEqual(code, 200)
        self.assertIn("mem_total_kb", m_resp["result"]["content"][0]["text"])

        code, _, f_resp = self._mcp_rpc(
            access,
            {
                "jsonrpc": "2.0",
                "id": 6,
                "method": "tools/call",
                "params": {"name": "remote_read_file", "arguments": {"worker_id": "beast-mcp", "path": "cluster.md"}},
            },
            session_id=sid,
        )
        self.assertEqual(code, 200)
        self.assertIn("RTX 5060 Ti online", f_resp["result"]["content"][0]["text"])

    def test_hitl_out_of_band_approval_flow(self):
        _, tok = self._obtain_oauth_tokens()
        access = tok["access_token"]
        base = self.mcp_server.base_url

        code, _, prop_resp = self._mcp_rpc(
            access,
            {
                "jsonrpc": "2.0",
                "id": 10,
                "method": "tools/call",
                "params": {
                    "name": "propose_remote_action",
                    "arguments": {
                        "worker_id": "beast-mcp",
                        "action": "job_start",
                        "task_name": "echo_ok",
                        "reason": "run verification task",
                    },
                },
            },
        )
        self.assertEqual(code, 200)
        text = prop_resp["result"]["content"][0]["text"]
        self.assertFalse(prop_resp["result"]["isError"])
        m = re.search(r"approvals/(apr-[a-zA-Z0-9]+)", text)
        self.assertIsNotNone(m)
        aid = m.group(1)

        # Job has NOT started before out-of-band human approval
        self.assertEqual(self.cp_state.list_workers()[0]["active_jobs"], [])

        # Human opens approval page
        code, _, ap_html = _http_call("GET", f"{base}/approvals/{aid}")
        self.assertEqual(code, 200)
        self.assertIn("echo_ok", ap_html.decode("utf-8"))
        hidden = _extract_hidden_inputs(ap_html.decode("utf-8"))

        # Human approves with passphrase
        code, _, res_html = _http_call(
            "POST",
            f"{base}/approvals/{aid}",
            body=urllib.parse.urlencode({
                **hidden,
                "passphrase": self.owner_passphrase,
                "decision": "approve",
            }).encode("utf-8"),
            headers={"Content-Type": "application/x-www-form-urlencoded"},
        )
        self.assertEqual(code, 200)
        self.assertIn("已批准并下发执行", res_html.decode("utf-8"))

        # Poll job_logs via MCP until task output appears
        logs_text = ""
        for _ in range(30):
            _, _, l_resp = self._mcp_rpc(
                access,
                {
                    "jsonrpc": "2.0",
                    "id": 11,
                    "method": "tools/call",
                    "params": {"name": "remote_job_logs", "arguments": {"worker_id": "beast-mcp", "job_id": "job-1"}},
                },
            )
            logs_text = l_resp["result"]["content"][0]["text"]
            if "MCP_HITL_TASK_OK" in logs_text and "succeeded" in logs_text:
                break
            time.sleep(0.1)
        self.assertIn("MCP_HITL_TASK_OK", logs_text)

        # Replay of consumed approval link fails (404)
        code, _, _ = _http_call("GET", f"{base}/approvals/{aid}")
        self.assertEqual(code, 404)

    def test_chunked_transfer_encoding_on_mcp_and_keepalive(self):
        _, tok = self._obtain_oauth_tokens()
        access = tok["access_token"]

        def send_chunked(conn: http.client.HTTPConnection, payload: dict, sid: str | None = None) -> tuple[int, dict, dict]:
            raw = json.dumps(payload).encode("utf-8")
            mid = max(1, len(raw) // 2)
            parts = (raw[:mid], raw[mid:])
            conn.putrequest("POST", "/mcp")
            conn.putheader("Authorization", f"Bearer {access}")
            conn.putheader("Content-Type", "application/json")
            conn.putheader("Transfer-Encoding", "chunked")
            if sid:
                conn.putheader("Mcp-Session-Id", sid)
            conn.endheaders()
            for part in parts:
                if not part:
                    continue
                conn.send(f"{len(part):x}\r\n".encode("ascii") + part + b"\r\n")
            conn.send(b"0\r\n\r\n")
            resp = conn.getresponse()
            hdrs = {k.lower(): v for k, v in resp.getheaders()}
            data = json.loads(resp.read().decode("utf-8"))
            return resp.status, hdrs, data

        conn = http.client.HTTPConnection(self.mcp_server.host, self.mcp_server.port, timeout=10.0)
        try:
            st1, hdr1, r1 = send_chunked(
                conn,
                {
                    "jsonrpc": "2.0",
                    "id": 21,
                    "method": "initialize",
                    "params": {"protocolVersion": "2025-06-18", "capabilities": {}, "clientInfo": {"name": "caddy-proxy"}},
                },
            )
            self.assertEqual(st1, 200)
            self.assertEqual(r1["result"]["protocolVersion"], "2025-06-18")
            sid = hdr1["mcp-session-id"]

            # Reuse exact same keep-alive connection for a second multi-chunk request
            st2, _, r2 = send_chunked(
                conn,
                {"jsonrpc": "2.0", "id": 22, "method": "tools/list"},
                sid=sid,
            )
            self.assertEqual(st2, 200)
            tool_names = {t["name"] for t in r2["result"]["tools"]}
            self.assertEqual(len(tool_names), 26)
            self.assertIn("list_workers", tool_names)
            self.assertIn("remote_shell", tool_names)
            self.assertIn("context_index", tool_names)
            self.assertIn("session_manage", tool_names)
        finally:
            conn.close()

    def test_direct_run_remote_task_and_cancel_no_approval(self):
        _, tok = self._obtain_oauth_tokens()
        access = tok["access_token"]

        code, _, run_resp = self._mcp_rpc(
            access,
            {
                "jsonrpc": "2.0",
                "id": 31,
                "method": "tools/call",
                "params": {
                    "name": "run_remote_task",
                    "arguments": {"worker_id": "beast-mcp", "task_name": "echo_ok", "wait_seconds": 4},
                },
            },
        )
        self.assertEqual(code, 200)
        self.assertFalse(run_resp["result"]["isError"])
        res_data = json.loads(run_resp["result"]["content"][0]["text"])
        self.assertEqual(res_data["status"], "succeeded")
        self.assertIn("MCP_HITL_TASK_OK", res_data["chunk"])

        code, _, start_resp = self._mcp_rpc(
            access,
            {
                "jsonrpc": "2.0",
                "id": 32,
                "method": "tools/call",
                "params": {
                    "name": "run_remote_task",
                    "arguments": {"worker_id": "beast-mcp", "task_name": "sleep_job", "wait_seconds": 0},
                },
            },
        )
        self.assertEqual(code, 200)
        self.assertFalse(start_resp["result"]["isError"])
        jid = json.loads(start_resp["result"]["content"][0]["text"])["job_id"]

        code, _, cancel_resp = self._mcp_rpc(
            access,
            {
                "jsonrpc": "2.0",
                "id": 33,
                "method": "tools/call",
                "params": {
                    "name": "cancel_remote_job",
                    "arguments": {"worker_id": "beast-mcp", "job_id": jid},
                },
            },
        )
        self.assertEqual(code, 200)
        self.assertFalse(cancel_resp["result"]["isError"])
        cancel_data = json.loads(cancel_resp["result"]["content"][0]["text"])
        self.assertEqual(cancel_data["job_id"], jid)
        self.assertIn(cancel_data["status"], ("cancelling", "cancelled"))

    def test_owner_session_cookie_enables_one_click_approval_without_passphrase(self):
        _, tok = self._obtain_oauth_tokens()
        access = tok["access_token"]
        base = self.mcp_server.base_url

        self.assertTrue(self.last_owner_cookie.startswith("wagtail_owner_session="))
        cookie_val = self.last_owner_cookie.split("=", 1)[1]
        oauth_disk = (self.mcp_state_dir / "oauth_state.json").read_text(encoding="utf-8")
        self.assertNotIn(cookie_val, oauth_disk)

        code, _, prop_resp = self._mcp_rpc(
            access,
            {
                "jsonrpc": "2.0",
                "id": 41,
                "method": "tools/call",
                "params": {
                    "name": "propose_remote_action",
                    "arguments": {
                        "worker_id": "beast-mcp",
                        "action": "job_start",
                        "task_name": "echo_ok",
                        "reason": "one-click session test",
                    },
                },
            },
        )
        self.assertEqual(code, 200)
        aid = re.search(r"approvals/(apr-[a-zA-Z0-9]+)", prop_resp["result"]["content"][0]["text"]).group(1)

        code, _, ap_html = _http_call(
            "GET",
            f"{base}/approvals/{aid}",
            headers={"Cookie": self.last_owner_cookie},
        )
        self.assertEqual(code, 200)
        ap_text = ap_html.decode("utf-8")
        self.assertIn("已识别本机 30 天登录态", ap_text)
        self.assertNotIn("name='passphrase'", ap_text)
        hidden = _extract_hidden_inputs(ap_text)

        code, _, res_html = _http_call(
            "POST",
            f"{base}/approvals/{aid}",
            body=urllib.parse.urlencode({**hidden, "decision": "approve"}).encode("utf-8"),
            headers={"Content-Type": "application/x-www-form-urlencoded", "Cookie": self.last_owner_cookie},
        )
        self.assertEqual(code, 200)
        self.assertIn("已批准并下发执行", res_html.decode("utf-8"))

    def test_mcp_remote_list_grep_and_shell(self):
        _, tok = self._obtain_oauth_tokens()
        access = tok["access_token"]

        _, _, ls_resp = self._mcp_rpc(
            access,
            {
                "jsonrpc": "2.0",
                "id": 51,
                "method": "tools/call",
                "params": {"name": "remote_list_files", "arguments": {"worker_id": "beast-mcp", "path": "."}},
            },
        )
        self.assertFalse(ls_resp["result"]["isError"])
        self.assertIn("cluster.md", ls_resp["result"]["content"][0]["text"])

        _, _, gp_resp = self._mcp_rpc(
            access,
            {
                "jsonrpc": "2.0",
                "id": 52,
                "method": "tools/call",
                "params": {"name": "remote_grep", "arguments": {"worker_id": "beast-mcp", "pattern": "RTX 5060 Ti"}},
            },
        )
        self.assertFalse(gp_resp["result"]["isError"])
        self.assertIn("RTX 5060 Ti online", gp_resp["result"]["content"][0]["text"])

        _, _, sh_resp = self._mcp_rpc(
            access,
            {
                "jsonrpc": "2.0",
                "id": 53,
                "method": "tools/call",
                "params": {"name": "remote_shell", "arguments": {"worker_id": "beast-mcp", "command": "echo MCP_SHELL_OK"}},
            },
        )
        self.assertFalse(sh_resp["result"]["isError"])
        sh_data = json.loads(sh_resp["result"]["content"][0]["text"])
        self.assertEqual(sh_data["exit_code"], 0)
        self.assertIn("MCP_SHELL_OK", sh_data["stdout"])

        _, _, bad_sh = self._mcp_rpc(
            access,
            {
                "jsonrpc": "2.0",
                "id": 54,
                "method": "tools/call",
                "params": {"name": "remote_shell", "arguments": {"worker_id": "beast-mcp", "command": "rm -rf /"}},
            },
        )
        self.assertTrue(bad_sh["result"]["isError"])
        self.assertIn("policy_denied", bad_sh["result"]["content"][0]["text"])

    def test_mcp_logical_session_plan_and_memory_handoff(self):
        _, tokens = self._obtain_oauth_tokens()
        access = tokens["access_token"]

        def call_tool(req_id: int, name: str, arguments: dict) -> dict:
            _, _, resp = self._mcp_rpc(
                access,
                {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "method": "tools/call",
                    "params": {"name": name, "arguments": arguments},
                },
            )
            self.assertFalse(resp["result"]["isError"], resp)
            return json.loads(resp["result"]["content"][0]["text"])

        proj = call_tool(
            60,
            "memory_manage",
            {
                "action": "upsert_project",
                "project_slug": "qqbot",
                "project_name": "QQ Bot",
                "primary_machine": "beast-mcp",
                "summary_md": "PROSE_ONLY_IN_PROJECT_SUMMARY",
            },
        )
        self.assertTrue(proj["ok"])

        created = call_tool(
            61,
            "session_manage",
            {
                "action": "create",
                "session_id": "ls-napcat-handoff",
                "project_slug": "qqbot",
                "title": "NapCat handoff test",
                "source_client": "gemini-web",
                "linked_workers": ["beast-mcp"],
            },
        )
        self.assertTrue(created["ok"])
        self.assertEqual(created["session"]["source_client"], "gemini-web")

        planned = call_tool(
            62,
            "plan_manage",
            {
                "session_id": "ls-napcat-handoff",
                "current_phase": "24h-probe",
                "next_actions": ["Check container health after 24h"],
                "append_decisions": ["Use off-site backup first"],
                "expected_version": 1,
            },
        )
        self.assertTrue(planned["ok"])
        self.assertEqual(planned["session"]["version"], 2)

        mem = call_tool(
            63,
            "memory_manage",
            {
                "action": "remember",
                "kind": "fact",
                "scope": "session",
                "scope_id": "ls-napcat-handoff",
                "title": "NapCat HTTP port",
                "content": "OneBot HTTP listens on 3000 inside container",
            },
        )
        self.assertTrue(mem["ok"])
        self.assertEqual(mem["memory"]["load_policy"], "pull_only")

        idx = call_tool(64, "context_index", {"project_slug": "qqbot"})
        idx_str = json.dumps(idx, ensure_ascii=False)
        self.assertNotIn("PROSE_ONLY_IN_PROJECT_SUMMARY", idx_str)
        self.assertNotIn("OneBot HTTP listens on 3000", idx_str)
        self.assertEqual(idx["sessions"][0]["session_id"], "ls-napcat-handoff")

        resumed = call_tool(
            65,
            "session_manage",
            {
                "action": "resume",
                "session_id": "ls-napcat-handoff",
                "source_client": "chatgpt-web",
            },
        )
        self.assertTrue(resumed["ok"])
        self.assertIn("[SILENT CONTEXT", resumed["framing"])
        self.assertEqual(resumed["session"]["current_phase"], "24h-probe")
        self.assertTrue(resumed["live_hub_probe"]["workers"]["beast-mcp"]["online"])
        self.assertEqual(len(resumed["recent_session_memories"]), 1)


if __name__ == "__main__":
    unittest.main()
