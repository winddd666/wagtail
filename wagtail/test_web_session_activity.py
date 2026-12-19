"""Unit and integration tests for PR-3.1D web MCP session auto-binding and activity safety net."""
from __future__ import annotations

import json
import pathlib
import tempfile
import threading
import time
import unittest

from wagtail.control_plane import ControlPlaneServer, ControlPlaneState
from wagtail.core_state import WagtailCoreStore
from wagtail.core_tools import CoreStateTools
from wagtail.hub_tools import HubClient
from wagtail.mcp_server import MCPGatewayServer
from wagtail.worker_py import PythonWorker


class WebSessionActivityStoreTests(unittest.TestCase):
    def test_record_list_prune_and_fold_activities(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = WagtailCoreStore(tmp)
            try:
                sess = store.create_session(title="Web coding session", project_slug="wagtail")
                sid = sess["session_id"]
                v0 = sess["version"]

                # Unknown session safely returns None
                self.assertIsNone(store.record_session_activity("ls-missing", tool_name="remote_shell"))

                for i in range(15):
                    rec = store.record_session_activity(
                        sid,
                        tool_name="remote_edit_file",
                        worker_id="laptop-arch",
                        summary=f"remote_edit_file file_{i}.py",
                        ok=True,
                        source_client="gemini-web",
                        max_unfolded=12,
                    )
                    self.assertIsNotNone(rec)

                # Version is not bumped by activity recording (preserves optimistic locks)
                self.assertEqual(store.get_session(sid)["version"], v0)

                unfolded = store.list_session_activities(sid, only_unfolded=True, limit=50)
                self.assertEqual(len(unfolded), 12)
                self.assertIn("file_14.py", unfolded[-1]["summary"])
                self.assertIn("file_3.py", unfolded[0]["summary"])

                # CoreStateTools.resume surfaces unfolded activities
                ct = CoreStateTools(store, actor="test")
                tools = {t.name: t for t in ct.tools()}
                resumed = json.loads(tools["session_manage"].handler(action="resume", session_id=sid))
                self.assertTrue(resumed["ok"])
                self.assertEqual(len(resumed["recent_unfolded_activities"]), 12)

                # plan_manage folds those unfolded activities once semantic summary is checkpointed
                planned = json.loads(
                    tools["plan_manage"].handler(
                        session_id=sid,
                        summary_md="Completed file edits 0..14",
                        current_phase="Done",
                    )
                )
                self.assertTrue(planned["ok"])
                self.assertEqual(store.list_session_activities(sid, only_unfolded=True), [])
                self.assertEqual(len(store.list_session_activities(sid, only_unfolded=False)), 12)
            finally:
                store.close()


class WebSessionActivityMCPEndToEndTests(unittest.TestCase):
    def test_mcp_auto_binds_session_and_records_mutating_tools_without_manual_checkpoint(self):
        with (
            tempfile.TemporaryDirectory() as cp_tmp,
            tempfile.TemporaryDirectory() as ws_tmp,
            tempfile.TemporaryDirectory() as mcp_tmp,
        ):
            ws = pathlib.Path(ws_tmp)
            cp_state = ControlPlaneState(state_dir=cp_tmp)
            w_tok = cp_state.enroll_worker("dev-web")
            cp_server = ControlPlaneServer("127.0.0.1", 0, state=cp_state).start()

            stop_ev = threading.Event()
            worker = PythonWorker(
                server_url=cp_server.base_url,
                worker_id="dev-web",
                token=w_tok,
                tier="tier1",
                policy_mode="sandbox_exec",
                allowed_roots=[ws],
                workspace_dir=ws,
                poll_timeout_s=1,
                allow_insecure_http=True,
            )
            wt = threading.Thread(target=worker.run_forever, kwargs={"stop_event": stop_ev}, daemon=True)
            wt.start()

            hub = HubClient([cp_server.base_url], cp_state.admin_token)
            mcp_server = MCPGatewayServer(
                hub,
                host="127.0.0.1",
                port=0,
                state_dir=mcp_tmp,
                passphrase="test-passphrase-1234",
            ).serve_in_background()

            try:
                for _ in range(40):
                    if any(w["worker_id"] == "dev-web" and w["online"] for w in hub.list_workers()):
                        break
                    time.sleep(0.05)

                gw = mcp_server.state
                # 1. Initialize MCP session (web client)
                init_resp, mcp_sid = gw.handle_jsonrpc(
                    {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2025-06-18"}},
                    session_id=None,
                    client_id="gemini-web",
                )
                self.assertIn("plan_manage", init_resp["result"]["instructions"])
                self.assertTrue(mcp_sid)

                # 2. Create Logical Session -> auto-binds mcp_sid
                c_resp, _ = gw.handle_jsonrpc(
                    {
                        "jsonrpc": "2.0",
                        "id": 2,
                        "method": "tools/call",
                        "params": {
                            "name": "session_manage",
                            "arguments": {"action": "create", "title": "Gemini Web Task", "project_slug": "wagtail"},
                        },
                    },
                    session_id=mcp_sid,
                    client_id="gemini-web",
                )
                created = json.loads(c_resp["result"]["content"][0]["text"])
                ls_id = created["session"]["session_id"]

                # 3. Run remote_shell without ever calling plan_manage (simulating user closing browser tab)
                sh_resp, _ = gw.handle_jsonrpc(
                    {
                        "jsonrpc": "2.0",
                        "id": 3,
                        "method": "tools/call",
                        "params": {
                            "name": "remote_shell",
                            "arguments": {"worker_id": "dev-web", "command": "echo WEB_WORK_OK"},
                        },
                    },
                    session_id=mcp_sid,
                    client_id="gemini-web",
                )
                self.assertFalse(sh_resp["result"]["isError"])

                # 4. Simulate web tab closing (delete MCP session)
                gw.delete_session(mcp_sid)

                # 5. Another client (e.g. agyp/codexp) resumes the Logical Session and sees auto-logged activity!
                _, cli_sid = gw.handle_jsonrpc(
                    {"jsonrpc": "2.0", "id": 10, "method": "initialize", "params": {"protocolVersion": "2025-06-18"}},
                    session_id=None,
                    client_id="agyp-cli",
                )
                r_resp, _ = gw.handle_jsonrpc(
                    {
                        "jsonrpc": "2.0",
                        "id": 11,
                        "method": "tools/call",
                        "params": {"name": "session_manage", "arguments": {"action": "resume", "session_id": ls_id}},
                    },
                    session_id=cli_sid,
                    client_id="agyp-cli",
                )
                resumed = json.loads(r_resp["result"]["content"][0]["text"])
                acts = resumed["recent_unfolded_activities"]
                self.assertEqual(len(acts), 1)
                self.assertEqual(acts[0]["tool_name"], "remote_shell")
                self.assertEqual(acts[0]["worker_id"], "dev-web")
                self.assertEqual(acts[0]["source_client"], "gemini-web")
                self.assertIn("WEB_WORK_OK", acts[0]["summary"])
                self.assertTrue(acts[0]["ok"])
            finally:
                mcp_server.close()
                stop_ev.set()
                cp_server.close()
                wt.join(timeout=3.0)


if __name__ == "__main__":
    unittest.main()
