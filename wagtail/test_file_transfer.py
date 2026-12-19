"""Unit and integration tests for PR-3.1C cross-machine file transfer and revocable download links."""
from __future__ import annotations

import base64
import hashlib
import http.client
import json
import os
import pathlib
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.parse
import urllib.request

from wagtail.control_plane import ControlPlaneServer, ControlPlaneState
from wagtail.hub_tools import HubClient, MultiMachineTools
from wagtail.mcp_server import MCPGatewayServer
from wagtail.protocol import MAX_TRANSFER_CHUNK_BYTES, validate_task_payload
from wagtail.worker_py import PythonWorker


def _make_worker(root: pathlib.Path, *, worker_id: str = "w-xfer", policy_mode: str = "sandbox_exec") -> PythonWorker:
    return PythonWorker(
        server_url="http://127.0.0.1:19999",
        worker_id=worker_id,
        token="tok-xfer",
        tier="tier1",
        policy_mode=policy_mode,
        allowed_roots=[root],
        workspace_dir=root,
        allow_insecure_http=True,
    )


class FileTransferProtocolTests(unittest.TestCase):
    def test_chunk_read_and_write_validation(self):
        r = validate_task_payload("file_chunk_read", {"path": "bin/data.bin", "offset": 0, "max_bytes": 4096})
        self.assertEqual(r["offset"], 0)
        with self.assertRaises(ValueError):
            validate_task_payload("file_chunk_read", {"path": "a.bin", "max_bytes": MAX_TRANSFER_CHUNK_BYTES + 1})

        w = validate_task_payload(
            "file_chunk_write",
            {"path": "out/a.bin", "transfer_id": "xf-1234", "offset": 0, "data_b64": "", "final": True},
        )
        self.assertTrue(w["final"])
        with self.assertRaises(ValueError):
            validate_task_payload(
                "file_chunk_write",
                {"path": "out/a.bin", "transfer_id": "../bad", "offset": 0, "data_b64": ""},
            )


class FileTransferWorkerTests(unittest.TestCase):
    def test_chunk_write_sha256_mismatch_cleans_staging_and_security_walls(self):
        with tempfile.TemporaryDirectory() as tmp, tempfile.TemporaryDirectory() as out_tmp:
            root = pathlib.Path(tmp)
            outside = pathlib.Path(out_tmp)
            (outside / "x.bin").write_bytes(b"outside")
            (root / "sym.bin").symlink_to(outside / "x.bin")

            w_ro = _make_worker(root, policy_mode="named_tasks")
            with self.assertRaises(PermissionError):
                w_ro._safe_file_chunk_write("a.bin", "xf-ro01", 0, "", final=True)

            w = _make_worker(root, policy_mode="sandbox_exec")
            with self.assertRaises(PermissionError):
                w._safe_file_chunk_write(".env", "xf-env1", 0, "", final=True, overwrite=True)
            with self.assertRaises(PermissionError):
                w._safe_file_chunk_write(".git/config", "xf-git1", 0, "", final=True, overwrite=True)
            with self.assertRaises(PermissionError):
                w._safe_file_chunk_write("sym.bin", "xf-sym1", 0, "", final=True, overwrite=True)

            # SHA-256 mismatch rejects and deletes .part staging file
            b64 = base64.b64encode(b"hello binary").decode("ascii")
            with self.assertRaises(ValueError):
                w._safe_file_chunk_write(
                    "corrupt.bin",
                    "xf-badsha",
                    0,
                    b64,
                    final=True,
                    expected_sha256="0" * 64,
                )
            self.assertFalse((root / "corrupt.bin").exists())
            self.assertFalse((root / ".wagtail-xfer.xf-badsha.part").exists())


class FileTransferAndDownloadLinkEndToEndTests(unittest.TestCase):
    def test_cross_machine_binary_transfer_and_revocable_download_links(self):
        with (
            tempfile.TemporaryDirectory() as state_tmp,
            tempfile.TemporaryDirectory() as src_tmp,
            tempfile.TemporaryDirectory() as dst_tmp,
            tempfile.TemporaryDirectory() as mcp_tmp,
        ):
            src_root = pathlib.Path(src_tmp)
            dst_root = pathlib.Path(dst_tmp)

            # Create a 600 KiB binary payload spanning 3 x 256 KiB chunks
            payload = os.urandom(600 * 1024 + 137)
            expected_sha = hashlib.sha256(payload).hexdigest()
            (src_root / "artifacts").mkdir()
            (src_root / "artifacts" / "bundle.bin").write_bytes(payload)

            cp_state = ControlPlaneState(state_dir=state_tmp)
            tok_src = cp_state.enroll_worker("src-node")
            tok_dst = cp_state.enroll_worker("dst-node")
            cp_server = ControlPlaneServer("127.0.0.1", 0, state=cp_state).start()

            stop_ev = threading.Event()
            w_src = PythonWorker(
                server_url=cp_server.base_url,
                worker_id="src-node",
                token=tok_src,
                tier="tier1",
                policy_mode="sandbox_exec",
                allowed_roots=[src_root],
                workspace_dir=src_root,
                poll_timeout_s=1,
                allow_insecure_http=True,
            )
            w_dst = PythonWorker(
                server_url=cp_server.base_url,
                worker_id="dst-node",
                token=tok_dst,
                tier="tier2",
                policy_mode="sandbox_exec",
                allowed_roots=[dst_root],
                workspace_dir=dst_root,
                poll_timeout_s=1,
                allow_insecure_http=True,
            )
            t_src = threading.Thread(target=w_src.run_forever, kwargs={"stop_event": stop_ev}, daemon=True)
            t_dst = threading.Thread(target=w_dst.run_forever, kwargs={"stop_event": stop_ev}, daemon=True)
            t_src.start()
            t_dst.start()

            hub = HubClient([cp_server.base_url], cp_state.admin_token)
            gw_server = None
            try:
                for _ in range(50):
                    online_ids = {w["worker_id"] for w in hub.list_workers() if w.get("online")}
                    if {"src-node", "dst-node"}.issubset(online_ids):
                        break
                    time.sleep(0.05)

                # 1. Cross-machine remote_transfer (src-node -> dst-node)
                mt = MultiMachineTools(hub, allow_direct_named_tasks=True)
                tools = {t.name: t for t in mt.tools()}
                xfer = json.loads(
                    tools["remote_transfer"].handler(
                        src_worker_id="src-node",
                        src_path="artifacts/bundle.bin",
                        dst_worker_id="dst-node",
                        dst_path="incoming/bundle.bin",
                    )
                )
                self.assertTrue(xfer["ok"])
                self.assertEqual(xfer["total_bytes"], len(payload))
                self.assertEqual(xfer["chunks"], 3)
                self.assertEqual(xfer["sha256"], expected_sha)
                self.assertEqual((dst_root / "incoming" / "bundle.bin").read_bytes(), payload)

                # Overwrite=False refuses second transfer to same path
                dup_msg = tools["remote_transfer"].handler(
                    src_worker_id="src-node",
                    src_path="artifacts/bundle.bin",
                    dst_worker_id="dst-node",
                    dst_path="incoming/bundle.bin",
                    overwrite=False,
                )
                self.assertTrue(dup_msg.startswith("错误："))

                # 2. Temporary revocable HTTPS download link via MCPGatewayServer
                gw_server = MCPGatewayServer(
                    hub,
                    host="127.0.0.1",
                    port=0,
                    state_dir=mcp_tmp,
                    passphrase="test-passphrase-1234",
                ).serve_in_background()
                gw_state = gw_server.state

                link_res = json.loads(
                    gw_state._link_create(
                        worker_id="dst-node",
                        path="incoming/bundle.bin",
                        ttl_s=300,
                        max_downloads=1,
                        filename="报告-bundle.bin",
                    )
                )
                self.assertTrue(link_res["ok"])
                self.assertEqual(link_res["total_size"], len(payload))
                dl_url = link_res["url"]

                # First download streams exact 600 KiB binary payload
                with urllib.request.urlopen(dl_url, timeout=15) as resp:
                    self.assertEqual(resp.status, 200)
                    self.assertEqual(resp.headers.get("Cache-Control"), "no-store")
                    self.assertIn("attachment;", resp.headers.get("Content-Disposition", ""))
                    downloaded = resp.read()
                self.assertEqual(hashlib.sha256(downloaded).hexdigest(), expected_sha)

                # Second download fails (one-time link exhausted)
                with self.assertRaises(urllib.error.HTTPError) as ctx:
                    urllib.request.urlopen(dl_url, timeout=5)
                self.assertIn(ctx.exception.code, (404, 410))

                # Create another link and revoke it before use
                link2 = json.loads(
                    gw_state._link_create(worker_id="dst-node", path="incoming/bundle.bin", max_downloads=3)
                )
                rev = json.loads(gw_state._link_revoke(link2["link_id"]))
                self.assertTrue(rev["revoked"])
                with self.assertRaises(urllib.error.HTTPError) as ctx2:
                    urllib.request.urlopen(link2["url"], timeout=5)
                self.assertIn(ctx2.exception.code, (404, 410))

                # Mid-stream file size change aborts cleanly with Connection: close (never exceeds Content-Length)
                mut_file = dst_root / "incoming" / "mutable.bin"
                mut_file.write_bytes(b"A" * 300000)
                link3 = json.loads(
                    gw_state._link_create(worker_id="dst-node", path="incoming/mutable.bin", max_downloads=1)
                )
                orig_run = hub.run_readonly_task
                calls = {"n": 0}

                def mutate_after_first(wid, ttype, params):
                    res = orig_run(wid, ttype, params)
                    if ttype == "file_chunk_read" and params.get("offset") == 0:
                        calls["n"] += 1
                        mut_file.write_bytes(b"B" * 800000)
                    return res

                hub.run_readonly_task = mutate_after_first
                try:
                    u = urllib.parse.urlparse(link3["url"])
                    conn = http.client.HTTPConnection(u.hostname, u.port, timeout=5)
                    conn.request("GET", u.path)
                    resp3 = conn.getresponse()
                    self.assertEqual(resp3.status, 200)
                    self.assertEqual((resp3.getheader("Connection") or "").lower(), "close")
                    with self.assertRaises(http.client.IncompleteRead) as inc:
                        resp3.read()
                    self.assertLessEqual(len(inc.exception.partial), 300000)
                    conn.close()
                finally:
                    hub.run_readonly_task = orig_run
            finally:
                stop_ev.set()
                if gw_server is not None:
                    gw_server.close()
                cp_server.close()
                t_src.join(timeout=3.0)
                t_dst.join(timeout=3.0)


if __name__ == "__main__":
    unittest.main()
