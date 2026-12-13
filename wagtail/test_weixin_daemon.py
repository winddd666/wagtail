"""End-to-end offline tests for ``wagtail.weixin_daemon`` & ``wagtail.weixin_channel_api``."""

from __future__ import annotations

import argparse
import base64
import json
import os
import pathlib
import shutil
import socket
import ssl
import stat
import subprocess
import tempfile
import threading
import time
import unittest
import urllib.request
from types import SimpleNamespace
from unittest.mock import Mock

from wagtail.test_weixin_transport import _MockWeixinServer
from wagtail.weixin_channel_api import (
    ChannelBridgeServer,
    ChannelTurnRequest,
    WeixinChannelBridgeHandler,
    make_brain_turn_handler,
    parse_bridge_listen,
)
from wagtail.weixin_daemon import (
    EXIT_OK,
    EXIT_TOKEN_EXPIRED,
    EchoDebugBackend,
    WeixinDaemon,
    build_daemon_from_args,
)
from wagtail.weixin_transport import (
    ILinkClient,
    ITEM_FILE,
    ITEM_TEXT,
    MSG_TYPE_INBOUND,
    RemoteBrainHTTPBackend,
    WeixinMediaTransfer,
    WeixinStateStore,
    WeixinTransport,
    aes128_ecb_pkcs7,
)


class TestWeixinDaemonHealth(unittest.TestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.state = WeixinStateStore(tmp.name)
        self.transport = SimpleNamespace(
            state=self.state,
            media=SimpleNamespace(inbox_dir=self.state.dir / "inbox"),
            allow_from={"local-test"},
            push_budget=3,
            poll_once=Mock(),
            drain_outbox=Mock(return_value=0),
        )
        self.daemon = WeixinDaemon(
            self.transport, EchoDebugBackend(), log_fn=lambda _msg: None,
        )

    def _status(self) -> str:
        return json.loads((self.state.dir / "health.json").read_text())["status"]

    def test_poll_finishing_after_expiry_keeps_terminal_health(self) -> None:
        def finish_poll(**_kwargs):
            # A reply worker has already persisted expiry while this poll was in flight.
            self.daemon._mark_token_expired("offline synthetic expiry")
            self.assertEqual(self._status(), "token_expired")
            return [object()]

        self.transport.poll_once.side_effect = finish_poll
        self.daemon.dispatch_inbound = Mock()
        self.assertEqual(self.daemon.run(), EXIT_TOKEN_EXPIRED)
        self.transport.drain_outbox.assert_called_once_with()
        self.assertTrue((self.state.dir / "token_expired.json").is_file())
        self.assertEqual(self._status(), "token_expired")

    def test_late_outbox_health_does_not_overwrite_clean_stop(self) -> None:
        self.daemon._write_health("running")
        self.daemon._write_health("stopped")
        self.daemon._write_health("running")
        self.assertEqual(self._status(), "stopped")
        self.daemon._mark_token_expired("late offline expiry")
        self.assertEqual(self._status(), "token_expired")


class TestWeixinChannelBridgeAPI(unittest.TestCase):
    def test_auth_validation_oversize_and_secret_redaction(self) -> None:
        secret = "SUPER-SECRET-CHANNEL-BRIDGE-TOKEN"

        def _turn(req: ChannelTurnRequest) -> str:
            if req.text == "boom":
                raise RuntimeError(f"internal trace with {secret}")
            return f"ack:{req.session_id}:{req.text}:{len(req.attachments)}"

        handler = WeixinChannelBridgeHandler(secret, _turn, max_body_bytes=2048)

        # 401 on missing or wrong bearer token
        code, resp = handler.handle_http_turn(None, b"{}")
        self.assertEqual(code, 401)
        self.assertFalse(resp["ok"])
        code, _ = handler.handle_http_turn("Bearer wrong-token", b"{}")
        self.assertEqual(code, 401)

        # 413 on oversize body
        code, _ = handler.handle_http_turn(f"Bearer {secret}", b"x" * 3000)
        self.assertEqual(code, 413)

        # 400 on unsupported channel or empty text+attachments
        code, _ = handler.handle_http_turn(
            f"Bearer {secret}",
            json.dumps({"channel": "irc", "session_id": "s1", "sender_id": "u1", "text": "hi"}).encode(),
        )
        self.assertEqual(code, 400)
        code, _ = handler.handle_http_turn(
            f"Bearer {secret}",
            json.dumps({"channel": "weixin", "session_id": "s1", "sender_id": "u1", "text": ""}).encode(),
        )
        self.assertEqual(code, 400)

        # 500 redacts auth token from exception message
        code, resp = handler.handle_http_turn(
            f"Bearer {secret}",
            json.dumps({"channel": "weixin", "session_id": "s1", "sender_id": "u1", "text": "boom"}).encode(),
        )
        self.assertEqual(code, 500)
        self.assertNotIn(secret, resp["error"])
        self.assertIn("<REDACTED>", resp["error"])

        # 200 valid request with attachments
        code, resp = handler.handle_http_turn(
            f"Bearer {secret}",
            json.dumps(
                {
                    "channel": "weixin",
                    "session_id": "wx-abc123",
                    "sender_id": "owner@im.wechat",
                    "text": "请总结附件",
                    "attachments": [{"name": "note.txt", "path": "/tmp/note.txt", "size": 42, "sha256": "deadbeef"}],
                }
            ).encode(),
        )
        self.assertEqual(code, 200)
        self.assertTrue(resp["ok"])
        self.assertEqual(resp["reply"], "ack:wx-abc123:请总结附件:1")

    def test_brain_turn_adapter_approval_new_reset_and_listen_guard(self) -> None:
        # Non-loopback plaintext bind must be rejected
        with self.assertRaises(ValueError):
            parse_bridge_listen("0.0.0.0:18782", has_tls=False)
        self.assertEqual(parse_bridge_listen("127.0.0.1:18782", has_tls=False), ("127.0.0.1", 18782))
        self.assertEqual(parse_bridge_listen("0.0.0.0:18782", has_tls=True), ("0.0.0.0", 18782))

        class _StubSessions:
            def __init__(self) -> None:
                self.pending: dict[str, dict | None] = {}
                self.reset_calls: list[str] = []

            def load(self, sid: str) -> dict:
                return {"session_id": sid, "pending_approval": self.pending.get(sid)}

            def reset(self, sid: str) -> None:
                self.pending[sid] = None
                self.reset_calls.append(sid)

        class _StubReply:
            def __init__(self, text: str, pending_approval: dict | None = None) -> None:
                self.text = text
                self.pending_approval = pending_approval

        class _StubBrain:
            def __init__(self) -> None:
                self.sessions = _StubSessions()
                self.turn_inputs: list[tuple[str, str]] = []
                self.approvals: list[tuple[str, bool]] = []

            def turn(self, sid: str, text: str) -> _StubReply:
                self.turn_inputs.append((sid, text))
                if "重启" in text:
                    pa = {"approval_id": "apr-1"}
                    self.sessions.pending[sid] = pa
                    return _StubReply("已提交待审批申请 apr-1", pending_approval=pa)
                return _StubReply(f"ok:{text}")

            def resolve_approval(self, sid: str, approve: bool) -> _StubReply:
                self.approvals.append((sid, approve))
                self.sessions.pending[sid] = None
                return _StubReply("已批准执行" if approve else "已取消申请")

        brain = _StubBrain()
        fn = make_brain_turn_handler(brain)

        # 1) Turn with attachment triggers pending approval hint
        out1 = fn(
            ChannelTurnRequest(
                channel="weixin",
                session_id="wx-1",
                sender_id="owner@im.wechat",
                text="请重启服务",
                attachments=[{"name": "err.log", "path": "/inbox/err.log", "size": 128, "sha256": "abcdef123456"}],
            )
        )
        self.assertIn("回复 ok 批准执行", out1)
        self.assertIn("err.log", brain.turn_inputs[0][1])

        # 2) Plain-text "ok" resolves pending approval instead of calling turn()
        out2 = fn(ChannelTurnRequest(channel="weixin", session_id="wx-1", sender_id="owner@im.wechat", text="ok"))
        self.assertEqual(out2, "已批准执行")
        self.assertEqual(brain.approvals, [("wx-1", True)])

        # 3) "/new" resets short-term session state cleanly
        out3 = fn(ChannelTurnRequest(channel="weixin", session_id="wx-1", sender_id="owner@im.wechat", text="/new"))
        self.assertIn("已清空", out3)
        self.assertEqual(brain.sessions.reset_calls, ["wx-1"])

    def test_tls_stalled_raw_tcp_probe_does_not_block_channel_bridge(self) -> None:
        if shutil.which("openssl") is None:
            self.skipTest("openssl not installed")
        with tempfile.TemporaryDirectory() as td:
            cert = pathlib.Path(td) / "server.crt"
            key = pathlib.Path(td) / "server.key"
            subprocess.run(
                [
                    "openssl",
                    "req",
                    "-x509",
                    "-newkey",
                    "rsa:2048",
                    "-nodes",
                    "-keyout",
                    str(key),
                    "-out",
                    str(cert),
                    "-days",
                    "1",
                    "-subj",
                    "/CN=127.0.0.1",
                    "-addext",
                    "subjectAltName=IP:127.0.0.1",
                ],
                check=True,
                capture_output=True,
            )
            handler = WeixinChannelBridgeHandler("tls-tok", lambda req: "ok")
            srv = ChannelBridgeServer(handler, host="127.0.0.1", port=0, tls_cert=str(cert), tls_key=str(key))
            srv.start()
            stalled = socket.create_connection(("127.0.0.1", srv.port), timeout=2.0)
            try:
                # Hold raw TCP open without sending ClientHello; /healthz over TLS must still succeed immediately
                ctx = ssl.create_default_context(cafile=str(cert))
                with urllib.request.urlopen(f"{srv.base_url}/healthz", timeout=3.0, context=ctx) as resp:
                    self.assertEqual(resp.status, 200)
                    data = json.loads(resp.read().decode("utf-8"))
                    self.assertTrue(data["ok"])
            finally:
                stalled.close()
                srv.close()


class TestWeixinDaemonEndToEnd(unittest.TestCase):
    def setUp(self) -> None:
        self.ilink = _MockWeixinServer()
        self.tmp = tempfile.TemporaryDirectory()
        self.state_dir = pathlib.Path(self.tmp.name) / "state"
        self.brain_calls: list[ChannelTurnRequest] = []
        self.bridge_token = "bridge-test-token-42"

        def _fake_brain(req: ChannelTurnRequest) -> str:
            self.brain_calls.append(req)
            if req.text == "slow-1":
                time.sleep(0.08)
            att_suffix = f" [att={req.attachments[0]['name']}]" if req.attachments else ""
            return f"**Brain回复**: {req.text}{att_suffix}"

        self.bridge_handler = WeixinChannelBridgeHandler(self.bridge_token, _fake_brain)
        self.bridge_server = ChannelBridgeServer(self.bridge_handler, host="127.0.0.1", port=0)
        self.bridge_server.start()

    def tearDown(self) -> None:
        self.bridge_server.close()
        self.ilink.close()
        self.tmp.cleanup()

    def _make_daemon(self, *, push_budget: int = 3) -> WeixinDaemon:
        state = WeixinStateStore(self.state_dir)
        client = ILinkClient("tok-e2e-1", base_url=self.ilink.base_url)
        media = WeixinMediaTransfer(
            client,
            self.state_dir / "inbox",
            max_bytes=4096,
            cdn_base=f"{self.ilink.base_url}/c2c",
            allow_test_http_host="127.0.0.1",
        )
        transport = WeixinTransport(
            client,
            state,
            allow_from={"owner_e2e@im.wechat"},
            push_budget=push_budget,
            retry_backoff_s=0.01,
            media_transfer=media,
        )
        backend = RemoteBrainHTTPBackend(self.bridge_server.base_url, self.bridge_token)
        return WeixinDaemon(
            transport,
            backend,
            backend_mode="remote_brain",
            poll_timeout_s=2.0,
            error_backoff_s=0.05,
            outbox_interval_s=0.05,
            log_fn=lambda _msg: None,
        )

    def test_full_pipeline_local_cmd_fifo_ordering_encrypted_attachment_and_outbox(self) -> None:
        daemon = self._make_daemon(push_budget=2)

        # Pre-queue 1 proactive outbox message (cannot send yet until inbound refreshes context_token)
        outbox_file = daemon.transport.state.enqueue_outbox("后台 Watcher 通知：任务已完成")

        # Encrypt an inbound file on the mock CDN
        doc_bytes = b"Wagtail Weixin E2E Attachment Content\n"
        aes_key = os.urandom(16)
        self.ilink.cdn_blobs["e2e-file-1"] = aes128_ecb_pkcs7(doc_bytes, aes_key, encrypt=True, force_stdlib=True)

        # Enqueue one poll batch containing: /ping + slow-1 + fast-2 (with encrypted file)
        self.ilink.updates_queue.append(
            (
                200,
                {
                    "ret": 0,
                    "get_updates_buf": "cur-e2e-1",
                    "msgs": [
                        {
                            "message_type": MSG_TYPE_INBOUND,
                            "from_user_id": "owner_e2e@im.wechat",
                            "context_token": "ctx-e2e-1",
                            "item_list": [{"type": ITEM_TEXT, "text_item": {"text": "/ping"}}],
                        },
                        {
                            "message_type": MSG_TYPE_INBOUND,
                            "from_user_id": "owner_e2e@im.wechat",
                            "context_token": "ctx-e2e-1",
                            "item_list": [{"type": ITEM_TEXT, "text_item": {"text": "slow-1"}}],
                        },
                        {
                            "message_type": MSG_TYPE_INBOUND,
                            "from_user_id": "owner_e2e@im.wechat",
                            "context_token": "ctx-e2e-1",
                            "item_list": [
                                {"type": ITEM_TEXT, "text_item": {"text": "fast-2"}},
                                {
                                    "type": ITEM_FILE,
                                    "file_item": {
                                        "file_name": "design.md",
                                        "len": str(len(doc_bytes)),
                                        "media": {
                                            "encrypt_query_param": "e2e-file-1",
                                            "aes_key": base64.b64encode(aes_key).decode("ascii"),
                                        },
                                    },
                                },
                            ],
                        },
                    ],
                },
            )
        )

        # Run daemon in a background thread and stop cleanly once all turns & outbox settle
        rc_holder: list[int] = []
        t = threading.Thread(target=lambda: rc_holder.append(daemon.run()), daemon=True)
        t.start()

        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            if len(self.brain_calls) >= 2 and not outbox_file.is_file():
                break
            time.sleep(0.05)

        daemon.stop_event.set()
        t.join(timeout=5.0)
        self.assertEqual(rc_holder, [EXIT_OK])

        # Verify /ping never hit Brain, and slow-1 arrived strictly before fast-2 (FIFO per sender)
        self.assertEqual([c.text for c in self.brain_calls], ["slow-1", "fast-2"])
        self.assertEqual(len(self.brain_calls[1].attachments), 1)
        att_info = self.brain_calls[1].attachments[0]
        self.assertEqual(att_info["name"], "design.md")
        saved_path = pathlib.Path(att_info["path"])
        self.assertEqual(saved_path.read_bytes(), doc_bytes)
        self.assertEqual(stat.S_IMODE(saved_path.stat().st_mode), 0o600)

        # Verify all 4 outbound messages reached iLink (/ping + outbox + slow-1 reply + fast-2 reply)
        sent_texts = [
            r["json"]["msg"]["item_list"][0]["text_item"]["text"]
            for r in self.ilink.requests
            if r["path"] == "/ilink/bot/sendmessage"
        ]
        self.assertTrue(any("pong · Weixin Edge 在线" in s for s in sent_texts))
        self.assertTrue(any("后台 Watcher 通知：任务已完成" in s for s in sent_texts))
        self.assertTrue(any("Brain回复: slow-1" in s for s in sent_texts))
        self.assertTrue(any("Brain回复: fast-2 [att=design.md]" in s for s in sent_texts))
        # Markdown ** must have been stripped by format_for_weixin
        self.assertFalse(any("**" in s for s in sent_texts))

        # Verify health.json written with 0o600 permissions
        health_path = self.state_dir / "health.json"
        self.assertTrue(health_path.is_file())
        self.assertEqual(stat.S_IMODE(health_path.stat().st_mode), 0o600)
        health = json.loads(health_path.read_text(encoding="utf-8"))
        self.assertEqual(health["status"], "stopped")
        self.assertGreaterEqual(health["turns_handled"], 3)
        self.assertEqual(health["outbox_delivered"], 1)

    def test_token_expired_exits_with_code_14_and_writes_marker(self) -> None:
        daemon = self._make_daemon()
        self.ilink.updates_queue.append((200, {"errcode": -14, "errmsg": "token expired"}))

        rc = daemon.run()
        self.assertEqual(rc, EXIT_TOKEN_EXPIRED)

        marker = self.state_dir / "token_expired.json"
        self.assertTrue(marker.is_file())
        self.assertEqual(stat.S_IMODE(marker.stat().st_mode), 0o600)
        health = json.loads((self.state_dir / "health.json").read_text(encoding="utf-8"))
        self.assertEqual(health["status"], "token_expired")
        # Must NOT spin-retry getupdates after errcode=-14
        poll_reqs = [r for r in self.ilink.requests if r["path"] == "/ilink/bot/getupdates"]
        self.assertEqual(len(poll_reqs), 1)

    def test_echo_debug_backend_and_cli_arg_builder(self) -> None:
        token_file = pathlib.Path(self.tmp.name) / ".ilink_token.json"
        token_file.write_text(
            json.dumps({"bot_token": "tok-echo", "baseurl": self.ilink.base_url}),
            encoding="utf-8",
        )
        args = argparse.Namespace(
            token_file=str(token_file),
            state_dir=str(self.state_dir),
            allow_from="owner_e2e@im.wechat",
            brain_url="",
            brain_token_file="",
            brain_token_env="WAGTAIL_CHANNEL_TOKEN",
            ca_cert="",
            dry_run_echo=True,
            push_budget=5,
            context_ttl_s=3600.0,
            max_msg_chars=3500,
            max_file_bytes=4096,
            poll_timeout_s=5.0,
            outbox_interval_s=1.0,
            brain_timeout_s=30.0,
        )
        daemon = build_daemon_from_args(args)
        self.assertIsInstance(daemon.backend, EchoDebugBackend)
        self.assertEqual(daemon.backend_mode, "dry_run_echo")

    def test_token_expired_during_reply_exits_14_and_writes_marker(self) -> None:
        daemon = self._make_daemon()
        self.ilink.updates_queue.append(
            (
                200,
                {
                    "ret": 0,
                    "get_updates_buf": "cur-reply-exp",
                    "msgs": [
                        {
                            "message_type": MSG_TYPE_INBOUND,
                            "from_user_id": "owner_e2e@im.wechat",
                            "context_token": "ctx-exp",
                            "item_list": [{"type": ITEM_TEXT, "text_item": {"text": "触发回复过期"}}],
                        }
                    ],
                },
            )
        )
        # Reply sendmessage returns errcode=-14
        self.ilink.send_queue.append((200, {"errcode": -14, "errmsg": "token expired"}))
        rc = daemon.run()
        self.assertEqual(rc, EXIT_TOKEN_EXPIRED)
        self.assertTrue((self.state_dir / "token_expired.json").is_file())
        health = json.loads((self.state_dir / "health.json").read_text(encoding="utf-8"))
        self.assertEqual(health["status"], "token_expired")

    def test_concurrent_drain_outbox_delivers_single_file_once(self) -> None:
        daemon = self._make_daemon(push_budget=5)
        daemon.transport.state.remember_context("owner_e2e@im.wechat", "ctx-once")
        daemon.transport.state.enqueue_outbox("唯一通知，不得重发")

        orig_send = daemon.transport.client.send_text

        def _slow_send(to_uid: str, ctx: str, text: str) -> dict:
            time.sleep(0.06)
            return orig_send(to_uid, ctx, text)

        daemon.transport.client.send_text = _slow_send  # type: ignore[method-assign]
        counts: list[int] = []
        t1 = threading.Thread(target=lambda: counts.append(daemon.transport.drain_outbox()))
        t2 = threading.Thread(target=lambda: counts.append(daemon.transport.drain_outbox()))
        t1.start()
        t2.start()
        t1.join(timeout=5.0)
        t2.join(timeout=5.0)

        self.assertEqual(sum(counts), 1)
        send_reqs = [r for r in self.ilink.requests if r["path"] == "/ilink/bot/sendmessage"]
        self.assertEqual(len(send_reqs), 1)


if __name__ == "__main__":
    unittest.main()
