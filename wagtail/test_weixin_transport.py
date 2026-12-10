"""Offline unit, protocol, and security tests for ``wagtail.weixin_transport``."""

from __future__ import annotations

import base64
from contextlib import redirect_stdout
import hashlib
import http.server
import io
import json
import os
import pathlib
import stat
import subprocess
import sys
import tempfile
import threading
import unittest
import urllib.error
import urllib.parse

from wagtail.weixin_transport import (
    CHANNEL_VERSION,
    ILinkClient,
    ILinkError,
    ITEM_FILE,
    ITEM_TEXT,
    MSG_TYPE_INBOUND,
    MSG_TYPE_OUTBOUND_ECHO,
    PrepareFailed,
    RemoteBrainHTTPBackend,
    TokenExpired,
    WeixinMediaTransfer,
    WeixinStateStore,
    WeixinTransport,
    _aes128_decrypt_block,
    _aes128_encrypt_block,
    _aes128_expand_key,
    aes128_ecb_pkcs7,
    build_weixin_cdn_url,
    decode_weixin_aes_key,
    format_for_weixin,
    main as weixin_cli_main,
    pkcs7_pad,
    pkcs7_unpad,
    safe_filename,
    split_weixin_bubbles,
)


class _MockWeixinServer:
    """Thread-backed local HTTP server mocking iLink, Weixin CDN, and Brain endpoints."""

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.requests: list[dict] = []
        self.updates_queue: list[tuple[int, dict]] = []
        self.send_queue: list[tuple[int, dict]] = []
        self.qr_poll_responses: list[dict] = []
        self.cdn_blobs: dict[str, bytes] = {}
        self.uploaded_blobs: dict[str, bytes] = {}
        self.redirect_on_download = False
        self.brain_status = 200
        self.brain_reply: dict | str = {"reply": "收到：已同步至中央 Brain"}

        outer = self

        class Handler(http.server.BaseHTTPRequestHandler):
            def log_message(self, fmt: str, *args) -> None:  # noqa: D401
                return

            def _send_json(self, code: int, payload: dict | str, extra_headers: dict[str, str] | None = None) -> None:
                raw = payload.encode("utf-8") if isinstance(payload, str) else json.dumps(payload, ensure_ascii=False).encode("utf-8")
                self.send_response(code)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                for hk, hv in (extra_headers or {}).items():
                    self.send_header(hk, hv)
                self.end_headers()
                self.wfile.write(raw)

            def do_GET(self) -> None:  # noqa: N802
                parsed = urllib.parse.urlparse(self.path)
                qs = urllib.parse.parse_qs(parsed.query)
                with outer.lock:
                    outer.requests.append(
                        {
                            "method": "GET",
                            "path": parsed.path,
                            "query": qs,
                            "headers": {k.lower(): v for k, v in self.headers.items()},
                        }
                    )
                if parsed.path == "/ilink/bot/get_bot_qrcode":
                    self._send_json(200, {"qrcode": "qr-key-001", "qrcode_img_content": "https://weixin.qq.com/x/qr-test"})
                    return
                if parsed.path == "/ilink/bot/get_qrcode_status":
                    with outer.lock:
                        resp = outer.qr_poll_responses.pop(0) if outer.qr_poll_responses else {}
                    self._send_json(200, resp)
                    return
                if parsed.path == "/c2c/download":
                    if outer.redirect_on_download:
                        self.send_response(302)
                        self.send_header("Location", "http://127.0.0.1:9/evil")
                        self.send_header("Content-Length", "0")
                        self.end_headers()
                        return
                    param = (qs.get("encrypted_query_param") or [""])[0]
                    blob = outer.cdn_blobs.get(param, b"")
                    self.send_response(200)
                    self.send_header("Content-Type", "application/octet-stream")
                    self.send_header("Content-Length", str(len(blob)))
                    self.end_headers()
                    self.wfile.write(blob)
                    return
                self._send_json(404, {"error": "not_found"})

            def do_POST(self) -> None:  # noqa: N802
                parsed = urllib.parse.urlparse(self.path)
                qs = urllib.parse.parse_qs(parsed.query)
                length = int(self.headers.get("Content-Length") or 0)
                raw_body = self.rfile.read(length) if length > 0 else b""
                json_body = None
                if "application/json" in (self.headers.get("Content-Type") or ""):
                    try:
                        json_body = json.loads(raw_body.decode("utf-8"))
                    except json.JSONDecodeError:
                        json_body = None
                with outer.lock:
                    outer.requests.append(
                        {
                            "method": "POST",
                            "path": parsed.path,
                            "query": qs,
                            "headers": {k.lower(): v for k, v in self.headers.items()},
                            "json": json_body,
                            "raw_len": len(raw_body),
                        }
                    )

                if parsed.path == "/ilink/bot/getupdates":
                    with outer.lock:
                        code, payload = outer.updates_queue.pop(0) if outer.updates_queue else (200, {"ret": 0, "msgs": []})
                    self._send_json(code, payload)
                    return
                if parsed.path == "/ilink/bot/sendmessage":
                    with outer.lock:
                        code, payload = outer.send_queue.pop(0) if outer.send_queue else (200, {"ret": 0})
                    self._send_json(code, payload)
                    return
                if parsed.path == "/ilink/bot/getuploadurl":
                    fk = str((json_body or {}).get("filekey") or "fk")
                    self._send_json(200, {"ret": 0, "upload_param": f"up-{fk}"})
                    return
                if parsed.path == "/c2c/upload":
                    fk = (qs.get("filekey") or ["fk"])[0]
                    dl_param = f"dl-{fk}"
                    with outer.lock:
                        outer.uploaded_blobs[dl_param] = raw_body
                    self.send_response(200)
                    self.send_header("x-encrypted-param", dl_param)
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                    return
                if parsed.path == "/api/v1/channel/turn":
                    self._send_json(outer.brain_status, outer.brain_reply)
                    return
                self._send_json(404, {"error": "not_found"})

        self._httpd = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.port = self._httpd.server_address[1]
        self.base_url = f"http://127.0.0.1:{self.port}"
        self._thread = threading.Thread(target=self._httpd.serve_forever, daemon=True)
        self._thread.start()

    def close(self) -> None:
        self._httpd.shutdown()
        self._httpd.server_close()
        self._thread.join(timeout=3.0)


class TestWeixinCryptoAndFormatting(unittest.TestCase):
    def test_fips_197_appendix_b_aes128_vector_and_pkcs7_roundtrip(self) -> None:
        # Official NIST FIPS-197 Appendix B single-block vector
        key = bytes.fromhex("2b7e151628aed2a6abf7158809cf4f3c")
        plaintext_block = bytes.fromhex("3243f6a8885a308d313198a2e0370734")
        expected_cipher = bytes.fromhex("3925841d02dc09fbdc118597196a0b32")

        rks = _aes128_expand_key(key)
        self.assertEqual(_aes128_encrypt_block(plaintext_block, rks), expected_cipher)
        self.assertEqual(_aes128_decrypt_block(expected_cipher, rks), plaintext_block)

        for size in (0, 1, 15, 16, 17, 32, 1024, 4099):
            sample = os.urandom(size)
            ct_std = aes128_ecb_pkcs7(sample, key, encrypt=True, force_stdlib=True)
            ct_auto = aes128_ecb_pkcs7(sample, key, encrypt=True, force_stdlib=False)
            self.assertEqual(ct_std, ct_auto)
            self.assertEqual(aes128_ecb_pkcs7(ct_std, key, encrypt=False, force_stdlib=True), sample)
            self.assertEqual(aes128_ecb_pkcs7(ct_std, key, encrypt=False, force_stdlib=False), sample)

    def test_pkcs7_rejects_corrupt_padding_and_decode_aes_key_formats(self) -> None:
        padded = pkcs7_pad(b"hello", 16)
        self.assertEqual(len(padded), 16)
        self.assertEqual(pkcs7_unpad(padded, 16), b"hello")

        with self.assertRaises(ValueError):
            pkcs7_unpad(b"", 16)
        with self.assertRaises(ValueError):
            pkcs7_unpad(b"short", 16)
        with self.assertRaises(ValueError):
            pkcs7_unpad(b"a" * 15 + b"\x00", 16)
        with self.assertRaises(ValueError):
            pkcs7_unpad(b"a" * 15 + b"\x11", 16)
        with self.assertRaises(ValueError):
            pkcs7_unpad(b"a" * 12 + b"\x04\x04\x03\x04", 16)

        raw_key = bytes(range(16))
        b64_raw = base64.b64encode(raw_key).decode("ascii")
        b64_hex = base64.b64encode(raw_key.hex().encode("ascii")).decode("ascii")
        self.assertEqual(decode_weixin_aes_key(b64_raw), raw_key)
        self.assertEqual(decode_weixin_aes_key(b64_hex), raw_key)
        with self.assertRaises(ValueError):
            decode_weixin_aes_key(base64.b64encode(b"wrong-len").decode("ascii"))

    def test_format_for_weixin_and_two_bubble_anti_storm_cap(self) -> None:
        md = "## 标题\n请看 **重点** 和 [文档](https://example.com/docs)\n```python\nprint(`ok`)\n```"
        rendered = format_for_weixin(md)
        self.assertIn("【标题】", rendered)
        self.assertIn("重点", rendered)
        self.assertNotIn("**", rendered)
        self.assertIn("文档 (https://example.com/docs)", rendered)
        self.assertIn("────────", rendered)
        self.assertNotIn("`", rendered)

        huge = ("第一段内容\n\n" + ("长文本行\n" * 600)).strip()
        bubbles = split_weixin_bubbles(huge, limit=300)
        self.assertEqual(len(bubbles), 2)
        self.assertLessEqual(len(bubbles[0]), 300)
        self.assertLessEqual(len(bubbles[1]), 300)
        self.assertTrue(bubbles[1].endswith("…(截断)"))


class TestWeixinStateAndLock(unittest.TestCase):
    def test_state_permissions_ttl_and_single_owner_flock(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            store = WeixinStateStore(td)
            store.set_cursor("cur-1", "sync-1")
            store.remember_context("owner_a@im.wechat", "ctx-abc", ts=1000.0)
            store.bump_push_count(day_str="2026-12-09")
            queued = store.enqueue_outbox("主动提醒测试", to_user_id="owner_a@im.wechat")

            for fname in ("cursor.json", "context_tokens.json", "push_count.json"):
                mode = stat.S_IMODE((pathlib.Path(td) / fname).stat().st_mode)
                self.assertEqual(mode, 0o600)
            self.assertEqual(stat.S_IMODE(queued.stat().st_mode), 0o600)

            self.assertEqual(store.get_cursor(), ("cur-1", "sync-1"))
            self.assertEqual(
                store.get_context("owner_a@im.wechat", max_age_s=3600.0, now_ts=2000.0),
                "ctx-abc",
            )
            # Expired token (older than max_age_s) must return None
            self.assertIsNone(
                store.get_context("owner_a@im.wechat", max_age_s=3600.0, now_ts=9000.0),
            )

            with store.acquire_single_owner_lock() as lock_path:
                self.assertTrue(lock_path.is_file())
                # Second independent acquisition in same process must fail
                with self.assertRaises(RuntimeError) as ctx:
                    with store.acquire_single_owner_lock():
                        pass
                self.assertIn(str(os.getpid()), str(ctx.exception))

                # Cross-process acquisition must also fail immediately
                probe_code = (
                    "import sys; "
                    "from wagtail.weixin_transport import WeixinStateStore; "
                    f"s = WeixinStateStore({td!r}); "
                    "\ntry:\n"
                    "    with s.acquire_single_owner_lock():\n"
                    "        sys.exit(0)\n"
                    "except RuntimeError:\n"
                    "    sys.exit(42)\n"
                )
                proc = subprocess.run(
                    [sys.executable, "-c", probe_code],
                    cwd=str(pathlib.Path(__file__).resolve().parents[1]),
                    capture_output=True,
                    text=True,
                    timeout=10,
                )
                self.assertEqual(proc.returncode, 42, msg=proc.stderr)

            # After exiting context manager, lock can be acquired cleanly again
            with store.acquire_single_owner_lock():
                pass


class TestWeixinProtocolMediaAndBridge(unittest.TestCase):
    def setUp(self) -> None:
        self.server = _MockWeixinServer()
        self.tmp = tempfile.TemporaryDirectory()
        self.state_dir = pathlib.Path(self.tmp.name) / "state"
        self.token_file = pathlib.Path(self.tmp.name) / ".ilink_token.json"

    def tearDown(self) -> None:
        self.server.close()
        self.tmp.cleanup()

    def test_qr_login_writes_0600_token_and_redacts_secret_on_http_error(self) -> None:
        secret_tok = "SECRET-ILINK-BOT-TOKEN-9988"
        self.server.qr_poll_responses = [
            {"status": "waiting"},
            {"bot_token": secret_tok, "baseurl": self.server.base_url},
        ]
        lines: list[str] = []
        client = ILinkClient.qr_login(
            self.token_file,
            base_url=self.server.base_url,
            poll_attempts=3,
            poll_interval_s=0.05,
            output_fn=lines.append,
        )
        self.assertEqual(client.token, secret_tok)
        self.assertEqual(stat.S_IMODE(self.token_file.stat().st_mode), 0o600)

        reloaded = ILinkClient.from_token_file(self.token_file)
        self.assertEqual(reloaded.token, secret_tok)

        # Force an HTTP 500 whose error body leaks the raw token; client must redact it
        self.server.updates_queue.append((500, {"error": f"bad upstream for {secret_tok}"}))
        with self.assertRaises(ILinkError) as ctx:
            reloaded.get_updates()
        self.assertNotIn(secret_tok, str(ctx.exception))
        self.assertIn("<REDACTED_ILINK_TOKEN>", str(ctx.exception))

    def test_fail_closed_allowlist_self_echo_filtering_and_cursor_advance(self) -> None:
        state = WeixinStateStore(self.state_dir)
        client = ILinkClient("tok-unit-1", base_url=self.server.base_url)

        with self.assertRaises(ValueError):
            WeixinTransport(client, state, allow_from=[], require_allowlist=True)

        transport = WeixinTransport(
            client,
            state,
            allow_from={"owner_user@im.wechat"},
            retry_backoff_s=0.01,
        )
        self.server.updates_queue.append(
            (
                200,
                {
                    "ret": 0,
                    "get_updates_buf": "buf-next",
                    "sync_buf": "sync-next",
                    "msgs": [
                        {
                            "message_type": MSG_TYPE_OUTBOUND_ECHO,
                            "from_user_id": "owner_user@im.wechat",
                            "context_token": "echo-ctx-ignored",
                            "item_list": [{"type": ITEM_TEXT, "text_item": {"text": "bot own echo"}}],
                        },
                        {
                            "message_type": MSG_TYPE_INBOUND,
                            "from_user_id": "stranger_user@im.wechat",
                            "context_token": "stranger-ctx-must-not-save",
                            "item_list": [
                                {"type": ITEM_TEXT, "text_item": {"text": "intruder"}},
                                {
                                    "type": ITEM_FILE,
                                    "file_item": {
                                        "file_name": "trap.bin",
                                        "media": {"encrypt_query_param": "p1", "aes_key": "aaaa"},
                                    },
                                },
                            ],
                        },
                        {
                            "message_type": MSG_TYPE_INBOUND,
                            "from_user_id": "owner_user@im.wechat",
                            "context_token": "owner-ctx-fresh",
                            "item_list": [{"type": ITEM_TEXT, "text_item": {"text": "查看当前会话"}}],
                        },
                    ],
                },
            )
        )

        msgs = transport.poll_once()
        self.assertEqual(len(msgs), 1)
        self.assertEqual(msgs[0].sender_id, "owner_user@im.wechat")
        self.assertEqual(msgs[0].text, "查看当前会话")
        self.assertEqual(state.get_cursor(), ("buf-next", "sync-next"))
        self.assertEqual(state.get_context("owner_user@im.wechat"), "owner-ctx-fresh")
        self.assertIsNone(state.get_context("stranger_user@im.wechat"))

        # Verify protocol headers & base_info sent to iLink
        req_rec = self.server.requests[0]
        self.assertEqual(req_rec["headers"].get("authorizationtype"), "ilink_bot_token")
        self.assertTrue(req_rec["headers"].get("x-wechat-uin"))
        self.assertEqual(req_rec["json"]["base_info"]["channel_version"], CHANNEL_VERSION)

    def test_token_expired_relogin_and_prepare_failed_single_retry(self) -> None:
        state = WeixinStateStore(self.state_dir)
        client = ILinkClient("expired-tok", base_url=self.server.base_url)
        relogin_calls = 0

        def _relogin() -> None:
            nonlocal relogin_calls
            relogin_calls += 1
            client.token = "refreshed-tok"

        transport = WeixinTransport(
            client,
            state,
            allow_from={"owner_user@im.wechat"},
            retry_backoff_s=0.01,
            relogin_fn=_relogin,
        )

        # 1) errcode=-14 triggers relogin_fn once and succeeds on retry
        self.server.updates_queue.append((200, {"errcode": -14, "errmsg": "token expired"}))
        self.server.updates_queue.append((200, {"ret": 0, "get_updates_buf": "c2", "msgs": []}))
        self.assertEqual(transport.poll_once(), [])
        self.assertEqual(relogin_calls, 1)
        self.assertEqual(client.token, "refreshed-tok")

        # 2) ret=-2 ('prepare failed') retries once calmly WITHOUT calling relogin_fn
        self.server.send_queue.append((200, {"ret": -2, "errmsg": "prepare failed"}))
        self.server.send_queue.append((200, {"ret": 0, "msgid": "m-ok"}))
        inbound_stub = transport.poll_once()  # empty queue returns []
        self.assertEqual(inbound_stub, [])
        state.remember_context("owner_user@im.wechat", "ctx-ok")
        self.assertTrue(transport.push("测试防刷屏单次重试"))
        self.assertEqual(relogin_calls, 1)

    def test_outbox_drain_respects_daily_push_budget_and_context_ttl(self) -> None:
        state = WeixinStateStore(self.state_dir)
        client = ILinkClient("tok-push", base_url=self.server.base_url)
        transport = WeixinTransport(
            client,
            state,
            allow_from={"owner_user@im.wechat"},
            push_budget=2,
            context_ttl_s=3600.0,
            retry_backoff_s=0.01,
        )

        f1 = state.enqueue_outbox("通知 1")
        f2 = state.enqueue_outbox("通知 2")
        f3 = state.enqueue_outbox("通知 3（超出当日预算，应保留）")

        # Without fresh context_token, drain_outbox delivers 0 and leaves files intact
        state.remember_context("owner_user@im.wechat", "stale-ctx", ts=100.0)
        self.assertEqual(transport.drain_outbox(now_ts=10_000.0), 0)
        self.assertTrue(f1.is_file())

        # Refresh context_token -> delivers 2 (matching push_budget=2), leaves 3rd queued
        state.remember_context("owner_user@im.wechat", "fresh-ctx", ts=10_000.0)
        self.assertEqual(transport.drain_outbox(now_ts=10_100.0), 2)
        self.assertFalse(f1.is_file())
        self.assertFalse(f2.is_file())
        self.assertTrue(f3.is_file())
        self.assertEqual(state.push_count_today(), 2)

        # HTTP 200 with negative application ret must raise ILinkError, preserve f3, and NOT spend budget
        transport.push_budget = 5
        self.server.send_queue.append((200, {"ret": -5, "errmsg": "rejected_by_upstream"}))
        self.assertEqual(transport.drain_outbox(now_ts=10_100.0), 0)
        self.assertTrue(f3.is_file())
        self.assertEqual(state.push_count_today(), 2)

    def test_outbox_partial_bubble_resume_and_failed_quarantine(self) -> None:
        state = WeixinStateStore(self.state_dir)
        client = ILinkClient("tok-partial", base_url=self.server.base_url)
        transport = WeixinTransport(
            client,
            state,
            allow_from={"owner_user@im.wechat"},
            max_msg_chars=200,
            push_budget=10,
            max_outbox_failures=3,
            context_ttl_s=3600.0,
            retry_backoff_s=0.01,
        )
        state.remember_context("owner_user@im.wechat", "fresh-ctx", ts=10_000.0)

        # 1) Two-bubble message where Bubble 1 succeeds and Bubble 2 fails must NOT resend Bubble 1
        long_text = ("第一段气泡内容 " * 18).strip() + "\n\n" + ("第二段气泡内容 " * 18).strip()
        f_long = state.enqueue_outbox(long_text)
        self.server.send_queue.append((200, {"ret": 0, "msgid": "b1-ok"}))
        self.server.send_queue.append((200, {"ret": -5, "errmsg": "b2-temp-reject"}))
        self.assertEqual(transport.drain_outbox(now_ts=10_100.0), 0)
        self.assertTrue(f_long.is_file())
        saved = json.loads(f_long.read_text(encoding="utf-8"))
        self.assertEqual(len(saved["bubbles"]), 1)
        self.assertEqual(saved["failures"], 1)

        # Retry succeeds by sending ONLY the remaining 2nd bubble
        self.server.send_queue.append((200, {"ret": 0, "msgid": "b2-ok"}))
        self.assertEqual(transport.drain_outbox(now_ts=10_100.0), 1)
        self.assertFalse(f_long.is_file())
        send_texts = [
            r["json"]["msg"]["item_list"][0]["text_item"]["text"]
            for r in self.server.requests
            if r["path"] == "/ilink/bot/sendmessage"
        ]
        # Total 3 send attempts: b1 (ok), b2 (failed), b2 (ok) — b1 was never duplicated
        self.assertEqual(len(send_texts), 3)
        self.assertEqual(send_texts[1], send_texts[2])
        self.assertNotEqual(send_texts[0], send_texts[1])

        # 2) Permanently failing head item is quarantined to outbox/.failed/ after 3 failures, unblocking next item
        f_bad = state.enqueue_outbox("永久失败消息")
        f_good = state.enqueue_outbox("后续正常消息")
        self.server.send_queue.append((200, {"ret": -5, "errmsg": "perm-1"}))
        self.assertEqual(transport.drain_outbox(now_ts=10_100.0), 0)
        self.server.send_queue.append((200, {"ret": -5, "errmsg": "perm-2"}))
        self.assertEqual(transport.drain_outbox(now_ts=10_100.0), 0)
        # 3rd failure quarantines f_bad and immediately delivers f_good in the same drain
        self.server.send_queue.append((200, {"ret": -5, "errmsg": "perm-3"}))
        self.server.send_queue.append((200, {"ret": 0, "msgid": "good-ok"}))
        self.assertEqual(transport.drain_outbox(now_ts=10_100.0), 1)
        self.assertFalse(f_bad.is_file())
        self.assertFalse(f_good.is_file())
        quarantined = self.state_dir / "outbox" / ".failed" / f_bad.name
        self.assertTrue(quarantined.is_file())
        q_data = json.loads(quarantined.read_text(encoding="utf-8"))
        self.assertEqual(q_data["failures"], 3)
        self.assertIn("perm-3", q_data["last_error"])

        # 3) Disallowed recipient at head of outbox is quarantined immediately without blocking valid recipient behind it
        f_old_user = state.enqueue_outbox("旧白名单用户通知", to_user_id="removed_old@im.wechat")
        f_valid_user = state.enqueue_outbox("新白名单用户通知", to_user_id="owner_user@im.wechat")
        self.server.send_queue.append((200, {"ret": 0, "msgid": "valid-ok"}))
        self.assertEqual(transport.drain_outbox(now_ts=10_100.0), 1)
        self.assertFalse(f_old_user.is_file())
        self.assertFalse(f_valid_user.is_file())
        q_old = self.state_dir / "outbox" / ".failed" / f_old_user.name
        self.assertTrue(q_old.is_file())
        self.assertEqual(json.loads(q_old.read_text(encoding="utf-8"))["last_error"], "recipient_not_allowed")

    def test_cdn_domain_validation_no_redirect_and_encrypted_file_roundtrip(self) -> None:
        # Strict domain & HTTPS validation
        ok_url = build_weixin_cdn_url({"encrypt_query_param": "abc"}, "download")
        self.assertTrue(ok_url.startswith("https://novac2c.cdn.weixin.qq.com/c2c/download?"))
        with self.assertRaises(ValueError):
            build_weixin_cdn_url({"full_url": "http://novac2c.cdn.weixin.qq.com/c2c/download?x=1"}, "download")
        with self.assertRaises(ValueError):
            build_weixin_cdn_url({"full_url": "https://evil.example.com/c2c/download?x=1"}, "download")

        # Path traversal filename sanitization
        self.assertEqual(safe_filename("../../.ssh/authorized_keys"), "authorized_keys")

        client = ILinkClient("tok-media", base_url=self.server.base_url)
        inbox_dir = self.state_dir / "inbox"
        media = WeixinMediaTransfer(
            client,
            inbox_dir,
            max_bytes=2048,
            cdn_base=f"{self.server.base_url}/c2c",
            allow_test_http_host="127.0.0.1",
        )

        # Prepare encrypted inbound file on mock CDN
        raw_doc = "Wagtail 微信加密文件传输测试\nLine 2\n".encode("utf-8")
        aes_key = os.urandom(16)
        self.server.cdn_blobs["enc-param-1"] = aes128_ecb_pkcs7(raw_doc, aes_key, encrypt=True, force_stdlib=True)
        file_item = {
            "file_name": "../report_测试.txt",
            "len": str(len(raw_doc)),
            "media": {
                "encrypt_query_param": "enc-param-1",
                "aes_key": base64.b64encode(aes_key).decode("ascii"),
            },
        }

        # 302 redirect on CDN must be rejected
        self.server.redirect_on_download = True
        with self.assertRaises(urllib.error.HTTPError) as redir_ctx:
            media.download(file_item)
        redir_ctx.exception.close()
        self.server.redirect_on_download = False

        # Oversize file must be rejected before writing inbox
        oversize_item = {**file_item, "len": "99999"}
        with self.assertRaises(ValueError):
            media.download(oversize_item)

        # Valid download decrypts accurately to 0o600 file in inbox
        rec = media.download(file_item)
        self.assertEqual(rec.name, "report_测试.txt")
        self.assertEqual(rec.path.read_bytes(), raw_doc)
        self.assertEqual(rec.sha256, hashlib.sha256(raw_doc).hexdigest())
        self.assertEqual(stat.S_IMODE(rec.path.stat().st_mode), 0o600)

        # Outbound send_file encrypts, uploads to CDN, and sends decryptable file_item
        outbound_path = pathlib.Path(self.tmp.name) / "outbound.md"
        outbound_bytes = b"# Outbound Encrypted Payload\n1234567890\n"
        outbound_path.write_bytes(outbound_bytes)
        media.send_file("owner_user@im.wechat", "ctx-media", outbound_path)

        send_reqs = [r for r in self.server.requests if r["path"] == "/ilink/bot/sendmessage"]
        self.assertEqual(len(send_reqs), 1)
        sent_item = send_reqs[0]["json"]["msg"]["item_list"][0]["file_item"]
        dl_param = sent_item["media"]["encrypt_query_param"]
        uploaded_cipher = self.server.uploaded_blobs[dl_param]
        sent_key = decode_weixin_aes_key(sent_item["media"]["aes_key"])
        self.assertEqual(aes128_ecb_pkcs7(uploaded_cipher, sent_key, encrypt=False, force_stdlib=True), outbound_bytes)

    def test_remote_brain_http_backend_and_cli(self) -> None:
        # Must reject plaintext HTTP to non-loopback hosts
        with self.assertRaises(ValueError):
            RemoteBrainHTTPBackend("http://remote-brain.example.com", "brain-secret-token")

        brain_tok = "BRAIN-BEARER-SECRET-777"
        backend = RemoteBrainHTTPBackend(self.server.base_url, brain_tok)
        state = WeixinStateStore(self.state_dir)
        client = ILinkClient("tok-cli", base_url=self.server.base_url)
        transport = WeixinTransport(client, state, allow_from={"owner_user@im.wechat"})
        self.server.updates_queue.append(
            (
                200,
                {
                    "ret": 0,
                    "msgs": [
                        {
                            "message_type": MSG_TYPE_INBOUND,
                            "from_user_id": "owner_user@im.wechat",
                            "context_token": "ctx-1",
                            "item_list": [{"type": ITEM_TEXT, "text_item": {"text": "汇报今日日程"}}],
                        }
                    ],
                },
            )
        )
        msg = transport.poll_once()[0]
        reply = backend.handle_inbound(msg)
        self.assertEqual(reply, "收到：已同步至中央 Brain")

        # Verify token redaction when remote brain returns 500 leaking token
        self.server.brain_status = 500
        self.server.brain_reply = f"upstream auth trace {brain_tok}"
        with self.assertRaises(RuntimeError) as ctx:
            backend.handle_inbound(msg)
        self.assertNotIn(brain_tok, str(ctx.exception))
        self.assertIn("<REDACTED>", str(ctx.exception))

        # Verify CLI --enqueue-outbox and --check --online-probe
        self.token_file.write_text(
            json.dumps({"bot_token": "tok-cli", "baseurl": self.server.base_url, "first_login": "2026-12-09"}),
            encoding="utf-8",
        )
        os.chmod(self.token_file, 0o600)
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc1 = weixin_cli_main(
                ["--token-file", str(self.token_file), "--state-dir", str(self.state_dir), "--enqueue-outbox", "CLI 入队消息"]
            )
        self.assertEqual(rc1, 0)
        self.assertIn("queued_file", buf.getvalue())

        self.server.updates_queue.append((200, {"ret": 0, "msgs": []}))
        buf2 = io.StringIO()
        with redirect_stdout(buf2):
            rc2 = weixin_cli_main(
                ["--token-file", str(self.token_file), "--state-dir", str(self.state_dir), "--check", "--online-probe"]
            )
        self.assertEqual(rc2, 0)
        probe_out = json.loads(buf2.getvalue())
        self.assertTrue(probe_out["ok"])
        self.assertEqual(probe_out["probe"], "responded")


if __name__ == "__main__":
    unittest.main()
