"""Tests for PR-3.3C: TG/Weixin bidirectional media, voice ASR, and SSRF-safe web_fetch/web_search."""

from __future__ import annotations

import base64
import http.server
import json
import pathlib
import socket
import struct
import tempfile
import threading
import unittest
import zlib

from wagtail.brain.engine import WagtailBrain
from wagtail.brain.tool_packs import route_initial_tool_packs
from wagtail.telegram_bot import WagtailTelegramBot
from wagtail.tg_api import TelegramAPI
from wagtail.web_tools import (
    transcribe_audio_file,
    validate_public_http_url,
    web_fetch,
    web_search,
)
from wagtail.weixin_channel_api import ChannelBridgeServer, WeixinChannelBridgeHandler, WeixinOutboxRelay, make_brain_turn_handler
from wagtail.weixin_daemon import WeixinDaemon
from wagtail.weixin_transport import (
    ITEM_FILE,
    ITEM_IMAGE,
    ITEM_VOICE,
    RemoteBrainHTTPBackend,
    WeixinInboundMsg,
    WeixinMediaTransfer,
    WeixinStateStore,
    WeixinTransport,
    aes128_ecb_pkcs7,
    extract_media_items,
)


def _tiny_png() -> bytes:
    w, h = 2, 2
    raw = b"".join(b"\x00" + b"\x00\xff\x00" * w for _ in range(h))

    def _chunk(tag: bytes, data: bytes) -> bytes:
        return struct.pack(">I", len(data)) + tag + data + struct.pack(">I", zlib.crc32(tag + data) & 0xFFFFFFFF)

    return (
        b"\x89PNG\r\n\x1a\n"
        + _chunk(b"IHDR", struct.pack(">IIBBBBB", w, h, 8, 2, 0, 0, 0))
        + _chunk(b"IDAT", zlib.compress(raw))
        + _chunk(b"IEND", b"")
    )


class _StubHub:
    def list_workers(self) -> list[dict]:
        return []


class TestWebToolsAndASR(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.root = pathlib.Path(self._tmp.name)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_ssrf_guard_blocks_private_loopback_tailscale_and_redirects(self) -> None:
        for bad in (
            "http://127.0.0.1:18781/mcp",
            "http://localhost:3425/v1/models",
            "http://10.0.0.5/secret",
            "http://169.254.169.254/latest/meta-data/",
            "http://100.93.211.71:8080/",
            "file:///etc/passwd",
        ):
            with self.assertRaises(ValueError, msg=f"expected block for {bad}"):
                validate_public_http_url(bad)

        # Redirect to loopback must be blocked on hop 2
        class _RedirHandler(http.server.BaseHTTPRequestHandler):
            def log_message(self, fmt: str, *args) -> None:
                return

            def do_GET(self) -> None:  # noqa: N802
                if self.path == "/redir":
                    self.send_response(302)
                    self.send_header("Location", "http://127.0.0.1:18781/secret")
                    self.end_headers()
                    return
                body = b"<html><head><title>Test Page</title><script>evil()</script></head><body><h1>Hello</h1><p>World</p></body></html>"
                self.send_response(200)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _RedirHandler)
        port = srv.server_address[1]
        t = threading.Thread(target=srv.serve_forever, daemon=True)
        t.start()
        try:
            # Pretend example.test resolves to public IP 93.184.216.34 during SSRF check,
            # while routing HTTP via custom resolver/local server
            fake_public_resolver = lambda h, p: (
                [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("93.184.216.34", p))]
                if h == "example.test"
                else [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("127.0.0.1", p))]
            )
            # 1. Direct loopback fetch is rejected even without hitting network
            with self.assertRaises(ValueError):
                web_fetch(f"http://127.0.0.1:{port}/ok")

            # 2. Simulate redirect hop to 127.0.0.1 using a local opener mapping example.test -> 127.0.0.1
            class _FakeResp:
                def __init__(self, status: int, headers: dict, body: bytes):
                    self.status = status
                    self.headers = headers
                    self._body = body

                def read(self, n: int = -1) -> bytes:
                    return self._body[:n] if n > 0 else self._body

                def __enter__(self):
                    return self

                def __exit__(self, *_a):
                    return False

            class _FakeOpener:
                def open(self, req, timeout=10.0):
                    if req.full_url.endswith("/ok"):
                        return _FakeResp(
                            200,
                            {"Content-Type": "text/html"},
                            b"<html><head><title>Doc</title><script>x=1</script></head><body><p>Clean body</p></body></html>",
                        )
                    import urllib.error

                    raise urllib.error.HTTPError(
                        req.full_url,
                        302,
                        "Found",
                        {"Location": "http://127.0.0.1:18781/admin"},
                        None,
                    )

            ok = web_fetch("https://example.test/ok", opener=_FakeOpener(), resolver=fake_public_resolver)
            self.assertTrue(ok["ok"])
            self.assertEqual(ok["title"], "Doc")
            self.assertEqual(ok["text"], "Clean body")
            self.assertNotIn("x=1", ok["text"])

            with self.assertRaises(ValueError):
                web_fetch("https://example.test/redir", opener=_FakeOpener(), resolver=fake_public_resolver)
        finally:
            srv.shutdown()
            srv.server_close()

    def test_web_search_searxng_and_tool_pack_routing(self) -> None:
        class _SearchHandler(http.server.BaseHTTPRequestHandler):
            def log_message(self, fmt: str, *args) -> None:
                return

            def do_GET(self) -> None:  # noqa: N802
                payload = json.dumps(
                    {
                        "results": [
                            {"title": "Wagtail Docs", "url": "https://example.com/wagtail", "content": "Personal agent"}
                        ]
                    }
                ).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)

        srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _SearchHandler)
        port = srv.server_address[1]
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        try:
            res = web_search("wagtail", search_url=f"http://127.0.0.1:{port}/search")
            self.assertTrue(res["ok"])
            self.assertEqual(res["provider"], "searxng")
            self.assertEqual(res["results"][0]["url"], "https://example.com/wagtail")
            self.assertIn("web", route_initial_tool_packs("帮我搜一下 https://example.com/wagtail"))
        finally:
            srv.shutdown()
            srv.server_close()

    def test_transcribe_audio_file_multipart(self) -> None:
        audio = self.root / "clip.ogg"
        audio.write_bytes(b"OggS-fake-voice-data")
        self.assertIsNone(transcribe_audio_file(audio, asr_url=""))

        received: list[bytes] = []

        class _ASRHandler(http.server.BaseHTTPRequestHandler):
            def log_message(self, fmt: str, *args) -> None:
                return

            def do_POST(self) -> None:  # noqa: N802
                n = int(self.headers.get("Content-Length") or 0)
                received.append(self.rfile.read(n))
                body = json.dumps({"text": "明天上午十点开组会"}, ensure_ascii=False).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _ASRHandler)
        port = srv.server_address[1]
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        try:
            text = transcribe_audio_file(audio, asr_url=f"http://127.0.0.1:{port}/v1/audio/transcriptions")
            self.assertEqual(text, "明天上午十点开组会")
            self.assertTrue(received and b"OggS-fake-voice-data" in received[0])
        finally:
            srv.shutdown()
            srv.server_close()

    def test_transcribe_audio_file_primary_failure_falls_back_to_secondary(self) -> None:
        audio = self.root / "clip_fb.ogg"
        audio.write_bytes(b"OggS-fallback-voice")
        seen_auth: list[str] = []

        class _Primary502Handler(http.server.BaseHTTPRequestHandler):
            def log_message(self, fmt: str, *args) -> None:
                return

            def do_POST(self) -> None:  # noqa: N802
                n = int(self.headers.get("Content-Length") or 0)
                if n:
                    self.rfile.read(n)
                self.send_response(502)
                self.end_headers()

        class _FallbackOKHandler(http.server.BaseHTTPRequestHandler):
            def log_message(self, fmt: str, *args) -> None:
                return

            def do_POST(self) -> None:  # noqa: N802
                n = int(self.headers.get("Content-Length") or 0)
                if n:
                    self.rfile.read(n)
                seen_auth.append(str(self.headers.get("Authorization") or ""))
                body = json.dumps({"text": "云端备路转写成功"}, ensure_ascii=False).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        srv_bad = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _Primary502Handler)
        srv_ok = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _FallbackOKHandler)
        threading.Thread(target=srv_bad.serve_forever, daemon=True).start()
        threading.Thread(target=srv_ok.serve_forever, daemon=True).start()
        try:
            text = transcribe_audio_file(
                audio,
                asr_url=f"http://127.0.0.1:{srv_bad.server_address[1]}/v1/audio/transcriptions",
                api_key="primary-key",
                fallback_asr_url=f"http://127.0.0.1:{srv_ok.server_address[1]}/v1/audio/transcriptions",
                fallback_api_key="fallback-key",
                timeout_s=3.0,
            )
            self.assertEqual(text, "云端备路转写成功")
            self.assertEqual(seen_auth, ["Bearer fallback-key"])
        finally:
            srv_bad.shutdown()
            srv_bad.server_close()
            srv_ok.shutdown()
            srv_ok.server_close()


class TestTelegramAndWeixinBidirectionalMediaVoice(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.root = pathlib.Path(self._tmp.name)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_telegram_inbound_photo_document_voice_and_outbound_multipart(self) -> None:
        png = _tiny_png()
        uploaded: list[tuple[str, bytes]] = []

        class _TGHandler(http.server.BaseHTTPRequestHandler):
            def log_message(self, fmt: str, *args) -> None:
                return

            def do_POST(self) -> None:  # noqa: N802
                n = int(self.headers.get("Content-Length") or 0)
                body = self.rfile.read(n)
                uploaded.append((self.path, body))
                if self.path.endswith("/getFile"):
                    req_obj = json.loads(body.decode("utf-8"))
                    fid = req_obj["file_id"]
                    fp = {"fid-photo": "photos/p1.png", "fid-voice": "voice/v1.ogg", "fid-doc": "docs/r.txt"}[fid]
                    resp = {"ok": True, "result": {"file_id": fid, "file_path": fp}}
                else:
                    resp = {"ok": True, "result": {"message_id": len(uploaded)}}
                raw = json.dumps(resp).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

            def do_GET(self) -> None:  # noqa: N802
                if self.path.endswith("p1.png"):
                    data = png
                elif self.path.endswith("v1.ogg"):
                    data = b"OggS-voice"
                else:
                    data = b"report-body"
                self.send_response(200)
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

        srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _TGHandler)
        port = srv.server_address[1]
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        try:
            api = TelegramAPI("12345:TEST_TOKEN", api_base=f"http://127.0.0.1:{port}")
            seen_msgs: list[list[dict]] = []

            def _fake_chat(msgs, tools=None, **_kw):
                seen_msgs.append(msgs)
                return {"role": "assistant", "content": "已收到并处理。"}

            brain = WagtailBrain(_StubHub(), self.root / "tg-brain", chat_fn=_fake_chat)
            bot = WagtailTelegramBot(api, brain, allowed_user_ids={1001}, enable_watcher=False)
            bot.asr_fn = lambda _p: "帮我检查一下集群状态"

            # 1. Inbound photo with caption
            ok_photo = bot.handle_update(
                {
                    "update_id": 1,
                    "message": {
                        "from": {"id": 1001},
                        "chat": {"id": 1001, "type": "private"},
                        "caption": "看看这张图",
                        "photo": [{"file_id": "fid-photo", "file_size": len(png), "width": 2}],
                    },
                }
            )
            self.assertTrue(ok_photo)
            user_content = seen_msgs[-1][-1]["content"]
            self.assertIsInstance(user_content, list)
            self.assertEqual(user_content[1]["type"], "image_url")
            self.assertTrue(user_content[1]["image_url"]["url"].startswith("data:image/png;base64,"))

            # 2. Inbound voice -> ASR transcript
            ok_voice = bot.handle_update(
                {
                    "update_id": 2,
                    "message": {
                        "from": {"id": 1001},
                        "chat": {"id": 1001, "type": "private"},
                        "voice": {"file_id": "fid-voice", "file_size": 10},
                    },
                }
            )
            self.assertTrue(ok_voice)
            self.assertIn("[语音转写] 帮我检查一下集群状态", str(seen_msgs[-1][-1]["content"]))

            # 3. Outbound send_media (photo & document)
            img_file = self.root / "out.png"
            img_file.write_bytes(png)
            doc_file = self.root / "out.txt"
            doc_file.write_text("hello report", encoding="utf-8")
            bot.send_media(1001, img_file, caption="截图")
            bot.send_media(1001, doc_file, caption="报告")
            paths = [p for p, _ in uploaded]
            self.assertTrue(any(p.endswith("/sendPhoto") for p in paths))
            self.assertTrue(any(p.endswith("/sendDocument") for p in paths))
            brain.close()
        finally:
            srv.shutdown()
            srv.server_close()

    def test_weixin_voice_asr_and_outbox_bidirectional_file_and_image_delivery(self) -> None:
        aes_key = b"fedcba9876543210"
        voice_plain = b"SILK-AUDIO-BYTES"
        enc_voice = aes128_ecb_pkcs7(voice_plain, aes_key, encrypt=True)
        uploaded_blobs: list[bytes] = []

        class _CDN(http.server.BaseHTTPRequestHandler):
            def log_message(self, fmt: str, *args) -> None:
                return

            def do_GET(self) -> None:  # noqa: N802
                self.send_response(200)
                self.send_header("Content-Length", str(len(enc_voice)))
                self.end_headers()
                self.wfile.write(enc_voice)

            def do_POST(self) -> None:  # noqa: N802
                n = int(self.headers.get("Content-Length") or 0)
                uploaded_blobs.append(self.rfile.read(n))
                self.send_response(200)
                self.send_header("x-encrypted-param", "cdn-dl-123")
                self.send_header("Content-Length", "0")
                self.end_headers()

        cdn = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _CDN)
        cdn_base = f"http://127.0.0.1:{cdn.server_address[1]}"
        threading.Thread(target=cdn.serve_forever, daemon=True).start()

        class _StubWXClient:
            def __init__(self) -> None:
                self.texts: list[str] = []
                self.items: list[dict] = []

            def send_text(self, _u, _c, text):
                self.texts.append(text)
                return {"ret": 0}

            def send_items(self, _u, _c, items):
                self.items.extend(items)
                return {"ret": 0}

            def post(self, _path, _body):
                return 200, {"upload_full_url": f"{cdn_base}/upload"}

        brain = WagtailBrain(_StubHub(), self.root / "wx-brain", chat_fn=lambda _m, **_kw: {"role": "assistant", "content": "好的已记录"})
        token = "wx-voice-tok"
        relay = WeixinOutboxRelay(token, queue_dir=self.root / "wx-relay")
        bridge = ChannelBridgeServer(
            WeixinChannelBridgeHandler(token, make_brain_turn_handler(brain)),
            host="127.0.0.1",
            port=0,
            extra_post_handlers={"/api/v1/channel/outbox/pull": relay.handle_http_pull},
        )
        bridge.start()
        try:
            client = _StubWXClient()
            state = WeixinStateStore(self.root / "wx-state")
            state.remember_context("owner@im.wechat", "ctx-v1")
            transport = WeixinTransport(client, state, allow_from={"owner@im.wechat"}, default_to="owner@im.wechat")
            transport.media = WeixinMediaTransfer(
                client,
                self.root / "wx-state" / "inbox",
                cdn_base=cdn_base,
                allow_test_http_host="127.0.0.1",
            )
            daemon = WeixinDaemon(
                transport,
                RemoteBrainHTTPBackend(bridge.base_url, token),
                asr_fn=lambda _p: "记一下明天交周报",
            )

            # 1. Inbound voice item -> decrypted -> ASR transcript -> Brain reply
            b64_hex = base64.b64encode(aes_key.hex().encode("ascii")).decode("ascii")
            raw_voice_msg = {
                "item_list": [
                    {
                        "type": ITEM_VOICE,
                        "voice_item": {"media": {"full_url": f"{cdn_base}/download", "aes_key": b64_hex}},
                    }
                ]
            }
            extracted = extract_media_items(raw_voice_msg)
            self.assertEqual(len(extracted), 1)
            self.assertEqual(extracted[0]["media_kind"], "voice")
            daemon._process_single_turn(
                WeixinInboundMsg(sender_id="owner@im.wechat", text="", context_token="ctx-v1", media_items=extracted)
            )
            self.assertTrue(any("好的已记录" in t for t in client.texts))

            # 2. Central relay enqueues outbound image + file -> edge pulls -> drain_outbox sends text + image + file
            out_img = self.root / "chart.png"
            out_img.write_bytes(_tiny_png())
            out_pdf = self.root / "summary.txt"
            out_pdf.write_text("summary content", encoding="utf-8")
            relay.enqueue("这是刚生成的图和文件", image_path=str(out_img), file_path=str(out_pdf))
            # Handoff v1 stages the caption and both attachments before
            # acknowledging; the first poll must not expose a runnable item.
            self.assertEqual(daemon._pull_central_outbox(), 0)
            self.assertEqual(relay.pending_count(), 1)
            self.assertEqual(transport.drain_outbox(), 0)
            self.assertEqual(daemon._pull_central_outbox(), 1)
            self.assertEqual(relay.pending_count(), 0)
            self.assertEqual(transport.drain_outbox(), 1)

            sent_types = [it["type"] for it in client.items]
            self.assertIn(ITEM_IMAGE, sent_types)
            self.assertIn(ITEM_FILE, sent_types)
            self.assertEqual(len(uploaded_blobs), 2)
        finally:
            bridge.close()
            brain.close()
            cdn.shutdown()
            cdn.server_close()

    def test_p1_regressions_outbox_media_retry_and_dns_rebinding_pinning(self) -> None:
        from unittest import mock
        from wagtail.weixin_transport import ILinkError

        # 1. Media outbox retry preserves unsent media without resending already-sent parts,
        #    and missing media file triggers failure/quarantine instead of silent success.
        out_img = self.root / "retry.png"
        out_img.write_bytes(_tiny_png())
        out_doc = self.root / "retry.txt"
        out_doc.write_text("doc", encoding="utf-8")

        class _FlakyClient:
            def __init__(self) -> None:
                self.texts: list[str] = []
                self.media_calls: list[int] = []
                self.fail_file_once = True

            def send_text(self, _u, _c, text):
                self.texts.append(text)
                return {"ret": 0}

            def send_items(self, _u, _c, items):
                t = items[0]["type"]
                if t == ITEM_FILE and self.fail_file_once:
                    self.fail_file_once = False
                    raise ILinkError("transient CDN error")
                self.media_calls.append(t)
                return {"ret": 0}

        state = WeixinStateStore(self.root / "wx-retry-state")
        state.remember_context("owner@im.wechat", "ctx-r1")
        flaky = _FlakyClient()
        transport = WeixinTransport(flaky, state, allow_from={"owner@im.wechat"}, default_to="owner@im.wechat", max_outbox_failures=2)
        transport.media.send_image = lambda u, c, p: flaky.send_items(u, c, [{"type": ITEM_IMAGE}])
        transport.media.send_file = lambda u, c, p: flaky.send_items(u, c, [{"type": ITEM_FILE}])

        state.enqueue_outbox("先发文字再发图和文件", image_path=str(out_img), file_path=str(out_doc))
        # First drain: text + image succeed, file hits transient ILinkError -> item stays queued with ONLY file_path
        self.assertEqual(transport.drain_outbox(), 0)
        self.assertEqual(len(flaky.texts), 1)
        self.assertEqual(flaky.media_calls, [ITEM_IMAGE])
        # Second drain: does NOT resend text or image, retries ONLY the pending file
        self.assertEqual(transport.drain_outbox(), 1)
        self.assertEqual(len(flaky.texts), 1)
        self.assertEqual(flaky.media_calls, [ITEM_IMAGE, ITEM_FILE])

        # Missing local file fails and quarantines after max_outbox_failures instead of reporting delivered
        state.enqueue_outbox("", file_path=str(self.root / "does-not-exist.pdf"))
        self.assertEqual(transport.drain_outbox(), 0)
        self.assertEqual(transport.drain_outbox(), 0)
        failed_files = list((self.root / "wx-retry-state" / "outbox" / ".failed").glob("*.json"))
        self.assertEqual(len(failed_files), 1)
        q_obj = json.loads(failed_files[0].read_text(encoding="utf-8"))
        self.assertIn("does-not-exist.pdf", q_obj.get("file_path", ""))

        # 2. DNS rebinding: even if socket.getaddrinfo flips to 127.0.0.1 on a second call,
        #    web_fetch connects directly to the initially validated pinned public IP.
        connect_targets: list[tuple[str, int]] = []

        def _fake_create_connection(addr, *_a, **_kw):
            connect_targets.append((addr[0], addr[1]))
            raise OSError("stopped before real network")

        calls = {"n": 0}

        def _rebinding_resolver(host: str, port: int):
            calls["n"] += 1
            ip = "93.184.216.34" if calls["n"] == 1 else "127.0.0.1"
            return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", (ip, port))]

        with mock.patch("socket.create_connection", side_effect=_fake_create_connection):
            with self.assertRaises(RuntimeError):
                web_fetch("http://rebind.example:8080/secret", resolver=_rebinding_resolver)
        self.assertEqual(connect_targets, [("93.184.216.34", 8080)])


if __name__ == "__main__":
    unittest.main()
