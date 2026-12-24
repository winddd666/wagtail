"""Tests for Weixin multimodal image flow, expanded commands, and dual-channel outbox relay (PR-3.3A)."""

from __future__ import annotations

import base64
import http.server
import pathlib
import struct
import tempfile
import threading
import unittest
import zlib

from wagtail.brain.engine import WagtailBrain
from wagtail.telegram_bot import WagtailTelegramBot
from wagtail.weixin_channel_api import (
    ChannelBridgeServer,
    ChannelTurnRequest,
    WeixinChannelBridgeHandler,
    WeixinOutboxRelay,
    make_brain_turn_handler,
)
from wagtail.weixin_daemon import WeixinDaemon
from wagtail.weixin_transport import (
    ITEM_IMAGE,
    UPLOAD_MEDIA_IMAGE,
    RemoteBrainHTTPBackend,
    WeixinInboundMsg,
    WeixinMediaTransfer,
    WeixinStateStore,
    WeixinTransport,
    aes128_ecb_pkcs7,
    extract_media_items,
)


def _make_tiny_red_png() -> bytes:
    w, h = 4, 4
    raw = b"".join(b"\x00" + b"\xff\x00\x00" * w for _ in range(h))

    def _chunk(tag: bytes, data: bytes) -> bytes:
        return struct.pack(">I", len(data)) + tag + data + struct.pack(">I", zlib.crc32(tag + data) & 0xFFFFFFFF)

    return (
        b"\x89PNG\r\n\x1a\n"
        + _chunk(b"IHDR", struct.pack(">IIBBBBB", w, h, 8, 2, 0, 0, 0))
        + _chunk(b"IDAT", zlib.compress(raw))
        + _chunk(b"IEND", b"")
    )


class _StubILinkClient:
    def __init__(self, cdn_base: str):
        self.cdn_base = cdn_base
        self.sent_texts: list[tuple[str, str, str]] = []
        self.sent_items_calls: list[tuple[str, str, list[dict]]] = []
        self.upload_requests: list[dict] = []

    def send_text(self, to_user_id: str, context_token: str, text: str) -> dict:
        self.sent_texts.append((to_user_id, context_token, text))
        return {"ret": 0}

    def send_items(self, to_user_id: str, context_token: str, items: list[dict]) -> dict:
        self.sent_items_calls.append((to_user_id, context_token, items))
        return {"ret": 0}

    def post(self, path: str, body: dict) -> tuple[int, dict]:
        self.upload_requests.append(dict(body))
        return 200, {"upload_full_url": f"{self.cdn_base}/upload"}


class _StubTelegramAPI:
    def __init__(self) -> None:
        self.sent_messages: list[tuple[int, str]] = []

    def send_message(self, chat_id: int, text: str, **_kw) -> dict:
        self.sent_messages.append((chat_id, text))
        return {"ok": True, "result": {"message_id": len(self.sent_messages)}}


class _StubHub:
    def list_workers(self) -> list[dict]:
        return [{"worker_id": "laptop-arch", "online": True}]


class TestWeixinMultimodalAndExpansion(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.root = pathlib.Path(self._tmp.name)
        self.png_bytes = _make_tiny_red_png()
        self.aes_key = b"0123456789abcdef"
        self.enc_png = aes128_ecb_pkcs7(self.png_bytes, self.aes_key, encrypt=True)
        self.uploaded_blobs: list[bytes] = []

        outer = self

        class _CDNHandler(http.server.BaseHTTPRequestHandler):
            def log_message(self, fmt: str, *args) -> None:
                return

            def do_GET(self) -> None:  # noqa: N802
                self.send_response(200)
                self.send_header("Content-Length", str(len(outer.enc_png)))
                self.end_headers()
                self.wfile.write(outer.enc_png)

            def do_POST(self) -> None:  # noqa: N802
                length = int(self.headers.get("Content-Length") or 0)
                outer.uploaded_blobs.append(self.rfile.read(length))
                self.send_response(200)
                self.send_header("x-encrypted-param", "dl-param-xyz")
                self.send_header("Content-Length", "0")
                self.end_headers()

        self._cdn = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _CDNHandler)
        self._cdn_port = self._cdn.server_address[1]
        self._cdn_base = f"http://127.0.0.1:{self._cdn_port}"
        self._cdn_thread = threading.Thread(target=self._cdn.serve_forever, daemon=True)
        self._cdn_thread.start()

    def tearDown(self) -> None:
        self._cdn.shutdown()
        self._cdn.server_close()
        self._tmp.cleanup()

    def test_inbound_image_extraction_download_and_outbound_send_image(self) -> None:
        b64_hex = base64.b64encode(self.aes_key.hex().encode("ascii")).decode("ascii")
        raw_msg = {
            "from_user_id": "owner@im.wechat",
            "message_type": 1,
            "context_token": "ctx-1",
            "item_list": [
                {
                    "type": ITEM_IMAGE,
                    "image_item": {
                        "media": {
                            "full_url": f"{self._cdn_base}/download",
                            "aes_key": b64_hex,
                        },
                        "mid_size": len(self.enc_png),
                    },
                }
            ],
        }
        items = extract_media_items(raw_msg)
        self.assertEqual(len(items), 1)
        self.assertEqual(items[0]["media_kind"], "image")

        client = _StubILinkClient(self._cdn_base)
        media = WeixinMediaTransfer(
            client,
            self.root / "inbox",
            cdn_base=self._cdn_base,
            allow_test_http_host="127.0.0.1",
        )
        rec = media.download(items[0])
        self.assertEqual(rec.media_kind, "image")
        self.assertEqual(rec.mime_type, "image/png")
        self.assertTrue(rec.name.endswith(".png"))
        self.assertEqual(rec.path.read_bytes(), self.png_bytes)

        # Outbound send_image encrypts, uploads with UPLOAD_MEDIA_IMAGE=1, and sends ITEM_IMAGE=2
        media.send_image("owner@im.wechat", "ctx-1", rec.path)
        self.assertEqual(len(client.upload_requests), 1)
        self.assertEqual(client.upload_requests[0]["media_type"], UPLOAD_MEDIA_IMAGE)
        self.assertEqual(len(self.uploaded_blobs), 1)
        self.assertEqual(len(client.sent_items_calls), 1)
        sent_item = client.sent_items_calls[0][2][0]
        self.assertEqual(sent_item["type"], ITEM_IMAGE)
        self.assertEqual(sent_item["image_item"]["media"]["encrypt_query_param"], "dl-param-xyz")

    def test_end_to_end_multimodal_weixin_turn_to_brain_and_no_base64_in_history(self) -> None:
        captured_messages: list[list[dict]] = []

        def _fake_chat(msgs: list[dict], tools=None, **_kw):
            captured_messages.append(msgs)
            return {"role": "assistant", "content": "这是一张纯红色方块图片。"}

        brain = WagtailBrain(
            _StubHub(),
            self.root / "brain",
            chat_fn=_fake_chat,
        )
        token = "bridge-secret-123"
        relay = WeixinOutboxRelay(token)
        bridge = ChannelBridgeServer(
            WeixinChannelBridgeHandler(token, make_brain_turn_handler(brain)),
            host="127.0.0.1",
            port=0,
            extra_post_handlers={"/api/v1/channel/outbox/pull": relay.handle_http_pull},
        )
        bridge.start()
        try:
            wx_client = _StubILinkClient(self._cdn_base)
            wx_state = WeixinStateStore(self.root / "wx-state")
            wx_state.remember_context("owner@im.wechat", "ctx-9")
            transport = WeixinTransport(
                wx_client,
                wx_state,
                allow_from={"owner@im.wechat"},
                default_to="owner@im.wechat",
            )
            transport.media = WeixinMediaTransfer(
                wx_client,
                self.root / "wx-state" / "inbox",
                cdn_base=self._cdn_base,
                allow_test_http_host="127.0.0.1",
            )
            backend = RemoteBrainHTTPBackend(bridge.base_url, token)
            daemon = WeixinDaemon(transport, backend)

            b64_hex = base64.b64encode(self.aes_key.hex().encode("ascii")).decode("ascii")
            inbound = WeixinInboundMsg(
                sender_id="owner@im.wechat",
                text="这张图是什么颜色？",
                context_token="ctx-9",
                media_items=[
                    {
                        "media_kind": "image",
                        "media": {"full_url": f"{self._cdn_base}/download", "aes_key": b64_hex},
                    }
                ],
            )
            daemon._process_single_turn(inbound)

            # Model received OpenAI multimodal content blocks with image_url data URI
            self.assertEqual(len(captured_messages), 1)
            user_msg = captured_messages[0][-1]
            self.assertEqual(user_msg["role"], "user")
            self.assertIsInstance(user_msg["content"], list)
            self.assertEqual(user_msg["content"][0]["type"], "text")
            self.assertEqual(user_msg["content"][1]["type"], "image_url")
            self.assertTrue(user_msg["content"][1]["image_url"]["url"].startswith("data:image/png;base64,"))

            # Reply delivered to WeChat
            self.assertTrue(any("纯红色" in t for _, _, t in wx_client.sent_texts))

            # Session history persisted on disk does NOT contain raw base64 payload
            for sess_file in (self.root / "brain" / "sessions").rglob("*"):
                if sess_file.is_file():
                    self.assertNotIn("data:image/png;base64,", sess_file.read_text(encoding="utf-8", errors="ignore"))

            # Dual-channel notification relay: central enqueue -> edge pull -> drain_outbox
            relay.enqueue("自主任务已完成：构建全绿", priority="normal")
            # First poll stages; the next receipt moves it into the runnable outbox.
            self.assertEqual(daemon._pull_central_outbox(), 0)
            self.assertEqual(transport.drain_outbox(), 0)
            self.assertEqual(daemon._pull_central_outbox(), 1)
            delivered = transport.drain_outbox()
            self.assertEqual(delivered, 1)
            self.assertTrue(any("自主任务已完成" in t for _, _, t in wx_client.sent_texts))
        finally:
            bridge.close()
            brain.close()

    def test_weixin_commands_and_telegram_bot_dual_channel_notify(self) -> None:
        brain = WagtailBrain(
            _StubHub(),
            self.root / "brain2",
            chat_fn=lambda _m, _t=None: {"role": "assistant", "content": "ok"},
        )
        brain.core.upsert_project("wagtail", name="Wagtail", status="active")
        brain.core.create_session(project_slug="wagtail", title="v3.3 开发主线", current_phase="PR-3.3A")
        brain.core.create_autonomous_task(
            title="每晚检查 CI",
            kind="schedule",
            goal_prompt="检查状态",
            schedule_spec={"type": "cron", "expr": "0 21 * * *"},
        )
        try:
            handler = make_brain_turn_handler(brain)
            sess_out = handler(ChannelTurnRequest("weixin", "wx-1", "owner", "/sessions"))
            self.assertIn("v3.3 开发主线", sess_out)
            tasks_out = handler(ChannelTurnRequest("weixin", "wx-1", "owner", "/tasks"))
            self.assertIn("每晚检查 CI", tasks_out)
            brief_out = handler(ChannelTurnRequest("weixin", "wx-1", "owner", "/brief"))
            self.assertIn("Wagtail 实时简报", brief_out)
            self.assertIn("laptop-arch", brief_out)

            # Dual-channel autonomous notification on WagtailTelegramBot
            tg_api = _StubTelegramAPI()
            bot = WagtailTelegramBot(tg_api, brain, allowed_user_ids={1001}, enable_watcher=False)
            relay = WeixinOutboxRelay("tok-1")
            bot.weixin_outbox_relay = relay
            bot._deliver_autonomous_notification("both", "双通道告警测试", priority="urgent")
            self.assertEqual(len(tg_api.sent_messages), 1)
            self.assertIn("双通道告警测试", tg_api.sent_messages[0][1])
            pulled = relay.pull()
            self.assertEqual(len(pulled), 1)
            self.assertIn("双通道告警测试", pulled[0]["text"])
        finally:
            brain.close()

    def test_p1_cross_process_core_daemon_outbox_relay_from_telegram_bot(self) -> None:
        from wagtail.core_daemon import WagtailCoreDaemon

        shared_state = self.root / "shared-state"
        brain_core = WagtailBrain(_StubHub(), shared_state, chat_fn=lambda _m, **_kw: {"role": "assistant", "content": "ok"})
        brain_tg = WagtailBrain(_StubHub(), shared_state, chat_fn=lambda _m, **_kw: {"role": "assistant", "content": "ok"})
        token = "core-bridge-tok"
        daemon = WagtailCoreDaemon(
            brain_core,
            bridge_token=token,
            listen_host="127.0.0.1",
            listen_port=0,
            enable_watcher=False,
        )
        daemon.start()
        try:
            tg_api = _StubTelegramAPI()
            # WagtailTelegramBot with NO --channel-bridge-listen enqueues into shared state_dir
            bot = WagtailTelegramBot(tg_api, brain_tg, allowed_user_ids={1001}, enable_watcher=False)
            bot._deliver_autonomous_notification("weixin", "跨进程微信通知测试", priority="urgent")
            self.assertEqual(len(tg_api.sent_messages), 0)

            # Edge daemon pulls via WagtailCoreDaemon's /api/v1/channel/outbox/pull
            backend = RemoteBrainHTTPBackend(daemon.base_url, token)
            pulled = backend.pull_outbox(limit=10)
            self.assertEqual(len(pulled), 1)
            self.assertIn("跨进程微信通知测试", pulled[0]["text"])
            self.assertEqual(backend.pull_outbox(limit=10), [])
        finally:
            daemon.close()
            brain_core.close()
            brain_tg.close()

    def test_p1_multi_image_cumulative_inline_budget_prevents_413(self) -> None:
        # 3 x 1.6 MiB PNGs would inflate to > 6.4 MiB base64 if all 3 were inlined;
        # cumulative 4 MiB raw budget inlines first 2 and degrades the 3rd to a file attachment.
        big_png = b"\x89PNG\r\n\x1a\n" + (b"\x00" * (1_600_000 - 8))
        enc_big = aes128_ecb_pkcs7(big_png, self.aes_key, encrypt=True)
        orig_enc = self.enc_png
        self.enc_png = enc_big

        captured_messages: list[list[dict]] = []

        def _fake_chat(msgs: list[dict], tools=None, **_kw):
            captured_messages.append(msgs)
            return {"role": "assistant", "content": "已收到图片和附件。"}

        brain = WagtailBrain(_StubHub(), self.root / "brain-big", chat_fn=_fake_chat)
        token = "big-img-tok"
        bridge = ChannelBridgeServer(
            WeixinChannelBridgeHandler(token, make_brain_turn_handler(brain)),
            host="127.0.0.1",
            port=0,
        )
        bridge.start()
        try:
            wx_client = _StubILinkClient(self._cdn_base)
            wx_state = WeixinStateStore(self.root / "wx-big-state")
            wx_state.remember_context("owner@im.wechat", "ctx-big")
            transport = WeixinTransport(wx_client, wx_state, allow_from={"owner@im.wechat"}, default_to="owner@im.wechat")
            transport.media = WeixinMediaTransfer(
                wx_client,
                self.root / "wx-big-state" / "inbox",
                cdn_base=self._cdn_base,
                allow_test_http_host="127.0.0.1",
            )
            daemon = WeixinDaemon(transport, RemoteBrainHTTPBackend(bridge.base_url, token))
            b64_hex = base64.b64encode(self.aes_key.hex().encode("ascii")).decode("ascii")
            media_desc = {"media_kind": "image", "media": {"full_url": f"{self._cdn_base}/download", "aes_key": b64_hex}}
            inbound = WeixinInboundMsg(
                sender_id="owner@im.wechat",
                text="请分析这三张大图",
                context_token="ctx-big",
                media_items=[dict(media_desc), dict(media_desc), dict(media_desc)],
            )
            daemon._process_single_turn(inbound)

            self.assertEqual(len(captured_messages), 1)
            user_content = captured_messages[0][-1]["content"]
            self.assertIsInstance(user_content, list)
            # 1 text block + 2 inlined images (3rd degraded to edge file path in text)
            img_blocks = [b for b in user_content if b.get("type") == "image_url"]
            self.assertEqual(len(img_blocks), 2)
            self.assertIn("渠道附件已解密落盘于边缘节点", user_content[0]["text"])
            self.assertTrue(any("已收到图片和附件" in t for _, _, t in wx_client.sent_texts))
        finally:
            self.enc_png = orig_enc
            bridge.close()
            brain.close()


if __name__ == "__main__":
    unittest.main()
