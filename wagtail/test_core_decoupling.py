"""Integration tests verifying wagtail-core <-> wagtail-tg-adapter decoupling."""
from __future__ import annotations

import json
import tempfile
import unittest
import urllib.request

from wagtail.brain import WagtailBrain
from wagtail.core_daemon import WagtailCoreDaemon
from wagtail.tg_adapter import CoreBridgeClient, WagtailTelegramAdapter


class _FakeHub:
    def list_workers(self):
        return {"workers": []}


class _FakeTelegramAPI:
    def __init__(self):
        self.sent: list[tuple[int, str]] = []
        self.actions: list[tuple[int, str]] = []

    def send_chat_action(self, chat_id: int, action: str = "typing") -> None:
        self.actions.append((chat_id, action))

    def send_message(self, chat_id: int, text: str, parse_mode: str | None = None, reply_markup=None):
        self.sent.append((chat_id, text))
        return {"message_id": len(self.sent)}


class CoreDecouplingTests(unittest.TestCase):
    def test_restarting_tg_adapter_does_not_interrupt_watcher_or_weixin_channel(self):
        bridge_token = "test-bridge-secret-token"
        calls: list[str] = []

        def fake_chat(messages, tools=None):
            user_msg = [m["content"] for m in messages if m.get("role") == "user"][-1]
            calls.append(user_msg)
            return {"role": "assistant", "content": f"core-echo:{user_msg}"}

        with tempfile.TemporaryDirectory() as tmp:
            brain = WagtailBrain(
                hub=_FakeHub(),
                state_dir=tmp,
                chat_fn=fake_chat,
            )
            daemon = WagtailCoreDaemon(
                brain,
                bridge_token=bridge_token,
                listen_host="127.0.0.1",
                listen_port=0,
                enable_watcher=False,
                polish_notifications=False,
            )
            daemon.start()
            try:
                # 1. Telegram adapter #1 handles owner update and drops stranger update
                api1 = _FakeTelegramAPI()
                client1 = CoreBridgeClient(daemon.base_url, bridge_token)
                adapter1 = WagtailTelegramAdapter(api1, client1, allowed_user_ids={1001})

                self.assertFalse(
                    adapter1.handle_update(
                        {"update_id": 1, "message": {"from": {"id": 9999}, "chat": {"id": 9999}, "text": "hi"}}
                    )
                )
                self.assertTrue(
                    adapter1.handle_update(
                        {"update_id": 2, "message": {"from": {"id": 1001}, "chat": {"id": 1001}, "text": "hello-tg"}}
                    )
                )
                self.assertEqual(len(api1.sent), 1)
                self.assertIn("core-echo:hello-tg", api1.sent[0][1])

                # 2. Stop Telegram adapter #1 (simulate restart/downtime)
                adapter1.stop()

                # 3. During Telegram adapter downtime, WeChat channel & Watcher keep running on wagtail-core
                wx_req = urllib.request.Request(
                    f"{daemon.base_url}/api/v1/channel/turn",
                    data=json.dumps(
                        {
                            "channel": "weixin",
                            "session_id": "wx-owner",
                            "sender_id": "owner-wx",
                            "text": "hello-wx-during-tg-restart",
                        }
                    ).encode("utf-8"),
                    method="POST",
                    headers={
                        "Authorization": f"Bearer {bridge_token}",
                        "Content-Type": "application/json",
                    },
                )
                with urllib.request.urlopen(wx_req, timeout=10) as resp:
                    wx_body = json.loads(resp.read().decode("utf-8"))
                self.assertTrue(wx_body["ok"])
                self.assertIn("core-echo:hello-wx-during-tg-restart", wx_body["reply"])

                # Record an urgent watcher event while Telegram adapter is down
                ev = brain.watch_store.record_event(
                    rule_id="cluster-watch",
                    dedup_key="node-down-1",
                    priority="urgent",
                    title="Worker offline",
                    summary="vps-dmit offline",
                    url=None,
                    payload={"worker_id": "vps-dmit"},
                    delivery_status="pending_immediate",
                )
                self.assertIsNotNone(ev)

                # 4. New Telegram adapter #2 starts up, pulls queued outbox, delivers, and acks
                api2 = _FakeTelegramAPI()
                client2 = CoreBridgeClient(daemon.base_url, bridge_token)
                adapter2 = WagtailTelegramAdapter(api2, client2, allowed_user_ids={1001})

                delivered = adapter2.poll_outbox_once()
                self.assertEqual(delivered, 1)
                self.assertEqual(len(api2.sent), 1)
                self.assertIn("Worker offline", api2.sent[0][1])

                # Second poll returns 0 because event was acked
                self.assertEqual(adapter2.poll_outbox_once(), 0)
            finally:
                daemon.close()


if __name__ == "__main__":
    unittest.main()
