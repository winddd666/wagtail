"""Integration tests verifying wagtail-core <-> wagtail-tg-adapter decoupling."""
from __future__ import annotations

import datetime as dt
import io
import json
import tempfile
import unittest
from unittest import mock
import urllib.request
from zoneinfo import ZoneInfo

from wagtail.brain import WagtailBrain
from wagtail.core_daemon import WagtailCoreDaemon
from wagtail.tg_adapter import CoreBridgeClient, WagtailTelegramAdapter
from wagtail.tg_api import TelegramAPI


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

    def test_tg_adapter_run_forever_calls_real_telegram_api_get_updates(self):
        bridge_token = "test-bridge-secret-token"

        def fake_chat(messages, tools=None):
            return {"role": "assistant", "content": "poll-ok"}

        with tempfile.TemporaryDirectory() as tmp:
            brain = WagtailBrain(hub=_FakeHub(), state_dir=tmp, chat_fn=fake_chat)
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
                api = TelegramAPI("123:fake-token")
                core = CoreBridgeClient(daemon.base_url, bridge_token)
                adapter = WagtailTelegramAdapter(api, core, allowed_user_ids={1001}, outbox_poll_s=60.0)
                tg_calls: list[tuple[str, dict]] = []

                real_urlopen = urllib.request.urlopen

                def fake_urlopen(req, *args, **kwargs):
                    url = req.full_url if isinstance(req, urllib.request.Request) else str(req)
                    if "api.telegram.org" in url:
                        method = url.rsplit("/", 1)[-1]
                        body = json.loads(req.data.decode("utf-8")) if req.data else {}
                        tg_calls.append((method, body))
                        if method == "getUpdates":
                            adapter.stop()
                            payload = {
                                "ok": True,
                                "result": [
                                    {
                                        "update_id": 7,
                                        "message": {
                                            "from": {"id": 1001},
                                            "chat": {"id": 1001},
                                            "text": "ping-via-poll",
                                        },
                                    }
                                ],
                            }
                        else:
                            payload = {"ok": True, "result": {"message_id": 1}}
                        resp = io.BytesIO(json.dumps(payload).encode("utf-8"))
                        resp.status = 200
                        return resp
                    return real_urlopen(req, *args, **kwargs)

                with mock.patch("urllib.request.urlopen", side_effect=fake_urlopen):
                    adapter.run_forever(poll_timeout_s=12)

                methods = [m for m, _ in tg_calls]
                self.assertIn("getUpdates", methods)
                self.assertIn("sendMessage", methods)
                get_upd_body = next(b for m, b in tg_calls if m == "getUpdates")
                self.assertEqual(get_upd_body.get("timeout"), 12)
            finally:
                daemon.close()

    def test_core_daemon_enqueues_due_brief_and_consumes_digest_events_on_ack(self):
        bridge_token = "test-bridge-secret-token"
        with tempfile.TemporaryDirectory() as tmp:
            brain = WagtailBrain(
                hub=_FakeHub(),
                state_dir=tmp,
                chat_fn=lambda msgs, tools=None: {"role": "assistant", "content": "ok"},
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
                digest_ev = brain.watch_store.record_event(
                    rule_id="rss-news",
                    dedup_key="item-1",
                    priority="normal",
                    title="Morning Digest Item",
                    summary="Some news",
                    url=None,
                    payload={},
                    delivery_status="queued_digest",
                )
                self.assertIsNotNone(digest_ev)
                morning_dt = dt.datetime(2026, 12, 11, 9, 5, tzinfo=ZoneInfo("Asia/Shanghai"))
                res = daemon.tick_watcher_once(now_dt=morning_dt)
                self.assertIn("morning", res["brief_slots"])

                api = _FakeTelegramAPI()
                client = CoreBridgeClient(daemon.base_url, bridge_token)
                adapter = WagtailTelegramAdapter(api, client, allowed_user_ids={1001})
                delivered = adapter.poll_outbox_once()
                self.assertEqual(delivered, 1)
                self.assertIn("Morning Digest Item", api.sent[0][1])

                # Digest event bundled in the morning brief must now be marked sent
                remaining_digest = brain.watch_store.list_events(status="queued_digest", limit=20)
                self.assertEqual(remaining_digest, [])
            finally:
                daemon.close()

    def test_core_daemon_executes_configured_auto_dispatch_on_tick(self):
        bridge_token = "test-bridge-secret-token"
        dispatched_payloads: list[dict] = []

        class _StubWorkerTools:
            def execute_dispatch(self, payload: dict) -> dict:
                dispatched_payloads.append(dict(payload))
                return {"ok": True, "task_id": "t-auto-1"}

        with tempfile.TemporaryDirectory() as tmp:
            brain = WagtailBrain(
                hub=_FakeHub(),
                state_dir=tmp,
                chat_fn=lambda msgs, tools=None: {"role": "assistant", "content": "ok"},
                worker_tools_factory=_StubWorkerTools,
            )
            # Configure a github_prs rule with auto_dispatch enabled and stub HTTP fetch
            brain.watch_store.upsert_rule(
                rule_id="pr-watch",
                kind="github_prs",
                name="PR Watch",
                interval_s=60,
                priority="normal",
                config={
                    "repo": "winddd666/wagtail",
                    "auto_dispatch": {
                        "enabled": True,
                        "mode": "auto",
                        "workers": ["qbot"],
                        "max_daily": 4,
                    },
                },
            )
            pr_responses = [
                # First poll establishes baseline (empty)
                (200, json.dumps([]), {}),
                # Second poll introduces PR #42 ready for review
                (
                    200,
                    json.dumps(
                        [
                            {
                                "number": 42,
                                "title": "Add core daemon",
                                "draft": False,
                                "html_url": "https://github.com/winddd666/wagtail/pull/42",
                                "user": {"login": "winddd666"},
                                "head": {"sha": "abc1234"},
                                "updated_at": "2026-12-11T09:00:00Z",
                            }
                        ]
                    ),
                    {},
                ),
            ]
            idx = {"i": 0}

            def fake_http_ex(url, headers=None, timeout_s=15.0):
                if "/issues/42/comments" in url or "/pulls/42/reviews" in url:
                    return 200, "[]", {}
                cur = min(idx["i"], len(pr_responses) - 1)
                idx["i"] += 1
                return pr_responses[cur]

            brain.watcher._http_get_ex = fake_http_ex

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
                t1 = dt.datetime(2026, 12, 11, 10, 0, tzinfo=ZoneInfo("Asia/Shanghai"))
                daemon.tick_watcher_once(now_dt=t1)
                self.assertEqual(dispatched_payloads, [])

                t2 = dt.datetime(2026, 12, 11, 10, 5, tzinfo=ZoneInfo("Asia/Shanghai"))
                # Force rule due by resetting last_checked_at
                brain.watch_store.update_rule_scan("pr-watch", state=brain.watch_store.get_rule("pr-watch")["state"], checked_at=0.0)
                res = daemon.tick_watcher_once(now_dt=t2)
                self.assertEqual(res["dispatched"], 1)
                self.assertEqual(len(dispatched_payloads), 1)
                self.assertEqual(dispatched_payloads[0]["worker"], "qbot")
                self.assertEqual(dispatched_payloads[0]["pr_number"], 42)
            finally:
                daemon.close()

    def test_core_daemon_retries_transient_auto_dispatch_failure_on_next_tick(self):
        bridge_token = "test-bridge-secret-token"
        attempts: list[dict] = []

        class _FlakyWorkerTools:
            def execute_dispatch(self, payload: dict) -> dict:
                attempts.append(dict(payload))
                if len(attempts) == 1:
                    return {"ok": False, "status": 503, "error": "transient 503"}
                return {"ok": True, "task_id": "t-retry-ok"}

        with tempfile.TemporaryDirectory() as tmp:
            brain = WagtailBrain(
                hub=_FakeHub(),
                state_dir=tmp,
                chat_fn=lambda msgs, tools=None: {"role": "assistant", "content": "ok"},
                worker_tools_factory=_FlakyWorkerTools,
            )
            brain.watch_store.upsert_rule(
                rule_id="pr-watch",
                kind="github_prs",
                name="PR Watch",
                interval_s=60,
                priority="normal",
                config={
                    "repo": "winddd666/wagtail",
                    "auto_dispatch": {
                        "enabled": True,
                        "mode": "auto",
                        "workers": ["qbot"],
                        "max_daily": 4,
                    },
                },
            )
            brain.watch_store.record_event(
                rule_id="pr-watch",
                dedup_key="pr:55:open",
                priority="normal",
                title="PR #55 ready",
                summary="PR #55 opened",
                url="https://github.com/winddd666/wagtail/pull/55",
                payload={"event_type": "pr_open", "repo": "winddd666/wagtail", "pr_number": 55, "head_sha": "deadbeef"},
                delivery_status="pending_immediate",
            )
            brain.watcher._http_get_ex = lambda url, headers=None, timeout_s=15.0: (200, "[]", {})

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
                t1 = dt.datetime(2026, 12, 11, 10, 0, tzinfo=ZoneInfo("Asia/Shanghai"))
                daemon.tick_watcher_once(now_dt=t1)
                self.assertEqual(len(attempts), 1)

                # Even if the Telegram adapter ACKs all pending alerts before the next tick,
                # persisted retry state must still retry the failed worker on recovery.
                api = _FakeTelegramAPI()
                adapter = WagtailTelegramAdapter(api, CoreBridgeClient(daemon.base_url, bridge_token), {1001})
                adapter.poll_outbox_once()
                self.assertEqual(brain.watch_store.list_pending_immediate(limit=50), [])

                t2 = dt.datetime(2026, 12, 11, 10, 2, tzinfo=ZoneInfo("Asia/Shanghai"))
                daemon.tick_watcher_once(now_dt=t2)
                self.assertEqual(len(attempts), 2)

                # Third tick must NOT duplicate once succeeded
                t3 = dt.datetime(2026, 12, 11, 10, 4, tzinfo=ZoneInfo("Asia/Shanghai"))
                daemon.tick_watcher_once(now_dt=t3)
                self.assertEqual(len(attempts), 2)
            finally:
                daemon.close()

    def test_core_daemon_confirm_mode_stages_actionable_pending_approval(self):
        bridge_token = "test-bridge-secret-token"
        dispatched: list[dict] = []

        class _StubWorkerTools:
            def execute_dispatch(self, payload: dict) -> dict:
                dispatched.append(dict(payload))
                return {"ok": True, "task_id": "t-confirmed-1"}

        with tempfile.TemporaryDirectory() as tmp:
            brain = WagtailBrain(
                hub=_FakeHub(),
                state_dir=tmp,
                chat_fn=lambda msgs, tools=None: {"role": "assistant", "content": "ok"},
                worker_tools_factory=_StubWorkerTools,
            )
            brain.watch_store.upsert_rule(
                rule_id="pr-watch",
                kind="github_prs",
                name="PR Watch",
                interval_s=60,
                priority="normal",
                config={
                    "repo": "winddd666/wagtail",
                    "auto_dispatch": {
                        "enabled": True,
                        "mode": "confirm",
                        "workers": ["qbot"],
                        "max_daily": 4,
                    },
                },
            )
            brain.watch_store.record_event(
                rule_id="pr-watch",
                dedup_key="pr:77:open",
                priority="normal",
                title="PR #77 ready",
                summary="PR #77 opened",
                url="https://github.com/winddd666/wagtail/pull/77",
                payload={"event_type": "pr_open", "repo": "winddd666/wagtail", "pr_number": 77, "head_sha": "feedface"},
                delivery_status="pending_immediate",
            )
            brain.watcher._http_get_ex = lambda url, headers=None, timeout_s=15.0: (200, "[]", {})

            daemon = WagtailCoreDaemon(
                brain,
                bridge_token=bridge_token,
                listen_host="127.0.0.1",
                listen_port=0,
                enable_watcher=False,
                polish_notifications=False,
                owner_session_ids=["tg-1001"],
            )
            daemon.start()
            try:
                t1 = dt.datetime(2026, 12, 11, 10, 0, tzinfo=ZoneInfo("Asia/Shanghai"))
                res = daemon.tick_watcher_once(now_dt=t1)
                self.assertEqual(res["dispatched"], 1)
                self.assertEqual(dispatched, [])

                # Owner replies "ok" via thin Telegram adapter -> triggers resolve_approval -> executes dispatch
                api = _FakeTelegramAPI()
                client = CoreBridgeClient(daemon.base_url, bridge_token)
                adapter = WagtailTelegramAdapter(api, client, allowed_user_ids={1001})
                self.assertTrue(
                    adapter.handle_update(
                        {"update_id": 10, "message": {"from": {"id": 1001}, "chat": {"id": 1001}, "text": "ok"}}
                    )
                )
                self.assertEqual(len(dispatched), 1)
                self.assertEqual(dispatched[0]["pr_number"], 77)
            finally:
                daemon.close()

    def test_core_daemon_autonomous_dual_channel_notify_and_outbound_context(self):
        bridge_token = "test-bridge-secret-token"
        with tempfile.TemporaryDirectory() as tmp:
            brain = WagtailBrain(
                hub=_FakeHub(),
                state_dir=tmp,
                chat_fn=lambda msgs, tools=None: {"role": "assistant", "content": "ok"},
            )
            daemon = WagtailCoreDaemon(
                brain,
                bridge_token=bridge_token,
                listen_host="127.0.0.1",
                listen_port=0,
                enable_watcher=False,
                polish_notifications=False,
                owner_session_ids=["tg-1001"],
            )
            daemon.start()
            try:
                daemon._deliver_autonomous_notification("both", "磁盘占用达到 91%", priority="urgent")
                wx_items = daemon.weixin_outbox_relay.pull(limit=5)
                self.assertEqual(len(wx_items), 1)
                self.assertIn("磁盘占用达到 91%", wx_items[0]["text"])

                api = _FakeTelegramAPI()
                client = CoreBridgeClient(daemon.base_url, bridge_token)
                adapter = WagtailTelegramAdapter(api, client, allowed_user_ids={1001})
                self.assertEqual(adapter.poll_outbox_once(), 1)
                self.assertIn("磁盘占用达到 91%", api.sent[0][1])

                turns = brain.sessions.load("tg-1001").get("recent_turns") or []
                self.assertTrue(any("磁盘占用达到 91%" in str(t.get("content", "")) for t in turns))

                # Sole-channel Weixin reminder MUST NOT be consumed as succeeded/completed if relay.enqueue fails
                now_ts = 1_798_040_000.0
                task = brain.core.create_autonomous_task(
                    kind="schedule",
                    title="One-shot Weixin nudge",
                    goal_prompt="开会提醒",
                    executor="direct_nudge",
                    schedule_spec={"mode": "once", "run_at": now_ts - 1.0},
                    next_run_at=now_ts - 1.0,
                    notify_channel="weixin",
                )
                with mock.patch.object(
                    daemon.weixin_outbox_relay,
                    "enqueue",
                    side_effect=OSError("disk full"),
                ):
                    runs = daemon.autonomous_scheduler.tick(now_ts=now_ts)
                self.assertEqual(len(runs), 1)
                self.assertNotEqual(runs[0].get("outcome"), "succeeded")
                reloaded = brain.core.get_autonomous_task(task["task_id"])
                self.assertNotEqual(reloaded["status"], "completed")
            finally:
                daemon.close()


if __name__ == "__main__":
    unittest.main()
