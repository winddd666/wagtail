"""Unit tests for Wagtail's 0-LLM Unified Watcher & WatchTools."""
from __future__ import annotations

import datetime as dt
import json
import tempfile
import unittest
from zoneinfo import ZoneInfo

from wagtail.brain import WagtailBrain
from wagtail.telegram_bot import WagtailTelegramBot
from wagtail.watch_tools import WatchTools
from wagtail.watcher import UnifiedWatcher, WatchStore, denoise_html, is_quiet_hours

SH_TZ = ZoneInfo("Asia/Shanghai")


class _FakeHub:
    def __init__(self, workers: list[dict]):
        self.workers = workers

    def list_workers(self) -> list[dict]:
        return list(self.workers)


class TestUnifiedWatcher(unittest.TestCase):
    def test_quiet_hours_overnight_window(self) -> None:
        self.assertTrue(is_quiet_hours(dt.datetime(2026, 12, 6, 23, 45, tzinfo=SH_TZ)))
        self.assertTrue(is_quiet_hours(dt.datetime(2026, 12, 7, 3, 0, tzinfo=SH_TZ)))
        self.assertTrue(is_quiet_hours(dt.datetime(2026, 12, 7, 7, 59, tzinfo=SH_TZ)))
        self.assertFalse(is_quiet_hours(dt.datetime(2026, 12, 7, 8, 0, tzinfo=SH_TZ)))
        self.assertFalse(is_quiet_hours(dt.datetime(2026, 12, 7, 14, 30, tzinfo=SH_TZ)))
        self.assertFalse(is_quiet_hours(dt.datetime(2026, 12, 7, 23, 29, tzinfo=SH_TZ)))

    def test_denoise_html_strips_scripts_and_styles(self) -> None:
        html = "<html><head><style>.a{color:red}</style><script>var x=1;</script></head><body><h1>Hello</h1><p>  World 123 </p></body></html>"
        self.assertEqual(denoise_html(html), "Hello World 123")
        self.assertEqual(denoise_html(html, strip_numbers=True), "Hello World #")

    def test_github_issues_baseline_and_label_transition(self) -> None:
        responses = [
            json.dumps([
                {
                    "number": 2,
                    "title": "Existing task",
                    "labels": [{"name": "worker:qbot"}, {"name": "status:running"}],
                    "comments": 0,
                    "updated_at": "2026-12-06T01:00:00Z",
                    "html_url": "https://github.com/example/wagtail-forum/issues/2",
                }
            ]),
            json.dumps([
                {
                    "number": 2,
                    "title": "Existing task",
                    "labels": [{"name": "worker:qbot"}, {"name": "status:review"}],
                    "comments": 1,
                    "updated_at": "2026-12-06T01:10:00Z",
                    "html_url": "https://github.com/example/wagtail-forum/issues/2",
                }
            ]),
        ]
        idx = {"i": 0}

        def fake_get(url, headers, timeout_s):
            body = responses[idx["i"]]
            idx["i"] += 1
            return 200, body

        daytime = dt.datetime(2026, 12, 6, 11, 0, tzinfo=SH_TZ)
        with tempfile.TemporaryDirectory() as td:
            store = WatchStore(td)
            watcher = UnifiedWatcher(store, http_get=fake_get)
            store.upsert_rule(
                rule_id="gh-forum",
                kind="github_issues",
                name="Wagtail Forum",
                config={"repo": "example/wagtail-forum", "labels": ["status:review", "status:blocked"]},
                cooldown_s=60,
            )
            # First poll establishes baseline without alerting
            r1 = watcher.poll_due(force=True, now_ts=1000.0, now_dt=daytime)
            self.assertEqual(len(r1["immediate"]), 0)
            self.assertTrue(r1["results"][0]["baseline_initialized"])

            # Second poll detects issue entering status:review
            r2 = watcher.poll_due(force=True, now_ts=1200.0, now_dt=daytime)
            self.assertEqual(len(r2["immediate"]), 1)
            self.assertIn("Issue #2", r2["immediate"][0]["title"])
            store.close()

    def test_cluster_workers_and_quiet_hours_priority(self) -> None:
        hub = _FakeHub([
            {"worker_id": "nju-beast", "online": True, "active_jobs": ["job-1"]},
            {"worker_id": "vps-dmit", "online": True, "active_jobs": []},
        ])
        night = dt.datetime(2026, 12, 6, 23, 50, tzinfo=SH_TZ)
        with tempfile.TemporaryDirectory() as td:
            store = WatchStore(td)
            watcher = UnifiedWatcher(store, hub=hub)
            store.upsert_rule(
                rule_id="cluster-urgent",
                kind="cluster_workers",
                name="Cluster Urgent",
                config={},
                priority="urgent",
            )
            store.upsert_rule(
                rule_id="cluster-normal",
                kind="cluster_workers",
                name="Cluster Normal",
                config={},
                priority="normal",
            )
            watcher.poll_due(force=True, now_ts=1000.0, now_dt=night)

            # Simulate worker offline + job finished during quiet hours
            hub.workers = [
                {"worker_id": "nju-beast", "online": False, "active_jobs": []},
                {"worker_id": "vps-dmit", "online": True, "active_jobs": []},
            ]
            r2 = watcher.poll_due(force=True, now_ts=1400.0, now_dt=night)
            # Urgent rule fires immediately even at 23:50; normal rule queues for 09:00 digest
            self.assertEqual(len(r2["immediate"]), 2)
            self.assertTrue(all(e["rule_id"] == "cluster-urgent" for e in r2["immediate"]))
            self.assertEqual(len(r2["queued"]), 2)
            self.assertTrue(all(e["rule_id"] == "cluster-normal" for e in r2["queued"]))

            # Morning brief at 08:59 -> not yet; at 09:00 -> yes, and includes queued events
            due_early, _ = watcher.should_send_morning_brief(dt.datetime(2026, 12, 7, 8, 59, tzinfo=SH_TZ))
            self.assertFalse(due_early)
            due_9am, today = watcher.should_send_morning_brief(dt.datetime(2026, 12, 7, 9, 0, tzinfo=SH_TZ))
            self.assertTrue(due_9am)
            brief, ev_ids = watcher.build_morning_brief(now_dt=dt.datetime(2026, 12, 7, 9, 0, tzinfo=SH_TZ))
            self.assertEqual(len(ev_ids), 2)
            self.assertIn("Wagtail 早报（2026-12-07 09:00）", brief)
            self.assertIn("nju-beast", brief)
            store.mark_events_sent(ev_ids)
            store.set_meta("last_morning_brief_date", today)
            due_again, _ = watcher.should_send_morning_brief(dt.datetime(2026, 12, 7, 9, 5, tzinfo=SH_TZ))
            self.assertFalse(due_again)
            store.close()

    def test_rss_and_webpage_and_watch_tools(self) -> None:
        rss_v1 = "<rss><channel><item><title>Post 1</title><link>https://ex.com/1</link><guid>g1</guid></item></channel></rss>"
        rss_v2 = "<rss><channel><item><title>Post 2</title><link>https://ex.com/2</link><guid>g2</guid></item><item><title>Post 1</title><link>https://ex.com/1</link><guid>g1</guid></item></channel></rss>"
        web_v1 = "<html><body><p>Version 1</p></body></html>"
        web_v2 = "<html><body><p>Version 2 released</p></body></html>"
        state = {"rss": rss_v1, "web": web_v1}

        def fake_get(url, headers, timeout_s):
            if "feed" in url:
                return 200, state["rss"]
            return 200, state["web"]

        daytime = dt.datetime(2026, 12, 6, 15, 0, tzinfo=SH_TZ)
        with tempfile.TemporaryDirectory() as td:
            store = WatchStore(td)
            watcher = UnifiedWatcher(store, http_get=fake_get)
            tools = WatchTools(watcher)
            handler = tools.tools()[0].handler

            res_add = json.loads(
                handler(
                    action="upsert",
                    rule_id="rss-demo",
                    kind="rss",
                    name="Demo Feed",
                    config_json=json.dumps({"url": "https://ex.com/feed.xml"}),
                )
            )
            self.assertTrue(res_add["ok"])
            handler(
                action="upsert",
                rule_id="web-demo",
                kind="webpage",
                name="Release Page",
                config_json=json.dumps({"url": "https://ex.com/releases"}),
            )

            # Baseline scan
            watcher.poll_due(force=True, now_ts=100.0, now_dt=daytime)
            # Update both sources
            state["rss"] = rss_v2
            state["web"] = web_v2
            r2 = watcher.poll_due(force=True, now_ts=500.0, now_dt=daytime)
            self.assertEqual(len(r2["immediate"]), 2)
            # Repeat same content -> deduplicated / unchanged
            r3 = watcher.poll_due(force=True, now_ts=900.0, now_dt=daytime)
            self.assertEqual(len(r3["immediate"]), 0)

            listed = json.loads(handler(action="list"))
            self.assertEqual(listed["count"], 2)
            store.close()

    def test_telegram_bot_tick_watcher_and_commands(self) -> None:
        class _FakeTG:
            def __init__(self) -> None:
                self.sent: list[tuple[int, str]] = []

            def send_message(self, chat_id: int, text: str, reply_markup=None, parse_mode=None):
                self.sent.append((chat_id, text))
                return {"message_id": len(self.sent)}

        hub = _FakeHub([{"worker_id": "vps-dmit", "online": True, "active_jobs": []}])
        with tempfile.TemporaryDirectory() as td:
            brain = WagtailBrain(hub=hub, state_dir=td)  # type: ignore[arg-type]
            api = _FakeTG()
            bot = WagtailTelegramBot(api, brain, allowed_user_ids={1001}, enable_watcher=True)  # type: ignore[arg-type]
            try:
                brain.watch_store.upsert_rule(
                    rule_id="cluster-main",
                    kind="cluster_workers",
                    name="Cluster",
                    config={},
                    priority="normal",
                    cooldown_s=60,
                )
                # /watch command works
                self.assertTrue(bot.handle_update({"message": {"from": {"id": 1001}, "chat": {"id": 1001}, "text": "/watch"}}))
                self.assertIn("cluster-main", api.sent[-1][1])

                # Baseline tick (at 08:30 -> no brief yet, no immediate alerts)
                t0 = dt.datetime(2026, 12, 6, 8, 30, tzinfo=SH_TZ)
                res0 = bot.tick_watcher(now_ts=1000.0, now_dt=t0)
                self.assertEqual(res0["sent_immediate"], 0)
                self.assertFalse(res0["sent_brief"])

                # Worker goes offline at 09:00 -> sends immediate alert AND 09:00 morning brief
                hub.workers = [{"worker_id": "vps-dmit", "online": False, "active_jobs": []}]
                t1 = dt.datetime(2026, 12, 6, 9, 0, tzinfo=SH_TZ)
                res1 = bot.tick_watcher(now_ts=1400.0, now_dt=t1)
                self.assertEqual(res1["sent_immediate"], 1)
                self.assertTrue(res1["sent_brief"])
                self.assertTrue(any("vps-dmit" in m for _, m in api.sent))
                self.assertTrue(any("Wagtail 早报" in m for _, m in api.sent))
            finally:
                brain.close()


if __name__ == "__main__":
    unittest.main()
