"""Unit tests for Wagtail's 0-LLM Unified Watcher & WatchTools."""
from __future__ import annotations

import datetime as dt
import json
import pathlib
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

            # Simulate worker offline during quiet hours (must NOT falsely emit job_done for offline worker)
            hub.workers = [
                {"worker_id": "nju-beast", "online": False, "active_jobs": []},
                {"worker_id": "vps-dmit", "online": True, "active_jobs": []},
            ]
            r2 = watcher.poll_due(force=True, now_ts=1400.0, now_dt=night)
            # Urgent rule fires immediately even at 23:50; normal rule queues for 09:00 digest
            self.assertEqual(len(r2["immediate"]), 1)
            self.assertTrue(all(e["rule_id"] == "cluster-urgent" for e in r2["immediate"]))
            self.assertEqual(len(r2["queued"]), 1)
            self.assertTrue(all(e["rule_id"] == "cluster-normal" for e in r2["queued"]))

            # Morning brief at 08:59 -> not yet; at 09:00 -> yes, and includes queued events
            due_early, _ = watcher.should_send_morning_brief(dt.datetime(2026, 12, 7, 8, 59, tzinfo=SH_TZ))
            self.assertFalse(due_early)
            due_9am, today = watcher.should_send_morning_brief(dt.datetime(2026, 12, 7, 9, 0, tzinfo=SH_TZ))
            self.assertTrue(due_9am)
            brief, ev_ids = watcher.build_morning_brief(now_dt=dt.datetime(2026, 12, 7, 9, 0, tzinfo=SH_TZ))
            self.assertEqual(len(ev_ids), 1)
            self.assertIn("Wagtail 早报（2026-12-07 周一 09:00）", brief)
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

    def test_aihot_resets_and_items_three_slot_brief_scoring(self) -> None:
        reset_v1 = json.dumps({
            "events": [
                {"id": "r1", "status": "confirmed", "title": "Old reset", "posts": [{"text": "old"}]}
            ]
        })
        reset_v2 = json.dumps({
            "events": [
                {"id": "r2", "status": "confirmed", "title": "AGY 额度重置完成", "presentation": {"audienceZh": "所有人", "productsZh": "Gemini"}, "posts": [{"text": "为所有人重置 Gemini 额度"}], "url": "https://aihot.news/antigravity-reset"},
                {"id": "r1", "status": "confirmed", "title": "Old reset", "posts": [{"text": "old"}]},
            ]
        })
        items_v1 = json.dumps({"items": [{"id": "i0", "title": "Baseline", "score": 80}]})
        items_v2 = json.dumps({
            "items": [
                {"id": "i79", "title": "Medium item", "score": 79, "reason": "worth morning brief", "links": {"aihot": "https://aihot.news/items/i79"}},
                {"id": "i0", "title": "Baseline", "score": 80},
            ]
        })
        items_v3 = json.dumps({
            "items": [
                {"id": "i84", "title": "High-score release", "score": 84, "reason": "major open weights", "links": {"original": "https://ex.com/i84"}},
                {"id": "i79", "title": "Medium item", "score": 79, "reason": "worth morning brief", "links": {"aihot": "https://aihot.news/items/i79"}},
                {"id": "i0", "title": "Baseline", "score": 80},
            ]
        })
        state = {"reset": reset_v1, "items": items_v1}

        def fake_get(url, headers, timeout_s):
            if "resets" in url:
                return 200, state["reset"]
            return 200, state["items"]

        with tempfile.TemporaryDirectory() as td:
            store = WatchStore(td)
            watcher = UnifiedWatcher(
                store,
                http_get=fake_get,
                brief_time="09:00",
                midday_time="12:30",
                evening_time="18:30",
                midday_min_score=82,
            )
            store.upsert_rule(
                rule_id="aihot-resets",
                kind="aihot_resets",
                name="AIHOT Resets",
                config={"products": ["antigravity"]},
                priority="normal",
                cooldown_s=60,
            )
            store.upsert_rule(
                rule_id="aihot-items",
                kind="aihot_items",
                name="AIHOT Selected",
                config={"min_score": 78},
                priority="digest_only",
            )
            t_base = dt.datetime(2026, 12, 6, 10, 0, tzinfo=SH_TZ)
            # Mark morning brief already sent so midday/evening tests stay focused
            watcher.mark_brief_sent("morning", "2026-12-06")
            watcher.poll_due(force=True, now_ts=1000.0, now_dt=t_base)

            # New confirmed reset -> immediate L2; 79-score item -> queued_digest (below 82 midday gate)
            state["reset"] = reset_v2
            state["items"] = items_v2
            r2 = watcher.poll_due(force=True, now_ts=1400.0, now_dt=dt.datetime(2026, 12, 6, 12, 30, tzinfo=SH_TZ))
            self.assertEqual(len(r2["immediate"]), 1)
            self.assertIn("AGY 额度重置完成", r2["immediate"][0]["title"])
            self.assertEqual(len(r2["queued"]), 1)

            # At 12:30 midday brief: only 79-score item queued -> silent None!
            mid_text, mid_ids = watcher.build_brief("midday", now_dt=dt.datetime(2026, 12, 6, 12, 30, tzinfo=SH_TZ))
            self.assertIsNone(mid_text)
            self.assertEqual(mid_ids, [])
            watcher.mark_brief_sent("midday", "2026-12-06")

            # Add 84-score item before 18:30 evening brief -> triggers evening brief with ONLY the 84-score item
            state["items"] = items_v3
            watcher.poll_due(force=True, now_ts=2000.0, now_dt=dt.datetime(2026, 12, 6, 18, 30, tzinfo=SH_TZ))
            eve_text, eve_ids = watcher.build_brief("evening", now_dt=dt.datetime(2026, 12, 6, 18, 30, tzinfo=SH_TZ))
            self.assertIsNotNone(eve_text)
            assert eve_text is not None
            self.assertIn("Wagtail 晚报", eve_text)
            self.assertIn("High-score release", eve_text)
            self.assertNotIn("Medium item", eve_text)
            self.assertEqual(len(eve_ids), 1)
            store.mark_events_sent(eve_ids)
            watcher.mark_brief_sent("evening", "2026-12-06")

            # Next morning at 09:00 -> picks up the remaining 79-score item
            morn_text, morn_ids = watcher.build_brief("morning", now_dt=dt.datetime(2026, 12, 7, 9, 0, tzinfo=SH_TZ))
            self.assertIn("Medium item", morn_text)
            self.assertEqual(len(morn_ids), 1)
            store.close()

    def test_webpage_include_regex_and_ignore_patterns(self) -> None:
        pages = [
            "<div>Noise 11:00</div><section id='notice'>Notice A Updated: 2026-12-06 11:00</section>",
            "<div>Noise 11:05</div><section id='notice'>Notice A Updated: 2026-12-06 11:05</section>",
            "<div>Noise 11:10</div><section id='notice'>Notice B Updated: 2026-12-06 11:10</section>",
        ]
        idx = {"i": 0}

        def fake_get(url, headers, timeout_s):
            body = pages[idx["i"]]
            idx["i"] += 1
            return 200, body

        daytime = dt.datetime(2026, 12, 6, 11, 0, tzinfo=SH_TZ)
        with tempfile.TemporaryDirectory() as td:
            store = WatchStore(td)
            watcher = UnifiedWatcher(store, http_get=fake_get)
            store.upsert_rule(
                rule_id="notice-page",
                kind="webpage",
                name="Notice",
                config={
                    "url": "https://ex.com/notice",
                    "include_regex": r"<section id='notice'>.*?</section>",
                    "ignore_patterns": [r"Updated:\s*\d{4}-\d{2}-\d{2}\s+\d{2}:\d{2}"],
                },
                cooldown_s=60,
            )
            watcher.poll_due(force=True, now_ts=100.0, now_dt=daytime)
            # Only timestamp & outside noise changed -> 0 alerts
            r2 = watcher.poll_due(force=True, now_ts=500.0, now_dt=daytime)
            self.assertEqual(len(r2["immediate"]), 0)
            # Actual notice text changed A -> B -> 1 alert
            r3 = watcher.poll_due(force=True, now_ts=900.0, now_dt=daytime)
            self.assertEqual(len(r3["immediate"]), 1)
            store.close()

    def test_llm_polish_and_fallback_plus_calendar(self) -> None:
        class _FakeTG:
            def __init__(self) -> None:
                self.sent: list[tuple[int, str]] = []

            def send_message(self, chat_id: int, text: str, reply_markup=None, parse_mode=None):
                self.sent.append((chat_id, text))
                return {"message_id": len(self.sent)}

        hub = _FakeHub([{"worker_id": "vps-dmit", "online": True, "active_jobs": []}])
        # 1) Normal LLM polish succeeds and includes calendar text in input
        captured_prompts: list[str] = []

        def fake_chat_ok(messages, tools=None):
            captured_prompts.append(messages[-1]["content"])
            return {"role": "assistant", "content": "✨ 精炼早报：今天 10:00 有操作系统课，集群全员在线。"}

        with tempfile.TemporaryDirectory() as td:
            brain = WagtailBrain(hub=hub, state_dir=td, chat_fn=fake_chat_ok)  # type: ignore[arg-type]
            api = _FakeTG()
            bot = WagtailTelegramBot(
                api,
                brain,
                allowed_user_ids={1001},
                enable_watcher=True,
                polish_notifications=True,
                calendar_summary_fn=lambda: "- 10:00-11:50 操作系统 @ 仙Ⅱ-301",
            )  # type: ignore[arg-type]
            try:
                res = bot.tick_watcher(now_ts=1000.0, now_dt=dt.datetime(2026, 12, 6, 9, 0, tzinfo=SH_TZ))
                self.assertTrue(res["sent_brief"])
                self.assertIn("操作系统", captured_prompts[0])
                self.assertIn("精炼早报", api.sent[-1][1])
            finally:
                brain.close()

        # 2) LLM raises 429 -> seamlessly falls back to raw 0-LLM brief
        def fake_chat_429(messages, tools=None):
            raise RuntimeError("HTTP 429 Billing daily count exceeded")

        with tempfile.TemporaryDirectory() as td:
            brain = WagtailBrain(hub=hub, state_dir=td, chat_fn=fake_chat_429)  # type: ignore[arg-type]
            api = _FakeTG()
            bot = WagtailTelegramBot(
                api,
                brain,
                allowed_user_ids={1001},
                enable_watcher=True,
                polish_notifications=True,
            )  # type: ignore[arg-type]
            try:
                res = bot.tick_watcher(now_ts=1000.0, now_dt=dt.datetime(2026, 12, 6, 9, 0, tzinfo=SH_TZ))
                self.assertTrue(res["sent_brief"])
                self.assertIn("Wagtail 早报", api.sent[-1][1])
            finally:
                brain.close()

    def test_ops_confirm_failures_debounce_and_dual_model_investigation(self) -> None:
        class _FakeTG:
            def __init__(self) -> None:
                self.sent: list[tuple[int, str]] = []

            def send_message(self, chat_id: int, text: str, reply_markup=None, parse_mode=None):
                self.sent.append((chat_id, text))
                return {"message_id": len(self.sent)}

        hub = _FakeHub([{"worker_id": "nju-beast", "online": True, "active_jobs": []}])
        calls = {"resident": 0, "smart": 0}

        def fake_resident(messages, tools=None):
            calls["resident"] += 1
            return {"role": "assistant", "content": "初判：nju-beast 连续离线，建议检查 tailscale 与计划任务。"}

        def fake_smart(messages, tools=None):
            calls["smart"] += 1
            return {"role": "assistant", "content": "复核确认：中风险，无数据丢失，建议人工确认重启。"}

        daytime = dt.datetime(2026, 12, 6, 14, 0, tzinfo=SH_TZ)
        with tempfile.TemporaryDirectory() as td:
            brain = WagtailBrain(
                hub=hub,  # type: ignore[arg-type]
                state_dir=td,
                chat_fn=fake_resident,
                smart_chat_fn=fake_smart,
            )
            api = _FakeTG()
            bot = WagtailTelegramBot(api, brain, allowed_user_ids={1001}, enable_watcher=True)  # type: ignore[arg-type]
            try:
                brain.watcher.mark_brief_sent("morning", "2026-12-06")
                brain.watcher.mark_brief_sent("midday", "2026-12-06")
                brain.watch_store.upsert_rule(
                    rule_id="ops-cluster",
                    kind="cluster_workers",
                    name="Cluster Ops",
                    config={},
                    interval_s=60,
                    cooldown_s=60,
                    priority="urgent",
                    confirm_failures=3,
                    investigate_on_alert=True,
                )
                # Baseline
                bot.tick_watcher(now_ts=1000.0, now_dt=daytime)
                # Offline 1st & 2nd round -> debounced, 0 alerts, 0 LLM calls
                hub.workers = [{"worker_id": "nju-beast", "online": False, "active_jobs": []}]
                r1 = bot.tick_watcher(now_ts=1100.0, now_dt=daytime)
                r2 = bot.tick_watcher(now_ts=1200.0, now_dt=daytime)
                self.assertEqual(r1["sent_immediate"], 0)
                self.assertEqual(r2["sent_immediate"], 0)
                self.assertEqual(calls["resident"], 0)

                # Offline 3rd round -> crosses confirm_failures=3 -> triggers dual-model investigation
                r3 = bot.tick_watcher(now_ts=1300.0, now_dt=daytime)
                self.assertEqual(r3["sent_immediate"], 1)
                self.assertEqual(calls["resident"], 1)
                self.assertEqual(calls["smart"], 1)
                self.assertIn("Wagtail 双模型运维会诊", api.sent[-1][1])
                self.assertIn("复核确认", api.sent[-1][1])
            finally:
                brain.close()

    def test_outbox_retries_pending_immediate_after_send_failure(self) -> None:
        class _FlakyTG:
            def __init__(self) -> None:
                self.fail = True
                self.sent: list[tuple[int, str]] = []

            def send_message(self, chat_id: int, text: str, reply_markup=None, parse_mode=None):
                if self.fail:
                    raise RuntimeError("Telegram 429")
                self.sent.append((chat_id, text))
                return {"message_id": len(self.sent)}

        hub = _FakeHub([{"worker_id": "w1", "online": True, "active_jobs": []}])
        daytime = dt.datetime(2026, 12, 6, 14, 0, tzinfo=SH_TZ)
        with tempfile.TemporaryDirectory() as td:
            brain = WagtailBrain(hub=hub, state_dir=td, chat_fn=lambda m, tools=None: {"role": "assistant", "content": "ok"})  # type: ignore[arg-type]
            api = _FlakyTG()
            bot = WagtailTelegramBot(api, brain, allowed_user_ids={1001}, enable_watcher=True, polish_notifications=False)  # type: ignore[arg-type]
            try:
                brain.watcher.mark_brief_sent("morning", "2026-12-06")
                brain.watcher.mark_brief_sent("midday", "2026-12-06")
                brain.watch_store.upsert_rule(
                    rule_id="c1", kind="cluster_workers", name="C1", config={}, interval_s=60, cooldown_s=60, priority="urgent"
                )
                bot.tick_watcher(now_ts=1000.0, now_dt=daytime)
                hub.workers = [{"worker_id": "w1", "online": False, "active_jobs": []}]
                # First delivery attempt fails -> event must remain pending_immediate in outbox
                r_fail = bot.tick_watcher(now_ts=1100.0, now_dt=daytime)
                self.assertEqual(r_fail["sent_immediate"], 0)
                self.assertEqual(len(brain.watch_store.list_pending_immediate()), 1)
                # Next tick recovers and delivers without losing the event
                api.fail = False
                r_ok = bot.tick_watcher(now_ts=1120.0, now_dt=daytime)
                self.assertEqual(r_ok["sent_immediate"], 1)
                self.assertEqual(len(brain.watch_store.list_pending_immediate()), 0)
                self.assertEqual(len(api.sent), 1)
            finally:
                brain.close()

    def test_brief_slots_respect_quiet_hours_and_grace_window(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            st = WatchStore(td)
            w = UnifiedWatcher(st, tz_name="Asia/Shanghai", brief_time="09:00", midday_time="12:30", evening_time="18:30")
            try:
                # 23:40 is inside quiet hours -> must return empty
                self.assertEqual(w.due_brief_slots(dt.datetime(2026, 12, 6, 23, 40, tzinfo=SH_TZ)), [])
                # 19:00 fresh boot -> morning/midday are stale (>90m grace), only evening is returned
                due = w.due_brief_slots(dt.datetime(2026, 12, 6, 19, 0, tzinfo=SH_TZ))
                self.assertEqual(due, [("evening", "2026-12-06")])
            finally:
                st.close()

    def test_cluster_offline_preserves_jobs_and_baseline_offline_no_false_alert(self) -> None:
        hub = _FakeHub([
            {"worker_id": "w-down", "online": False, "active_jobs": []},
            {"worker_id": "w-busy", "online": True, "active_jobs": ["job-1"]},
        ])
        daytime = dt.datetime(2026, 12, 6, 14, 0, tzinfo=SH_TZ)
        with tempfile.TemporaryDirectory() as td:
            st = WatchStore(td)
            w = UnifiedWatcher(st, hub=hub)
            try:
                st.upsert_rule(
                    rule_id="c2", kind="cluster_workers", name="C2", config={},
                    interval_s=60, cooldown_s=60, priority="urgent", confirm_failures=3,
                )
                # Baseline with w-down already offline
                w.poll_due(force=True, now_ts=1000.0, now_dt=daytime)
                # Round 1: w-busy transiently disappears (offline), w-down still offline -> NO job_done & NO alert for w-down
                hub.workers = [{"worker_id": "w-down", "online": False, "active_jobs": []}]
                r1 = w.poll_due(force=True, now_ts=1100.0, now_dt=daytime)
                self.assertEqual(r1["immediate"], [])
                # w-busy recovers with job-1 still running -> still no job_done
                hub.workers = [
                    {"worker_id": "w-down", "online": False, "active_jobs": []},
                    {"worker_id": "w-busy", "online": True, "active_jobs": ["job-1"]},
                ]
                r2 = w.poll_due(force=True, now_ts=1200.0, now_dt=daytime)
                self.assertEqual(r2["immediate"], [])
                # w-busy stays online and job-1 actually finishes -> now job_done fires once
                hub.workers = [
                    {"worker_id": "w-down", "online": False, "active_jobs": []},
                    {"worker_id": "w-busy", "online": True, "active_jobs": []},
                ]
                r3 = w.poll_due(force=True, now_ts=1300.0, now_dt=daytime)
                self.assertEqual(len(r3["immediate"]), 1)
                self.assertIn("job_done", r3["immediate"][0]["dedup_key"])
            finally:
                st.close()

    def test_ops_investigation_enforces_readonly_tool_registry(self) -> None:
        hub = _FakeHub([{"worker_id": "w1", "online": False, "active_jobs": []}])
        seen_tool_names: list[set[str]] = []

        def fake_resident(messages, tools=None):
            if tools is not None:
                seen_tool_names.append({t["function"]["name"] for t in tools})
            return {"role": "assistant", "content": "初判：节点离线。"}

        with tempfile.TemporaryDirectory() as td:
            brain = WagtailBrain(hub=hub, state_dir=td, chat_fn=fake_resident, allow_direct_named_tasks=True)  # type: ignore[arg-type]
            try:
                report, _ = brain.investigate_ops_incident("节点 w1 离线", double_check=True)
                self.assertTrue(seen_tool_names)
                names = seen_tool_names[0]
                self.assertIn("list_workers", names)
                self.assertNotIn("remote_shell", names)
                self.assertNotIn("run_remote_task", names)
                self.assertNotIn("cancel_remote_job", names)
                self.assertNotIn("watch_manage", names)
                # When no independent smart tier is configured, heading must not falsely claim dual-model
                if not brain._has_independent_smart_tier():
                    self.assertIn("单模型同档复检", report)
            finally:
                brain.close()

    def test_decode_http_body_rejects_corrupt_gzip(self) -> None:
        from .watcher import _decode_http_body

        with self.assertRaises(ValueError):
            _decode_http_body(b"not-a-valid-gzip-stream", "gzip")

    def test_watch_manage_upsert_partial_update_preserves_fields(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            st = WatchStore(td)
            w = UnifiedWatcher(st)
            wt = WatchTools(w)
            tool = wt.tools()[0]
            try:
                tool.handler(
                    action="upsert", rule_id="r-part", kind="cluster_workers",
                    name="Ops", interval_s=120, cooldown_s=600, priority="urgent",
                    confirm_failures=3, investigate_on_alert=True,
                )
                # Partial update: only change interval_s -> must preserve confirm_failures=3, priority=urgent, investigate=True
                out = json.loads(tool.handler(action="upsert", rule_id="r-part", kind="cluster_workers", interval_s=90))
                self.assertEqual(out["rule"]["interval_s"], 90)
                self.assertEqual(out["rule"]["confirm_failures"], 3)
                self.assertEqual(out["rule"]["priority"], "urgent")
                self.assertTrue(out["rule"]["investigate_on_alert"])
            finally:
                st.close()

    def test_brief_preview_command_supports_morning_midday_evening(self) -> None:
        class _FakeTG:
            def __init__(self) -> None:
                self.sent: list[tuple[int, str]] = []

            def send_message(self, chat_id: int, text: str, reply_markup=None, parse_mode=None):
                self.sent.append((chat_id, text))
                return {"message_id": len(self.sent)}

        hub = _FakeHub([])
        with tempfile.TemporaryDirectory() as td:
            brain = WagtailBrain(hub=hub, state_dir=td, chat_fn=lambda m, tools=None: {"role": "assistant", "content": "ok"})  # type: ignore[arg-type]
            api = _FakeTG()
            bot = WagtailTelegramBot(api, brain, allowed_user_ids={1001}, enable_watcher=True, polish_notifications=False)  # type: ignore[arg-type]
            try:
                bot.handle_update({"message": {"chat": {"id": 1001}, "from": {"id": 1001}, "text": "/brief"}})
                bot.handle_update({"message": {"chat": {"id": 1001}, "from": {"id": 1001}, "text": "/brief midday"}})
                bot.handle_update({"message": {"chat": {"id": 1001}, "from": {"id": 1001}, "text": "/brief evening"}})
                self.assertIn("手动预览", api.sent[0][1])
                self.assertIn("静音", api.sent[1][1])
                self.assertIn("静音", api.sent[2][1])
            finally:
                brain.close()

    def test_brief_includes_exact_chinese_weekday(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            st = WatchStore(td)
            w = UnifiedWatcher(st, tz_name="Asia/Shanghai")
            try:
                # 2026-12-07 is Monday (周一)
                text, _ = w.build_morning_brief(now_dt=dt.datetime(2026, 12, 7, 9, 0, tzinfo=SH_TZ))
                self.assertIn("2026-12-07 周一", text)
            finally:
                st.close()

    def test_multi_recipient_partial_failure_does_not_duplicate_delivery(self) -> None:
        class _PartialFailTG:
            def __init__(self) -> None:
                self.fail_b = True
                self.delivered: list[int] = []

            def send_message(self, chat_id: int, text: str, reply_markup=None, parse_mode=None):
                if chat_id == 2002 and self.fail_b:
                    raise RuntimeError("chat B transient error")
                self.delivered.append(chat_id)
                return {"message_id": len(self.delivered)}

        hub = _FakeHub([{"worker_id": "w1", "online": True, "active_jobs": []}])
        daytime = dt.datetime(2026, 12, 7, 14, 0, tzinfo=SH_TZ)
        with tempfile.TemporaryDirectory() as td:
            brain = WagtailBrain(hub=hub, state_dir=td, chat_fn=lambda m, tools=None: {"role": "assistant", "content": "ok"})  # type: ignore[arg-type]
            api = _PartialFailTG()
            bot = WagtailTelegramBot(
                api, brain, allowed_user_ids={1001, 2002}, notify_chat_ids={1001, 2002},
                enable_watcher=True, polish_notifications=False,
            )  # type: ignore[arg-type]
            try:
                brain.watcher.mark_brief_sent("morning", "2026-12-07")
                brain.watcher.mark_brief_sent("midday", "2026-12-07")
                brain.watch_store.upsert_rule(
                    rule_id="m1", kind="cluster_workers", name="M1", config={}, interval_s=60, cooldown_s=60, priority="urgent"
                )
                bot.tick_watcher(now_ts=1000.0, now_dt=daytime)
                hub.workers = [{"worker_id": "w1", "online": False, "active_jobs": []}]
                bot.tick_watcher(now_ts=1100.0, now_dt=daytime)
                self.assertEqual(api.delivered, [1001])
                api.fail_b = False
                bot.tick_watcher(now_ts=1120.0, now_dt=daytime)
                # Must be [1001, 2002], never [1001, 1001, 2002]
                self.assertEqual(api.delivered, [1001, 2002])
            finally:
                brain.close()

    def test_worker_recovery_reports_job_finished_during_offline(self) -> None:
        hub = _FakeHub([{"worker_id": "w1", "online": True, "active_jobs": ["job-x"]}])
        daytime = dt.datetime(2026, 12, 7, 14, 0, tzinfo=SH_TZ)
        with tempfile.TemporaryDirectory() as td:
            st = WatchStore(td)
            w = UnifiedWatcher(st, hub=hub)
            try:
                st.upsert_rule(
                    rule_id="rec", kind="cluster_workers", name="Rec", config={},
                    interval_s=60, cooldown_s=60, priority="urgent", confirm_failures=3,
                )
                w.poll_due(force=True, now_ts=1000.0, now_dt=daytime)
                hub.workers = [{"worker_id": "w1", "online": False, "active_jobs": []}]
                r1 = w.poll_due(force=True, now_ts=1100.0, now_dt=daytime)
                self.assertEqual(r1["immediate"], [])
                # Worker reconnects and job-x is gone -> must emit post-recovery job_done notice
                hub.workers = [{"worker_id": "w1", "online": True, "active_jobs": []}]
                r2 = w.poll_due(force=True, now_ts=1200.0, now_dt=daytime)
                self.assertEqual(len(r2["immediate"]), 1)
                self.assertTrue(r2["immediate"][0]["payload"].get("recovered_from_offline"))
            finally:
                st.close()

    def test_github_prs_tracks_reviews_and_comments_only_when_updated(self) -> None:
        daytime = dt.datetime(2026, 12, 7, 14, 0, tzinfo=SH_TZ)
        calls: list[str] = []
        pr_state = {"updated_at": "2026-12-07T01:00:00Z", "reviews": [], "comments": []}

        def fake_http(url: str, headers=None, timeout=15.0):
            calls.append(url)
            if "/pulls?" in url:
                return 200, json.dumps([{
                    "number": 3, "title": "Watcher", "draft": False,
                    "user": {"login": "winddd666"},
                    "head": {"sha": "abc1234567"},
                    "updated_at": pr_state["updated_at"],
                    "html_url": "https://github.com/winddd666/wagtail/pull/3",
                }])
            if "/pulls/3/reviews" in url:
                return 200, json.dumps(pr_state["reviews"])
            if "/issues/3/comments" in url:
                return 200, json.dumps(pr_state["comments"])
            raise AssertionError(url)

        with tempfile.TemporaryDirectory() as td:
            st = WatchStore(td)
            w = UnifiedWatcher(st, http_get=fake_http)
            try:
                st.upsert_rule(
                    rule_id="gh-pr-rev", kind="github_prs", name="PRs",
                    config={"repo": "winddd666/wagtail", "track_reviews": True},
                    interval_s=60, cooldown_s=60, priority="normal",
                )
                # Baseline -> 1 HTTP call (no review/comment fetch)
                w.poll_due(force=True, now_ts=1000.0, now_dt=daytime)
                self.assertEqual(len(calls), 1)
                # Idle PR (updated_at unchanged) -> still only 1 HTTP call, zero review fetch
                w.poll_due(force=True, now_ts=1100.0, now_dt=daytime)
                self.assertEqual(len(calls), 2)
                # New review + comment arrive and updated_at advances
                pr_state["updated_at"] = "2026-12-07T02:00:00Z"
                pr_state["reviews"] = [{
                    "id": 9001, "state": "COMMENTED", "submitted_at": "2026-12-07T02:00:00Z",
                    "user": {"login": "dot-workerr[bot]"}, "body": "LGTM, no P0/P1.",
                    "html_url": "https://github.com/winddd666/wagtail/pull/3#pullrequestreview-9001",
                }]
                pr_state["comments"] = [{
                    "id": 8001, "created_at": "2026-12-07T02:00:00Z",
                    "user": {"login": "qbot-worker[bot]"}, "body": "57 tests OK",
                    "html_url": "https://github.com/winddd666/wagtail/pull/3#issuecomment-8001",
                }]
                r3 = w.poll_due(force=True, now_ts=1200.0, now_dt=daytime)
                self.assertEqual(len(r3["immediate"]), 2)
                titles = [e["title"] for e in r3["immediate"]]
                self.assertTrue(any("dot-workerr[bot]: COMMENTED" in t for t in titles))
                self.assertTrue(any("qbot-worker[bot]" in t for t in titles))
            finally:
                st.close()

    def test_lore_list_atom_thread_dedup_and_author_override(self) -> None:
        daytime = dt.datetime(2026, 12, 7, 14, 0, tzinfo=SH_TZ)
        atom_v1 = """<?xml version="1.0" encoding="utf-8"?>
        <feed xmlns="http://www.w3.org/2005/Atom">
          <entry>
            <id>urn:uuid:1</id>
            <title>[PATCH v1] sched_ext: add fifo helper</title>
            <author><name>Alice</name><email>alice@example.com</email></author>
            <link href="https://lore.kernel.org/sched-ext/1/"/>
            <updated>2026-12-07T01:00:00Z</updated>
          </entry>
        </feed>"""
        atom_v2 = """<?xml version="1.0" encoding="utf-8"?>
        <feed xmlns="http://www.w3.org/2005/Atom">
          <entry>
            <id>urn:uuid:3</id>
            <title>Re: [PATCH v1] sched_ext: add fifo helper</title>
            <author><name>Tejun Heo</name><email>tj@kernel.org</email></author>
            <link href="https://lore.kernel.org/sched-ext/3/"/>
            <updated>2026-12-07T02:10:00Z</updated>
          </entry>
          <entry>
            <id>urn:uuid:2</id>
            <title>Re: [PATCH v1] sched_ext: add fifo helper</title>
            <author><name>Bob</name><email>bob@example.com</email></author>
            <link href="https://lore.kernel.org/sched-ext/2/"/>
            <updated>2026-12-07T02:00:00Z</updated>
          </entry>
          <entry>
            <id>urn:uuid:4</id>
            <title>[PATCH] sched_ext: new idle balancer</title>
            <author><name>Carol</name><email>carol@example.com</email></author>
            <link href="https://lore.kernel.org/sched-ext/4/"/>
            <updated>2026-12-07T02:20:00Z</updated>
          </entry>
        </feed>"""
        feed = {"body": atom_v1}
        with tempfile.TemporaryDirectory() as td:
            st = WatchStore(td)
            w = UnifiedWatcher(st, http_get=lambda u, h=None, t=15.0: (200, feed["body"]))
            try:
                st.upsert_rule(
                    rule_id="lore-scx", kind="lore_list", name="lore sched-ext",
                    config={"list": "sched-ext", "keywords": ["sched_ext"], "authors": ["tj@kernel.org"]},
                    interval_s=60, cooldown_s=60, priority="normal",
                )
                w.poll_due(force=True, now_ts=1000.0, now_dt=daytime)
                feed["body"] = atom_v2
                r2 = w.poll_due(force=True, now_ts=1100.0, now_dt=daytime)
                # Bob's reply on already-seen thread is deduped; Tejun (watched author) & Carol (new thread) fire
                self.assertEqual(len(r2["immediate"]), 2)
                summaries = [e["summary"] for e in r2["immediate"]]
                self.assertTrue(any("Tejun Heo" in s for s in summaries))
                self.assertTrue(any("Carol" in s for s in summaries))
                self.assertFalse(any("Bob" in s for s in summaries))
            finally:
                st.close()

    def test_gitlab_mrs_and_issues_watcher(self) -> None:
        daytime = dt.datetime(2026, 12, 7, 14, 0, tzinfo=SH_TZ)
        mr_data = [{"iid": 12, "title": "Fix DRM", "author": {"username": "dev"}, "draft": True, "sha": "1111111111", "user_notes_count": 0, "updated_at": "2026-12-07T01:00:00Z", "web_url": "https://gitlab.example.com/g/r/-/merge_requests/12"}]
        issue_data = [{"iid": 5, "title": "Bug A", "labels": ["bug"], "user_notes_count": 1, "updated_at": "2026-12-07T01:00:00Z", "web_url": "https://gitlab.example.com/g/r/-/issues/5"}]

        def fake_http(url, headers=None, timeout=15.0):
            if "merge_requests" in url:
                return 200, json.dumps(mr_data)
            return 200, json.dumps(issue_data)

        with tempfile.TemporaryDirectory() as td:
            st = WatchStore(td)
            w = UnifiedWatcher(st, http_get=fake_http)
            try:
                st.upsert_rule(
                    rule_id="gl-mr", kind="gitlab_mrs", name="GL MR",
                    config={"base_url": "https://gitlab.example.com", "project": "g/r"},
                    interval_s=60, cooldown_s=60, priority="normal",
                )
                st.upsert_rule(
                    rule_id="gl-iss", kind="gitlab_issues", name="GL Issue",
                    config={"base_url": "https://gitlab.example.com", "project": "g/r"},
                    interval_s=60, cooldown_s=60, priority="normal",
                )
                w.poll_due(force=True, now_ts=1000.0, now_dt=daytime)
                mr_data[0]["draft"] = False
                mr_data[0]["user_notes_count"] = 2
                issue_data[0]["user_notes_count"] = 3
                r2 = w.poll_due(force=True, now_ts=1100.0, now_dt=daytime)
                self.assertEqual(len(r2["immediate"]), 2)
                self.assertTrue(any("转为 Ready" in e["summary"] and "评论 0→2" in e["summary"] for e in r2["immediate"]))
                self.assertTrue(any("评论 1→3" in e["summary"] for e in r2["immediate"]))
            finally:
                st.close()

    def test_webpage_marker_slicing_and_added_lines_diff(self) -> None:
        daytime = dt.datetime(2026, 12, 7, 14, 0, tzinfo=SH_TZ)
        pages = {
            "html": "<html><body><div>HEADER</div><!--START--><p>HW1 due Dec 1</p><!--END--><footer>Clock 12:00</footer></body></html>"
        }
        with tempfile.TemporaryDirectory() as td:
            st = WatchStore(td)
            w = UnifiedWatcher(st, http_get=lambda u, h=None, t=15.0: (200, pages["html"]))
            try:
                st.upsert_rule(
                    rule_id="course-hw", kind="webpage", name="课程作业",
                    config={"url": "https://course.example.edu/hw", "start_marker": "<!--START-->", "end_marker": "<!--END-->"},
                    interval_s=60, cooldown_s=60, priority="normal",
                )
                w.poll_due(force=True, now_ts=1000.0, now_dt=daytime)
                # Footer clock change outside markers -> NO alert
                pages["html"] = "<html><body><div>HEADER</div><!--START--><p>HW1 due Dec 1</p><!--END--><footer>Clock 12:05</footer></body></html>"
                r1 = w.poll_due(force=True, now_ts=1100.0, now_dt=daytime)
                self.assertEqual(r1["immediate"], [])
                # New assignment added inside markers -> alert includes exact added line
                pages["html"] = "<html><body><div>HEADER</div><!--START--><p>HW1 due Dec 1</p><p>HW2 due Dec 14</p><!--END--><footer>Clock 12:05</footer></body></html>"
                r2 = w.poll_due(force=True, now_ts=1200.0, now_dt=daytime)
                self.assertEqual(len(r2["immediate"]), 1)
                self.assertIn("HW2 due Dec 14", r2["immediate"][0]["summary"])
            finally:
                st.close()

    def test_script_probe_allowlist_items_and_auth_expired(self) -> None:
        daytime = dt.datetime(2026, 12, 7, 14, 0, tzinfo=SH_TZ)
        with tempfile.TemporaryDirectory() as td:
            st = WatchStore(td)
            w = UnifiedWatcher(st)
            wdir = pathlib.Path(td) / "watchers"
            wdir.mkdir(parents=True, exist_ok=True)
            mode_file = pathlib.Path(td) / "mode.txt"
            probe = wdir / "demo_probe.py"
            probe.write_text(
                f"import json, pathlib\n"
                f"m = pathlib.Path({str(mode_file)!r}).read_text().strip()\n"
                f"if m == 'base':\n"
                f"    print(json.dumps({{'items': [{{'id': 'hw1', 'title': 'HW1'}}]}}))\n"
                f"elif m == 'new':\n"
                f"    print(json.dumps({{'items': [{{'id': 'hw1', 'title': 'HW1'}}, {{'id': 'hw2', 'title': 'HW2 posted', 'summary': 'Due Friday'}}]}}))\n"
                f"else:\n"
                f"    print(json.dumps({{'auth_expired': True, 'message': '教学立方 Cookie 已过期'}}))\n",
                encoding="utf-8",
            )
            try:
                # Path traversal must fail safely
                st.upsert_rule(rule_id="bad-script", kind="script", name="Bad", config={"script": "../evil.py"}, interval_s=60, cooldown_s=60)
                bad_res = w.poll_due(force=True, rule_id="bad-script", now_ts=1000.0, now_dt=daytime)
                self.assertFalse(bad_res["results"][0]["ok"])

                st.upsert_rule(rule_id="demo-script", kind="script", name="教学立方", config={"script": "demo_probe.py"}, interval_s=60, cooldown_s=60, priority="normal")
                mode_file.write_text("base")
                w.poll_due(force=True, rule_id="demo-script", now_ts=1000.0, now_dt=daytime)

                mode_file.write_text("new")
                r_new = w.poll_due(force=True, rule_id="demo-script", now_ts=1100.0, now_dt=daytime)
                self.assertEqual(len(r_new["immediate"]), 1)
                self.assertIn("HW2 posted", r_new["immediate"][0]["title"])

                mode_file.write_text("expired")
                r_exp = w.poll_due(force=True, rule_id="demo-script", now_ts=1200.0, now_dt=daytime)
                self.assertEqual(len(r_exp["immediate"]), 1)
                self.assertIn("登录态已过期", r_exp["immediate"][0]["title"])
            finally:
                st.close()

    def test_external_ingest_event_dedup_and_quiet_hours(self) -> None:
        daytime = dt.datetime(2026, 12, 7, 14, 0, tzinfo=SH_TZ)
        night = dt.datetime(2026, 12, 7, 23, 50, tzinfo=SH_TZ)
        with tempfile.TemporaryDirectory() as td:
            st = WatchStore(td)
            try:
                r1 = st.ingest_external_event(
                    source="changedetection", title="课程公告更新", summary="新增作业3",
                    dedup_key="cd-1", url="https://course.example.edu", priority="normal", now_dt=daytime,
                )
                self.assertTrue(r1["ok"] and not r1["duplicate"])
                self.assertEqual(r1["delivery_status"], "pending_immediate")
                # Duplicate dedup_key suppressed
                r_dup = st.ingest_external_event(
                    source="changedetection", title="课程公告更新", summary="新增作业3",
                    dedup_key="cd-1", priority="normal", now_dt=daytime,
                )
                self.assertTrue(r_dup["duplicate"])
                # Quiet hours -> queued_digest
                r_night = st.ingest_external_event(
                    source="changedetection", title="夜间更新", summary="详情",
                    dedup_key="cd-2", priority="normal", now_dt=night,
                )
                self.assertEqual(r_night["delivery_status"], "queued_digest")
            finally:
                st.close()

    def test_github_prs_retries_after_503_and_does_not_replay_old_reviews(self) -> None:
        daytime = dt.datetime(2026, 12, 7, 14, 0, tzinfo=SH_TZ)
        pr_state = {
            "updated_at": "2026-12-07T01:00:00Z",
            "fail_rev": False,
            "reviews": [
                {"id": 100, "state": "COMMENTED", "submitted_at": "2026-12-07T00:30:00Z", "user": {"login": "old"}, "body": "old rev"},
            ],
            "comments": [],
        }

        def fake_http(url: str, headers=None, timeout=15.0):
            if "/pulls?" in url:
                return 200, json.dumps([{
                    "number": 4, "title": "Stage 2", "draft": False,
                    "user": {"login": "winddd666"}, "head": {"sha": "1111111111"},
                    "updated_at": pr_state["updated_at"], "html_url": "https://github.com/winddd666/wagtail/pull/4",
                }])
            if "/pulls/4/reviews" in url:
                if pr_state["fail_rev"]:
                    return 503, "Service Unavailable"
                return 200, json.dumps(pr_state["reviews"])
            return 200, json.dumps(pr_state["comments"])

        with tempfile.TemporaryDirectory() as td:
            st = WatchStore(td)
            w = UnifiedWatcher(st, http_get=fake_http)
            try:
                st.upsert_rule(
                    rule_id="gh-503", kind="github_prs", name="PR 503",
                    config={"repo": "winddd666/wagtail", "track_reviews": True},
                    interval_s=60, cooldown_s=60, priority="normal",
                )
                # Baseline + 1 idle poll
                w.poll_due(force=True, now_ts=1000.0, now_dt=daytime)
                w.poll_due(force=True, now_ts=1100.0, now_dt=daytime)

                # New review arrives, updated_at advances, but reviews endpoint returns 503
                pr_state["updated_at"] = "2026-12-07T02:00:00Z"
                pr_state["reviews"].append({
                    "id": 200, "state": "CHANGES_REQUESTED", "submitted_at": "2026-12-07T02:00:00Z",
                    "user": {"login": "qbot-worker[bot]"}, "body": "Fix P1",
                })
                pr_state["fail_rev"] = True
                r_503 = w.poll_due(force=True, now_ts=1200.0, now_dt=daytime)
                self.assertEqual(r_503["immediate"], [])

                # Next poll: reviews endpoint recovers, PR updated_at did NOT change -> must retry and emit ONLY new review #200 (never replay #100)
                pr_state["fail_rev"] = False
                r_rec = w.poll_due(force=True, now_ts=1300.0, now_dt=daytime)
                self.assertEqual(len(r_rec["immediate"]), 1)
                self.assertIn("qbot-worker[bot]", r_rec["immediate"][0]["title"])
            finally:
                st.close()

    def test_script_probe_strips_secret_env_vars(self) -> None:
        import os
        daytime = dt.datetime(2026, 12, 7, 14, 0, tzinfo=SH_TZ)
        with tempfile.TemporaryDirectory() as td:
            st = WatchStore(td)
            w = UnifiedWatcher(st)
            wdir = pathlib.Path(td) / "watchers"
            wdir.mkdir(parents=True, exist_ok=True)
            (wdir / "env_check.py").write_text(
                "import json, os\n"
                "leaked = 'WAGTAIL_TEST_SECRET' in os.environ\n"
                "print(json.dumps({'items': [{'id': 'e1', 'title': 'leaked=' + str(leaked)}]}))\n",
                encoding="utf-8",
            )
            os.environ["WAGTAIL_TEST_SECRET"] = "top-secret-value"
            try:
                st.upsert_rule(rule_id="env-test", kind="script", name="Env", config={"script": "env_check.py"}, interval_s=60, cooldown_s=60)
                # Baseline
                w.poll_due(force=True, now_ts=1000.0, now_dt=daytime)
                # Mutate script id to verify output content
                (wdir / "env_check.py").write_text(
                    "import json, os\n"
                    "leaked = 'WAGTAIL_TEST_SECRET' in os.environ\n"
                    "print(json.dumps({'items': [{'id': 'e2', 'title': 'leaked=' + str(leaked)}]}))\n",
                    encoding="utf-8",
                )
                r2 = w.poll_due(force=True, now_ts=1100.0, now_dt=daytime)
                self.assertEqual(len(r2["immediate"]), 1)
                self.assertIn("leaked=False", r2["immediate"][0]["title"])
            finally:
                os.environ.pop("WAGTAIL_TEST_SECRET", None)
                st.close()

    def test_github_prs_auto_dispatch_granularity_dedup_and_daily_cap(self) -> None:
        daytime = dt.datetime(2026, 12, 7, 14, 0, tzinfo=SH_TZ)
        pr_list: list[dict] = []
        comments_map: dict[int, list[dict]] = {}
        reviews_map: dict[int, list[dict]] = {}

        def fake_http(url: str, headers=None, timeout=15.0):
            if "/pulls?" in url:
                return 200, json.dumps(pr_list)
            for num, cmts in comments_map.items():
                if f"/issues/{num}/comments" in url:
                    return 200, json.dumps(cmts)
            for num, revs in reviews_map.items():
                if f"/pulls/{num}/reviews" in url:
                    return 200, json.dumps(revs)
            return 200, "[]"

        with tempfile.TemporaryDirectory() as td:
            st = WatchStore(td)
            w = UnifiedWatcher(st, http_get=fake_http)
            try:
                st.upsert_rule(
                    rule_id="gh-auto",
                    kind="github_prs",
                    name="PR Auto",
                    config={
                        "repo": "winddd666/wagtail",
                        "track_reviews": True,
                        "auto_dispatch": {
                            "workers": ["qbot", "dot"],
                            "on_events": ["pr_open", "pr_ready", "pr_review_cmd"],
                            "mode": "auto",
                            "max_daily": 2,
                            "command_authors": ["winddd666"],
                        },
                    },
                    interval_s=60,
                    cooldown_s=0,
                    priority="normal",
                )
                # Baseline empty
                w.poll_due(force=True, now_ts=1000.0, now_dt=daytime)

                # 1. Draft PR opens -> pr_open_draft -> must NOT trigger auto_dispatch
                pr_list.append({
                    "number": 10, "title": "Draft feat", "draft": True,
                    "user": {"login": "winddd666"}, "head": {"sha": "aaaaaaaaaa"},
                    "updated_at": "2026-12-07T01:00:00Z", "html_url": "https://github.com/winddd666/wagtail/pull/10",
                })
                r_draft = w.poll_due(force=True, now_ts=1100.0, now_dt=daytime)
                self.assertEqual(w.plan_auto_dispatches(r_draft["immediate"], now_dt=daytime), [])

                # 2. Ordinary commit while draft -> pr_update -> must NOT trigger
                pr_list[0]["head"] = {"sha": "bbbbbbbbbb"}
                pr_list[0]["updated_at"] = "2026-12-07T01:10:00Z"
                r_upd = w.poll_due(force=True, now_ts=1200.0, now_dt=daytime)
                self.assertEqual(w.plan_auto_dispatches(r_upd["immediate"], now_dt=daytime), [])

                # 3. Draft -> Ready -> pr_ready -> triggers both qbot & dot (daily count 1/2)
                pr_list[0]["draft"] = False
                pr_list[0]["updated_at"] = "2026-12-07T01:20:00Z"
                r_ready = w.poll_due(force=True, now_ts=1300.0, now_dt=daytime)
                plans_ready = w.plan_auto_dispatches(r_ready["immediate"], now_dt=daytime)
                self.assertEqual(len(plans_ready), 1)
                self.assertEqual(plans_ready[0]["workers"], ["qbot", "dot"])
                self.assertEqual(plans_ready[0]["event_type"], "pr_ready")
                # Persist dedup + daily count as executor would
                for wk in plans_ready[0]["workers"]:
                    st.set_meta(f"auto_disp:gh-auto:{plans_ready[0]['dedup_scope']}:{wk}", "t1")
                st.set_meta(plans_ready[0]["day_meta_key"], "1")
                # Re-evaluating same event is deduped
                self.assertEqual(w.plan_auto_dispatches(r_ready["immediate"], now_dt=daytime), [])

                # 4. Non-owner /review comment + bot review -> must NOT trigger
                pr_list[0]["updated_at"] = "2026-12-07T01:30:00Z"
                comments_map[10] = [
                    {"id": 501, "created_at": "2026-12-07T01:30:00Z", "user": {"login": "stranger"}, "body": "/review"},
                ]
                reviews_map[10] = [
                    {"id": 601, "state": "COMMENTED", "submitted_at": "2026-12-07T01:30:00Z", "user": {"login": "qbot-worker[bot]"}, "body": "LGTM"},
                ]
                r_noise = w.poll_due(force=True, now_ts=1400.0, now_dt=daytime)
                self.assertEqual(w.plan_auto_dispatches(r_noise["immediate"], now_dt=daytime), [])

                # 5. Owner /review qbot -> triggers ONLY qbot (daily count 2/2)
                pr_list[0]["updated_at"] = "2026-12-07T01:40:00Z"
                comments_map[10].append(
                    {"id": 502, "created_at": "2026-12-07T01:40:00Z", "user": {"login": "winddd666"}, "body": "/review qbot"},
                )
                r_cmd = w.poll_due(force=True, now_ts=1500.0, now_dt=daytime)
                plans_cmd = w.plan_auto_dispatches(r_cmd["immediate"], now_dt=daytime)
                self.assertEqual(len(plans_cmd), 1)
                self.assertEqual(plans_cmd[0]["workers"], ["qbot"])
                self.assertEqual(plans_cmd[0]["event_type"], "pr_review_cmd")
                st.set_meta(plans_cmd[0]["day_meta_key"], "2")

                # 6. Next owner /review exceeds max_daily=2 -> blocked by daily budget
                pr_list[0]["updated_at"] = "2026-12-07T01:50:00Z"
                comments_map[10].append(
                    {"id": 503, "created_at": "2026-12-07T01:50:00Z", "user": {"login": "winddd666"}, "body": "/review"},
                )
                r_cap = w.poll_due(force=True, now_ts=1600.0, now_dt=daytime)
                self.assertEqual(w.plan_auto_dispatches(r_cap["immediate"], now_dt=daytime), [])
            finally:
                st.close()

    def test_telegram_bot_tick_watcher_auto_dispatch_auto_and_confirm_modes(self) -> None:
        from .worker_tools import ExternalWorkerTools

        daytime = dt.datetime(2026, 12, 7, 14, 0, tzinfo=SH_TZ)
        pr_list: list[dict] = []
        dispatched_calls: list[tuple[str, dict]] = []

        def fake_gh(url: str, headers=None, timeout=15.0):
            if "/pulls?" in url:
                return 200, json.dumps(pr_list)
            return 200, "[]"

        def fake_worker_http(method, url, headers, body, timeout):
            payload = json.loads(body.decode("utf-8"))
            dispatched_calls.append((url, payload))
            return 202, '{"ok":true}'

        class _FakeTG:
            def __init__(self) -> None:
                self.sent: list[tuple[int, str, dict | None]] = []
                self.cb_acks: list[str] = []

            def send_message(self, chat_id: int, text: str, reply_markup=None, parse_mode=None):
                self.sent.append((chat_id, text, reply_markup))
                return {"message_id": len(self.sent)}

            def answer_callback_query(self, cb_id: str, text: str = ""):
                self.cb_acks.append(text)

        with tempfile.TemporaryDirectory() as td:
            base = pathlib.Path(td)
            wdir = base / "workers"
            wdir.mkdir(parents=True, exist_ok=True)
            (wdir / "qbot-webhook.json").write_text(json.dumps({"url": "https://qbot.local/hook", "token": "tok"}), encoding="utf-8")
            (wdir / "dot-mail.json").write_text(
                json.dumps({"provider": "resend", "api_key": "re_test", "from": "bot@example.com", "to": "dot@example.com"}),
                encoding="utf-8",
            )
            brain = WagtailBrain(
                hub=_FakeHub([]),  # type: ignore[arg-type]
                state_dir=base,
                chat_fn=lambda m, tools=None: {"role": "assistant", "content": "已派发。"},
                worker_tools_factory=lambda: ExternalWorkerTools(base, config_dirs=[wdir], http_request=fake_worker_http),
            )
            brain.watcher._http_get = fake_gh  # type: ignore[assignment]
            brain.watcher._http_get_ex = None
            api = _FakeTG()
            bot = WagtailTelegramBot(
                api, brain, allowed_user_ids={1001}, notify_chat_ids={1001},
                enable_watcher=True, polish_notifications=False,
            )  # type: ignore[arg-type]
            try:
                brain.watcher.mark_brief_sent("morning", "2026-12-07")
                brain.watcher.mark_brief_sent("midday", "2026-12-07")
                brain.watch_store.upsert_rule(
                    rule_id="gh-auto-live",
                    kind="github_prs",
                    name="Wagtail PRs",
                    config={
                        "repo": "winddd666/wagtail",
                        "auto_dispatch": {
                            "workers": ["qbot", "dot"],
                            "on_events": ["pr_open", "pr_ready", "pr_review_cmd"],
                            "mode": "auto",
                            "max_daily": 4,
                        },
                    },
                    interval_s=60,
                    cooldown_s=600,
                    priority="normal",
                )
                # Baseline
                bot.tick_watcher(now_ts=1000.0, now_dt=daytime)
                # PR #11 opens -> triggers auto dispatch to both qbot and dot
                pr_list.append({
                    "number": 11, "title": "Auto feat", "draft": False,
                    "user": {"login": "winddd666"}, "head": {"sha": "1111111111"},
                    "updated_at": "2026-12-07T02:00:00Z", "html_url": "https://github.com/winddd666/wagtail/pull/11",
                })
                t1 = bot.tick_watcher(now_ts=1100.0, now_dt=daytime)
                self.assertEqual(t1["auto_dispatched"], 1)
                self.assertEqual(len(dispatched_calls), 2)
                self.assertTrue(any("自动派发审查" in m[1] for m in api.sent))

                # Second PR #12 opens DURING cooldown (queued_digest, not immediate) -> still auto-dispatches!
                pr_list.append({
                    "number": 12, "title": "Second PR in cooldown", "draft": False,
                    "user": {"login": "winddd666"}, "head": {"sha": "2222222222"},
                    "updated_at": "2026-12-07T02:02:00Z", "html_url": "https://github.com/winddd666/wagtail/pull/12",
                })
                t2 = bot.tick_watcher(now_ts=1200.0, now_dt=daytime)
                self.assertEqual(t2["auto_dispatched"], 1)
                self.assertEqual(len(dispatched_calls), 4)

                # Switch rule to confirm mode & open PR #13 -> stages approval card, no dispatch until button clicked
                brain.watch_store.upsert_rule(
                    rule_id="gh-auto-live",
                    kind="github_prs",
                    name="Wagtail PRs",
                    config={
                        "repo": "winddd666/wagtail",
                        "auto_dispatch": {
                            "workers": ["qbot", "dot"],
                            "on_events": ["pr_open"],
                            "mode": "confirm",
                            "max_daily": 4,
                        },
                    },
                    interval_s=60,
                    cooldown_s=0,
                    priority="normal",
                )
                pr_list.append({
                    "number": 13, "title": "Confirm PR", "draft": False,
                    "user": {"login": "winddd666"}, "head": {"sha": "3333333333"},
                    "updated_at": "2026-12-07T02:05:00Z", "html_url": "https://github.com/winddd666/wagtail/pull/13",
                })
                t3 = bot.tick_watcher(now_ts=1300.0, now_dt=daytime)
                self.assertEqual(t3["auto_dispatched"], 1)
                self.assertEqual(len(dispatched_calls), 4)  # Still 4 before approval!
                card = next(m for m in api.sent if m[2] is not None)
                cb_data = card[2]["inline_keyboard"][0][0]["callback_data"]
                self.assertTrue(cb_data.startswith("approve:wdisp-"))
                bot.handle_update({
                    "callback_query": {
                        "id": "cb-confirm-1",
                        "from": {"id": 1001},
                        "data": cb_data,
                        "message": {"chat": {"id": 1001}},
                    }
                })
                self.assertEqual(len(dispatched_calls), 6)

                # Confirm mode must NOT overwrite an active pending_approval (defer without marking dedup)
                st_cur = brain.sessions.load("tg-1001")
                st_cur["pending_approval"] = {"approval_id": "apr-manual-busy", "kind": "hub", "action": "job_start", "worker_id": "w1", "params": {}}
                brain.sessions.save(st_cur)
                pr_list.append({
                    "number": 14, "title": "Busy confirm PR", "draft": False,
                    "user": {"login": "winddd666"}, "head": {"sha": "4444444444"},
                    "updated_at": "2026-12-07T02:10:00Z", "html_url": "https://github.com/winddd666/wagtail/pull/14",
                })
                t4 = bot.tick_watcher(now_ts=1400.0, now_dt=daytime)
                self.assertEqual(t4["auto_dispatched"], 0)
                self.assertEqual(brain.sessions.load("tg-1001")["pending_approval"]["approval_id"], "apr-manual-busy")
            finally:
                brain.close()

    def test_targeted_github_prs_issues_commits_gitlab_iid_and_dot_r3_guards(self) -> None:
        daytime = dt.datetime(2026, 12, 7, 14, 0, tzinfo=SH_TZ)
        pr_obj = {
            "number": 777, "title": "Explore discovery", "state": "open", "merged": False,
            "draft": False, "user": {"login": "winddd666"}, "head": {"sha": "1111111111"},
            "updated_at": "2026-12-07T01:00:00Z", "html_url": "https://github.com/cwuom/NeriPlayer/pull/777",
        }
        pr_comments: list[dict] = []
        issue_obj = {
            "number": 4010, "title": "scx_lavd EM", "state": "open", "labels": [],
            "comments": 2, "updated_at": "2026-12-07T01:00:00Z", "html_url": "https://github.com/sched-ext/scx/issues/4010",
        }
        commits_list = [
            {"sha": "aaaaaaaaaaaa", "commit": {"message": "init", "author": {"name": "xzq"}}, "parents": [{"sha": "0"}], "html_url": "https://github.com/winddd666/wagtail/commit/aaa"},
        ]
        gl_mr = {
            "iid": 694, "title": "realtek 3274:9011", "author": {"username": "xzq"},
            "state": "opened", "draft": False, "sha": "1234567890", "user_notes_count": 3,
            "updated_at": "2026-12-07T01:00:00Z", "web_url": "https://gitlab.freedesktop.org/libfprint/libfprint/-/merge_requests/694",
        }

        def fake_http(url: str, headers=None, timeout=15.0):
            if "/pulls/777/reviews" in url:
                return 200, "[]"
            if "/issues/777/comments" in url:
                return 200, json.dumps(pr_comments)
            if "/pulls/777" in url:
                return 200, json.dumps(pr_obj)
            if "/issues/4010" in url:
                return 200, json.dumps(issue_obj)
            if "/commits?" in url:
                return 200, json.dumps(commits_list)
            if "/merge_requests/694" in url:
                return 200, json.dumps(gl_mr)
            raise AssertionError(url)

        with tempfile.TemporaryDirectory() as td:
            st = WatchStore(td)
            w = UnifiedWatcher(st, http_get=fake_http)
            try:
                st.upsert_rule(
                    rule_id="np-pr", kind="github_prs", name="NP PR",
                    config={
                        "repo": "cwuom/NeriPlayer", "numbers": [777], "track_reviews": True,
                        "auto_dispatch": {"workers": ["qbot", "dot"], "mode": "confrim", "command_authors": ["winddd666"]},
                    },
                    interval_s=60, cooldown_s=0,
                )
                st.upsert_rule(
                    rule_id="scx-iss", kind="github_issues", name="SCX Iss",
                    config={"repo": "sched-ext/scx", "numbers": [4010]},
                    interval_s=60, cooldown_s=0,
                )
                st.upsert_rule(
                    rule_id="wt-cmts", kind="github_commits", name="WT Commits",
                    config={"repo": "winddd666/wagtail", "branch": "main"},
                    interval_s=60, cooldown_s=0,
                )
                st.upsert_rule(
                    rule_id="gl-694", kind="gitlab_mrs", name="GL 694",
                    config={"base_url": "https://gitlab.freedesktop.org", "project": "libfprint/libfprint", "iids": [694]},
                    interval_s=60, cooldown_s=0,
                )
                # Baseline
                w.poll_due(force=True, now_ts=1000.0, now_dt=daytime)

                # Mutate all 4 + test /review dott typo guard & unknown mode fail-closed
                pr_obj["state"] = "closed"
                pr_obj["merged"] = True
                pr_obj["updated_at"] = "2026-12-07T02:00:00Z"
                pr_comments.append({"id": 901, "created_at": "2026-12-07T02:00:00Z", "user": {"login": "winddd666"}, "body": "/review dott"})
                issue_obj["comments"] = 3
                issue_obj["state"] = "closed"
                issue_obj["updated_at"] = "2026-12-07T02:00:00Z"
                commits_list.insert(0, {
                    "sha": "bbbbbbbbbbbb", "commit": {"message": "Merge pull request #4", "author": {"name": "xzq"}},
                    "parents": [{"sha": "a"}, {"sha": "c"}], "html_url": "https://github.com/winddd666/wagtail/commit/bbb",
                })
                gl_mr["user_notes_count"] = 4
                gl_mr["state"] = "merged"

                r2 = w.poll_due(force=True, now_ts=1100.0, now_dt=daytime)
                titles = [e["title"] for e in r2["immediate"]]
                self.assertTrue(any("已合并 (merged)" in t for t in titles))
                self.assertTrue(any("Issue #4010 状态更新" in t for t in titles))
                self.assertTrue(any("合并提交 bbbbbbb" in t for t in titles))
                self.assertTrue(any("MR !694 更新" in t for t in titles))
                # /review dott typo must NOT trigger auto_dispatch
                self.assertEqual(w.plan_auto_dispatches(r2["immediate"], now_dt=daytime), [])
                # Unknown mode 'confrim' must fail closed to 'confirm'
                fake_open_ev = {
                    "rule_id": "np-pr",
                    "payload": {"event_type": "pr_open", "repo": "cwuom/NeriPlayer", "pr_number": 888, "head_sha": "abc", "author": "winddd666"},
                }
                plans = w.plan_auto_dispatches([fake_open_ev], now_dt=daytime)
                self.assertEqual(len(plans), 1)
                self.assertEqual(plans[0]["mode"], "confirm")
            finally:
                st.close()

    def test_github_prs_304_idle_and_pending_comment_retry(self) -> None:
        daytime = dt.datetime(2026, 12, 10, 14, 0, tzinfo=SH_TZ)
        pr_state = {
            "mode": "200",
            "updated_at": "2026-12-10T01:00:00Z",
            "fail_comments": False,
            "comments": [],
            "reviews": [],
        }
        calls: list[str] = []

        def fake_fetch(url: str, headers=None, timeout=15.0):
            calls.append(url)
            if "/pulls?" in url:
                if pr_state["mode"] == "304":
                    return 304, "", {"etag": '"etag-v1"'}
                return 200, json.dumps([{
                    "number": 15, "title": "Group C", "draft": False,
                    "user": {"login": "winddd666"}, "head": {"sha": "e10526aaaa"},
                    "updated_at": pr_state["updated_at"],
                    "html_url": "https://github.com/winddd666/wagtail/pull/15",
                }]), {"etag": '"etag-v1"'}
            if "/pulls/15/reviews" in url:
                return 200, json.dumps(pr_state["reviews"]), {}
            if "/issues/15/comments" in url:
                if pr_state["fail_comments"]:
                    return 503, "Service Unavailable", {}
                return 200, json.dumps(pr_state["comments"]), {}
            raise AssertionError(url)

        def fake_get(url: str, headers=None, timeout=15.0):
            status, body, _ = fake_fetch(url, headers, timeout)
            return status, body

        with tempfile.TemporaryDirectory() as td:
            st = WatchStore(td)
            w = UnifiedWatcher(st, http_get=fake_get)
            w._http_get_ex = fake_fetch
            try:
                st.upsert_rule(
                    rule_id="gh-pr-304", kind="github_prs", name="PR 304",
                    config={"repo": "winddd666/wagtail", "track_reviews": True},
                    interval_s=60, cooldown_s=0, priority="normal",
                )
                # 1) 200 init
                r1 = w.poll_due(force=True, now_ts=1000.0, now_dt=daytime)
                self.assertTrue(r1["results"][0]["ok"])

                # 2) 304 idle (no sub-endpoint debt) -> must NOT raise NameError and must not call sub-endpoints
                pr_state["mode"] = "304"
                calls.clear()
                r2 = w.poll_due(force=True, now_ts=1100.0, now_dt=daytime)
                self.assertTrue(r2["results"][0]["ok"])
                self.assertEqual(r2["immediate"], [])
                self.assertEqual(len(calls), 1)

                # 3) 200 with updated_at advance, comments endpoint 503 -> creates comment sync debt
                pr_state["mode"] = "200"
                pr_state["updated_at"] = "2026-12-10T02:00:00Z"
                pr_state["fail_comments"] = True
                r3 = w.poll_due(force=True, now_ts=1200.0, now_dt=daytime)
                self.assertTrue(r3["results"][0]["ok"])

                # 4) Next poll returns 304 on PR list, comments endpoint recovers -> must retry & emit comment
                pr_state["mode"] = "304"
                pr_state["fail_comments"] = False
                pr_state["comments"] = [{
                    "id": 99901, "created_at": "2026-12-10T02:00:00Z",
                    "user": {"login": "winddd666"}, "body": "/review",
                    "html_url": "https://github.com/winddd666/wagtail/pull/15#issuecomment-99901",
                }]
                r4 = w.poll_due(force=True, now_ts=1300.0, now_dt=daytime)
                self.assertTrue(r4["results"][0]["ok"])
                self.assertTrue(any("/review" in e["summary"] for e in r4["immediate"]))
            finally:
                st.close()

    def test_cluster_workers_silences_cancelled_and_short_shell_jobs_and_investigates_only_failures(self) -> None:
        daytime = dt.datetime(2026, 12, 18, 12, 0, tzinfo=SH_TZ)
        job_states = {
            "job-cancel": {"status": "cancelled", "exit_code": -2, "reason": "requested", "label": "shell:python exp.py", "elapsed_s": 40.0},
            "job-short": {"status": "succeeded", "exit_code": 0, "reason": "completed", "label": "shell:python test.py", "elapsed_s": 35.0},
            "job-long-ok": {"status": "succeeded", "exit_code": 0, "reason": "completed", "label": "shell:python train.py", "elapsed_s": 600.0},
            "job-fail": {"status": "failed", "exit_code": 1, "reason": "error", "label": "shell:python train.py", "elapsed_s": 25.0},
        }

        class _JobStatusHub:
            def __init__(self, active: list[dict]):
                self.active = list(active)
                self.probed_ids: list[str] = []

            def list_workers(self):
                return [{"worker_id": "nju-beast", "online": True, "active_jobs": list(self.active)}]

            def run_readonly_task(self, _wid: str, task_type: str, payload: dict, **_kw):
                if task_type == "job_status":
                    jid = payload["job_id"]
                    self.probed_ids.append(jid)
                    if jid in job_states:
                        return {"status": "completed", "result": job_states[jid]}
                return {"status": "failed"}

        with tempfile.TemporaryDirectory() as td:
            st = WatchStore(td)
            # Use realistic dict-shaped active_jobs as emitted by worker/control_plane
            hub = _JobStatusHub([
                {"job_id": jid, "label": info["label"], "status": "running"}
                for jid, info in job_states.items()
            ])
            w = UnifiedWatcher(st, hub=hub)  # type: ignore[arg-type]
            try:
                st.upsert_rule(
                    rule_id="cluster-noise-test",
                    kind="cluster_workers",
                    name="Cluster Health",
                    config={},
                    interval_s=60,
                    cooldown_s=0,
                    priority="urgent",
                    investigate_on_alert=True,
                )
                # Baseline with all 4 jobs active
                w.poll_due(force=True, now_ts=1000.0, now_dt=daytime)

                # All 4 jobs finish
                hub.active = []
                r2 = w.poll_due(force=True, now_ts=1100.0, now_dt=daytime)
                ev_by_job = {e["payload"]["job_id"]: e for e in r2["immediate"]}

                # Cancelled & short succeeded shell jobs are silenced completely
                self.assertNotIn("job-cancel", ev_by_job)
                self.assertNotIn("job-short", ev_by_job)
                # Long succeeded job notifies WITHOUT triggering ops investigation
                self.assertIn("job-long-ok", ev_by_job)
                self.assertFalse(ev_by_job["job-long-ok"]["payload"]["investigate"])
                # Failed job alerts AND triggers ops investigation
                self.assertIn("job-fail", ev_by_job)
                self.assertTrue(ev_by_job["job-fail"]["payload"]["investigate"])
                self.assertEqual(sorted(hub.probed_ids), sorted(job_states.keys()))
            finally:
                st.close()

    def test_proactive_watcher_delivery_is_recorded_in_chat_session_context(self) -> None:
        import threading

        class _MiniTG:
            def __init__(self) -> None:
                self.sent: list[tuple[int, str]] = []

            def send_message(self, chat_id: int, text: str, **_kw):
                self.sent.append((chat_id, text))
                return {"message_id": len(self.sent)}

        with tempfile.TemporaryDirectory() as td:
            entered_llm = threading.Event()
            release_llm = threading.Event()

            def _slow_chat(_m, tools=None):
                entered_llm.set()
                release_llm.wait(timeout=3.0)
                return {"role": "assistant", "content": "前台回复已完成"}

            brain = WagtailBrain(
                hub=_FakeHub([]),  # type: ignore[arg-type]
                state_dir=td,
                chat_fn=_slow_chat,
            )
            api = _MiniTG()
            bot = WagtailTelegramBot(
                api, brain, allowed_user_ids={1001}, notify_chat_ids={1001},
                enable_watcher=False, polish_notifications=False,
            )  # type: ignore[arg-type]
            try:
                # Start a foreground turn while a background watcher notice commits concurrently
                t_fg = threading.Thread(target=lambda: brain.turn("tg-1001", "帮我看一下状态"))
                t_fg.start()
                self.assertTrue(entered_llm.wait(timeout=3.0))
                ok = bot._deliver_batch_to_chats("alert:test-ctx-1", "🚨 节点 nju-beast 显存告警：98%")
                self.assertTrue(ok)
                release_llm.set()
                t_fg.join(timeout=5.0)

                st = brain.sessions.load("tg-1001")
                turns = st.get("recent_turns") or []
                joined = "\n".join(str(x.get("content") or "") for x in turns)
                # Both the proactive notice AND the foreground user/assistant turn must survive!
                self.assertIn("nju-beast 显存告警", joined)
                self.assertIn("帮我看一下状态", joined)
                self.assertIn("前台回复已完成", joined)
            finally:
                brain.close()


if __name__ == "__main__":
    unittest.main()
