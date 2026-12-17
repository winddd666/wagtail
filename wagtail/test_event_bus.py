"""Tests for Phase 3.2B Unified EventBus & kind='trigger' Autonomous Tasks."""
from __future__ import annotations

import json
import pathlib
import sys
import tempfile
import unittest

ROOT_DIR = pathlib.Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from wagtail.autonomous import AutonomousScheduler, AutonomousTools  # noqa: E402
from wagtail.core_state import WagtailCoreStore  # noqa: E402
from wagtail.event_bus import (  # noqa: E402
    EventBus,
    event_from_channel_attachment,
    event_from_watcher,
    event_from_webhook,
    event_from_worker,
    make_event,
    match_filter_spec,
)


class EventBusFilterTests(unittest.TestCase):
    def test_four_event_builders_and_deterministic_dedup(self):
        e1 = event_from_watcher(
            {"id": "wev-1", "kind": "github", "rule_id": "r1", "title": "PR #31", "score": 90, "payload": {"repo": "winddd666/wagtail"}},
            now_ts=1000.0,
        )
        self.assertEqual(e1["topic"], "watcher.github")
        self.assertEqual(e1["dedup_key"], "wev-1")
        self.assertEqual(e1["payload"]["repo"], "winddd666/wagtail")

        e2 = event_from_channel_attachment("weixin", filename="report.pdf", path="/tmp/report.pdf", sender="owner")
        self.assertEqual(e2["topic"], "channel.weixin.attachment")
        self.assertEqual(e2["payload"]["filename"], "report.pdf")

        e3 = event_from_worker("offline", "vps-hytron", extra={"reason": "heartbeat_timeout"})
        self.assertEqual(e3["topic"], "worker.offline")
        self.assertEqual(e3["payload"]["worker_id"], "vps-hytron")

        e4a = event_from_webhook("ci", {"repo": "wagtail", "status": "failed"})
        e4b = event_from_webhook("ci", {"status": "failed", "repo": "wagtail"})
        self.assertEqual(e4a["topic"], "webhook.ci")
        self.assertEqual(e4a["dedup_key"], e4b["dedup_key"])

    def test_match_filter_spec_predicates(self):
        ev = make_event(
            "watcher.github",
            "watcher:r1",
            {"repo": "winddd666/wagtail", "score": 88, "title": "Fix OOM crash", "meta": {"pr": 31}},
        )
        ok, _ = match_filter_spec(
            ev,
            {
                "topic": "watcher.*",
                "where": {
                    "repo": "winddd666/wagtail",
                    "score": {"gte": 80},
                    "title": {"regex": "OOM|crash"},
                    "payload.meta.pr": {"in": [30, 31, 32]},
                },
            },
        )
        self.assertTrue(ok)

        ok2, _ = match_filter_spec(ev, {"topic": "watcher.*", "where": {"score": {"gte": 95}}})
        self.assertFalse(ok2)

        ok3, _ = match_filter_spec(ev, {"topics": ["worker.offline", "watcher.github"]})
        self.assertTrue(ok3)

        ok4, _ = match_filter_spec(ev, {"topic": "channel.weixin.*"})
        self.assertFalse(ok4)


class TriggerDispatchProtectionTests(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.store = WagtailCoreStore(self._tmp.name)

    def tearDown(self):
        self.store.close()
        self._tmp.cleanup()

    def test_dedup_cooldown_and_rate_limit_circuit_breaker(self):
        notified: list[tuple[str, str, str]] = []
        sched = AutonomousScheduler(
            self.store,
            notify_fn=lambda ch, txt, prio: notified.append((ch, txt, prio)),
        )
        bus = EventBus(scheduler=sched)

        # Create via AutonomousTools to verify tool schema & validation
        at = AutonomousTools(self.store, actor="test")
        tmap = {t.name: t for t in at.tools()}
        bad = json.loads(
            tmap["task_manage"].handler(
                action="create",
                kind="trigger",
                title="缺少 topic",
                trigger_spec_json=json.dumps({}),
            )
        )
        self.assertFalse(bad["ok"])

        created = json.loads(
            tmap["task_manage"].handler(
                action="create",
                kind="trigger",
                title="微信PDF自动入库",
                executor="direct_nudge",
                goal_prompt="收到微信 PDF 附件",
                trigger_spec_json=json.dumps(
                    {
                        "topic": "channel.weixin.attachment",
                        "where": {"filename": {"regex": r"\.pdf$"}},
                        "cooldown_s": 30,
                        "max_fires_per_hour": 2,
                    }
                ),
            )
        )
        self.assertTrue(created["ok"])
        tid = created["task"]["task_id"]

        # 1. Non-matching file -> 0-LLM skipped
        ev_png = event_from_channel_attachment("weixin", filename="img.png", path="/tmp/img.png", dedup_key="k0", now_ts=1000.0)
        self.assertEqual(bus.publish(ev_png, now_ts=1000.0), [])

        # 2. First matching PDF -> fires
        ev1 = event_from_channel_attachment("weixin", filename="a.pdf", path="/tmp/a.pdf", dedup_key="k1", now_ts=1000.0)
        r1 = bus.publish(ev1, now_ts=1000.0)
        self.assertEqual(r1[0]["outcome"], "succeeded")
        self.assertEqual(len(notified), 1)

        # 3. Within cooldown_s (1010 < 1030) -> cooldown_skipped
        ev2 = event_from_channel_attachment("weixin", filename="b.pdf", path="/tmp/b.pdf", dedup_key="k2", now_ts=1010.0)
        r2 = bus.publish(ev2, now_ts=1010.0)
        self.assertEqual(r2[0]["outcome"], "cooldown_skipped")

        # 4. After cooldown (1040 >= 1030), duplicate dedup_key="k1" -> dedup_skipped
        r3 = bus.publish(ev1, now_ts=1040.0)
        self.assertEqual(r3[0]["outcome"], "dedup_skipped")

        # 5. After cooldown with new dedup_key="k2" -> fires (2nd fire in hour)
        r4 = bus.publish(ev2, now_ts=1040.0)
        self.assertEqual(r4[0]["outcome"], "succeeded")
        self.assertEqual(len(notified), 2)

        # 6. After cooldown again (1080), 3rd fire exceeds max_fires_per_hour=2 -> rate_limited_paused + urgent alert
        ev3 = event_from_channel_attachment("weixin", filename="c.pdf", path="/tmp/c.pdf", dedup_key="k3", now_ts=1080.0)
        r5 = bus.publish(ev3, now_ts=1080.0)
        self.assertEqual(r5[0]["outcome"], "rate_limited_paused")
        self.assertEqual(self.store.get_autonomous_task(tid)["status"], "paused")
        self.assertEqual(notified[-1][2], "urgent")
        self.assertIn("速率熔断", notified[-1][1])

    def test_subscriber_callback_receives_matching_topics(self):
        seen: list[str] = []
        bus = EventBus()
        bus.subscribe("worker.*", lambda ev: seen.append(ev["payload"]["worker_id"]))
        bus.publish(event_from_worker("reconnected", "nju-beast"))
        bus.publish(event_from_webhook("other", {}))
        self.assertEqual(seen, ["nju-beast"])

    def test_real_watcher_row_rule_kind_and_fields(self):
        # Regression (P1-1): real watch_events row has no 'kind' field; rule_kind resolves topic
        real_row = {
            "id": "wev-99",
            "rule_id": "gh-wagtail-prs",
            "dedup_key": "pr:32:abc",
            "priority": "urgent",
            "title": "PR #32 opened",
            "summary": "EventBus PR",
            "url": "https://github.com/winddd666/wagtail/pull/32",
            "payload": {"repo": "winddd666/wagtail"},
            "delivery_status": "pending_immediate",
        }
        ev = event_from_watcher(real_row, rule_kind="github_pr", now_ts=2000.0)
        self.assertEqual(ev["topic"], "watcher.github_pr")
        self.assertEqual(ev["dedup_key"], "pr:32:abc")
        self.assertEqual(ev["payload"]["priority"], "urgent")
        self.assertEqual(ev["payload"]["summary"], "EventBus PR")

    def test_dedup_ttl_isolation_across_tasks(self):
        # Regression (P1-2): short-TTL task A must not purge long-TTL task B's dedup records
        self.assertTrue(self.store.record_event_dedup("task-long", "k-shared", 1000.0, ttl_s=86400.0))
        self.assertTrue(self.store.record_event_dedup("task-short", "k-other", 1100.0, ttl_s=10.0))
        # task-long's record from t=1000 must still be present at t=1100
        self.assertFalse(self.store.record_event_dedup("task-long", "k-shared", 1100.0, ttl_s=86400.0))

    def test_invalid_regex_and_failing_subscriber_isolation(self):
        # Regression (P1-3 & P2): bad regex in one trigger and failing subscriber must not block other triggers
        notified: list[str] = []
        sched = AutonomousScheduler(self.store, notify_fn=lambda ch, txt, prio: notified.append(txt))
        bus = EventBus(scheduler=sched)
        bus.subscribe("webhook.*", lambda ev: (_ for _ in ()).throw(RuntimeError("boom")))

        self.store.create_autonomous_task(
            title="坏正则触发器",
            kind="trigger",
            executor="direct_nudge",
            goal_prompt="should not match",
            trigger_spec={"topic": "webhook.ci", "where": {"msg": {"regex": "[unclosed"}}},
        )
        self.store.create_autonomous_task(
            title="正常触发器",
            kind="trigger",
            executor="direct_nudge",
            goal_prompt="good trigger fired",
            trigger_spec={"topic": "webhook.ci", "where": {"msg": {"contains": "build"}}},
        )
        res = bus.publish(event_from_webhook("ci", {"msg": "build failed"}, dedup_key="ci-1", now_ts=3000.0), now_ts=3000.0)
        self.assertEqual(len(res), 1)
        self.assertEqual(res[0]["outcome"], "succeeded")
        self.assertEqual(notified, ["good trigger fired"])


if __name__ == "__main__":
    unittest.main()
