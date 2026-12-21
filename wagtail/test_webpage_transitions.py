"""Offline recurring webpage changes and retry deduplication."""
import datetime as dt
import tempfile
import unittest
from unittest.mock import patch
from zoneinfo import ZoneInfo

from wagtail.watcher import UnifiedWatcher, WatchStore


class WebpageTransitionTests(unittest.TestCase):
    def setUp(self):
        self.tmp = self.enterContext(tempfile.TemporaryDirectory())
        self.store = WatchStore(self.tmp)
        self.addCleanup(lambda: self.store.close())
        self.body = "Initial availability"
        self.ts = 1000
        self.watcher = self.make_watcher()
        self.configure()

    def make_watcher(self):
        return UnifiedWatcher(self.store, http_get=lambda *args: (200, "<p>" + self.body + "</p>"))

    def configure(self, url="https://example.invalid/status"):
        self.store.upsert_rule(rule_id="availability", kind="webpage", name="Availability",
                               config={"url": url}, priority="urgent", cooldown_s=0)

    def poll(self, body):
        self.body = body
        self.ts += 300
        res = self.watcher.poll_due(force=True, now_ts=self.ts,
                                    now_dt=dt.datetime(2026, 12, 21, 12, tzinfo=ZoneInfo("Asia/Shanghai")))
        return res["immediate"]

    def restart(self):
        self.store.close()
        self.store = WatchStore(self.tmp)
        self.watcher = self.make_watcher()

    def test_alternating_status_not_suppressed_by_prior_observation(self):
        self.assertEqual(self.poll("Available now"), [])
        events = []
        for body in ("Unavailable now", "Available now", "Unavailable now", "Available now"):
            self.restart()
            found = self.poll(body)
            self.assertEqual(len(found), 1)
            events.extend(found)
        self.assertEqual(len({e["dedup_key"] for e in events}), 4)
        self.assertEqual(self.poll("Available now"), [])

    def test_legacy_state_and_history_can_report_existing_digest_again(self):
        self.poll("Unavailable now")
        old_digest = self.store.get_rule("availability")["state"]["sha256"]
        self.store.record_event(rule_id="availability", dedup_key=f"web:{old_digest}",
                                priority="urgent", title="Previous unavailable observation",
                                summary="Legacy event", url=None, payload={},
                                delivery_status="sent")
        self.poll("Available now")
        row = self.store.get_rule("availability")
        state = row["state"]
        state.pop("observation_id", None)
        self.store.update_rule_scan("availability", state=state, checked_at=self.ts)
        self.assertEqual(len(self.poll("Unavailable now")), 1)

    def test_retry_after_event_committed_before_state_commit_is_deduped(self):
        self.poll("Available now")
        with patch.object(self.store, "update_rule_scan", side_effect=OSError("simulated write fault")):
            with self.assertRaises(OSError):
                self.poll("Unavailable now")
        self.assertEqual(len(self.store.list_events()), 1)
        self.restart()
        self.assertEqual(self.poll("Unavailable now"), [])
        self.assertEqual(len(self.store.list_events()), 1)
        self.assertEqual(len(self.poll("Available now")), 1)
        self.assertEqual(len(self.poll("Unavailable now")), 1)

    def test_rebaseline_after_source_change_does_not_reuse_old_keys(self):
        self.poll("Available now")
        self.assertEqual(len(self.poll("Unavailable now")), 1)
        self.configure("https://example.invalid/other")
        self.assertEqual(self.poll("Available now"), [])
        self.assertEqual(len(self.poll("Unavailable now")), 1)

    def test_two_legacy_rules_with_identical_contents_keep_distinct_events(self):
        self.poll("Available now")
        state = self.store.get_rule("availability")["state"]
        state.pop("observation_id", None)
        self.store.upsert_rule(rule_id="second", kind="webpage", name="Second",
                               config={"url": "https://example.invalid/other"}, priority="urgent")
        for rid in ("availability", "second"):
            self.store.update_rule_scan(rid, state=state, checked_at=self.ts)
        events = self.poll("Unavailable now")
        self.assertEqual(len(events), 2)
        self.assertEqual(len({event["dedup_key"] for event in events}), 2)
