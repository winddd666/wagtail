"""Offline SQLite and daemon checks for queued digest delivery."""
import datetime as dt
import json
import sqlite3
import tempfile
import threading
from types import SimpleNamespace
import unittest
from unittest.mock import Mock
from zoneinfo import ZoneInfo

from wagtail.core_daemon import WagtailCoreDaemon
from wagtail.watcher import UnifiedWatcher, WatchStore


class BriefOutboxTests(unittest.TestCase):
    def setUp(self):
        self.tmp = self.enterContext(tempfile.TemporaryDirectory())
        self.store = WatchStore(self.tmp)
        self.addCleanup(lambda: self.store.close())
        self.daemon = self._daemon()
        self.tz = ZoneInfo("Asia/Shanghai")

    def _daemon(self):
        # Exercise the real daemon methods without starting servers, polling
        # external sources or dispatching tasks.
        daemon = WagtailCoreDaemon.__new__(WagtailCoreDaemon)
        daemon.brain = SimpleNamespace(
            watch_store=self.store, watcher=UnifiedWatcher(self.store),
        )
        daemon._tick_lock = threading.Lock()
        daemon.polish_notifications = False
        daemon.weixin_outbox_relay = Mock()
        daemon.autonomous_scheduler = Mock()
        daemon.autonomous_scheduler.tick.return_value = []
        daemon.event_bus = Mock()
        daemon.event_bus.publish.return_value = []
        daemon.owner_session_ids = []
        daemon._run_auto_dispatches = Mock(return_value=[])
        daemon._bridge_handler = Mock()
        daemon._bridge_handler.verify_bearer.return_value = True
        return daemon

    def record(self, name, *, status="queued_digest", payload=None,
               rule_id="news", dedup_key=None):
        return self.store.record_event(
            rule_id=rule_id, dedup_key=dedup_key or name, priority="normal",
            title=name, summary="summary", url=None, payload=payload or {},
            delivery_status=status,
        )["id"]

    def tick(self, hour, minute):
        return self.daemon.tick_watcher_once(
            now_dt=dt.datetime(2026, 12, 20, hour, minute, tzinfo=self.tz)
        )["brief_slots"]

    def ack(self, *ids):
        return self.daemon._handle_outbox_ack(
            "Bearer offline", json.dumps({"event_ids": ids}).encode(),
        )

    def test_midday_does_not_repeat_pending_morning_items_after_restart(self):
        old_id = self.record("morning-news")
        self.assertEqual(self.tick(9, 5), ["morning"])
        self.store.close()
        self.store = WatchStore(self.tmp)
        self.daemon = self._daemon()
        fresh_id = self.record("new-for-midday")
        self.assertEqual(self.tick(12, 35), ["midday"])
        pending = {x["rule_id"]: x for x in self.store.list_pending_immediate()}
        morning = pending["brief:morning"]
        midday = pending["brief:midday"]
        self.assertEqual(morning["payload"]["digest_event_ids"], [old_id])
        self.assertEqual(midday["payload"]["digest_event_ids"], [fresh_id])
        self.assertNotIn("morning-news", midday["summary"])
        self.assertEqual(self.ack(morning["id"]), (200, {"ok": True, "acked": 1}))
        self.assertEqual({e["id"] for e in self.store.list_events(status="queued_digest")},
                         {fresh_id})
        self.assertEqual(self.ack(midday["id"]), (200, {"ok": True, "acked": 1}))
        self.assertEqual(self.store.list_events(status="queued_digest"), [])

    def test_pending_morning_bundle_is_not_a_new_midday_item(self):
        self.record("morning-news")
        self.assertEqual(self.tick(9, 5), ["morning"])
        self.assertEqual(self.tick(12, 35), [])
        self.assertEqual(len(self.store.list_pending_immediate()), 1)

    def test_ack_finds_exact_brief_after_backlog_and_can_be_replayed(self):
        for i in range(205):
            self.record(f"queued-alert-{i}", status="pending_immediate")
        digest_id = self.record("summary-news")
        self.assertEqual(self.tick(9, 5), ["morning"])
        brief = next(x for x in self.store.list_pending_immediate(limit=210)
                     if x["rule_id"] == "brief:morning")
        self.assertEqual(brief["payload"]["digest_event_ids"], [digest_id])
        self.assertEqual(self.ack(brief["id"]), (200, {"ok": True, "acked": 1}))
        self.assertEqual(self.ack(brief["id"]), (200, {"ok": True, "acked": 1}))
        self.assertEqual(self.store.list_events(status="queued_digest"), [])
        self.assertEqual(len(self.store.list_pending_immediate(limit=210)), 205)

    def test_ack_returns_exact_notice_for_recording_even_beyond_scan_cap(self):
        for i in range(205):
            self.record(f"queued-{i}", status="pending_immediate")
        digest_id = self.record("news")
        self.assertEqual(self.tick(9, 5), ["morning"])
        brief = next(x for x in self.store.list_pending_immediate(limit=210)
                     if x["rule_id"] == "brief:morning")
        self.daemon._record_outbound_notice_to_owners = Mock()
        self.ack(brief["id"])
        self.ack(brief["id"])
        self.daemon._record_outbound_notice_to_owners.assert_called_once_with(
            f'outbox:{brief["id"]}', brief["summary"])
        self.assertEqual(self.store.list_events(status="queued_digest"), [])
        self.assertEqual(len(self.store.list_pending_immediate(limit=210)), 205)

    def test_duplicate_record_does_not_leave_open_transaction(self):
        self.record("news-item")
        existing = self.store.record_event(
            rule_id="news", dedup_key="news-item", priority="normal",
            title="duplicate", summary="", url=None, payload={}, delivery_status="queued_digest",
        )
        self.assertIsNone(existing)
        self.assertEqual(self.tick(9, 5), ["morning"])

    def test_selection_limit_applies_to_unbundled_items(self):
        fresh_id = self.record("left-for-next-brief")
        bundled = [self.record(f"morning-item-{i}") for i in range(50)]
        self.record("existing-brief", status="pending_immediate", rule_id="brief:morning",
                    payload={"digest_event_ids": bundled})
        self.assertEqual(self.tick(12, 35), ["midday"])
        midday = next(e for e in self.store.list_pending_immediate()
                      if e["rule_id"] == "brief:midday")
        self.assertEqual(midday["payload"]["digest_event_ids"], [fresh_id])

    def test_ack_transaction_rolls_back_if_digest_update_fails(self):
        digest_id = self.record("news-item")
        self.assertEqual(self.tick(9, 5), ["morning"])
        brief_id = self.store.list_pending_immediate()[0]["id"]
        with sqlite3.connect(self.store.db_path) as conn:
            conn.execute(
                "CREATE TRIGGER fail_digest BEFORE UPDATE ON watch_events "
                "WHEN OLD.delivery_status='queued_digest' "
                "BEGIN SELECT RAISE(ABORT, 'injected digest update failure'); END"
            )
        with self.assertRaises(sqlite3.IntegrityError):
            self.ack(brief_id)
        self.assertEqual(self.store.list_pending_immediate()[0]["id"], brief_id)
        self.assertEqual(self.store.list_events(status="queued_digest")[0]["id"], digest_id)
        with sqlite3.connect(self.store.db_path) as conn:
            conn.execute("DROP TRIGGER fail_digest")
        self.assertEqual(self.ack(brief_id), (200, {"ok": True, "acked": 1}))
        self.assertEqual(self.store.list_pending_immediate(), [])
        self.assertEqual(self.store.list_events(status="queued_digest"), [])
