import json
import tempfile
import unittest
from unittest.mock import patch

from wagtail.consolidate import consolidate_store
from wagtail.core_state import WagtailCoreStore


class ConsolidationWatermarkTests(unittest.TestCase):
    def setUp(self):
        root = self.enterContext(tempfile.TemporaryDirectory())
        self.store = WagtailCoreStore(root)
        self.peer = WagtailCoreStore(root)
        self.addCleanup(self.store.close)
        self.addCleanup(self.peer.close)
        self.store.upsert_project("sample", name="Example")
        self.store.create_session(project_slug="sample", title="Original")

    def consolidate(self, fn, **kwargs):
        return consolidate_store(self.store, chat_fn=fn, cool_project_days=0, **kwargs)

    def test_session_created_while_digest_runs_is_seen_next_time(self):
        titles = []
        finish = {"content": json.dumps({"project_summaries": [
            {"slug": "sample", "summary_md": "Generated from the first snapshot"}
        ]})}

        def first(messages):
            current = {s["title"] for s in json.loads(messages[1]["content"])["sessions"]}
            self.assertEqual(current, {"Original"})
            self.peer.create_session(project_slug="sample", title="Late session")
            return finish

        def second(messages):
            titles.extend(s["title"] for s in json.loads(messages[1]["content"])["sessions"])
            return {"content": "{}"}

        self.consolidate(first)
        self.assertFalse(self.consolidate(second)["skipped"])
        self.assertIn("Late session", titles)
        self.assertTrue(self.consolidate(second)["skipped"])

    def test_own_application_events_do_not_trigger_an_extra_digest(self):
        first = self.consolidate(lambda _: {"content": json.dumps({"project_summaries": [
            {"slug": "sample", "summary_md": "One result"}
        ]})})
        self.assertEqual(first["updated_projects"], ["sample"])
        self.assertTrue(self.consolidate(lambda _: self.fail("Unexpected second model call"))["skipped"])

    def test_change_after_completion_event_still_remains_pending(self):
        record = self.store.record_event
        def record_then_change(*args, **kwargs):
            seq = record(*args, **kwargs)
            self.peer.create_session(project_slug="sample", title="After completion")
            return seq

        with patch.object(self.store, "record_event", side_effect=record_then_change):
            first = self.consolidate(lambda _: {"content": "{}"})
        self.assertLess(first["last_consolidation_event_id"], self.store.latest_event_id())
        self.assertFalse(self.consolidate(lambda _: {"content": "{}"})["skipped"])
