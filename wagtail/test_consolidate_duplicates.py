"""Offline regressions for deterministic nightly memory deduplication."""

import json
import unittest
from unittest.mock import patch

from wagtail.consolidate import consolidate_store
from wagtail.core_state import WagtailCoreStore


class ConsolidationDuplicatesTest(unittest.TestCase):
    def setUp(self):
        self.store = WagtailCoreStore(":memory:")
        self.addCleanup(self.store.close)

    def put(self, memory_id, **kwargs):
        return self.store.add_memory(
            memory_id=memory_id, kind="fact", scope="global",
            **{"title": "Notebook", "content": "Example", **kwargs},
        )

    def scan(self, **kwargs):
        with patch("wagtail.consolidate.resolve_llm_profile", return_value=None):
            return consolidate_store(self.store, **kwargs)

    def test_case_sensitive_content_is_not_an_exact_duplicate(self):
        self.put("old", content="Use SampleA for the first experiment.")
        self.put("new", content="Use samplea for the first experiment.")
        self.assertEqual(self.scan()["duplicates_superseded"], [])
        self.assertIsNone(self.store.get_memory("old")["superseded_by"])

    def test_indented_example_is_not_an_exact_duplicate(self):
        self.put("old", content="Log:\n\n  item A\n    item B")
        self.put("new", content="Log:\n\n  item A\n  item B")
        self.assertEqual(self.scan()["duplicates_superseded"], [])
        self.assertIsNone(self.store.get_memory("old")["superseded_by"])

    def test_distinct_provenance_confidence_tags_are_preserved(self):
        self.put("reference", source="manual", confidence=0.8, tags=["notes"])
        self.put("source", source="import", confidence=0.8, tags=["notes"])
        self.put("confidence", source="manual", confidence=0.6, tags=["notes"])
        self.put("tags", source="manual", confidence=0.8, tags=["other"])
        self.assertEqual(self.scan()["duplicates_superseded"], [])
        self.assertEqual({m["id"] for m in self.store.list_memories()},
                         {"reference", "source", "confidence", "tags"})

    def test_matching_records_keep_newest_even_when_tags_reordered(self):
        self.put("old", tags=["alpha", "beta"])
        self.put("new", tags=["beta", "alpha"])
        self.assertEqual(self.scan()["duplicates_superseded"],
                         [{"old_id": "old", "superseded_by": "new", "reason": "exact_duplicate"}])
        self.assertEqual(self.store.get_memory("old")["superseded_by"], "new")
        self.assertTrue(self.scan()["skipped"])

    def test_dry_run_shows_the_same_model_input_without_writing(self):
        self.put("old")
        self.put("new")
        self.put("third", content="Separate record")

        seen = []
        def chat(messages):
            payload = json.loads(messages[1]["content"])
            seen.append([m["id"] for m in payload["pull_only_memories"]])
            return {"content": "{}"}

        event = self.store.latest_event_id()
        previous_watermark = self.store.get_meta("last_consolidation_event_id")
        preview = self.scan(chat_fn=chat, dry_run=True)
        self.assertEqual(self.store.latest_event_id(), event)
        self.assertEqual(self.store.get_meta("last_consolidation_event_id"), previous_watermark)
        self.assertIsNone(self.store.get_memory("old")["superseded_by"])
        applied = self.scan(chat_fn=chat)
        self.assertEqual(preview["duplicates_superseded"], applied["duplicates_superseded"])
        self.assertEqual(seen, [["third", "new"], ["third", "new"]])

    def test_preview_backfills_at_candidate_limit(self):
        self.put("backfill", content="Older distinct note")
        self.put("old")
        self.put("new")
        for i in range(498):
            self.put(f"filler-{i}", content=f"Distinct note {i}")

        seen = []
        def chat(messages):
            payload = json.loads(messages[1]["content"])
            seen.append([m["id"] for m in payload["pull_only_memories"]])
            return {"content": "{}"}

        self.scan(chat_fn=chat, dry_run=True)
        self.scan(chat_fn=chat)
        self.assertEqual(seen[0], seen[1])
        self.assertEqual(len(seen[0]), 500)
        self.assertIn("backfill", seen[0])
        self.assertNotIn("old", seen[0])
