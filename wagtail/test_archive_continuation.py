from datetime import datetime, timezone
import gzip
import json
from pathlib import Path
import tempfile
import sqlite3
import unittest

from wagtail.core_state import WagtailCoreStore
from wagtail.memory_v2 import archive_cold_episodes
from wagtail.session_sync import sync_logical_sessions

NOW = datetime(2026, 12, 18, tzinfo=timezone.utc).timestamp()
OLD = "Original chapter text from a closed session."
NEW = "A new conversation turn after the chapter was archived."

class FakeHub:
    def list_workers(self):
        return [{"worker_id": "dev", "online": True, "tier": "tier1",
                 "capabilities": ["transcript_scan"]}]

    def run_readonly_task(self, worker_id, task_type, params, **kwargs):
        if (worker_id, task_type) != ("dev", "transcript_scan"):
            raise AssertionError("Unexpected worker request")
        return {"status": "completed", "result": {"deltas": [
            {"agent_kind": "agyp", "native_session_id": "example",
             "new_offset": 50, "file_mtime": NOW, "dialogue_md": NEW}
        ]}}

class ArchiveContinuationTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.store = WagtailCoreStore(self.root / "state")
        self.addCleanup(self.store.close)
        self.sid = self.store.create_session(title="Example", status="closed")["session_id"]
        self.eid = self.store.add_episode(
            session_id=self.sid, title="Original chapter", dialogue_md=OLD,
            worker_id="dev", agent_kind="agyp", native_session_id="example",
        )["episode_id"]
        with self.store._tx() as conn:
            conn.execute("UPDATE session_episodes SET created_at=? WHERE episode_id=?",
                         ("2026-01-01T00:00:00Z", self.eid))

    def sync(self):
        return sync_logical_sessions(
            self.store, FakeHub(), chat_fn=lambda _: {"content": json.dumps({
                "disposition": "update_session", "target_session_id": self.sid,
                "episode": {"fold": False, "title": "Continued"},
            })}, max_batch_passes=1, stale_days=0, cool_project_days=0, now_ts=NOW,
        )

    def archive(self, *, now=NOW):
        return archive_cold_episodes(self.store, archive_dir=self.root / "cold", now_ts=now)

    def test_sync_does_not_append_to_an_archived_chapter(self):
        self.assertEqual(self.archive()["archived_episodes"], 1)
        old = self.store.get_episode(self.eid)
        r = self.sync()
        self.assertFalse(r["errors"])
        self.assertEqual(self.store.get_episode(self.eid), old)
        episode = r["episodes_recorded"][0]
        self.assertEqual(episode["mode"], "created")
        next_id = episode["episode_id"]
        self.assertNotEqual(next_id, self.eid)
        self.assertEqual(self.store.get_episode(next_id)["dialogue_md"], NEW)
        self.assertEqual(self.store.get_transcript_cursor("dev:agyp:example")["byte_offset"], 50)
        self.assertFalse(self.sync()["episodes_recorded"])
        self.store.update_session(self.sid, status="closed")
        with self.store._tx() as conn:
            conn.execute("UPDATE session_episodes SET created_at=? WHERE episode_id=?",
                         ("2026-01-02T00:00:00Z", next_id))
        self.assertEqual(self.archive(now=NOW + 1)["archived_episodes"], 1)
        for eid, text in ((self.eid, OLD), (next_id, NEW)):
            path = self.store.get_episode(eid)["archive_uri"].removeprefix("file://")
            with gzip.open(path, "rt", encoding="utf-8") as f:
                self.assertEqual({x["episode_id"]: x["dialogue_md"] for x in map(json.loads, f)}[eid], text)

    def test_unarchived_chapter_still_continues_in_place(self):
        r = self.sync()
        self.assertFalse(r["errors"])
        self.assertEqual(r["episodes_recorded"][0]["episode_id"], self.eid)
        self.assertEqual(r["episodes_recorded"][0]["mode"], "appended")
        self.assertIn(NEW, self.store.get_episode(self.eid)["dialogue_md"])

    def test_peer_cannot_close_and_archive_after_candidate_listing(self):
        peer = WagtailCoreStore(self.root / "state")
        self.addCleanup(peer.close)
        with peer._lock:
            peer._conn.execute("PRAGMA busy_timeout = 0")
        list_episodes = self.store.list_episodes
        attempted = []

        def list_then_attempt_close(**kwargs):
            items = list_episodes(**kwargs)
            if kwargs.get("limit") == 1 and kwargs.get("session_id") == self.sid:
                attempted.append(True)
                with self.assertRaisesRegex(sqlite3.OperationalError, "database is locked"):
                    peer.update_session(self.sid, status="closed")
            return items

        self.store.list_episodes = list_then_attempt_close
        result = self.sync()
        self.assertEqual(attempted, [True])
        self.assertFalse(result["errors"])
        episode = result["episodes_recorded"][0]
        self.assertEqual((episode["mode"], episode["episode_id"]), ("appended", self.eid))
        text = peer.get_episode(self.eid)["dialogue_md"]
        self.assertIn(OLD, text)
        self.assertIn(NEW, text)
        peer.update_session(self.sid, status="closed")
        self.assertEqual(self.archive()["archived_episodes"], 1)
        self.assertEqual(peer.get_episode(self.eid)["dialogue_md"], "")
