import gzip
import json
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch
from datetime import datetime, timezone

from wagtail.core_state import WagtailCoreStore
from wagtail.memory_v2 import archive_cold_episodes

NOW = datetime(2026, 12, 17, tzinfo=timezone.utc).timestamp()

class ColdArchiveIdentityTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.store = WagtailCoreStore(self.root / "state")
        self.addCleanup(self.store.close)
        self.archive_root = self.root / "archive"

    def episode(self, session, text):
        ep = self.store.add_episode(session_id=session, title=text, dialogue_md=text)
        with self.store._tx() as conn:
            conn.execute("UPDATE session_episodes SET created_at = ? WHERE episode_id = ?",
                         ("2026-01-01T00:00:00Z", ep["episode_id"]))
        return ep["episode_id"]

    def archive(self, *, now=NOW, **kwargs):
        return archive_cold_episodes(self.store, archive_dir=self.archive_root, now_ts=now, **kwargs)

    def assert_archived(self, eid, text):
        hot = self.store.get_episode(eid, include_dialogue=True)
        self.assertEqual(hot["dialogue_md"], "")
        path = Path(hot["archive_uri"].removeprefix("file://"))
        with gzip.open(path, "rt", encoding="utf-8") as f:
            self.assertEqual({row["episode_id"]: row["dialogue_md"] for row in map(json.loads, f)}[eid], text)
        return path

    def test_distinct_session_ids_that_normalize_to_same_filename(self):
        first = self.store.create_session(title="Test", session_id="session.a", status="closed")["session_id"]
        second = self.store.create_session(title="Test", session_id="session_a", status="closed")["session_id"]
        a, b = self.episode(first, "first dialogue"), self.episode(second, "second dialogue")
        self.assertEqual(self.archive()["archived_episodes"], 2)
        self.assertNotEqual(self.assert_archived(a, "first dialogue"),
                            self.assert_archived(b, "second dialogue"))

    def test_second_batch_at_same_clock_tick_does_not_replace_first(self):
        sid = self.store.create_session(title="Test", status="closed")["session_id"]
        first = self.episode(sid, "old conversation")
        self.assertEqual(self.archive()["archived_episodes"], 1)
        first_path = self.assert_archived(first, "old conversation")
        second = self.episode(sid, "late-imported conversation")
        self.assertEqual(self.archive()["archived_episodes"], 1)
        self.assertEqual(self.assert_archived(first, "old conversation"), first_path)
        self.assertNotEqual(first_path, self.assert_archived(second, "late-imported conversation"))

    def test_failed_copy_keeps_dialogue_and_reuses_same_bundle_on_retry(self):
        sid = self.store.create_session(title="Test", status="closed")["session_id"]
        ep = self.episode(sid, "keep until copy succeeds")
        commands = []
        def copy(cmd):
            commands.append(cmd)
            return subprocess.CompletedProcess(cmd, 1 if len(commands) == 1 else 0)

        with self.assertRaises(subprocess.CalledProcessError):
            self.archive(rclone_remote="example:archives", run_cmd=copy)
        self.assertEqual(self.store.get_episode(ep, include_dialogue=True)["dialogue_md"], "keep until copy succeeds")
        self.assertEqual(self.archive(now=NOW+61, rclone_remote="example:archives", run_cmd=copy)["archived_episodes"], 1)
        self.assertEqual(commands[0], commands[1])
        self.assertEqual(len(list(self.archive_root.rglob("*.jsonl.gz"))), 1)

    def test_dry_run_does_not_write_or_clear(self):
        sid = self.store.create_session(title="Test", status="closed")["session_id"]
        ep = self.episode(sid, "untouched")
        dry = self.archive(dry_run=True)
        self.assertFalse(self.archive_root.exists())
        self.assertEqual(self.store.get_episode(ep, include_dialogue=True)["dialogue_md"], "untouched")
        self.assertEqual(dry["bundles"][0]["archive_uri"], self.archive()["bundles"][0]["archive_uri"])

    def test_overlong_archive_uri_does_not_clear_the_only_dialogue(self):
        sid = self.store.create_session(title="Test", status="closed")["session_id"]
        ep = self.episode(sid, "keep when URI cannot round-trip")
        remote = "example:" + "a" * 475
        with self.assertRaisesRegex(ValueError, "500-character limit"):
            self.archive(rclone_remote=remote, run_cmd=lambda _cmd: None)
        self.assertEqual(self.store.get_episode(ep, include_dialogue=True)["dialogue_md"],
                         "keep when URI cannot round-trip")

    def test_failed_local_commit_leaves_hot_copy_and_cleans_staging(self):
        sid = self.store.create_session(title="Test", status="closed")["session_id"]
        ep = self.episode(sid, "recoverable local failure")
        with patch("wagtail.memory_v2.os.replace", side_effect=OSError("disk unavailable")):
            with self.assertRaises(OSError):
                self.archive()
        self.assertEqual(self.store.get_episode(ep, include_dialogue=True)["dialogue_md"],
                         "recoverable local failure")
        self.assertEqual([p for p in self.archive_root.rglob("*") if p.is_file()], [])
