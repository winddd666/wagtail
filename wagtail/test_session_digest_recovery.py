"""Offline regressions for session-digest cursor and SQLite write recovery."""

from __future__ import annotations

import json
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import Mock, patch

from .core_state import WagtailCoreStore
from .session_sync import sync_logical_sessions
from .worker.transcript import TranscriptWorkerMixin


class _TranscriptHub:
    """A real transcript scan without a socket, external process, or model call."""

    def __init__(self, file):
        self.file = file

    def list_workers(self):
        return [{"worker_id": "local", "online": True, "capabilities": ["transcript_scan"]}]

    def run_readonly_task(self, worker_id, task_type, params, **kwargs):
        assert worker_id == "local" and task_type == "transcript_scan"
        st = self.file.stat()
        cursor_key = "agyp:sample"
        delta = TranscriptWorkerMixin._scan_single_transcript(
            agent_kind="agyp", fpath=self.file, native_id="sample",
            cursor_key=cursor_key, prev_offset=params["cursors"].get(cursor_key, 0),
            file_size=st.st_size, file_mtime=st.st_mtime,
            max_chars=params["max_chars_per_file"],
        )
        if delta["new_offset"] <= delta["prev_offset"]:
            return {"deltas": []}
        return {"deltas": [delta]}


class SessionDigestRecoveryTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.file = Path(tmp.name) / "transcript.jsonl"
        self.store = WagtailCoreStore()
        self.addCleanup(self.store.close)
        self.hub = _TranscriptHub(self.file)
        self.make_digest = Mock(return_value={"content": json.dumps({
            "disposition": "new_session", "title": "Unit-test summary",
        })})

    def add_line(self, content, kind="USER_INPUT"):
        with self.file.open("a", encoding="utf-8") as f:
            f.write(json.dumps({"type": kind, "content": content}, ensure_ascii=False) + "\n")

    def run_sync(self):
        return sync_logical_sessions(
            self.store, self.hub, chat_fn=self.make_digest, min_idle_s=0, stale_days=0,
        )

    def cursor(self):
        return self.store.get_transcript_cursor("local:agyp:sample")

    def test_short_user_turn_is_not_treated_as_empty(self):
        self.add_line("继续")
        res = self.run_sync()
        self.make_digest.assert_called_once()
        self.assertEqual(len(res["created_sessions"]), 1)
        self.assertEqual(self.cursor()["byte_offset"], self.file.stat().st_size)
        sid = res["created_sessions"][0]["session_id"]
        self.assertIn("[User]\n继续", self.store.list_episodes(session_id=sid, include_dialogue=True)[0]["dialogue_md"])

    def test_short_turn_is_retried_if_digest_fails(self):
        self.add_line("fix it")
        self.make_digest.side_effect = [RuntimeError("temporary digest failure"), self.make_digest.return_value]
        self.assertTrue(self.run_sync()["errors"])
        self.assertIsNone(self.cursor())
        self.assertEqual(len(self.run_sync()["created_sessions"]), 1)
        self.assertEqual(self.make_digest.call_count, 2)

    def test_empty_dialogue_still_advances_without_digest(self):
        self.add_line("instrumentation only", "TOOL_RESULT")
        result = self.run_sync()
        self.make_digest.assert_not_called()
        self.assertEqual(result["skipped_deltas"], 1)
        self.assertEqual(self.cursor()["byte_offset"], self.file.stat().st_size)

    def test_failed_first_cursor_write_rolls_back_new_session(self):
        self.add_line("Please create the long initial checkpoint for this session.")
        with patch.object(self.store, "upsert_transcript_cursor", side_effect=sqlite3.OperationalError("simulated write failure")):
            with self.assertRaises(sqlite3.OperationalError):
                self.run_sync()
        self.assertIsNone(self.cursor())
        self.assertEqual(self.store.list_sessions(), [])
        result = self.run_sync()
        self.assertEqual(len(result["created_sessions"]), 1)
        sid = result["created_sessions"][0]["session_id"]
        self.assertEqual(len(self.store.list_episodes(session_id=sid)), 1)
        self.assertEqual(len(self.store.list_sessions()), 1)

    def test_failed_cursor_write_does_not_duplicate_appended_dialogue_on_retry(self):
        self.add_line("Please create the long initial checkpoint for this session.")
        initial = self.run_sync()
        sid = initial["created_sessions"][0]["session_id"]
        old_cursor = self.cursor()["byte_offset"]
        turn = "Unique retry marker in this transcript turn."
        self.add_line(turn)
        self.make_digest.return_value = {"content": json.dumps({
            "disposition": "update_session", "target_session_id": sid, "current_phase": "new phase",
        })}
        with patch.object(self.store, "upsert_transcript_cursor", side_effect=sqlite3.OperationalError("simulated write failure")):
            with self.assertRaises(sqlite3.OperationalError):
                self.run_sync()
        self.assertEqual(self.cursor()["byte_offset"], old_cursor)
        self.assertNotIn(turn, self.store.list_episodes(session_id=sid, include_dialogue=True)[0]["dialogue_md"])
        self.assertNotEqual(self.store.get_session(sid)["current_phase"], "new phase")
        self.assertEqual(len(self.run_sync()["updated_sessions"]), 1)
        eps = self.store.list_episodes(session_id=sid, include_dialogue=True)
        self.assertEqual(len(eps), 1)
        self.assertEqual(eps[0]["dialogue_md"].count(turn), 1)
