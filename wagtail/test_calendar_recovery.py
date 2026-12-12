"""Offline synchronization state tests; no CalDAV server or ICS parser required."""
from __future__ import annotations

import hashlib
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from scripts import sync_nju_calendar as importer


FUTURE = "2099-01-01T00:00:00+00:00"


def row(payload: bytes, etag: str) -> dict[str, str]:
    return {"hash": hashlib.sha256(payload).hexdigest(), "start": FUTURE, "etag": etag}


class CalendarRecoveryTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.state = Path(folder.name) / "state.json"
        self.calendar = Mock()

    def set_previous(self, previous):
        self.state.write_text(json.dumps(previous), encoding="utf-8")

    def read_state(self):
        return json.loads(self.state.read_text(encoding="utf-8"))

    def test_create_conflict_does_not_block_other_new_events(self):
        self.calendar.list_events.return_value = {}
        self.calendar.request.side_effect = [
            importer.CalDAVStatusError("PUT", 412),
            (201, {"ETag": '"second"'}, b""),
        ]
        skipped = importer.sync(
            self.calendar, {"first.ics": (b"first", FUTURE), "second.ics": (b"second", FUTURE)}, self.state,
        )
        self.assertEqual(skipped, 1)
        self.assertEqual(self.read_state(), {"second.ics": row(b"second", '"second"')})
        self.assertEqual(self.calendar.request.call_args_list[0].kwargs["If-None-Match"], "*")

    def test_delete_conflict_keeps_only_failed_deletion_pending(self):
        old = {"a.ics": row(b"a", '"old-a"'), "b.ics": row(b"b", '"old-b"')}
        self.set_previous(old)
        self.calendar.list_events.return_value = {"a.ics": '"fresh-a"', "b.ics": '"fresh-b"'}
        self.calendar.request.side_effect = [
            importer.CalDAVStatusError("DELETE", 412),
            (204, {}, b""),
        ]
        self.assertEqual(importer.sync(self.calendar, {}, self.state), 1)
        self.assertEqual(self.read_state(), {"a.ics": old["a.ics"]})
        self.assertEqual(self.calendar.request.call_args_list[0].args[:2], ("DELETE", "a.ics"))
        self.assertEqual(self.calendar.request.call_args_list[0].kwargs["If-Match"], '"fresh-a"')

        self.calendar.list_events.return_value = {"a.ics": '"new-a"'}
        self.calendar.request.reset_mock(side_effect=True)
        self.calendar.request.return_value = (204, {}, b"")
        self.assertEqual(importer.sync(self.calendar, {}, self.state), 0)
        self.assertEqual(self.read_state(), {})
        self.assertEqual(self.calendar.request.call_args.args[:2], ("DELETE", "a.ics"))
        self.assertEqual(self.calendar.request.call_args.kwargs["If-Match"], '"new-a"')

    def test_outage_after_success_checkpoints_and_stops(self):
        old = {"remove.ics": row(b"old", '"old"')}
        self.set_previous(old)
        self.calendar.list_events.return_value = {"remove.ics": '"old"'}
        self.calendar.request.side_effect = [
            (201, {"ETag": '"first"'}, b""),
            OSError("temporary timeout"),
        ]
        events = {
            "first.ics": (b"first", FUTURE),
            "second.ics": (b"second", FUTURE),
            "third.ics": (b"third", FUTURE),
        }
        with self.assertRaises(OSError):
            importer.sync(self.calendar, events, self.state)
        self.assertEqual(self.calendar.request.call_count, 2)
        self.assertEqual(self.read_state(), {**old, "first.ics": row(b"first", '"first"')})

        self.calendar.list_events.return_value = {"first.ics": '"user-edit"', "remove.ics": '"old"'}
        self.calendar.request.reset_mock(side_effect=True)
        self.calendar.request.side_effect = [(201, {"ETag": '"second"'}, b""),
                                             (201, {"ETag": '"third"'}, b""), (204, {}, b"")]
        self.assertEqual(importer.sync(self.calendar, events, self.state), 0)
        self.assertEqual(self.calendar.request.call_count, 3)
        self.assertEqual(self.calendar.request.call_args_list[0].args[:2], ("PUT", "second.ics"))
        self.assertEqual(self.read_state()["first.ics"]["etag"], '"user-edit"')
        self.assertNotIn("remove.ics", self.read_state())

    def test_listing_failure_does_not_touch_state(self):
        old = {"a.ics": row(b"a", '"old"')}
        self.set_previous(old)
        self.calendar.list_events.side_effect = OSError("timeout")
        with self.assertRaises(OSError):
            importer.sync(self.calendar, {}, self.state)
        self.calendar.request.assert_not_called()
        self.assertEqual(self.read_state(), old)

    def test_update_conflict_keeps_old_fingerprint_and_fresh_precondition(self):
        old = {"a.ics": row(b"old", '"old"')}
        self.set_previous(old)
        self.calendar.list_events.return_value = {"a.ics": '"listed"'}
        self.calendar.request.side_effect = [
            (200, {"ETag": '"get"'}, b"event with reminder"),
            importer.CalDAVStatusError("PUT", 409),
        ]
        with patch.object(importer, "_merge_existing_valarms", return_value=b"merged") as merge:
            skipped = importer.sync(self.calendar, {"a.ics": (b"new", FUTURE)}, self.state)
        self.assertEqual(skipped, 1)
        merge.assert_called_once_with(b"new", b"event with reminder")
        self.assertEqual(self.calendar.request.call_count, 2)
        self.assertEqual(self.calendar.request.call_args.args[:3], ("PUT", "a.ics", b"merged"))
        self.assertEqual(self.calendar.request.call_args.kwargs["If-Match"], '"get"')
        self.assertEqual(self.read_state(), old)

    def test_auth_failure_checkpoints_prior_success_and_stops(self):
        self.calendar.list_events.return_value = {}
        self.calendar.request.side_effect = [
            (201, {"ETag": '"first"'}, b""),
            importer.CalDAVStatusError("PUT", 401),
        ]
        events = {
            "first.ics": (b"first", FUTURE),
            "second.ics": (b"second", FUTURE),
            "third.ics": (b"third", FUTURE),
        }
        with self.assertRaises(importer.CalDAVStatusError) as raised:
            importer.sync(self.calendar, events, self.state)
        self.assertEqual(raised.exception.status, 401)
        self.assertEqual(self.calendar.request.call_count, 2)
        self.assertEqual(self.read_state(), {"first.ics": row(b"first", '"first"')})
