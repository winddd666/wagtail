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

    def test_overlapping_sync_is_rejected_before_network(self):
        overlapping = Mock()

        def list_events():
            with self.assertRaisesRegex(ValueError, "Another sync"):
                importer.sync(overlapping, {}, self.state.parent / "." / self.state.name)
            return {}

        self.calendar.list_events.side_effect = list_events
        self.assertEqual(importer.sync(self.calendar, {}, self.state), 0)
        overlapping.list_events.assert_not_called()
        overlapping.request.assert_not_called()

    def test_malformed_checkpoint_stops_before_any_server_call(self):
        old = {"previous.ics": {"hash": "old", "start": "2099-01-01T00:00:00"}}
        self.set_previous(old)
        self.calendar.list_events.return_value = {"previous.ics": '"old"'}
        self.calendar.request.return_value = (201, {"ETag": '"new"'}, b"")
        with self.assertRaisesRegex(ValueError, "Invalid sync state"):
            importer.sync(self.calendar, {"new.ics": (b"new", FUTURE)}, self.state)
        self.calendar.list_events.assert_not_called()
        self.calendar.request.assert_not_called()
        self.assertEqual(self.read_state(), old)

    def test_checkpoints_with_same_stem_do_not_share_staging_file(self):
        second = self.state.with_suffix(".backup")
        original_replace = importer.os.replace

        def interleave(src, dst):
            if dst == self.state:
                importer._save_state(second, {"second": True})
            return original_replace(src, dst)

        with patch.object(importer.os, "replace", side_effect=interleave):
            importer._save_state(self.state, {"first": True})
        self.assertEqual(self.read_state(), {"first": True})
        self.assertEqual(json.loads(second.read_text()), {"second": True})

    def test_failed_replace_keeps_prior_state_and_cleans_staging(self):
        old = {"previous.ics": row(b"old", '"old"')}
        self.set_previous(old)
        with patch.object(importer.os, "replace", side_effect=OSError("replace failed")):
            with self.assertRaises(OSError):
                importer._save_state(self.state, {})
        self.assertEqual(self.read_state(), old)
        self.assertEqual(list(self.state.parent.iterdir()), [self.state])

    def test_cli_locks_before_fetching_subscription(self):
        args = [
            "sync_nju_calendar.py", "--subscription-file", "unused",
            "--calendar", "https://example.invalid/cal/", "--netrc", "unused",
            "--state", str(self.state),
        ]
        with (
            importer._state_lock(self.state),
            patch("sys.argv", args),
            patch.dict("sys.modules", {"vobject": Mock()}),
            patch.object(importer, "read_feed") as read_feed,
            self.assertRaises(SystemExit) as exit_,
        ):
            importer.main()
        self.assertEqual(exit_.exception.code, 1)
        read_feed.assert_not_called()


class Stopped(BaseException):
    """Simulate process interruption outside ordinary exception handlers."""

class MemoryCalendar:
    def __init__(self):
        self.rows = {}
        self.stop_at = None
        self.calls = []
        self.version = 0

    def list_events(self):
        return {name: etag for name, (etag, _) in self.rows.items()}

    def request(self, method, name, body=None, *, allowed, **headers):
        self.calls.append((method, name))
        if (method, name) == self.stop_at:
            raise Stopped
        if method == 'GET':
            tag, payload = self.rows[name]
            return 200, {'ETag': tag}, payload
        if method == 'PUT':
            old = self.rows.get(name)
            if old is None:
                assert headers.get('If-None-Match') == '*'
            else:
                assert headers.get('If-Match') == old[0]
            self.version += 1
            tag = '"version-%d"' % self.version
            self.rows[name] = (tag, body)
            return (201 if old is None else 204), {'ETag': tag}, b''
        if method == 'DELETE':
            assert headers.get('If-Match') == self.rows[name][0]
            del self.rows[name]
            return 204, {}, b''
        raise AssertionError((method, name))

class CalendarCheckpointGap(unittest.TestCase):
    def setUp(self):
        self.tmp = self.enterContext(tempfile.TemporaryDirectory())
        self.state = Path(self.tmp) / 'state.json'
        self.calendar = MemoryCalendar()

    def sync(self, **rows):
        return importer.sync(self.calendar, {n + '.ics': (b, FUTURE) for n,b in rows.items()}, self.state)

    def test_cancelled_class_does_not_survive_a_restart(self):
        self.calendar.stop_at = ('PUT','continuing.ics')
        with self.assertRaises(Stopped):
            self.sync(cancelled=b'class later cancelled', continuing=b'class still scheduled')
        self.assertIn('cancelled.ics', self.calendar.rows)
        self.calendar.stop_at = None
        self.sync(continuing=b'class still scheduled')
        self.assertEqual(set(self.calendar.rows), {'continuing.ics'})

    def test_updated_feed_can_revert_after_interruption(self):
        self.sync(reverting=b'original')
        self.calendar.stop_at = ('PUT','continuing.ics')
        # Alarm merge is deliberately mocked: only checkpoint timing is tested.
        with patch.object(importer, '_merge_existing_valarms', side_effect=lambda new, old: new):
            with self.assertRaises(Stopped):
                self.sync(reverting=b'changed', continuing=b'class still scheduled')
            self.assertEqual(self.calendar.rows['reverting.ics'][1], b'changed')
            self.calendar.stop_at = None
            self.sync(reverting=b'original', continuing=b'class still scheduled')
        self.assertEqual(self.calendar.rows['reverting.ics'][1], b'original')

    def test_confirmed_delete_retires_ownership_before_next_write(self):
        self.sync(a=b'cancelled', b=b'cancelled too', c=b'still scheduled')
        self.calendar.stop_at = ('DELETE','b.ics')
        with self.assertRaises(Stopped):
            self.sync(c=b'still scheduled')
        self.assertNotIn('a.ics', self.calendar.rows)
        self.assertNotIn('a.ics', json.loads(self.state.read_text()))
        self.assertIn('b.ics', json.loads(self.state.read_text()))

    def test_checkpoint_failure_stops_before_next_remote_mutation(self):
        self.calendar.rows['existing.ics'] = ('"existing"', b'existing')
        previous = {'existing.ics': row(b'existing', '"existing"')}
        self.state.write_text(json.dumps(previous))
        with patch.object(importer.os, 'replace', side_effect=OSError('disk replace failed')):
            with self.assertRaises(OSError):
                self.sync(existing=b'existing', first=b'new', second=b'newer')
        self.assertEqual(self.calendar.calls, [('PUT','first.ics')])
        self.assertEqual(json.loads(self.state.read_text()), previous)

    def test_untracked_remote_object_is_not_adopted_or_deleted(self):
        self.calendar.rows['untracked.ics'] = ('"untracked"', b'untracked')
        self.sync(continuing=b'known')
        self.assertIn('untracked.ics', self.calendar.rows)
        self.assertNotIn('untracked.ics', json.loads(self.state.read_text()))

