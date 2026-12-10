from __future__ import annotations

import datetime as dt
import importlib.util
import json
import pathlib
import tempfile
import unittest
from unittest import mock
from zoneinfo import ZoneInfo

from wagtail.calendar_tools import CalendarTools

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent


def _load_sync_module():
    path = REPO_ROOT / "scripts" / "sync_nju_calendar.py"
    spec = importlib.util.spec_from_file_location("sync_nju_calendar", path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class CalendarAndSyncTests(unittest.TestCase):
    def test_update_event_fetches_paired_get_snapshot_when_report_omits_etag(self) -> None:
        try:
            import icalendar  # noqa: F401
        except ImportError:
            self.skipTest("icalendar not installed")

        stale_ics = (
            "BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Test//EN\r\n"
            "BEGIN:VEVENT\r\nUID:ev-room-1\r\nSUMMARY:Old Title\r\nLOCATION:Room A\r\n"
            "DTSTART:20261214T000000Z\r\nDTEND:20261214T020000Z\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n"
        )
        phone_edited_ics = stale_ics.replace("LOCATION:Room A", "LOCATION:Room B")

        captured: dict[str, object] = {}
        with tempfile.TemporaryDirectory() as td:
            netrc_path = pathlib.Path(td) / "caldav.netrc"
            netrc_path.write_text("machine cal.example.com login u password p\n", encoding="utf-8")
            tools = CalendarTools("https://cal.example.com/u/", netrc_path, ZoneInfo("Asia/Shanghai"))

            def fake_put(url, ics_text, *, if_match=None, if_none_match=None):
                captured["url"] = url
                captured["ics"] = ics_text
                captured["if_match"] = if_match
                return 204

            with (
                mock.patch.object(tools, "_resolve_writable_calendar", return_value=("https://cal.example.com/u/personal/", "个人日历")),
                mock.patch.object(tools, "_find_event_by_uid", return_value=("https://cal.example.com/u/personal/ev-room-1.ics", None, stale_ics)),
                mock.patch.object(tools, "_fetch_event_with_etag", return_value=('"etag-phone-edit"', phone_edited_ics)),
                mock.patch.object(tools, "_put_ics", side_effect=fake_put),
            ):
                res = tools._update_event(uid="ev-room-1", title="New Title")

            self.assertTrue(res["ok"])
            self.assertEqual(captured["if_match"], '"etag-phone-edit"')
            self.assertIn("SUMMARY:New Title", str(captured["ics"]))
            # Phone edit (Room B) MUST be preserved instead of overwritten with stale REPORT Room A
            self.assertIn("LOCATION:Room B", str(captured["ics"]))
            self.assertNotIn("LOCATION:Room A", str(captured["ics"]))

            # If paired GET returns a different UID at the same URL, refuse to overwrite it
            different_uid_ics = phone_edited_ics.replace("UID:ev-room-1", "UID:piano")
            captured.clear()
            with (
                mock.patch.object(tools, "_resolve_writable_calendar", return_value=("https://cal.example.com/u/personal/", "个人日历")),
                mock.patch.object(tools, "_find_event_by_uid", return_value=("https://cal.example.com/u/personal/ev-room-1.ics", None, stale_ics)),
                mock.patch.object(tools, "_fetch_event_with_etag", return_value=('"etag-piano"', different_uid_ics)),
                mock.patch.object(tools, "_put_ics", side_effect=fake_put),
            ):
                with self.assertRaises(ValueError):
                    tools._update_event(uid="ev-room-1", title="New Title")
            self.assertEqual(captured, {})

    def test_sync_nju_calendar_tz_roundtrip_and_valarm_preserved_on_get_failure(self) -> None:
        try:
            import icalendar
            import vobject  # noqa: F401
        except ImportError:
            self.skipTest("vobject or icalendar not installed")

        sync_mod = _load_sync_module()

        feed = (
            "BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//NJU//EN\r\n"
            "BEGIN:VTIMEZONE\r\nTZID:Asia/Shanghai\r\n"
            "BEGIN:STANDARD\r\nDTSTART:19700101T000000\r\nTZOFFSETFROM:+0800\r\nTZOFFSETTO:+0800\r\nEND:STANDARD\r\n"
            "END:VTIMEZONE\r\n"
            "BEGIN:VEVENT\r\nSUMMARY:高等数学\r\nDESCRIPTION:班级:01\r\n"
            "DTSTART;TZID=Asia/Shanghai:20261214T080000\r\n"
            "DTEND;TZID=Asia/Shanghai:20261214T095000\r\n"
            "UID:orig-1\r\nDTSTAMP:20261210T000000Z\r\n"
            "END:VEVENT\r\nEND:VCALENDAR\r\n"
        ).encode("utf-8")

        events = sync_mod.parse_events(feed)
        self.assertEqual(len(events), 1)
        name, (payload, _) = next(iter(events.items()))
        ics_str = payload.decode("utf-8")
        self.assertNotIn("TZID=", ics_str)
        self.assertNotIn("X-VOBJ-ORIGINAL-TZID", ics_str)

        parsed = icalendar.Calendar.from_ical(payload)
        vevent = next(iter(parsed.walk("VEVENT")))
        start_local = vevent.decoded("DTSTART").astimezone(ZoneInfo("Asia/Shanghai"))
        self.assertEqual(start_local, dt.datetime(2026, 12, 14, 8, 0, tzinfo=ZoneInfo("Asia/Shanghai")))

        # Verify GET failure during sync does NOT overwrite existing server event with unmerged payload
        put_calls: list[tuple] = []

        class _FakeCal:
            def list_events(self):
                return {name: '"etag-1"'}

            def request(self, method, req_name="", body=None, allowed=(200,), **headers):
                if method == "GET":
                    raise OSError("transient network timeout")
                if method == "PUT":
                    put_calls.append((req_name, body, headers))
                    return 204, {"ETag": '"etag-2"'}, b""
                raise AssertionError(method)

        with tempfile.TemporaryDirectory() as td:
            state_file = pathlib.Path(td) / "state.json"
            prev_state = {name: {"hash": "old-hash", "start": "2026-12-14T00:00:00+00:00", "etag": '"etag-1"'}}
            state_file.write_text(json.dumps(prev_state), encoding="utf-8")
            sync_mod.sync(_FakeCal(), events, state_file)
            self.assertEqual(put_calls, [])
            saved = json.loads(state_file.read_text(encoding="utf-8"))
            self.assertEqual(saved[name]["hash"], "old-hash")


if __name__ == "__main__":
    unittest.main()
