"""Offline tests for calendar queries across civil-time transitions."""

from datetime import datetime
import json
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import patch
import xml.etree.ElementTree as ET
from zoneinfo import ZoneInfo

from wagtail.calendar_tools import CalendarEvent, CalendarTools


class CalendarClockTransitions(unittest.TestCase):
    def setUp(self):
        self.ny = ZoneInfo("America/New_York")
        self.tools = CalendarTools("https://example.test/calendar/", Path("/no-netrc"), self.ny)

    def fall(self, hour, minute, *, fold=0):
        return datetime(2025, 11, 2, hour, minute, tzinfo=self.ny, fold=fold)

    def events_for(self, lower, upper, entries):
        response = ET.fromstring(
            '<d:multistatus xmlns:d="DAV:" xmlns:c="urn:ietf:params:xml:ns:caldav">'
            '<d:response><d:propstat><d:prop><c:calendar-data>not-network</c:calendar-data>'
            '</d:prop></d:propstat></d:response></d:multistatus>'
        )
        source = SimpleNamespace(walk=lambda _: [])
        parser = SimpleNamespace(Calendar=SimpleNamespace(from_ical=lambda _: source))
        parsed = []
        for title, start, end in entries:
            value = {"DTSTART": start, "DTEND": end, "SUMMARY": title, "UID": title}
            parsed.append(SimpleNamespace(get=value.get, decoded=value.__getitem__))
        recurrence = SimpleNamespace(of=lambda _: SimpleNamespace(between=lambda *_: parsed))
        with patch.dict("sys.modules", {"icalendar": parser, "recurring_ical_events": recurrence}), \
                patch.object(self.tools, "_calendars", return_value=[(self.tools.home, "Personal")]), \
                patch.object(self.tools, "_request", return_value=response):
            return self.tools._events(lower, upper, None)[1]

    def test_agenda_excludes_the_other_occurrence_of_a_repeated_local_time(self):
        events = self.events_for(self.fall(1, 10, fold=1), self.fall(1, 40, fold=1), [
            ("early", self.fall(1, 15), self.fall(1, 25)),
            ("late", self.fall(1, 15, fold=1), self.fall(1, 25, fold=1)),
        ])
        self.assertEqual([ev.title for ev in events], ["late"])
        self.assertEqual(events[0].details()["start"], "2025-11-02T01:15:00-05:00")

    def test_agenda_sorts_the_repeated_hour_in_elapsed_time_order(self):
        events = self.events_for(self.fall(0, 0), self.fall(3, 0), [
            ("late", self.fall(1, 15, fold=1), self.fall(1, 25, fold=1)),
            ("early", self.fall(1, 45), self.fall(1, 55)),
        ])
        self.assertEqual([ev.title for ev in events], ["early", "late"])

    def test_busy_event_that_spans_the_fall_back_is_not_reported_as_free(self):
        event = CalendarEvent(self.fall(1, 40), self.fall(1, 10, fold=1),
                              "Personal", "Synthetic appointment", "", False, True)
        with patch.object(self.tools, "_events", return_value=(["Personal"], [event])):
            reply = json.loads(self.tools.free_slots("2025-11-02", "00:30", "02:30", 30))
        self.assertEqual(reply["free_slots"], [
            {"start": "2025-11-02T00:30:00-04:00", "end": "2025-11-02T01:40:00-04:00"},
            {"start": "2025-11-02T01:10:00-05:00", "end": "2025-11-02T02:30:00-05:00"},
        ])

    def test_minimum_free_slot_is_elapsed_time_in_both_directions(self):
        cases = [
            ("2025-03-09", "01:45", "03:15", 45, []),
            ("2025-11-02", "01:30", "02:00", 60, [
                {"start": "2025-11-02T01:30:00-04:00", "end": "2025-11-02T02:00:00-05:00"}
            ]),
        ]
        for day, start, end, minutes, expected in cases:
            with self.subTest(day=day), patch.object(self.tools, "_events", return_value=(["Personal"], [])):
                reply = json.loads(self.tools.free_slots(day, start, end, minutes))
                self.assertEqual(reply["free_slots"], expected)

    def test_nonexistent_query_bound_errors_before_caldav_lookup(self):
        with patch.object(self.tools, "_events", return_value=(["Personal"], [])) as lookup:
            reply = self.tools.free_slots("2025-03-09", "02:15", "04:00")
        self.assertTrue(reply.startswith("错误："), reply)
        lookup.assert_not_called()

    def test_today_is_clipped_at_the_second_occurrence_of_the_current_hour(self):
        class Clock(datetime):
            @classmethod
            def now(cls, tz=None):
                return cls(2025, 11, 2, 1, 35, tzinfo=tz, fold=1)

        with patch("wagtail.calendar_tools.datetime", Clock), patch.object(
            self.tools, "_events", return_value=(["Personal"], [])
        ):
            data = json.loads(self.tools.free_slots(None, "01:45", "02:30", 30))
        self.assertEqual(data["start"], "2025-11-02T01:35:00-05:00")
        self.assertEqual(data["free_slots"], [
            {"start": "2025-11-02T01:35:00-05:00", "end": "2025-11-02T02:30:00-05:00"}
        ])

    def test_normal_day_keeps_zero_length_markers_and_local_offsets(self):
        lower = self.fall(0, 0).replace(day=1)
        events = self.events_for(lower, lower.replace(hour=2), [("marker", lower, lower)])
        self.assertEqual([ev.title for ev in events], ["marker"])
        self.assertEqual(events[0].details()["start"], "2025-11-01T00:00:00-04:00")


if __name__ == "__main__":
    unittest.main()
