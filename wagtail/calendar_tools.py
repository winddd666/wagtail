"""On-demand CalDAV calendar access (read + safe personal-calendar event creation) for the Brain and MCP gateway."""

from __future__ import annotations

import base64
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
import json
import netrc
import os
from pathlib import Path
import urllib.error
import urllib.parse
import urllib.request
import uuid
import xml.etree.ElementTree as ET
from xml.sax.saxutils import escape as xml_escape
from zoneinfo import ZoneInfo

from tool_registry import Parameter, Tool


DAV = "{DAV:}"
CALDAV = "{urn:ietf:params:xml:ns:caldav}"
MAX_RESPONSE_BYTES = 4 * 1024 * 1024
MAX_EVENTS_SHOWN = 50
_CN_WEEKDAYS = ("周一", "周二", "周三", "周四", "周五", "周六", "周日")


def _weekday_cn(value: date | datetime) -> str:
    return _CN_WEEKDAYS[value.weekday()]

DISCOVER = b"""<d:propfind xmlns:d="DAV:" xmlns:c="urn:ietf:params:xml:ns:caldav">
<d:prop><d:resourcetype/><d:displayname/><c:supported-calendar-component-set/></d:prop>
</d:propfind>"""
QUERY = """<c:calendar-query xmlns:d="DAV:" xmlns:c="urn:ietf:params:xml:ns:caldav">
<d:prop><c:calendar-data/></d:prop><c:filter><c:comp-filter name="VCALENDAR">
<c:comp-filter name="VEVENT"><c:time-range start="{start}" end="{end}"/></c:comp-filter>
</c:comp-filter></c:filter></c:calendar-query>"""
QUERY_BY_UID = """<c:calendar-query xmlns:d="DAV:" xmlns:c="urn:ietf:params:xml:ns:caldav">
<d:prop><d:getetag/><c:calendar-data/></d:prop><c:filter><c:comp-filter name="VCALENDAR">
<c:comp-filter name="VEVENT"><c:prop-filter name="UID"><c:text-match collation="i;octet">{uid}</c:text-match></c:prop-filter></c:comp-filter>
</c:comp-filter></c:filter></c:calendar-query>"""


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


@dataclass(frozen=True)
class CalendarEvent:
    start: datetime
    end: datetime
    calendar: str
    title: str
    location: str
    all_day: bool
    busy: bool
    uid: str = ""
    reminders: tuple[str, ...] = ()

    def details(self) -> dict:
        out = {
            "uid": self.uid,
            "calendar": self.calendar,
            "title": self.title,
            "location": self.location,
            "start": (self.start.date() if self.all_day else self.start).isoformat(),
            "end": (self.end.date() if self.all_day else self.end).isoformat(),
            "weekday": _weekday_cn(self.start),
            "all_day": self.all_day,
            "busy": self.busy,
            "reminders": list(self.reminders),
        }
        return out


class CalendarTools:
    def __init__(self, home: str, credential_file: Path, tz: ZoneInfo):
        self.home = home.rstrip("/") + "/"
        self.url = urllib.parse.urlsplit(self.home)
        self.credential_file = credential_file
        self.tz = tz

    def _auth_header(self) -> str:
        credentials = netrc.netrc(self.credential_file).authenticators(self.url.hostname)
        if not credentials:
            raise ValueError("CalDAV 凭据未配置")
        username, _, password = credentials
        basic = base64.b64encode(f"{username}:{password}".encode()).decode()
        return f"Basic {basic}"

    def _request(self, method: str, url: str, depth: str, body: bytes) -> ET.Element:
        req = urllib.request.Request(url, body, {
            "Depth": depth,
            "Content-Type": "application/xml; charset=utf-8",
            "Authorization": self._auth_header(),
        }, method=method)
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), _NoRedirect())
        with opener.open(req, timeout=5) as response:
            if response.status != 207:
                raise ValueError("CalDAV 未返回查询结果")
            data = response.read(MAX_RESPONSE_BYTES + 1)
        if len(data) > MAX_RESPONSE_BYTES:
            raise ValueError("日历查询结果过大，请缩小查询范围")
        root = ET.fromstring(data)
        if root.tag != DAV + "multistatus":
            raise ValueError("CalDAV 返回了无法识别的查询结果")
        return root

    def _put_ics(
        self,
        url: str,
        ics_bytes: bytes,
        *,
        if_none_match: bool = True,
        if_match: str | None = None,
    ) -> int:
        headers = {
            "Content-Type": "text/calendar; charset=utf-8",
            "Authorization": self._auth_header(),
        }
        if if_match:
            headers["If-Match"] = if_match
        elif if_none_match:
            headers["If-None-Match"] = "*"
        req = urllib.request.Request(url, ics_bytes, headers, method="PUT")
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), _NoRedirect())
        with opener.open(req, timeout=8) as response:
            if response.status not in (200, 201, 204):
                raise ValueError(f"CalDAV 写入未成功（HTTP {response.status}）")
            return int(response.status)

    def _delete_ics(self, url: str, *, if_match: str | None = None) -> int:
        headers = {"Authorization": self._auth_header()}
        if if_match:
            headers["If-Match"] = if_match
        req = urllib.request.Request(url, None, headers, method="DELETE")
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), _NoRedirect())
        with opener.open(req, timeout=8) as response:
            if response.status not in (200, 204):
                raise ValueError(f"CalDAV 删除未成功（HTTP {response.status}）")
            return int(response.status)

    def _fetch_etag(self, url: str) -> str | None:
        req = urllib.request.Request(url, None, {"Authorization": self._auth_header()}, method="HEAD")
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), _NoRedirect())
        try:
            with opener.open(req, timeout=8) as response:
                etag = response.headers.get("ETag")
                return etag.strip() if etag else None
        except (urllib.error.HTTPError, urllib.error.URLError, OSError):
            return None

    def _fetch_event_with_etag(self, url: str) -> tuple[str | None, str | None]:
        """Fetch an event's current ICS body and ETag from a single GET response."""
        req = urllib.request.Request(url, None, {"Authorization": self._auth_header()}, method="GET")
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), _NoRedirect())
        try:
            with opener.open(req, timeout=8) as response:
                if response.status != 200:
                    return None, None
                etag = response.headers.get("ETag")
                body = response.read(MAX_RESPONSE_BYTES + 1)
                if len(body) > MAX_RESPONSE_BYTES:
                    raise ValueError("日程数据过大，已中止更新")
                return (etag.strip() if etag else None), body.decode("utf-8", errors="replace")
        except (urllib.error.HTTPError, urllib.error.URLError, OSError):
            return None, None

    def _find_event_by_uid(self, cal_url: str, uid: str) -> tuple[str, str | None, str]:
        body = QUERY_BY_UID.format(uid=xml_escape(uid)).encode("utf-8")
        reply = self._request("REPORT", cal_url, "1", body)
        for response in reply.findall(DAV + "response"):
            href = response.findtext(DAV + "href")
            data = response.findtext(f"{DAV}propstat/{DAV}prop/{CALDAV}calendar-data")
            if not href or not data:
                continue
            resolved = urllib.parse.urlsplit(urllib.parse.urljoin(self.home, href))
            if (resolved.scheme, resolved.netloc) != (self.url.scheme, self.url.netloc):
                continue
            etag = response.findtext(f"{DAV}propstat/{DAV}prop/{DAV}getetag")
            return resolved.geturl(), (etag.strip() if etag else None), data
        raise ValueError(f"未在目标日历中找到 UID={uid} 的日程")

    def _calendars(self, name: str | None) -> list[tuple[str, str]]:
        root = self._request("PROPFIND", self.home, "1", DISCOVER)
        found = []
        for result in root.findall(DAV + "response"):
            href = result.findtext(DAV + "href")
            if not href:
                continue
            url = urllib.parse.urlsplit(urllib.parse.urljoin(self.home, href))
            if (url.scheme, url.netloc) != (self.url.scheme, self.url.netloc):
                continue
            parent = urllib.parse.unquote(url.path).rstrip("/").rsplit("/", 1)[0] + "/"
            if parent != urllib.parse.unquote(self.url.path):
                continue
            for prop in result.findall(f"{DAV}propstat/{DAV}prop"):
                if prop.find(f"{DAV}resourcetype/{CALDAV}calendar") is None:
                    continue
                supported = prop.find(CALDAV + "supported-calendar-component-set")
                if supported is not None and not any(child.get("name") == "VEVENT" for child in supported):
                    continue
                title = prop.findtext(DAV + "displayname") or urllib.parse.unquote(url.path.rstrip("/").split("/")[-1])
                if not name or name == title:
                    found.append((url.geturl(), title))
        if not found:
            raise ValueError("没有找到可读取的日历")
        return found

    def _local(self, value: date | datetime) -> datetime:
        if isinstance(value, datetime):
            return value.replace(tzinfo=self.tz) if value.tzinfo is None else value.astimezone(self.tz)
        return datetime.combine(value, time.min, self.tz)

    def _events(self, start: datetime, end: datetime, calendar: str | None) -> tuple[list[str], list[CalendarEvent]]:
        # Optional: Wagtail installations without CalDAV do not need these packages.
        import icalendar
        import recurring_ical_events

        # CalDAV servers can interpret floating times and DATE values in their own timezone.
        # Query a wider window and filter on the configured owner timezone locally.
        scan_start = start - timedelta(days=1)
        scan_end = end + timedelta(days=1)
        body = QUERY.format(
            start=scan_start.astimezone(timezone.utc).strftime("%Y%m%dT%H%M%SZ"),
            end=scan_end.astimezone(timezone.utc).strftime("%Y%m%dT%H%M%SZ"),
        ).encode()
        calendars = self._calendars(calendar)
        # Datetimes sharing a ZoneInfo compare by wall time, ignoring fold.
        # Use instants for selection and ordering, but keep local output.
        start_at = start.astimezone(timezone.utc)
        end_at = end.astimezone(timezone.utc)
        events = []
        for url, title in calendars:
            reply = self._request("REPORT", url, "1", body)
            for response in reply.findall(DAV + "response"):
                data = response.findtext(f"{DAV}propstat/{DAV}prop/{CALDAV}calendar-data")
                if data is None:
                    raise ValueError("CalDAV 返回了不完整的日程，无法可靠判断空档")
                source = icalendar.Calendar.from_ical(data)
                uid_alarms: dict[str, tuple[str, ...]] = {}
                for comp in source.walk("VEVENT"):
                    comp_uid = str(comp.get("UID", ""))
                    if not comp_uid:
                        continue
                    triggers: list[str] = []
                    for sub in comp.subcomponents:
                        if getattr(sub, "name", "") == "VALARM":
                            trig = sub.get("TRIGGER")
                            if trig is not None:
                                triggers.append(trig.to_ical().decode("utf-8", errors="ignore"))
                    if triggers:
                        uid_alarms[comp_uid] = tuple(triggers)
                for event in recurring_ical_events.of(source).between(scan_start, scan_end):
                    if str(event.get("STATUS", "")) == "CANCELLED":
                        continue
                    initial = event.decoded("DTSTART")
                    begins = self._local(initial)
                    finishes = self._local(event.decoded("DTEND"))
                    all_day = not isinstance(initial, datetime)
                    if all_day and finishes == begins:
                        finishes += timedelta(days=1)
                    begins_at = begins.astimezone(timezone.utc)
                    finishes_at = finishes.astimezone(timezone.utc)
                    if (begins_at < end_at and finishes_at > start_at) or start_at <= begins_at == finishes_at < end_at:
                        ev_uid = str(event.get("UID", ""))
                        events.append(CalendarEvent(
                            begins, finishes, title, str(event.get("SUMMARY", ""))[:200],
                            str(event.get("LOCATION", ""))[:200], all_day,
                            str(event.get("TRANSP", "")) != "TRANSPARENT",
                            uid=ev_uid,
                            reminders=uid_alarms.get(ev_uid, ()),
                        ))
        events.sort(key=lambda event: (
            event.start.astimezone(timezone.utc), event.end.astimezone(timezone.utc),
            event.calendar, event.title,
        ))
        return [title for _, title in calendars], events

    def _run(self, operation, *args) -> str:
        try:
            result = operation(*args)
        except urllib.error.HTTPError as error:
            return f"错误：CalDAV 请求失败（HTTP {error.code}）。"
        except ImportError:
            return "错误：日历模块缺少 icalendar 或 recurring-ical-events 依赖。"
        except ValueError as error:
            msg = str(error).strip()
            return f"错误：{msg}" if msg else "错误：无法处理日历请求，请检查参数或日历数据。"
        except (KeyError, TypeError, OverflowError, ET.ParseError):
            return "错误：无法读取完整日程，请检查查询参数或日历数据。"
        except OSError:
            return "错误：无法连接到 CalDAV 或读取日历凭据。"
        return json.dumps(result, ensure_ascii=False)

    def _agenda(self, start: datetime, end: datetime, calendar: str | None) -> dict:
        names, events = self._events(start, end, calendar)
        return {
            "timezone": self.tz.key, "start": start.isoformat(), "end": end.isoformat(),
            "start_weekday": _weekday_cn(start),
            "calendars": names, "total": len(events),
            "events": [event.details() for event in events[:MAX_EVENTS_SHOWN]],
        }

    def today(self, calendar: str | None = None) -> str:
        start = self._local(datetime.now(self.tz).date())
        return self._run(self._agenda, start, start + timedelta(days=1), calendar)

    def upcoming(self, days: int = 7, calendar: str | None = None) -> str:
        if not 1 <= days <= 31:
            return "错误：查询天数必须在 1 到 31 之间。"
        start = datetime.now(self.tz)
        return self._run(self._agenda, start, start + timedelta(days=days), calendar)

    def _free(self, day: str | None, start_time: str, end_time: str, min_minutes: int) -> dict:
        now = datetime.now(self.tz)
        target = date.fromisoformat(day) if day else now.date()
        start_clock, end_clock = time.fromisoformat(start_time), time.fromisoformat(end_time)
        if start_clock.tzinfo or end_clock.tzinfo:
            raise ValueError("空档范围应使用本地时间")

        def bounds_instant(clock: time) -> datetime:
            wall = datetime.combine(target, clock)
            at = self._local(wall).astimezone(timezone.utc)
            if at.astimezone(self.tz).replace(tzinfo=None) != wall:
                raise ValueError("空档范围包含不存在的本地时间")
            return at

        start_at = bounds_instant(start_clock)
        end_at = bounds_instant(end_clock)
        if start_at >= end_at or not 1 <= min_minutes <= 1440:
            raise ValueError("无效的空档范围")
        if target == now.date():
            start_at = min(end_at, max(start_at, now.astimezone(timezone.utc)))
        start = start_at.astimezone(self.tz)
        end = end_at.astimezone(self.tz)
        names, events = self._events(start, end, None) if start_at < end_at else ([], [])
        cursor = start_at
        slots = []
        minimum = timedelta(minutes=min_minutes)

        def slot(first: datetime, last: datetime) -> dict[str, str]:
            return {
                "start": first.astimezone(self.tz).isoformat(),
                "end": last.astimezone(self.tz).isoformat(),
            }

        # Clip and merge using real elapsed time, not repeated/skipped clock labels.
        for event in events:
            if not event.busy:
                continue
            begins = max(start_at, event.start.astimezone(timezone.utc))
            finishes = min(end_at, event.end.astimezone(timezone.utc))
            if begins >= finishes:
                continue
            if begins - cursor >= minimum:
                slots.append(slot(cursor, begins))
            cursor = max(cursor, finishes)
        if end_at - cursor >= minimum:
            slots.append(slot(cursor, end_at))
        return {
            "timezone": self.tz.key, "date": target.isoformat(), "weekday": _weekday_cn(target),
            "calendars": names,
            "start": start.isoformat(), "end": end.isoformat(),
            "free_slots": slots,
        }

    def free_slots(self, date: str | None = None, start_time: str = "08:00",
                   end_time: str = "22:00", min_minutes: int = 30) -> str:
        return self._run(self._free, date, start_time, end_time, min_minutes)

    @staticmethod
    def _escape_ics_text(text: str) -> str:
        return (
            (text or "")
            .replace("\\", "\\\\")
            .replace("\r\n", "\n")
            .replace("\r", "\n")
            .replace("\n", "\\n")
            .replace(";", "\\;")
            .replace(",", "\\,")
        )

    def _create_event(
        self,
        title: str,
        start: str,
        end: str,
        calendar: str = "个人日历",
        location: str = "",
        description: str = "",
        all_day: bool = False,
        reminder_minutes: int | None = None,
    ) -> dict:
        clean_title = (title or "").strip()[:200]
        if not clean_title:
            raise ValueError("日程标题不能为空")
        cal_url, resolved_name = self._resolve_writable_calendar(calendar)

        now_utc = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        uid = f"wagtail-{uuid.uuid4().hex}@wagtail.local"

        if all_day:
            s_day = date.fromisoformat(start.strip()[:10])
            e_day = date.fromisoformat(end.strip()[:10]) if end and end.strip() else (s_day + timedelta(days=1))
            if e_day <= s_day:
                e_day = s_day + timedelta(days=1)
            dt_lines = [
                f"DTSTART;VALUE=DATE:{s_day.strftime('%Y%m%d')}",
                f"DTEND;VALUE=DATE:{e_day.strftime('%Y%m%d')}",
            ]
            start_out, end_out = s_day.isoformat(), e_day.isoformat()
        else:
            s_dt = self._local(datetime.fromisoformat(start.strip()))
            e_dt = self._local(datetime.fromisoformat(end.strip()))
            if e_dt <= s_dt:
                raise ValueError("结束时间必须晚于开始时间")
            dt_lines = [
                f"DTSTART:{s_dt.astimezone(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}",
                f"DTEND:{e_dt.astimezone(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}",
            ]
            start_out, end_out = s_dt.isoformat(), e_dt.isoformat()

        ics_lines = [
            "BEGIN:VCALENDAR",
            "VERSION:2.0",
            "PRODID:-//Wagtail//CalDAV//CN",
            "BEGIN:VEVENT",
            f"UID:{uid}",
            f"DTSTAMP:{now_utc}",
            *dt_lines,
            f"SUMMARY:{self._escape_ics_text(clean_title)}",
        ]
        if location and location.strip():
            ics_lines.append(f"LOCATION:{self._escape_ics_text(location.strip()[:200])}")
        if description and description.strip():
            ics_lines.append(f"DESCRIPTION:{self._escape_ics_text(description.strip()[:1000])}")
        rem_out: int | None = None
        if reminder_minutes is not None:
            rem = int(reminder_minutes)
            if not 0 <= rem <= 10080:
                raise ValueError("提醒提前分钟数必须在 0 到 10080（7 天）之间")
            rem_out = rem
            ics_lines.extend([
                "BEGIN:VALARM",
                "ACTION:DISPLAY",
                f"TRIGGER:-PT{rem}M",
                f"DESCRIPTION:{self._escape_ics_text(clean_title)}",
                "END:VALARM",
            ])
        ics_lines.extend(["END:VEVENT", "END:VCALENDAR", ""])
        ics_bytes = "\r\n".join(ics_lines).encode("utf-8")

        event_url = cal_url.rstrip("/") + f"/{uid}.ics"
        status = self._put_ics(event_url, ics_bytes)
        return {
            "ok": True,
            "status": status,
            "uid": uid,
            "calendar": resolved_name,
            "title": clean_title,
            "start": start_out,
            "end": end_out,
            "location": (location or "").strip()[:200],
            "all_day": bool(all_day),
            "reminder_minutes": rem_out,
        }

    def create_event(
        self,
        title: str,
        start: str,
        end: str,
        calendar: str = "个人日历",
        location: str = "",
        description: str = "",
        all_day: bool = False,
        reminder_minutes: int | None = None,
    ) -> str:
        return self._run(
            self._create_event, title, start, end, calendar, location, description, all_day, reminder_minutes
        )

    def _resolve_writable_calendar(self, calendar: str) -> tuple[str, str]:
        cal_name = (calendar or "个人日历").strip()
        matches = self._calendars(cal_name)
        cal_url, resolved_name = matches[0]
        return cal_url, resolved_name

    def _update_event(
        self,
        uid: str,
        calendar: str = "个人日历",
        title: str | None = None,
        start: str | None = None,
        end: str | None = None,
        location: str | None = None,
        description: str | None = None,
        all_day: bool | None = None,
        reminder_minutes: int | None = None,
    ) -> dict:
        import icalendar

        clean_uid = (uid or "").strip()
        if not clean_uid:
            raise ValueError("必须提供日程的 uid")
        cal_url, resolved_name = self._resolve_writable_calendar(calendar)
        event_url, etag, ics_text = self._find_event_by_uid(cal_url, clean_uid)
        if not etag:
            fetched_etag, fetched_ics = self._fetch_event_with_etag(event_url)
            if not fetched_etag or not fetched_ics:
                raise ValueError("无法获取原日程配对快照与 ETag，已拒绝无条件更新以防覆盖最新修改，请刷新后重试")
            etag = fetched_etag
            ics_text = fetched_ics

        cal = icalendar.Calendar.from_ical(ics_text)
        vevent = next((c for c in cal.walk("VEVENT") if str(c.get("UID", "")) == clean_uid), None)
        if vevent is None:
            raise ValueError(f"原日程快照中未找到精确匹配的 UID={clean_uid}，已中止更新以防误改其他日程")

        if title is not None:
            clean_title = title.strip()[:200]
            if not clean_title:
                raise ValueError("日程标题不能为空")
            vevent["SUMMARY"] = clean_title
        if location is not None:
            if location.strip():
                vevent["LOCATION"] = location.strip()[:200]
            elif "LOCATION" in vevent:
                del vevent["LOCATION"]
        if description is not None:
            if description.strip():
                vevent["DESCRIPTION"] = description.strip()[:1000]
            elif "DESCRIPTION" in vevent:
                del vevent["DESCRIPTION"]

        if start is not None or end is not None or all_day is not None:
            cur_initial = vevent.decoded("DTSTART")
            cur_end_val = vevent.decoded("DTEND")
            use_all_day = (not isinstance(cur_initial, datetime)) if all_day is None else bool(all_day)
            if use_all_day:
                s_day = date.fromisoformat(start.strip()[:10]) if start else (cur_initial.date() if isinstance(cur_initial, datetime) else cur_initial)
                e_day = date.fromisoformat(end.strip()[:10]) if end else (cur_end_val.date() if isinstance(cur_end_val, datetime) else cur_end_val)
                if e_day <= s_day:
                    e_day = s_day + timedelta(days=1)
                vevent.pop("DTSTART", None)
                vevent.pop("DTEND", None)
                vevent.add("DTSTART", s_day)
                vevent.add("DTEND", e_day)
            else:
                s_dt = self._local(datetime.fromisoformat(start.strip())) if start else self._local(cur_initial)
                e_dt = self._local(datetime.fromisoformat(end.strip())) if end else self._local(cur_end_val)
                if e_dt <= s_dt:
                    raise ValueError("结束时间必须晚于开始时间")
                vevent.pop("DTSTART", None)
                vevent.pop("DTEND", None)
                vevent.add("DTSTART", s_dt.astimezone(timezone.utc))
                vevent.add("DTEND", e_dt.astimezone(timezone.utc))

        if reminder_minutes is not None:
            rem = int(reminder_minutes)
            if rem < -1 or rem > 10080:
                raise ValueError("reminder_minutes 必须在 -1（清除提醒）到 10080 之间")
            vevent.subcomponents = [s for s in vevent.subcomponents if getattr(s, "name", "") != "VALARM"]
            if rem >= 0:
                alarm = icalendar.Alarm()
                alarm.add("ACTION", "DISPLAY")
                alarm.add("TRIGGER", timedelta(minutes=-rem))
                alarm.add("DESCRIPTION", str(vevent.get("SUMMARY", "日程提醒"))[:200])
                vevent.add_component(alarm)

        try:
            cur_seq = int(vevent.get("SEQUENCE", 0) or 0)
        except (TypeError, ValueError):
            cur_seq = 0
        vevent.pop("SEQUENCE", None)
        vevent.add("SEQUENCE", cur_seq + 1)
        now_utc = datetime.now(timezone.utc)
        vevent.pop("LAST-MODIFIED", None)
        vevent.add("LAST-MODIFIED", now_utc)
        vevent.pop("DTSTAMP", None)
        vevent.add("DTSTAMP", now_utc)
        updated_bytes = cal.to_ical()
        status = self._put_ics(event_url, updated_bytes, if_none_match=False, if_match=etag)

        reminders_now = [
            s.get("TRIGGER").to_ical().decode("utf-8", errors="ignore")
            for s in vevent.subcomponents
            if getattr(s, "name", "") == "VALARM" and s.get("TRIGGER") is not None
        ]
        return {
            "ok": True,
            "status": status,
            "uid": clean_uid,
            "calendar": resolved_name,
            "title": str(vevent.get("SUMMARY", "")),
            "reminders": reminders_now,
        }

    def update_event(
        self,
        uid: str,
        calendar: str = "个人日历",
        title: str | None = None,
        start: str | None = None,
        end: str | None = None,
        location: str | None = None,
        description: str | None = None,
        all_day: bool | None = None,
        reminder_minutes: int | None = None,
    ) -> str:
        return self._run(
            self._update_event, uid, calendar, title, start, end, location, description, all_day, reminder_minutes
        )

    def _delete_event(self, uid: str, calendar: str = "个人日历") -> dict:
        clean_uid = (uid or "").strip()
        if not clean_uid:
            raise ValueError("必须提供日程的 uid")
        cal_url, resolved_name = self._resolve_writable_calendar(calendar)
        event_url, etag, _ = self._find_event_by_uid(cal_url, clean_uid)
        if not etag:
            etag = self._fetch_etag(event_url)
        if not etag:
            raise ValueError("无法获取原日程 ETag，已拒绝无条件删除以防覆盖最新修改，请刷新后重试")
        status = self._delete_ics(event_url, if_match=etag)
        return {"ok": True, "status": status, "deleted": True, "uid": clean_uid, "calendar": resolved_name}

    def delete_event(self, uid: str, calendar: str = "个人日历") -> str:
        return self._run(self._delete_event, uid, calendar)

    def tools(self) -> list[Tool]:
        calendar = Parameter("Optional exact calendar display name. Omit to read all calendars.", required=False)
        return [
            Tool("calendar_today", "Read today's real CalDAV events (including uid and reminders) in the owner's timezone.",
                 {"calendar": calendar}, self.today, concurrency="shared"),
            Tool("calendar_upcoming", "Read real CalDAV events (including uid and reminders) from now through the next 1 to 31 days.",
                 {"days": Parameter("Number of days, default 7.", kind="integer", required=False),
                  "calendar": calendar}, self.upcoming, concurrency="shared"),
            Tool("calendar_free_slots", "Find free time in all CalDAV calendars on a local date.",
                 {"date": Parameter("Local date YYYY-MM-DD, default today.", required=False),
                  "start_time": Parameter("Local start HH:MM, default 08:00.", required=False),
                  "end_time": Parameter("Local end HH:MM, default 22:00.", required=False),
                  "min_minutes": Parameter("Minimum slot length in minutes, default 30.", kind="integer", required=False)},
                 self.free_slots, concurrency="shared"),
            Tool("calendar_create_event",
                 "Create a new event in a CalDAV calendar (default '个人日历'; also supports '南大课表' for rescheduling/reminders).",
                 {"title": Parameter("Event title / summary."),
                  "start": Parameter("Start time in ISO format, e.g. '2026-12-07T14:00' or '2026-12-07' for all_day."),
                  "end": Parameter("End time in ISO format, e.g. '2026-12-07T15:30' or '2026-12-08' for all_day."),
                  "calendar": Parameter("Target calendar display name, default '个人日历' (e.g. '个人日历' or '南大课表').", required=False),
                  "location": Parameter("Optional event location.", required=False),
                  "description": Parameter("Optional event notes/description.", required=False),
                  "all_day": Parameter("Set true for an all-day event, default false.", kind="boolean", required=False),
                  "reminder_minutes": Parameter("Optional native calendar alarm lead time in minutes before start (e.g. 15 for 15 min before, 0 for at start).", kind="integer", required=False)},
                 self.create_event, concurrency="exclusive"),
            Tool("calendar_update_event",
                 "Update an existing event in-place by uid in a CalDAV calendar (e.g. add/change reminder_minutes, reschedule class, edit title/location/description).",
                 {"uid": Parameter("Event UID returned by calendar_today / calendar_upcoming / calendar_create_event."),
                  "calendar": Parameter("Target calendar display name, default '个人日历' (e.g. '个人日历' or '南大课表').", required=False),
                  "title": Parameter("Optional new title.", required=False),
                  "start": Parameter("Optional new ISO start time.", required=False),
                  "end": Parameter("Optional new ISO end time.", required=False),
                  "location": Parameter("Optional new location (empty string clears it).", required=False),
                  "description": Parameter("Optional new description (empty string clears it).", required=False),
                  "all_day": Parameter("Optional toggle for all-day event.", kind="boolean", required=False),
                  "reminder_minutes": Parameter("Optional reminder lead time in minutes (>=0 sets/replaces alarm, -1 clears alarm, omit to keep existing).", kind="integer", required=False)},
                 self.update_event, concurrency="exclusive"),
            Tool("calendar_delete_event",
                 "Delete an existing event by uid from a CalDAV calendar (e.g. '个人日历' or '南大课表').",
                 {"uid": Parameter("Event UID to delete."),
                  "calendar": Parameter("Target calendar display name, default '个人日历' (e.g. '个人日历' or '南大课表').", required=False)},
                 self.delete_event, concurrency="exclusive"),
        ]


def configured_calendar_tools() -> list[Tool]:
    home = os.environ.get("WAGTAIL_CALDAV_HOME")
    if not home:
        return []
    credentials = os.environ.get("WAGTAIL_CALDAV_NETRC")
    credential_file = Path(credentials) if credentials else Path(
        os.environ.get("CREDENTIALS_DIRECTORY", "/etc/wagtail")
    ) / "caldav.netrc"
    tz = ZoneInfo(os.environ.get("WAGTAIL_CALDAV_TZ", "Asia/Shanghai"))
    return CalendarTools(home, credential_file, tz).tools()
