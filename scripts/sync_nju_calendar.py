"""Mirror the South Another Schedule ICS feed into its own Radicale calendar."""

import argparse
import base64
import datetime as dt
import hashlib
import json
import netrc
import os
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from pathlib import Path

import vobject
from vobject.icalendar import registerTzid, utc as ical_utc


UTC = dt.timezone.utc
DAV = {"d": "DAV:"}
DISCOVER = b'<d:propfind xmlns:d="DAV:"><d:prop><d:getetag/></d:prop></d:propfind>'
CALENDAR = """<c:mkcalendar xmlns:d="DAV:" xmlns:c="urn:ietf:params:xml:ns:caldav">
<d:set><d:prop><d:displayname>南大课表</d:displayname><c:supported-calendar-component-set>
<c:comp name="VEVENT"/></c:supported-calendar-component-set></d:prop></d:set></c:mkcalendar>"""
MAX_FEED_SIZE = 4 * 1024 * 1024


class NoFeedRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def read_feed(source):
    url = source.read_text().strip()
    parsed = urllib.parse.urlsplit(url)
    if parsed.scheme == "webcal":
        url = parsed._replace(scheme="https").geturl()
    elif parsed.scheme != "https" and (parsed.scheme, parsed.netloc) != ("http", "127.0.0.1:18632"):
        raise ValueError("Subscription URL must use HTTPS, webcal, or the private local service")
    if not parsed.hostname or parsed.username or parsed.password or parsed.fragment:
        raise ValueError("Invalid subscription URL")
    try:
        with urllib.request.build_opener(NoFeedRedirect()).open(url, timeout=40) as response:
            feed = response.read(MAX_FEED_SIZE + 1)
    except (OSError, ValueError):
        raise ValueError("Could not fetch the subscription. Check the link and school login.") from None
    if len(feed) > MAX_FEED_SIZE:
        raise ValueError("Subscription exceeds the maximum feed size")
    return feed


def parse_events(feed):
    calendars = list(vobject.readComponents(feed.decode("utf-8-sig"), transform=False))
    if len(calendars) != 1 or calendars[0].name != "VCALENDAR":
        raise ValueError("Expected one iCalendar feed")
    source_calendar = calendars[0]
    for zone in source_calendar.contents.get("vtimezone", []):
        registerTzid(zone.tzid.value, zone.transformToNative().tzinfo)
    source_calendar.transformChildrenToNative()
    events = {}
    for event in source_calendar.contents.get("vevent", []):
        if any(key in event.contents for key in ("rrule", "rdate", "exdate", "recurrence-id")):
            raise ValueError("Expected individually scheduled course events")
        for field in (event.dtstart, event.dtend):
            value = field.value
            if not isinstance(value, dt.datetime) or value.utcoffset() is None:
                raise ValueError("Expected scheduled date and time with a timezone")
            field.value = value.astimezone(ical_utc)
            for param_key in list(field.params.keys()):
                if param_key.upper() in ("TZID", "X-VOBJ-ORIGINAL-TZID"):
                    field.params.pop(param_key, None)
        if event.dtend.value <= event.dtstart.value:
            raise ValueError("Expected course end after start")
        description = event.contents.get("description", [])
        section = next(
            (line for field in description for line in field.value.splitlines() if line.startswith("班级:")),
            "",
        )
        identity = [event.summary.value, section, event.dtstart.value.isoformat()]
        uid = "nju-" + hashlib.sha256(json.dumps(identity).encode()).hexdigest()[:32]
        name = uid + ".ics"
        event.uid.value = uid
        event.dtstamp.value = dt.datetime(2000, 1, 1, tzinfo=ical_utc)
        calendar = vobject.iCalendar()
        calendar.add("prodid").value = "-//Wagtail//NJU timetable//ZH"
        calendar.add(event)
        payload = calendar.serialize().encode("utf-8")
        if name in events and events[name][0] != payload:
            raise ValueError("Conflicting events for the same class and start time")
        events[name] = (payload, event.dtstart.value.isoformat())
    if not events:
        raise ValueError("Subscription returned no events. Existing classes were preserved.")
    return events


class Calendar:
    def __init__(self, base, credential_file):
        self.base = base.rstrip("/") + "/"
        host = urllib.parse.urlsplit(base).hostname
        credential = netrc.netrc(credential_file).authenticators(host)
        if credential is None:
            raise ValueError("Missing CalDAV credentials for the configured host")
        username, _, password = credential
        self.authorization = "Basic " + base64.b64encode(f"{username}:{password}".encode()).decode()

    def request(self, method, name="", body=None, allowed=(200,), **headers):
        req = urllib.request.Request(self.base + name, method=method, data=body, headers=headers)
        req.add_header("Authorization", self.authorization)
        try:
            response = urllib.request.urlopen(req, timeout=20)
        except urllib.error.HTTPError as error:
            response = error
        with response:
            if response.status not in allowed:
                raise ValueError(f"CalDAV {method} returned HTTP {response.status}")
            return response.status, response.headers, response.read()

    def list_events(self):
        headers = {"Depth": "1", "Content-Type": "application/xml"}
        status, _, listing = self.request("PROPFIND", body=DISCOVER, allowed=(207, 404), **headers)
        if status == 404:
            self.request("MKCALENDAR", body=CALENDAR.encode(), allowed=(201,), **headers)
            return {}
        result = {}
        for entry in ET.fromstring(listing).findall("d:response", DAV):
            name = entry.findtext("d:href", "", DAV).rsplit("/", 1)[-1]
            etag = entry.findtext(".//d:getetag", namespaces=DAV)
            if name and etag:
                result[name] = etag
        return result


def _merge_existing_valarms(payload, existing_bytes):
    old_cals = list(vobject.readComponents(existing_bytes.decode("utf-8", errors="replace"), transform=False))
    if not old_cals:
        return payload
    old_vevents = old_cals[0].contents.get("vevent", [])
    if not old_vevents:
        return payload
    old_alarms = old_vevents[0].contents.get("valarm", [])
    if not old_alarms:
        return payload
    new_cals = list(vobject.readComponents(payload.decode("utf-8"), transform=False))
    if not new_cals or not new_cals[0].contents.get("vevent"):
        return payload
    new_ev = new_cals[0].contents["vevent"][0]
    if not new_ev.contents.get("valarm"):
        for alarm in old_alarms:
            new_ev.add(alarm)
    return new_cals[0].serialize().encode("utf-8")


def sync(calendar, events, state_file):
    previous = json.loads(state_file.read_text()) if state_file.exists() else {}
    listed = calendar.list_events()
    state = {}
    updated = removed = skipped = 0
    for name, (payload, start) in events.items():
        fingerprint = hashlib.sha256(payload).hexdigest()
        etag = listed.get(name)
        prev_entry = previous.get(name) or {}
        if etag is not None and prev_entry.get("hash") == fingerprint:
            # Feed payload unchanged: preserve user edits (e.g. VALARM reminders) and accept latest ETag
            state[name] = {"hash": fingerprint, "start": start, "etag": etag}
            continue
        if etag is None or prev_entry.get("hash") != fingerprint:
            put_payload = payload
            put_etag = etag
            if etag is not None:
                try:
                    _, get_headers, existing_bytes = calendar.request("GET", name, allowed=(200,))
                    put_payload = _merge_existing_valarms(payload, existing_bytes)
                    put_etag = get_headers.get("ETag") or etag
                except Exception as exc:
                    # Never silently overwrite an existing event when we cannot read/preserve its VALARMs
                    print(f"Warning: skipped {name} because existing event could not be read for VALARM preservation: {exc}")
                    if prev_entry:
                        state[name] = prev_entry
                    skipped += 1
                    continue
            condition = {"If-Match": put_etag} if put_etag else {"If-None-Match": "*"}
            _, headers, _ = calendar.request(
                "PUT", name, put_payload, allowed=(201, 204), **condition,
                **{"Content-Type": "text/calendar; charset=utf-8"},
            )
            etag = headers.get("ETag") or put_etag
            updated += 1
        state[name] = {"hash": fingerprint, "start": start, "etag": etag}
    now = dt.datetime.now(UTC)
    for name in previous.keys() - events.keys():
        if name in listed and dt.datetime.fromisoformat(previous[name]["start"]) > now:
            calendar.request("DELETE", name, allowed=(200, 204, 404), **{"If-Match": listed[name]})
            removed += 1
    temporary = state_file.with_suffix(".tmp")
    temporary.write_text(json.dumps(state) + "\n")
    os.replace(temporary, state_file)
    print(f"Feed events: {len(events)}. Upserted: {updated}. Skipped: {skipped}. Removed upcoming: {removed}.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--subscription-file", type=Path)
    source.add_argument("--ics-file", type=Path)
    parser.add_argument("--calendar", required=True)
    parser.add_argument("--netrc", required=True)
    parser.add_argument("--state", type=Path, required=True)
    args = parser.parse_args()
    try:
        feed = args.ics_file.read_bytes() if args.ics_file else read_feed(args.subscription_file)
        try:
            events = parse_events(feed)
        except (ValueError, AttributeError, TypeError, vobject.base.VObjectError):
            parser.exit(1, "Failed to parse a complete list of scheduled events. Existing classes were preserved.\n")
        sync(Calendar(args.calendar, args.netrc), events, args.state)
    except (OSError, ValueError, ET.ParseError) as error:
        parser.exit(1, f"Sync failed: {error}\n")


if __name__ == "__main__":
    main()
