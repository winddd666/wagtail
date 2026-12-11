"""Shared constants, quiet-hours helpers, HTML denoising, HTTP fetch, and feed parsing for Watchers."""
from __future__ import annotations

import datetime as dt
import gzip
import hashlib
from html.parser import HTMLParser
import os
import re
import time
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from zoneinfo import ZoneInfo

VALID_KINDS = (
    "github_issues",
    "github_prs",
    "github_commits",
    "cluster_workers",
    "rss",
    "webpage",
    "aihot_resets",
    "aihot_items",
    "lore_list",
    "gitlab_mrs",
    "gitlab_issues",
    "script",
)
VALID_PRIORITIES = ("urgent", "normal", "digest_only")
DEFAULT_TZ = "Asia/Shanghai"
DEFAULT_QUIET_START = "23:30"
DEFAULT_QUIET_END = "08:00"
DEFAULT_BRIEF_TIME = "09:00"
DEFAULT_MIDDAY_TIME = "12:30"
DEFAULT_EVENING_TIME = "18:30"
DEFAULT_MIDDAY_MIN_SCORE = 82
MIN_INTERVAL_S = 60


def _now_ts() -> float:
    return time.time()


def _iso_utc(ts: float | None = None) -> str:
    val = _now_ts() if ts is None else ts
    return dt.datetime.fromtimestamp(val, tz=dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _clean_rule_id(rule_id: str) -> str:
    cleaned = re.sub(r"[^a-zA-Z0-9._-]+", "-", str(rule_id or "").strip().lower()).strip("-")
    if not cleaned:
        raise ValueError("rule_id must be a non-empty identifier")
    return cleaned


def _parse_hhmm(value: str) -> tuple[int, int]:
    parts = value.strip().split(":")
    if len(parts) != 2:
        raise ValueError(f"invalid HH:MM time: {value!r}")
    h, m = int(parts[0]), int(parts[1])
    if not (0 <= h <= 23 and 0 <= m <= 59):
        raise ValueError(f"invalid HH:MM time: {value!r}")
    return h, m


def is_quiet_hours(
    now: dt.datetime | None = None,
    *,
    tz_name: str = DEFAULT_TZ,
    quiet_start: str = DEFAULT_QUIET_START,
    quiet_end: str = DEFAULT_QUIET_END,
) -> bool:
    tz = ZoneInfo(tz_name)
    cur = now.astimezone(tz) if now is not None else dt.datetime.now(tz)
    sh, sm = _parse_hhmm(quiet_start)
    eh, em = _parse_hhmm(quiet_end)
    cur_min = cur.hour * 60 + cur.minute
    start_min = sh * 60 + sm
    end_min = eh * 60 + em
    if start_min == end_min:
        return False
    if start_min < end_min:
        return start_min <= cur_min < end_min
    return cur_min >= start_min or cur_min < end_min


class _TextExtractor(HTMLParser):
    """Strip scripts/styles/noscript and extract normalized visible text."""

    _SKIP_TAGS = {"script", "style", "noscript", "svg", "template"}

    def __init__(self) -> None:
        super().__init__()
        self._skip_depth = 0
        self._chunks: list[str] = []

    def handle_starttag(self, tag: str, attrs) -> None:
        if tag.lower() in self._SKIP_TAGS:
            self._skip_depth += 1

    def handle_endtag(self, tag: str) -> None:
        if tag.lower() in self._SKIP_TAGS and self._skip_depth > 0:
            self._skip_depth -= 1

    def handle_data(self, data: str) -> None:
        if self._skip_depth == 0:
            text = data.strip()
            if text:
                self._chunks.append(text)

    def get_text(self) -> str:
        return re.sub(r"\s+", " ", " ".join(self._chunks)).strip()


def denoise_html(raw_html: str, *, strip_numbers: bool = False) -> str:
    parser = _TextExtractor()
    parser.feed(raw_html or "")
    text = parser.get_text()
    if strip_numbers:
        text = re.sub(r"\b\d[\d,.:/-]*\b", "#", text)
    return text


MAX_HTTP_BODY_BYTES = 4 * 1024 * 1024  # 4 MiB guard against oversized responses / zip bombs


def _decode_http_body(raw: bytes, content_encoding: str) -> str:
    if "gzip" in (content_encoding or "").lower():
        try:
            raw = gzip.decompress(raw)
        except OSError as exc:
            raise ValueError(f"invalid gzip response body: {exc}") from exc
    return raw.decode("utf-8", errors="replace")


def _default_http_get(url: str, headers: dict[str, str] | None = None, timeout_s: float = 15.0) -> tuple[int, str]:
    status, body, _ = _default_http_get_ex(url, headers, timeout_s)
    return status, body


def _default_http_get_ex(
    url: str,
    headers: dict[str, str] | None = None,
    timeout_s: float = 15.0,
) -> tuple[int, str, dict[str, str]]:
    hdrs = {
        "User-Agent": "wagtail-watcher/1.0",
        "Accept-Encoding": "gzip",
    }
    if headers:
        hdrs.update(headers)
    req = urllib.request.Request(url, headers=hdrs, method="GET")
    try:
        with urllib.request.urlopen(req, timeout=timeout_s) as resp:
            raw = resp.read(MAX_HTTP_BODY_BYTES + 1)
            if len(raw) > MAX_HTTP_BODY_BYTES:
                raise ValueError(f"HTTP response exceeded {MAX_HTTP_BODY_BYTES} bytes limit")
            resp_headers = {k.lower(): v for k, v in resp.headers.items()}
            return int(resp.status), _decode_http_body(raw, resp_headers.get("content-encoding", "")), resp_headers
    except urllib.error.HTTPError as exc:
        try:
            raw = exc.read(MAX_HTTP_BODY_BYTES)
            resp_headers = {k.lower(): v for k, v in (exc.headers.items() if exc.headers else [])}
            try:
                body_text = _decode_http_body(raw, resp_headers.get("content-encoding", ""))
            except ValueError:
                body_text = raw.decode("utf-8", errors="replace")
            return int(exc.code), body_text, resp_headers
        finally:
            exc.close()


def _parse_feed_entries(xml_text: str, max_items: int = 20) -> list[dict[str, str]]:
    root = ET.fromstring(xml_text.strip())
    entries: list[dict[str, str]] = []

    def _local(tag: str) -> str:
        return tag.split("}", 1)[-1].lower()

    root_name = _local(root.tag)
    if root_name == "rss" or root_name == "rdf":
        items = [el for el in root.iter() if _local(el.tag) == "item"]
        for item in items[:max_items]:
            title = ""
            link = ""
            guid = ""
            for child in item:
                cname = _local(child.tag)
                text = (child.text or "").strip()
                if cname == "title" and not title:
                    title = text
                elif cname == "link" and not link:
                    link = text
                elif cname == "guid" and not guid:
                    guid = text
            eid = guid or link or hashlib.sha1(title.encode("utf-8")).hexdigest()[:16]
            if title or link:
                entries.append({"id": eid, "title": title or link, "url": link})
    elif root_name == "feed":
        items = [el for el in root if _local(el.tag) == "entry"]
        for item in items[:max_items]:
            title = ""
            link = ""
            eid = ""
            for child in item:
                cname = _local(child.tag)
                text = (child.text or "").strip()
                if cname == "title" and not title:
                    title = text
                elif cname == "id" and not eid:
                    eid = text
                elif cname == "link" and not link:
                    href = (child.attrib.get("href") or "").strip()
                    rel = (child.attrib.get("rel") or "alternate").strip().lower()
                    if href and rel in ("alternate", ""):
                        link = href
                    elif href and not link:
                        link = href
            eid = eid or link or hashlib.sha1(title.encode("utf-8")).hexdigest()[:16]
            if title or link:
                entries.append({"id": eid, "title": title or link, "url": link})
    return entries


