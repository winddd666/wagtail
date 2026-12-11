"""Modular Unified Watcher subpackage (split from monolithic watcher.py)."""
from __future__ import annotations

from .engine import UnifiedWatcher
from .http_utils import (
    DEFAULT_BRIEF_TIME,
    DEFAULT_EVENING_TIME,
    DEFAULT_MIDDAY_MIN_SCORE,
    DEFAULT_MIDDAY_TIME,
    DEFAULT_QUIET_END,
    DEFAULT_QUIET_START,
    DEFAULT_TZ,
    MIN_INTERVAL_S,
    VALID_KINDS,
    VALID_PRIORITIES,
    _clean_rule_id,
    _decode_http_body,
    _default_http_get,
    _default_http_get_ex,
    _iso_utc,
    _now_ts,
    _parse_feed_entries,
    _parse_hhmm,
    denoise_html,
    is_quiet_hours,
)
from .store import WatchStore

__all__ = [
    "DEFAULT_BRIEF_TIME",
    "DEFAULT_EVENING_TIME",
    "DEFAULT_MIDDAY_MIN_SCORE",
    "DEFAULT_MIDDAY_TIME",
    "DEFAULT_QUIET_END",
    "DEFAULT_QUIET_START",
    "DEFAULT_TZ",
    "MIN_INTERVAL_S",
    "UnifiedWatcher",
    "VALID_KINDS",
    "VALID_PRIORITIES",
    "WatchStore",
    "_clean_rule_id",
    "_decode_http_body",
    "_default_http_get",
    "_default_http_get_ex",
    "_iso_utc",
    "_now_ts",
    "_parse_feed_entries",
    "_parse_hhmm",
    "denoise_html",
    "is_quiet_hours",
]
