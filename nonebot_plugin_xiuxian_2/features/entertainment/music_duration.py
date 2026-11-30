"""Durations from verified source fields, never estimated from media size."""
from __future__ import annotations

import math
import re
from typing import Any


def valid_duration_seconds(value: Any) -> int | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    if not 1 <= value <= 86400 or not math.isfinite(value):
        return None
    return int(value)


def source_duration(row, source, platform, *, stage="search") -> int | None:
    if source == "vkeys":
        # Both public vkeys endpoints return e.g. '5分12秒'; time is a release date.
        interval = row.get("interval")
        if not isinstance(interval, str) or len(interval) > 16:
            return None
        match = re.fullmatch(r"(\d{1,4})分(\d{1,2})秒", interval)
        if match is None or int(match[2]) >= 60:
            return None
        return valid_duration_seconds(int(match[1]) * 60 + int(match[2]))
    if source == "official" and platform == "qq":
        return valid_duration_seconds(row.get("interval"))
    if source == "official" and platform == "netease":
        value = row.get("time" if stage == "resolve" else "duration")
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            return None
        if not 1000 <= value <= 86400000:
            return None
        # Search duration and player time are milliseconds on these endpoints.
        return valid_duration_seconds(value / 1000)
    return None


def duration_progress(value: Any) -> str:
    seconds = valid_duration_seconds(value)
    if seconds is None:
        return ""
    minutes, seconds = divmod(seconds, 60)
    return f"00:00 ───────── {minutes:02d}:{seconds:02d}"
