# -*- coding: utf-8 -*-
"""Unified Asia/Shanghai business clock & large/scientific number regressions."""
import os
import sqlite3
import time
from datetime import datetime, timezone
from decimal import Decimal
from unittest.mock import patch

import pytest

from nonebot_plugin_xiuxian_2.core.numeric import _sqlite_int_add, as_int_like, register_numeric_functions
from nonebot_plugin_xiuxian_2.core.number_format import number_to
from nonebot_plugin_xiuxian_2.infrastructure.clock_parsing import (
    BUSINESS_TZ,
    business_now,
    cd_time_matches,
    elapsed_minutes_from_cd_time,
    format_cd_time,
    parse_cd_datetime,
)


def test_business_clock_is_anchored_to_shanghai_not_process_tz(monkeypatch):
    # Simulate server process TZ set to UTC or America/New_York; business clock stays Asia/Shanghai
    with patch.dict(os.environ, {"TZ": "UTC"}, clear=False):
        if hasattr(time, "tzset"):
            time.tzset()
        try:
            utc_now = datetime(2026, 12, 24, 13, 0, 0, tzinfo=timezone.utc)
            bj = business_now(utc_now)
            assert (bj.year, bj.month, bj.day, bj.hour, bj.minute) == (2026, 12, 24, 21, 0)
            assert format_cd_time(utc_now) == "2026-12-24 21:00:00.000000"
        finally:
            if hasattr(time, "tzset"):
                time.tzset()


def test_elapsed_minutes_handles_naive_utc_now_and_naive_local_started():
    # Caller passes UTC-aware runtime_clock.now() and Beijing naive started_at (old work bug returned 0 forever)
    started_bj = datetime(2026, 12, 24, 20, 55, 0)
    now_utc_aware = datetime(2026, 12, 24, 13, 0, 0, tzinfo=timezone.utc)  # 21:00 Beijing
    assert elapsed_minutes_from_cd_time(started_bj, now=now_utc_aware) == 5


def test_historical_utc_naive_create_time_does_not_add_480_minutes():
    # Simulate legacy bug: create_time stored by UTC clock without tzinfo, current Beijing is 8 hours ahead
    real_now_utc = datetime.now(timezone.utc).replace(tzinfo=None)
    legacy_stored_utc = (real_now_utc - __import__("datetime").timedelta(minutes=3)).strftime("%Y-%m-%d %H:%M:%S.%f")
    # Elapsed should be ~3 minutes, not 480+3 minutes
    got = elapsed_minutes_from_cd_time(legacy_stored_utc)
    assert 2 <= got <= 4, f"expected ~3 min, got {got}"


def test_normal_local_minutes_are_not_misread_as_utc():
    # A local record 37 minutes ago must stay 37 minutes (not mistaken for UTC)
    bj_now = business_now()
    stamp_local = (bj_now - __import__("datetime").timedelta(minutes=37)).strftime("%Y-%m-%d %H:%M:%S")
    assert elapsed_minutes_from_cd_time(stamp_local, now=bj_now) == 37


def test_canonical_time_format_and_token_matching():
    s1 = format_cd_time(datetime(2026, 1, 2, 3, 4, 5, 123000))
    assert s1 == "2026-01-02 03:04:05.123000"
    assert cd_time_matches("2026-01-02 03:04:05.123000", "2026-01-02 03:04:05.123000")


def test_sql_numeric_arithmetic_handles_legacy_real_and_scientific_cells():
    # Historical REAL rows in exp/stone must not cause DomainError during xiuxian_int_add
    assert _sqlite_int_add(6528000.5, 100, "exp", "u") == str(6528000 + 100)
    assert _sqlite_int_add(1.5892377164628384e20, 100, "exp", "u") == str(int(1.5892377164628384e20) + 100)
    assert _sqlite_int_add("1.5e25", 100, "stone", "u") == str(15000000000000000000000100)
    assert as_int_like("1.5e25") == 15000000000000000000000000
    assert as_int_like(b"1000000000000000000000000000001") == 1000000000000000000000000000001


def test_number_to_renders_scientific_and_huge_units_cleanly():
    assert number_to("1e30") == "100穰"
    big = number_to("1.23e150")
    assert big == "1.23e+150" and len(big) < 16
