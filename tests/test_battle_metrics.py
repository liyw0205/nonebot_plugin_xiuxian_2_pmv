from __future__ import annotations

import asyncio
import json
import sqlite3
from concurrent.futures import ThreadPoolExecutor

import pytest
from nonebot.exception import FinishedException

from nonebot_plugin_xiuxian_2.infrastructure.observability import battle_metrics as metrics


@pytest.fixture
def clock(monkeypatch):
    now = [1000.0]
    monkeypatch.setattr(metrics, "monotonic", lambda: now[0])
    monkeypatch.setattr(metrics, "_metrics", metrics.BattleMetrics())
    return now


def test_missing_and_zero_duration_are_distinct(clock):
    empty = metrics.snapshot()
    assert empty["missing"] is True
    assert empty["sample_start"] is empty["sample_end"] is None
    assert set(empty["stages"]) == {
        "queue", "read", "compute", "settle", "send", "command", "qq_rate_limit", "db_lock_wait",
    }
    for stage in empty["stages"].values():
        assert stage["missing"] and stage["count"] == 0
        assert stage["p50_ms"] is stage["p95_ms"] is stage["success_rate"] is None
    metrics.observe("db_lock_wait", 0)
    report = metrics.snapshot()
    assert not report["missing"]
    assert report["stages"]["db_lock_wait"]["p95_ms"] == 0
    assert report["stages"]["command"]["missing"]


def test_window_totals_survive_sample_cap_and_expire_by_second(clock):
    recorder = metrics.BattleMetrics(window_seconds=3, sample_limit=20)
    recorder.observe("queue", 15, "battle_queue_full")
    clock[0] += 1.25
    for ms in range(20, 0, -1):
        recorder.observe("queue", ms / 1000, "battle_actor_busy" if ms == 1 else "")
    report = recorder.snapshot()
    row = report["stages"]["queue"]
    assert report["sample_end"] == report["sampled_at"] == row["sample_end"]
    assert report["sample_start"] == row["sample_start"] == report["sample_end"] - 1.25
    assert row["count"] == 21 and row["sample_count"] == 20 and row["truncated"]
    assert row["errors"] == {"battle_queue_full": 1, "battle_actor_busy": 1}
    assert (row["p50_ms"], row["p95_ms"]) == (10, 19)
    clock[0] = 1003.0
    row = recorder.snapshot()["stages"]["queue"]
    assert row["count"] == 20 and not row["truncated"]
    assert row["failures"] == 1 and row["success_rate"] == 0.95
    assert row["errors"] == {"battle_actor_busy": 1}
    clock[0] = 1004.0
    assert recorder.snapshot()["missing"]


def test_drops_invalid_samples_and_never_exports_free_form_fields(clock):
    private = "private user and credential"
    metrics.observe(private, 1)
    for seconds in (-1, float("nan"), float("inf"), 1e308, 10**400, True, None, private):
        metrics.observe("send", seconds)
    metrics.observe("send", 0.01, private)
    metrics.observe("qq_rate_limit", 0, "rate_limit")
    report = metrics.snapshot()
    assert private not in json.dumps(report, allow_nan=False)
    assert report["stages"]["send"]["count"] == 1
    assert report["stages"]["send"]["errors"] == {"other": 1}
    report["stages"]["qq_rate_limit"]["errors"].clear()
    assert metrics.snapshot()["stages"]["qq_rate_limit"]["errors"] == {"rate_limit": 1}


def test_measure_tracks_await_and_preserves_control_flow(clock):
    async def run():
        with metrics.measure("command"):
            await asyncio.sleep(0)
            clock[0] += 0.125
            raise FinishedException()

    with pytest.raises(FinishedException):
        asyncio.run(run())
    row = metrics.snapshot()["stages"]["command"]
    assert row["count"] == 1 and row["failures"] == 0
    assert row["p95_ms"] == 125


def test_measure_propagates_failures_without_storing_exception_text(clock):
    locked = sqlite3.OperationalError("private")
    locked.sqlite_errorcode = sqlite3.SQLITE_BUSY
    for exc in (locked, asyncio.CancelledError(), TimeoutError(), ConnectionError(), ValueError("private")):
        with pytest.raises(type(exc)) as caught, metrics.measure("settle"):
            raise exc
        assert caught.value is exc
    row = metrics.snapshot()["stages"]["settle"]
    assert row["count"] == row["failures"] == 5
    assert row["errors"] == {"db_locked": 1, "cancelled": 1, "timeout": 1, "network": 1, "exception": 1}
    assert "private" not in json.dumps(row)


def test_concurrent_writers_and_snapshots_keep_consistent_counts(clock):
    def worker(_):
        for i in range(150):
            metrics.observe("compute", 0.02, "battle_compute_timeout")
            if i % 30 == 0:
                row = metrics.snapshot()["stages"]["compute"]
                assert row["count"] == row["sample_count"] == row["failures"]

    with ThreadPoolExecutor(max_workers=4) as pool:
        list(pool.map(worker, range(8)))
    row = metrics.snapshot()["stages"]["compute"]
    assert row["count"] == 1200
    assert row["errors"] == {"battle_compute_timeout": 1200}
