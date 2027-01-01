"""进程内滚动统计。按单调时钟的整秒计窗，含当前秒，重启后重新采样。

计数和失败分类覆盖整个时窗。分位数使用窗口内最近的有限样本，单位毫秒，
采用最近秩法。采样起止按生成快照时的业务时钟换算为 Unix 秒。
"""
from __future__ import annotations

import asyncio
import sqlite3
from collections import Counter, deque
from contextlib import contextmanager
from dataclasses import dataclass, field
from functools import wraps
from math import isfinite
from threading import Lock
from time import monotonic
from typing import Callable, Iterator, ParamSpec, TypeVar

from ...core.errors import DomainError
from ..clock_parsing import BUSINESS_TZ, business_now


_STAGES = ("queue", "read", "compute", "settle", "send", "command", "qq_rate_limit", "db_lock_wait")
_ERRORS = frozenset({
    "timeout", "cancelled", "busy", "rate_limit", "rate_limited", "db_locked", "rejected",
    "error", "exception", "network", "database", "battle_actor_busy", "battle_queue_full",
    "battle_wait_timeout", "battle_compute_timeout",
})


@dataclass(slots=True)
class _Second:
    start: float
    end: float
    count: int = 0
    errors: Counter[str] = field(default_factory=Counter)


class BattleMetrics:
    def __init__(self, window_seconds: int = 300, sample_limit: int = 4096) -> None:
        if window_seconds < 1 or sample_limit < 1:
            raise ValueError("时窗和样本容量必须为正整数")
        self._window = window_seconds
        self._seconds = {stage: deque(maxlen=window_seconds) for stage in _STAGES}
        self._samples = {stage: deque(maxlen=sample_limit) for stage in _STAGES}
        self._lock = Lock()

    def observe(self, stage: str, seconds: float, error: str = "") -> None:
        """仅接收固定阶段和有限非负耗时，未知错误统一计作 other。"""
        if type(stage) is not str or stage not in self._seconds:
            return
        if type(seconds) not in (float, int):
            return
        try:
            elapsed_ms = seconds * 1000.0
        except OverflowError:
            return
        if elapsed_ms < 0 or not isfinite(elapsed_ms):
            return
        if type(error) is not str or (error and error not in _ERRORS):
            error = "other"
        with self._lock:
            now = monotonic()
            buckets = self._seconds[stage]
            if not buckets or int(buckets[-1].start) != int(now):
                buckets.append(_Second(now, now))
            current = buckets[-1]
            current.end = now
            current.count += 1
            if error:
                current.errors[error] += 1
            self._samples[stage].append((now, elapsed_ms))

    def snapshot(self) -> dict:
        with self._lock:
            now = monotonic()
            sampled_at = business_now().replace(tzinfo=BUSINESS_TZ).timestamp()
            cutoff = int(now) + 1 - self._window
            # 仅当前秒仍可写，复制其计数器，其余秒可在锁外汇总。
            data = {}
            for stage, buckets in self._seconds.items():
                while buckets and buckets[0].start < cutoff:
                    buckets.popleft()
                rows = list(buckets)
                if rows:
                    last = rows[-1]
                    rows[-1] = _Second(last.start, last.end, last.count, last.errors.copy())
                data[stage] = rows, tuple(self._samples[stage])

        stages = {}
        starts, ends = [], []
        for stage, (rows, samples) in data.items():
            durations = sorted(ms for timestamp, ms in samples if timestamp >= cutoff)
            n = len(durations)
            count = sum(row.count for row in rows)
            errors = Counter()
            for row in rows:
                errors.update(row.errors)
            failures = sum(errors.values())
            start = end = None
            if rows:
                start = sampled_at - (now - rows[0].start)
                end = sampled_at - (now - rows[-1].end)
                starts.append(start)
                ends.append(end)
            stages[stage] = {
                "count": count, "failures": failures, "errors": dict(errors),
                "success_rate": (count - failures) / count if count else None,
                "missing": not count, "sample_start": start, "sample_end": end,
                "sample_count": n, "truncated": n < count,
                "p50_ms": durations[(50 * n - 1) // 100] if n else None,
                "p95_ms": durations[(95 * n - 1) // 100] if n else None,
            }
        return {
            "window_seconds": self._window, "sampled_at": sampled_at, "missing": not starts,
            "sample_start": min(starts, default=None), "sample_end": max(ends, default=None),
            "stages": stages,
        }


_metrics = BattleMetrics()


def observe(stage: str, seconds: float, error: str = "") -> None:
    _metrics.observe(stage, seconds, error)


def snapshot() -> dict:
    return _metrics.snapshot()


def _category(exc: BaseException) -> str:
    if isinstance(exc, asyncio.CancelledError):
        return "cancelled"
    if isinstance(exc, TimeoutError):
        return "timeout"
    if isinstance(exc, ConnectionError):
        return "network"
    if isinstance(exc, sqlite3.Error):
        code = getattr(exc, "sqlite_errorcode", None)
        if isinstance(code, int) and (code & 255) in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED):
            return "db_locked"
        return "database"
    # 不依赖适配层，NoneBot 正常结束、暂停和继续处理不计为失败。
    if type(exc).__module__ == "nonebot.exception" and type(exc).__name__ in {
        "FinishedException", "PausedException", "RejectedException", "SkippedException",
    }:
        return ""
    return "exception"


@contextmanager
def measure(stage: str) -> Iterator[None]:
    """同步上下文可跨 await 使用。仅在退出时持锁，保留原始异常。"""
    started = monotonic()
    error = ""
    try:
        yield
    except BaseException as exc:
        error = _category(exc)
        raise
    finally:
        observe(stage, monotonic() - started, error)


_P = ParamSpec("_P")
_R = TypeVar("_R")


def measure_settlement(method: Callable[_P, _R]) -> Callable[_P, _R]:
    """每次同步结算调用只记一次，含校验和回执处理，仅将状态映射为固定分类。"""
    @wraps(method)
    def measured(*args: _P.args, **kwargs: _P.kwargs) -> _R:
        started = monotonic()
        error = ""
        try:
            result = method(*args, **kwargs)
            status = getattr(result, "status", None)
            if status == "failed":
                error = "error"
            elif status not in ("applied", "duplicate", "replayed"):
                error = "rejected"
            return result
        except DomainError:
            error = "rejected"
            raise
        except BaseException as exc:
            error = _category(exc)
            raise
        finally:
            observe("settle", monotonic() - started, error)

    return measured
