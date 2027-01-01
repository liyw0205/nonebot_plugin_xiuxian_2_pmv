"""进程内战斗调度。只提交无写入的同步计算，结算留给仍在等待的调用方。"""
from __future__ import annotations

import asyncio
import math
import threading
from collections.abc import Callable, Iterable
from concurrent.futures import Future
from contextvars import copy_context
from dataclasses import dataclass
from typing import TypeVar

from ...core.errors import DomainError

T = TypeVar("T")


@dataclass(frozen=True)
class _Limits:
    max_concurrent: int = 2
    max_queue: int = 16
    wait_timeout: float = 5.0
    compute_timeout: float = 30.0


def _busy(reason: str, message: str) -> DomainError:
    return DomainError("battle_busy", message, {"reason": reason, "subject": "battle"})


class _Scheduler:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.limits = _Limits()
        self.active = 0
        self.actors: set[str] = set()
        self.waiting: dict[Future[None], frozenset[str]] = {}

    def _start(self, actors: frozenset[str]) -> None:
        self.active += 1
        self.actors.update(actors)

    def _dispatch(self) -> None:
        # 等待中的角色组互不重叠。按进入顺序分配空槽，跳过仍在等角色的请求。
        for ticket, actors in list(self.waiting.items()):
            if self.active >= self.limits.max_concurrent:
                break
            if actors.isdisjoint(self.actors):
                del self.waiting[ticket]
                self._start(actors)
                ticket.set_result(None)

    def configure(self, limits: _Limits) -> None:
        with self.lock:
            self.limits = limits
            self._dispatch()

    async def acquire(self, actors: frozenset[str]) -> float:
        with self.lock:
            limits = self.limits
            if any(not actors.isdisjoint(group) for group in self.waiting.values()):
                raise _busy("battle_actor_busy", "参战道友已有战斗排队中，请稍后再试。")
            if self.active < limits.max_concurrent and actors.isdisjoint(self.actors):
                self._start(actors)
                return limits.compute_timeout
            if len(self.waiting) >= limits.max_queue:
                raise _busy("battle_queue_full", "战斗队列已满，请稍后再试。")
            ticket = Future[None]()
            self.waiting[ticket] = actors

        try:
            # wait 不会在调用方取消时取消共享票据，交接与撤销统一在锁内裁决。
            loop = asyncio.get_running_loop()
            deadline = loop.time() + limits.wait_timeout
            ready, _ = await asyncio.wait([asyncio.wrap_future(ticket)], timeout=limits.wait_timeout)
            if not ready or loop.time() >= deadline:
                raise _busy("battle_wait_timeout", "战斗排队超时，请稍后再试。")
            return limits.compute_timeout
        except BaseException:
            with self.lock:
                if ticket in self.waiting:
                    del self.waiting[ticket]
                else:
                    # 名额已交给此请求，但协程还没恢复就被取消或超时。
                    self._release(actors)
            raise

    def _release(self, actors: frozenset[str]) -> None:
        self.active -= 1
        self.actors.difference_update(actors)
        self._dispatch()

    def release(self, actors: frozenset[str]) -> None:
        with self.lock:
            self._release(actors)


_scheduler = _Scheduler()


def configure_battle_scheduler(*, max_concurrent: int, max_queue: int,
                               wait_timeout: float, compute_timeout: float) -> None:
    """设置进程内限额，单位为秒。在途请求保留已有超时和名额。"""
    if type(max_concurrent) is not int or max_concurrent < 1:
        raise ValueError("max_concurrent must be a positive integer")
    if type(max_queue) is not int or max_queue < 0:
        raise ValueError("max_queue must be a non-negative integer")
    if not math.isfinite(wait_timeout) or wait_timeout < 0:
        raise ValueError("wait_timeout must be finite and non-negative")
    if not math.isfinite(compute_timeout) or compute_timeout <= 0:
        raise ValueError("compute_timeout must be finite and positive")
    _scheduler.configure(_Limits(max_concurrent, max_queue, wait_timeout, compute_timeout))


def _consume_result(future: asyncio.Future) -> None:
    # 调用方超时或取消后也回收后台异常，不转交迟到的结果。
    if not future.cancelled():
        future.exception()


async def run_battle_compute(function: Callable[[], T], *, actors: Iterable[str | int] | int = ()) -> T:
    """每个有效角色至多占一场运行、一场等待。取消不会中止已提交的线程。"""
    from ...infrastructure.observability.battle_metrics import observe

    loop = asyncio.get_running_loop()
    if isinstance(actors, (str, int)):
        actors = (actors,)
    group = frozenset(str(actor).strip() for actor in actors if actor is not None) - {""}
    started = loop.time()
    try:
        timeout = await _scheduler.acquire(group)
    except DomainError as exc:
        observe("queue", loop.time() - started, error=exc.details["reason"])
        raise
    except asyncio.CancelledError as exc:
        exc.battle_not_submitted = True
        observe("queue", loop.time() - started, error="cancelled")
        raise

    def compute() -> T:
        try:
            return function()
        finally:
            _scheduler.release(group)

    try:
        observe("queue", loop.time() - started)
        started = loop.time()
        future = loop.run_in_executor(None, copy_context().run, compute)
    except BaseException:
        _scheduler.release(group)
        observe("compute", loop.time() - started, error="exception")
        raise

    future.add_done_callback(_consume_result)
    error = "exception"
    try:
        ready, _ = await asyncio.wait([future], timeout=max(0.0, timeout - (loop.time() - started)))
        if not ready or loop.time() - started >= timeout:
            error = "battle_compute_timeout"
            raise _busy(error, "战斗计算超时，请稍后再试。")
        result = future.result()
        error = ""
        return result
    except asyncio.CancelledError:
        error = "cancelled"
        raise
    finally:
        observe("compute", loop.time() - started, error=error)
