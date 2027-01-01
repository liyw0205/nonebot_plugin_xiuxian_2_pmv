from __future__ import annotations

import asyncio
import threading
import unittest
from contextvars import ContextVar
from unittest.mock import patch

from nonebot_plugin_xiuxian_2.core.errors import DomainError
from nonebot_plugin_xiuxian_2.features.combat_settlement.scheduling import (
    configure_battle_scheduler,
    run_battle_compute,
)
from nonebot_plugin_xiuxian_2.infrastructure.observability import battle_metrics


class BattleSchedulingTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.addCleanup(configure_battle_scheduler, max_concurrent=2, max_queue=16,
                        wait_timeout=5.0, compute_timeout=30.0)
        self.observations = []

        def record(stage, seconds, *, error=""):
            self.assertGreaterEqual(seconds, 0)
            self.observations.append((stage, error))

        self.enterContext(patch.object(battle_metrics, "observe", record))

    def test_invalid_limits_cannot_disable_bounds(self):
        limits = dict(max_concurrent=2, max_queue=16, wait_timeout=5, compute_timeout=30)
        for field, value in (("max_concurrent", 0), ("max_queue", -1),
                             ("wait_timeout", float("inf")), ("compute_timeout", float("nan"))):
            with self.subTest(field=field), self.assertRaises(ValueError):
                configure_battle_scheduler(**{**limits, field: value})

    async def hold_worker(self, *actors):
        started = asyncio.Event()
        release = threading.Event()
        self.addCleanup(release.set)
        loop = asyncio.get_running_loop()

        def hold():
            loop.call_soon_threadsafe(started.set)
            if not release.wait(5):
                raise AssertionError("worker gate not released")
            return "late result"

        task = asyncio.create_task(run_battle_compute(hold, actors=actors))
        await asyncio.wait_for(started.wait(), timeout=3)
        return task, release

    async def enqueue(self, function, *actors):
        task = asyncio.create_task(run_battle_compute(function, actors=actors))
        await asyncio.sleep(0)  # 让新任务进入队列，工作线程仍被门闩挡住。
        self.assertFalse(task.done())
        return task

    async def assert_rejected(self, reason, *actors):
        with self.assertRaises(DomainError) as error:
            await run_battle_compute(lambda: self.fail("rejected battle ran"), actors=actors)
        self.assertEqual(error.exception.code, "battle_busy")
        self.assertEqual(error.exception.details, {"subject": "battle", "reason": reason})
        self.assertEqual(self.observations[-1], ("queue", reason))

    async def test_worker_inherits_each_callers_context_and_keeps_its_changes_local(self):
        source = ContextVar("battle_source")
        caller = threading.get_ident()

        def compute():
            value = source.get()
            source.set("worker")
            return value, threading.get_ident() != caller

        async def battle(seed):
            source.set(seed)
            result = await run_battle_compute(compute)
            self.assertEqual(source.get(), seed)
            return result

        self.assertEqual(await asyncio.gather(battle(11), battle(22)), [(11, True), (22, True)])
        self.assertCountEqual(self.observations, [("queue", ""), ("compute", "")] * 2)

    async def test_worker_timeout_error_propagates_and_releases_actors(self):
        def fail():
            raise TimeoutError("in battle")

        with self.assertRaisesRegex(TimeoutError, "in battle"):
            await run_battle_compute(fail, actors=("a", "b"))
        self.assertEqual(await run_battle_compute(lambda: 42, actors=("b",)), 42)
        self.assertEqual(self.observations, [("queue", ""), ("compute", "exception"),
                                             ("queue", ""), ("compute", "")])

    async def test_fifo_and_bounded_queue_put_next_floor_behind_other_players(self):
        configure_battle_scheduler(max_concurrent=1, max_queue=2, wait_timeout=2, compute_timeout=5)
        first, release = await self.hold_worker("climber")
        order = []
        second = await self.enqueue(lambda: order.append("b"), "b")
        third = await self.enqueue(lambda: order.append("c"), "c")
        await self.assert_rejected("battle_queue_full", "d")
        self.assertEqual(order, [])
        release.set()
        await first
        await run_battle_compute(lambda: order.append("climber"), actors=("climber",))
        await asyncio.gather(second, third)
        self.assertEqual(order, ["b", "c", "climber"])

    async def test_one_pending_per_actor_without_starving_unrelated_battles(self):
        configure_battle_scheduler(max_concurrent=2, max_queue=3, wait_timeout=2, compute_timeout=5)
        first, release = await self.hold_worker("left", 21)
        order = []
        waiting = await self.enqueue(lambda: order.append("duel"), "21", "right", "21")
        await self.assert_rejected("battle_actor_busy", "right", "other")
        await run_battle_compute(lambda: order.append("other"), actors=("other",))
        self.assertEqual(order, ["other"])
        release.set()
        await asyncio.gather(first, waiting)
        self.assertEqual(order, ["other", "duel"])

    async def test_single_actor_string_is_one_identity(self):
        configure_battle_scheduler(max_concurrent=2, max_queue=0, wait_timeout=2, compute_timeout=5)
        first, release = await self.hold_worker(21)
        with self.assertRaises(DomainError) as error:
            await run_battle_compute(lambda: None, actors="21")
        self.assertEqual(error.exception.details["reason"], "battle_queue_full")
        self.assertEqual(await run_battle_compute(lambda: 42, actors="22"), 42)
        release.set()
        await first

    async def test_wait_timeout_and_queue_cancellation_drop_work_and_free_positions(self):
        configure_battle_scheduler(max_concurrent=1, max_queue=1, wait_timeout=0.03, compute_timeout=5)
        first, release = await self.hold_worker("a")
        await self.assert_rejected("battle_wait_timeout", "b")
        configure_battle_scheduler(max_concurrent=1, max_queue=1, wait_timeout=2, compute_timeout=5)
        ran = []
        cancelled = await self.enqueue(lambda: ran.append("cancelled"), "b")
        cancelled.cancel()
        with self.assertRaises(asyncio.CancelledError) as cancellation:
            await cancelled
        self.assertTrue(cancellation.exception.battle_not_submitted)
        self.assertEqual(self.observations[-1], ("queue", "cancelled"))
        replacement = await self.enqueue(lambda: ran.append("replacement"), "b")
        release.set()
        await asyncio.gather(first, replacement)
        self.assertEqual(ran, ["replacement"])
        self.assertEqual(self.observations.count(("compute", "")), 2)

    async def test_cancel_during_slot_handoff_releases_reserved_actor_and_slot(self):
        configure_battle_scheduler(max_concurrent=1, max_queue=1, wait_timeout=2, compute_timeout=5)
        first, release = await self.hold_worker("a")
        ran = []
        pending = await self.enqueue(lambda: ran.append("cancelled"), "b")
        configure_battle_scheduler(max_concurrent=2, max_queue=0, wait_timeout=2, compute_timeout=5)
        pending.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await pending
        await run_battle_compute(lambda: ran.append("replacement"), actors=("b",))
        release.set()
        await first
        self.assertEqual(ran, ["replacement"])

    async def test_cancelled_worker_holds_roles_and_capacity_until_it_finishes(self):
        configure_battle_scheduler(max_concurrent=1, max_queue=0, wait_timeout=2, compute_timeout=5)
        task, release = await self.hold_worker("a", "b")
        task.cancel()
        with self.assertRaises(asyncio.CancelledError) as cancellation:
            await task
        self.assertFalse(getattr(cancellation.exception, 'battle_not_submitted', False))
        self.assertEqual(self.observations, [("queue", ""), ("compute", "cancelled")])
        await self.assert_rejected("battle_queue_full", "other")
        configure_battle_scheduler(max_concurrent=2, max_queue=0, wait_timeout=2, compute_timeout=5)
        await self.assert_rejected("battle_queue_full", "b")
        configure_battle_scheduler(max_concurrent=2, max_queue=1, wait_timeout=2, compute_timeout=5)
        next_battle = await self.enqueue(lambda: 100, "a")
        release.set()
        self.assertEqual(await next_battle, 100)
        self.assertEqual(self.observations.count(("compute", "")), 1)

    async def test_compute_timeout_disposes_late_result_and_counts_failure_once(self):
        configure_battle_scheduler(max_concurrent=1, max_queue=0, wait_timeout=2, compute_timeout=0.1)
        task, release = await self.hold_worker("a")
        with self.assertRaises(DomainError) as error:
            await task
        self.assertEqual(error.exception.details, {"subject": "battle", "reason": "battle_compute_timeout"})
        self.assertEqual(self.observations, [("queue", ""), ("compute", "battle_compute_timeout")])
        await self.assert_rejected("battle_queue_full", "other")
        configure_battle_scheduler(max_concurrent=1, max_queue=1, wait_timeout=2, compute_timeout=5)
        next_battle = await self.enqueue(lambda: "fresh result", "a")
        release.set()
        self.assertEqual(await next_battle, "fresh result")
        self.assertEqual([error for stage, error in self.observations if stage == "compute"],
                         ["battle_compute_timeout", ""])
