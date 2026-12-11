from __future__ import annotations

import asyncio
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from nonebot_plugin_xiuxian_2.adapters.nonebot import background_jobs as nonebot_jobs
from nonebot_plugin_xiuxian_2.core.ports import PlatformContext
from nonebot_plugin_xiuxian_2.core.result import DeliveryResult
from nonebot_plugin_xiuxian_2.infrastructure.scheduler import background_jobs


class RecordingGateway:
    def __init__(self) -> None:
        self.messages: list[str] = []

    async def send(self, _context, reply) -> DeliveryResult:
        self.messages.append(str(reply.content))
        return DeliveryResult(status="sent")


class BackgroundJobTests(unittest.TestCase):
    def test_nonebot_boundary_binds_event_without_leaking_it_to_scheduler(self) -> None:
        async def run() -> None:
            bot = object()
            event = SimpleNamespace(
                group_id="g-1",
                user_id="u-1",
                message_id="m-1",
            )
            handle_send = AsyncMock()

            with patch.object(nonebot_jobs, "handle_send", handle_send):
                started = await nonebot_jobs.spawn_admin_job(
                    bot,
                    event,
                    job_key="test-nonebot-adapter",
                    start_msg="started",
                    work=lambda: "done",
                    done_msg=lambda result: result,
                )
                task = background_jobs._JOBS["test-nonebot-adapter"][0]
                await task

            self.assertTrue(started)
            self.assertEqual(
                [call.args for call in handle_send.await_args_list],
                [(bot, event, "started"), (bot, event, "done")],
            )

        asyncio.run(run())

    def test_sync_work_sends_start_and_completion_through_gateway(self) -> None:
        async def run() -> None:
            gateway = RecordingGateway()
            context = PlatformContext("test", "private", user_id="u-1")

            started = await background_jobs.spawn_background_job(
                gateway,
                context,
                job_key="test-sync-success",
                start_msg="started",
                work=lambda: "done",
                done_msg=lambda result: result,
            )
            task = background_jobs._JOBS["test-sync-success"][0]
            await task

            self.assertTrue(started)
            self.assertEqual(gateway.messages, ["started", "done"])
            self.assertFalse(background_jobs.is_job_running("test-sync-success"))

        asyncio.run(run())

    def test_duplicate_job_is_rejected_and_notifies_through_gateway(self) -> None:
        async def run() -> None:
            gateway = RecordingGateway()
            context = PlatformContext("test", "group", group_id="g-1")
            work_started = asyncio.Event()
            finish_work = asyncio.Event()

            async def work() -> str:
                work_started.set()
                await finish_work.wait()
                return "done"

            started = await background_jobs.spawn_background_job(
                gateway,
                context,
                job_key="test-deduplicated",
                start_msg="started",
                work=work,
                done_msg=lambda result: result,
            )
            task = background_jobs._JOBS["test-deduplicated"][0]
            await work_started.wait()
            duplicate = await background_jobs.spawn_background_job(
                gateway,
                context,
                job_key="test-deduplicated",
                start_msg="should not start",
                work=work,
                done_msg=lambda result: result,
            )
            finish_work.set()
            await task

            self.assertTrue(started)
            self.assertFalse(duplicate)
            self.assertEqual(
                gateway.messages,
                [
                    "started",
                    "⏳ 同类后台任务仍在执行中（test-deduplicated），请稍后再试。",
                    "done",
                ],
            )

        asyncio.run(run())

    def test_worker_failure_keeps_failure_notification(self) -> None:
        async def run() -> None:
            gateway = RecordingGateway()
            context = PlatformContext("test", "private", user_id="u-2")

            def fail() -> None:
                raise ValueError("worker failed")

            await background_jobs.spawn_background_job(
                gateway,
                context,
                job_key="test-worker-failure",
                start_msg="started",
                work=fail,
                done_msg=lambda _result: "unreachable",
                fail_prefix="batch failed",
            )
            task = background_jobs._JOBS["test-worker-failure"][0]
            await task

            self.assertEqual(gateway.messages, ["started", "batch failed：worker failed"])
            self.assertFalse(background_jobs.is_job_running("test-worker-failure"))

        asyncio.run(run())


if __name__ == "__main__":
    unittest.main()
