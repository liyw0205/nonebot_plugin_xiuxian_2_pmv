"""A suspended reminder cannot consume or overwrite a newer generation."""

import asyncio
import logging
from types import SimpleNamespace

import pytest

from nonebot_plugin_xiuxian_2.features.work.reminder_application import WorkReminderApplication
from nonebot_plugin_xiuxian_2.core.errors import DomainError


@pytest.fixture
def reminders():
    def parked(coroutine):
        coroutine.close()
        return SimpleNamespace(cancel=lambda: None, done=lambda: False)

    application = WorkReminderApplication(create_task=parked)
    yield application
    application.shutdown()


def schedule(application):
    return application.schedule("u", status=3, status_reader=lambda _: 3, notifier=lambda _: None)


async def replacement_while_status_reader_waits(reminders, failure):
    schedule(reminders)
    entered, release, sent = asyncio.Event(), asyncio.Event(), []

    async def read(_):
        entered.set()
        await release.wait()
        if failure:
            raise RuntimeError("old read failed")
        return 3

    old = asyncio.create_task(reminders.consume("u", status_reader=read, notifier=sent.append))
    await entered.wait()
    replacement = schedule(reminders).state
    release.set()
    result = await old
    assert result.status == "stale" and reminders.state("u") == replacement
    assert sent == []


async def old_notifier_result(reminders, failure):
    schedule(reminders)
    entered, release = asyncio.Event(), asyncio.Event()

    async def notify(_):
        entered.set()
        await release.wait()
        if failure:
            raise RuntimeError("old send failed")

    old = asyncio.create_task(reminders.consume("u", status_reader=lambda _: 3, notifier=notify))
    await entered.wait()
    replacement = schedule(reminders).state
    release.set()
    result = await old
    assert result.status == "stale" and reminders.state("u") == replacement


async def overlapping_consume(reminders):
    schedule(reminders)
    entered, release, sent = asyncio.Event(), asyncio.Event(), []

    async def notify(notification):
        sent.append(notification)
        entered.set()
        await release.wait()

    first = asyncio.create_task(reminders.consume("u", status_reader=lambda _: 3, notifier=notify))
    await entered.wait()
    second = await reminders.consume("u", status_reader=lambda _: 3, notifier=sent.append)
    release.set()
    result = await first
    assert second.status == "in_progress" and result.status == "consumed"
    assert len(sent) == 1 and reminders.state("u").reminded


@pytest.mark.parametrize("failure", [False, True])
def test_replacement_while_status_reader_waits_preserves_new_reminder(reminders, failure):
    asyncio.run(replacement_while_status_reader_waits(reminders, failure))


@pytest.mark.parametrize("failure", [False, True])
def test_old_notifier_result_cannot_replace_new_pending_generation(reminders, failure):
    asyncio.run(old_notifier_result(reminders, failure))


def test_overlapping_consume_sends_pending_generation_once(reminders):
    asyncio.run(overlapping_consume(reminders))


@pytest.mark.parametrize("phase", ["status_reader", "notifier"])
@pytest.mark.parametrize("known", [False, True])
def test_failure_retains_diagnostics_logs_unknown_and_permits_retry(reminders, caplog, phase, known):
    async def run():
        schedule(reminders)
        error = (DomainError("work_status_rejected", "private details", dict(reason="work_status_rejected", subject="offer"))
                 if known else RuntimeError("private database path"))

        def fail(_):
            raise error

        result = await reminders.consume("u", status_reader=fail if phase == "status_reader" else lambda _: 3,
                                         notifier=fail if phase == "notifier" else lambda _: None)
        assert result.status == "failed" and result.state.pending
        assert "private" not in result.error
        if known:
            assert (result.reason, result.subject, result.reference) == ("work_status_rejected", "offer", "")
        else:
            assert (result.reason, result.subject) == ("work_reminder_failed", phase)
            assert len(result.reference) == 12
            assert any(record.exc_info and result.reference in record.getMessage() for record in caplog.records)
        retried = await reminders.consume("u", status_reader=lambda _: 3, notifier=lambda _: None)
        assert retried.status == "consumed"

    with caplog.at_level(logging.WARNING):
        asyncio.run(run())


def test_cancelled_consume_releases_generation_for_retry(reminders):
    async def run():
        schedule(reminders)
        entered = asyncio.Event()

        async def read(_):
            entered.set()
            await asyncio.Future()

        task = asyncio.create_task(reminders.consume("u", status_reader=read, notifier=lambda _: None))
        await entered.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert (await reminders.consume("u", status_reader=lambda _: 3, notifier=lambda _: None)).status == "consumed"

    asyncio.run(run())


@pytest.mark.parametrize("phase", ["status_reader", "notifier"])
def test_injected_framework_flow_exception_propagates_and_releases_generation(reminders, phase):
    class Flow(Exception):
        pass

    reminders.scheduler._passthrough_exceptions = (Flow,)

    async def run():
        schedule(reminders)

        def fail(_):
            raise Flow()

        with pytest.raises(Flow):
            await reminders.consume("u", status_reader=fail if phase == "status_reader" else lambda _: 3,
                                    notifier=fail if phase == "notifier" else lambda _: None)
        assert reminders.state("u").outcome == "scheduled"
        assert (await reminders.consume("u", status_reader=lambda _: 3, notifier=lambda _: None)).status == "consumed"

    asyncio.run(run())


def test_replacement_can_consume_while_old_generation_is_suspended(reminders):
    async def run():
        schedule(reminders)
        entered, release, sent = asyncio.Event(), asyncio.Event(), []

        async def read(_):
            entered.set()
            await release.wait()
            return 3

        old = asyncio.create_task(reminders.consume("u", status_reader=read, notifier=sent.append))
        await entered.wait()
        schedule(reminders)
        current = await reminders.consume("u", status_reader=lambda _: 3, notifier=sent.append)
        release.set()
        assert (await old).status == "stale" and current.status == "consumed" and len(sent) == 1
        assert reminders.state("u") == current.state

    asyncio.run(run())


@pytest.mark.parametrize("stale", [False, True])
@pytest.mark.parametrize("known", [False, True])
def test_background_task_failure_logs_and_preserves_replacement(caplog, stale, known):
    async def run():
        entered, release, coroutines = asyncio.Event(), asyncio.Event(), []

        async def sleep(_):
            entered.set()
            await release.wait()
            if known:
                raise DomainError("work_task_rejected", "private details", dict(subject="clock"))
            raise RuntimeError("private sleep failure")

        def deferred(coroutine):
            coroutines.append(coroutine)
            return SimpleNamespace(cancel=lambda: None, done=lambda: True)

        application = WorkReminderApplication(sleep=sleep, create_task=deferred)
        schedule(application)
        task = asyncio.create_task(coroutines.pop())
        await entered.wait()
        expected = schedule(application).state if stale else None
        release.set()
        result = await task
        assert result.status == ("stale" if stale else "failed")
        assert application.state("u") == (expected if stale else result.state)
        assert application.state("u").pending
        if known:
            assert (result.reason, result.subject, result.reference) == ("work_task_rejected", "clock", "")
        else:
            assert len(result.reference) == 12 and "private" not in result.error
            assert any(record.exc_info and result.reference in record.getMessage() for record in caplog.records)
        for coroutine in coroutines:
            coroutine.close()
        application.shutdown()

    with caplog.at_level(logging.WARNING):
        asyncio.run(run())
