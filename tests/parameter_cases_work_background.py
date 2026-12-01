"""Run reminder tasks and the cron wrapper against committed Work state."""

import asyncio
from datetime import timedelta, timezone
from types import SimpleNamespace
from unittest.mock import patch

from tests.parameter_cases_buff_display import deny_read
from tests.parameter_cases_work_group import MOMENT, command, seed, snapshot


class DeferredTask:
    def __init__(self, coroutine):
        self.coroutine = coroutine
        self.finished = False

    def cancel(self):
        self.coroutine.close()
        self.finished = True

    def done(self):
        return self.finished

    async def run(self):
        try:
            return await self.coroutine
        finally:
            self.finished = True


def reminder_application(module, *, framework_errors=True):
    from nonebot.exception import MatcherException, ProcessException
    from nonebot_plugin_xiuxian_2.features.work.reminder_application import WorkReminderApplication

    clock = SimpleNamespace(current=MOMENT.replace(tzinfo=timezone.utc))
    clock.now = lambda: clock.current
    tasks = []

    def create_task(coroutine):
        task = DeferredTask(coroutine)
        tasks.append(task)
        return task

    async def sleep(seconds):
        assert seconds == 180
        clock.current += timedelta(seconds=seconds)

    options = dict(passthrough_exceptions=(MatcherException, ProcessException)) if framework_errors else {}
    application = WorkReminderApplication(clock=clock, sleep=sleep, create_task=create_task, **options)
    return application, clock, tasks


async def send_pending(probe, task):
    # OneBot's instance wrappers retain the original probe transport callback.
    replies = [(call["replies"], len(call["replies"])) for call in probe.calls]
    result = await (task.run() if isinstance(task, DeferredTask) else task)
    return result, [message for messages, start in replies for message in messages[start:]]


async def scheduled(function):
    from apscheduler.events import EVENT_JOB_ERROR, EVENT_JOB_EXECUTED
    from apscheduler.schedulers.asyncio import AsyncIOScheduler

    scheduler = AsyncIOScheduler(timezone="Asia/Shanghai")
    outcome = asyncio.get_running_loop().create_future()
    scheduler.add_listener(outcome.set_result, EVENT_JOB_ERROR | EVENT_JOB_EXECUTED)
    scheduler.add_job(function, "date", id="isolated-work-maintenance")
    scheduler.start()
    try:
        return await asyncio.wait_for(outcome, timeout=5)
    finally:
        scheduler.shutdown(wait=False)


def register(case):
    @case("work-background-reminder-delivery", "悬赏令", "unaccepted offer reminder after real delayed task",
          "committed SQL offer and captured task", "real status reader and renderer deliver once without asset mutation", group="work-background")
    async def delivery(probe):
        from nonebot_plugin_xiuxian_2.features.work.presentation import work_commands as module

        seed(probe)
        application, clock, tasks = reminder_application(module)
        with patch.object(module, "runtime_clock", clock), patch.object(module, "work_reminder_application", application):
            try:
                clock.current += timedelta(minutes=10)
                reply = await command(probe, "悬赏令刷新", number=1005001)
                assert "已有未接取" in reply and len(tasks) == 1
                before = snapshot(probe)
                result, sent = await send_pending(probe, tasks[-1])
                probe.evidence.update(notification=sent, result_status=result.status,
                                      bot_type=str(type(result.notification.context[0])),
                                      assets_unchanged=snapshot(probe) == before)
                assert result.status == "consumed" and result.notification.remaining_minutes == 17
                assert len(sent) == 1 and "已有未接取" in sent[0]
                assert (await application.consume("900001", status_reader=module.get_user_work_status,
                    notifier=module._send_work_reminder)).status == "not_pending"
                assert snapshot(probe) == before
                probe.evidence.update(notification=sent, remaining_minutes=17, assets_unchanged=True)
            finally:
                application.shutdown()

    @case("work-background-reminder-cancel", "悬赏令", "claim/abort/reset invalidate a scheduled offer reminder",
          "live SQL offer and reminder scheduled through matcher", "cancelled task cannot consume after committed action", group="work-background")
    async def cancelled(probe):
        from nonebot_plugin_xiuxian_2.features.work.presentation import work_commands as module

        for index, text in enumerate(("悬赏令接取 1", "悬赏令终止", "悬赏令重置")):
            seed(probe)
            application, clock, tasks = reminder_application(module)
            with patch.object(module, "runtime_clock", clock), patch.object(module, "work_reminder_application", application):
                try:
                    await command(probe, "悬赏令刷新", number=1005010 + index * 2)
                    generation = application.state("900001").generation
                    await command(probe, text, number=1005011 + index * 2)
                    assert tasks[-1].done() and not application.state("900001").pending
                    result = await application.consume("900001", generation=generation,
                        status_reader=module.get_user_work_status, notifier=module._send_work_reminder)
                    assert result.status == "not_pending"
                finally:
                    application.shutdown()
        probe.evidence.update(claim_abort_reset_cancelled=True)

    @case("work-background-reminder-expired-clock", "悬赏令", "late reminder checks expiration using the offer clock",
          "SQL offer followed by 34 minutes of injected elapsed time", "expired offer is persisted and reminder is skipped", group="work-background")
    async def expired(probe):
        from nonebot_plugin_xiuxian_2.features.work.presentation import work_commands as module

        seed(probe)
        application, clock, tasks = reminder_application(module)
        with patch.object(module, "runtime_clock", clock), patch.object(module, "work_reminder_application", application):
            try:
                await command(probe, "悬赏令刷新", number=1005030)
                clock.current += timedelta(minutes=31)
                result, sent = await send_pending(probe, tasks[-1])
                probe.evidence.update(status=result.status, notification=sent)
                assert result.status == "skipped" and sent == []
                assert module.get_user_work_status("900001")[0] == 4
                reply = await command(probe, "悬赏令查看", number=1005031)
                assert "过期" in reply
            finally:
                application.shutdown()

    @case("work-background-reminder-fail-retry", "悬赏令", "real SQL read refusal and send failure followed by retry",
          "live unaccepted offer and original reminder context", "logged reference, pending state and no game writes on delivery retry", group="work-background")
    async def failed(probe):
        from nonebot_plugin_xiuxian_2.features.work import status_repository
        from nonebot_plugin_xiuxian_2.features.work.presentation import work_commands as module

        seed(probe)
        application, clock, tasks = reminder_application(module)
        with patch.object(module, "runtime_clock", clock), patch.object(module, "work_reminder_application", application):
            try:
                await command(probe, "悬赏令刷新", number=1005020)
                before = snapshot(probe)
                with deny_read(status_repository, "work_offer_snapshots"):
                    failed_result = await tasks[-1].run()
                assert failed_result.status == "failed" and failed_result.reference
                context = (failed_result.notification.context if failed_result.notification else None)
                assert context is None and application.state("900001").pending
                # A fresh matcher request supplies the original transport context again.
                await command(probe, "悬赏令刷新", number=1005021)
                with patch.object(module, "handle_send", side_effect=RuntimeError("private transport failure")):
                    send_result = await tasks[-1].run()
                assert send_result.status == "failed" and send_result.reference and send_result.notification
                assert "private" not in send_result.error and snapshot(probe) == before
                retried, sent = await send_pending(probe, application.consume("900001",
                    status_reader=module.get_user_work_status, notifier=module._send_work_reminder,
                    context=send_result.notification.context))
                probe.evidence.update(notification=sent, retry_status=retried.status,
                                      assets_unchanged=snapshot(probe) == before)
                assert retried.status == "consumed" and len(sent) == 1 and snapshot(probe) == before
                probe.evidence.update(read_reference=failed_result.reference, send_reference=send_result.reference,
                                      game_state_unchanged=True, retried=retried.status)
            finally:
                application.shutdown()

    @case("work-background-cron-refusal-recovery", "悬赏令", "APScheduler invokes daily cron wrapper and rejected chunk retries",
          "three players and real target-write refusal", "scheduler sees specific DomainError, rollback, then same-day successful replay", group="work-background")
    async def cron(probe):
        from apscheduler.events import EVENT_JOB_ERROR, EVENT_JOB_EXECUTED
        from nonebot_plugin_xiuxian_2.core.errors import DomainError
        from nonebot_plugin_xiuxian_2.features.scheduler.presentation import scheduler_commands as scheduler
        from nonebot_plugin_xiuxian_2.features.work.presentation import work_commands as module
        from tests.parameter_cases_work_maintenance import state

        seed(probe, count=0)
        before, database = state(probe), probe.context.paths.game_db
        probe.seed(database, "CREATE TRIGGER refuse_background BEFORE UPDATE ON work_daily_refresh_reset_operations BEGIN SELECT RAISE(IGNORE); END")
        with patch.object(scheduler, "resetrefreshnum", module.resetrefreshnum):
            rejected = await scheduled(scheduler.daily_reset_work_refresh_num)
            assert rejected.code == EVENT_JOB_ERROR and isinstance(rejected.exception, DomainError)
            assert rejected.exception.code == "work_daily_reset_operation_write_rejected" and state(probe) == before
            probe.seed(database, "DROP TRIGGER refuse_background")
            assert (await scheduled(scheduler.daily_reset_work_refresh_num)).code == EVENT_JOB_EXECUTED
            saved = state(probe)
            assert (await scheduled(scheduler.daily_reset_work_refresh_num)).code == EVENT_JOB_EXECUTED
            assert state(probe) == saved
        reply = await command(probe, "悬赏令查看")
        assert f"剩余刷新次数：{module.count}次" in reply
        probe.evidence.update(wrapper="daily_reset_work_refresh_num", rejection=rejected.exception.code,
                              recovered=True, duplicate_unchanged=True)
