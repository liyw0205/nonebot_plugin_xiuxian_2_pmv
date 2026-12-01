"""Work maintenance through the live admin matcher and scheduled adapter."""

from unittest.mock import patch

from tests.parameter_cases_buff_display import clear_cooldown
from tests.parameter_cases_work_group import seed


def load_work_maintenance(context):
    from nonebot_plugin_xiuxian_2.features.admin.presentation import admin_commands  # noqa: F401


def state(probe):
    database = probe.context.paths.game_db
    return {table: probe.rows(database, f"SELECT * FROM {table} ORDER BY rowid") for table in (
        "user_xiuxian", "work_daily_refresh_reset_operations", "work_daily_refresh_reset_targets",
        "operation_ledger", "operation_audit")}


async def reset(probe, number, **kwargs):
    clear_cooldown(probe)
    return await probe.command("重置悬赏令", actor="900003", number=number, **kwargs)


def register(case):
    @case("work-maintenance-admin-replay-permission", "重置悬赏令", "admin reset/private/replay and denied player",
          "three real profiles and SUPERUSER permission", "all counters reset once and replay preserves subsequent usage", group="work-maintenance")
    async def admin(probe):
        from tests.command_probe import run_case
        from nonebot_plugin_xiuxian_2.features.work.presentation import work_commands as module

        probe.player(work_num=0)
        reply = await reset(probe, 1004001, event_type="private")
        assert "重置成功" in reply, reply
        assert all(row[0] == module.count for row in probe.rows(probe.context.paths.game_db, "SELECT work_num FROM user_xiuxian"))
        probe.player(work_num=0)
        saved = state(probe)
        replay = await reset(probe, 1004001, event_type="private")
        assert "此前已完成" in replay and state(probe) == saved, replay
        entry = next(row for row in probe.entries if row["command"] == "重置悬赏令")
        denied = await run_case(entry, "parameter", 1004002, actor="900001", input_text="重置悬赏令")
        probe.calls.append(dict(command="重置悬赏令", **denied))
        assert denied["status"] == "blocked" and denied["reason"] == "permission/rule rejected", denied
        assert state(probe) == saved
        probe.evidence.update(reply=reply, replay=replay, permission=denied, subsequent_usage_preserved=True)

    @case("work-maintenance-admin-refusal-recovery", "重置悬赏令", "UPDATE ignored and late audit rewrite",
          "real SQL triggers after a live reset request", "specific player-write refusal, complete rollback and original recovery", group="work-maintenance")
    async def admin_refused(probe):
        database = probe.context.paths.game_db
        for index, trigger in enumerate((
            "BEFORE UPDATE OF work_num ON user_xiuxian BEGIN SELECT RAISE(IGNORE); END",
            "AFTER INSERT ON operation_audit BEGIN UPDATE user_xiuxian SET work_num=0 WHERE user_id='900001'; END",
        )):
            probe.player(work_num=0)
            before = state(probe)
            probe.seed(database, "CREATE TRIGGER refuse_work_maintenance " + trigger)
            failed = await reset(probe, 1004010 + index)
            assert "全服悬赏刷新次数保存失败" in failed and state(probe) == before, failed
            probe.seed(database, "DROP TRIGGER refuse_work_maintenance")
            recovered = await reset(probe, 1004010 + index)
            assert "重置成功" in recovered, recovered
        probe.evidence.update(ignored_update_and_late_rewrite=True, full_rollback=True)

    @case("work-maintenance-admin-delivery", "重置悬赏令", "send fails after committed reset",
          "live operation ledger and mock transport failure", "safe reference and original receipt replay without resetting later usage", group="work-maintenance")
    async def delivery(probe):
        from nonebot_plugin_xiuxian_2.features.admin.presentation import admin_commands as module

        probe.player(work_num=0)
        with patch.object(module, "handle_send", side_effect=RuntimeError("isolated maintenance delivery")):
            failed = await reset(probe, 1004020, allow_exception=True)
        assert "定位号" in failed, failed
        probe.player(work_num=0)
        saved = state(probe)
        recovered = await reset(probe, 1004020)
        assert "此前已完成" in recovered and state(probe) == saved, recovered
        probe.evidence.update(committed_before_delivery_failure=True, replay=recovered)

    @case("work-maintenance-daily-readback", "悬赏令", "real scheduled daily reset followed by player view",
          "live player offers and zero counters", "daily task completes once and view reads committed refreshed count", group="work-maintenance")
    async def daily(probe):
        from nonebot_plugin_xiuxian_2.features.work.presentation import work_commands as module

        seed(probe, count=0)
        result = await module.resetrefreshnum()
        assert result.task_status == "completed" and result.completed == result.total == 3, result
        saved = state(probe)
        assert (await module.resetrefreshnum()).status == "duplicate" and state(probe) == saved
        reply = await probe.command("悬赏令", "悬赏令查看")
        assert f"剩余刷新次数：{module.count}次" in reply, reply
        probe.evidence.update(result=vars(result), reply=reply, duplicate_unchanged=True)

    @case("work-maintenance-daily-refusal-recovery", "悬赏令", "scheduled progress UPDATE ignored and resumed",
          "real pending targets and player offers", "specific failure rolls back and same business date resumes", group="work-maintenance")
    async def daily_refused(probe):
        from nonebot_plugin_xiuxian_2.core.errors import DomainError
        from nonebot_plugin_xiuxian_2.features.work.presentation import work_commands as module

        seed(probe, count=0)
        database, before = probe.context.paths.game_db, state(probe)
        probe.seed(database, "CREATE TRIGGER refuse_work_maintenance BEFORE UPDATE ON work_daily_refresh_reset_operations BEGIN SELECT RAISE(IGNORE); END")
        try:
            await module.resetrefreshnum()
        except DomainError as exc:
            assert exc.code == "work_daily_reset_operation_write_rejected" and exc.details["subject"] == "operation"
        else:
            raise AssertionError("scheduled reset accepted an ignored progress write")
        assert state(probe) == before
        probe.seed(database, "DROP TRIGGER refuse_work_maintenance")
        assert (await module.resetrefreshnum()).task_status == "completed"
        reply = await probe.command("悬赏令", "悬赏令查看")
        assert f"剩余刷新次数：{module.count}次" in reply, reply
        probe.evidence.update(full_rollback=True, same_date_recovered=True, reply=reply)
