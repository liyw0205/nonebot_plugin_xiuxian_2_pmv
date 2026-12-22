import asyncio
import json
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

import pytest

from nonebot_plugin_xiuxian_2.compatibility.scheduler import DeferredScheduler
from nonebot_plugin_xiuxian_2.features.daily.configuration import boolean, exact_integer, preview_seconds, rate
from nonebot_plugin_xiuxian_2.features.daily.domain import DailyActor
from nonebot_plugin_xiuxian_2.features.daily.maintenance import DailyMaintenance, register_daily_jobs
from nonebot_plugin_xiuxian_2.features.daily.messages import recovery_message
from nonebot_plugin_xiuxian_2.features.daily.migrations import apply_daily_claims, apply_daily_prepare_failures
from nonebot_plugin_xiuxian_2.features.daily.player_application import DailyPlayerApplication
from nonebot_plugin_xiuxian_2.features.daily.repository import DailyClaimRepository
from nonebot_plugin_xiuxian_2.infrastructure.config.service import ConfigService, SettingDefinition
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork
from tests.test_daily_history_evidence import history_context
from tests.test_daily_recovery import recovery, balance, logs, rights
from tests.test_daily_overview import overview_context, runtime


@pytest.mark.parametrize("converter,value", ((boolean, 1), (boolean, "yes"), (exact_integer, True), (exact_integer, 1.1),
                                           (exact_integer, "1e20"), (exact_integer, -1), (rate, 10001), (preview_seconds, 59), (preview_seconds, 301)))
def test_configuration_is_validated_on_load_and_before_persist(tmp_path, converter, value):
    path = tmp_path / "config.json"
    service = ConfigService((SettingDefinition("daily", int, default=100, converter=converter),), config_path=path, environment={})
    with pytest.raises(ValueError):
        service.update({"daily": value})
    assert not path.exists()
    service.environment = {"DAILY": str(value)}
    with pytest.raises(ValueError):
        service.load()


def test_exact_configuration_and_old_configuration_behavior():
    large = "9" * 100
    service = ConfigService((SettingDefinition("daily", int, default=large, converter=exact_integer),
                             SettingDefinition("old", int, default="1.5")), environment={})
    values = service.load()
    assert str(values.daily) == large and values.old == 1
    assert boolean("false") is False and rate("10000") == 10000 and preview_seconds(300) == 300


def player(context):
    with DatabaseUnitOfWork(context.game, immediate=True) as unit:
        apply_daily_claims(unit)
        apply_daily_prepare_failures(unit)
    claims = SimpleNamespace(repository=DailyClaimRepository(context.game))
    overview = SimpleNamespace()
    return DailyPlayerApplication(claims, context.app, overview)


def test_preview_confirm_history_and_replay_use_real_assets_and_receipts(recovery):
    context = recovery
    app = player(context)
    preview = app.preview(context.actor, "all")
    from nonebot_plugin_xiuxian_2.adapters.nonebot.text_replies import render_text_reply

    assert "6000" in preview.plain and "18000" in preview.plain and "12000" in preview.plain
    token = context.repository.current_preview(context.actor).token
    assert token not in preview.plain and token not in render_text_reply(preview)
    assert len(preview.buttons) == 3 and preview.buttons[0][1].endswith(token)
    assert balance(context) == 10000 and not rights(context)
    result = app.confirm(context.actor, "confirm", token)
    assert "已完成" in result.plain and balance(context) == 22000
    assert len(logs(context)) == 2 and len(rights(context)) == 3
    assert "追回 · 已完成" in app.history(context.actor, 1).plain
    assert app.confirm(context.actor, "confirm-other", token).plain == result.plain
    assert balance(context) == 22000 and len(logs(context)) == 2
    assert "本页没有" in app.history(DailyActor("other", "u"), 1).plain


def test_failed_financial_confirmation_has_specific_message(recovery):
    context = recovery
    app = player(context)
    with DatabaseUnitOfWork(context.game, immediate=True) as unit:
        unit.execute("UPDATE user_xiuxian SET stone=4500")
    app.preview(context.actor, "all")
    result = app.confirm(context.actor, "insufficient", None)
    assert "灵石不足" in result.plain and "6000" in result.plain
    assert balance(context) == 4500 and not logs(context) and not rights(context)


@pytest.mark.parametrize("state,pending", (("prepared", 0), ("reserved", 0), ("financial_applied", 0), ("rejected", 1)))
def test_cleanup_retains_referenced_history_and_long_term_receipts(recovery, state, pending):
    context = recovery
    app = player(context)
    preview = context.app.preview(context.actor)
    context.repository.bind(context.actor, "bound", preview.token, now=context.epoch[0], period=preview.period,
                            rules_fingerprint=context.app._fingerprint, enabled=True)
    with DatabaseUnitOfWork(context.game, immediate=True) as unit:
        unit.execute("UPDATE daily_recovery_operations SET state=?,release_pending=?", (state, pending))
    with DatabaseUnitOfWork(context.player, immediate=True) as unit:
        unit.execute("INSERT INTO daily_task_history SELECT 'unreferenced',period,task_key,rule_version,snapshot_revision,"
                     "eligibility,eligibility_checked_at,eligibility_reason,eligibility_subject,target,progress,claimed,"
                     "normal_reward_json,recovery_rule_json,last_event_at FROM daily_task_history WHERE user_id='u'")
    maintenance = DailyMaintenance(app.claims, context.app, clock=lambda: context.clock.now() + timedelta(days=10))
    assert maintenance.cleanup() == 3
    with DatabaseUnitOfWork(context.player, read_only=True) as unit:
        assert [row["user_id"] for row in unit.query_all("SELECT user_id FROM daily_task_history")] == ["u"] * 3
    with DatabaseUnitOfWork(context.game, read_only=True) as unit:
        assert unit.query_one("SELECT state FROM daily_recovery_operations")["state"] == state
        assert unit.query_one("SELECT token FROM daily_recovery_previews")["token"] == preview.token


@pytest.mark.parametrize("mode", ("normal", "recovery"))
def test_cleanup_protects_reserved_rights(recovery, mode):
    context = recovery
    app = player(context)
    with DatabaseUnitOfWork(context.player, immediate=True) as unit:
        unit.execute("INSERT INTO daily_task_entitlements(user_id,period,task_key,mode,status,operation_id) "
                     "VALUES('u','2026-12-08','daily_work',?,'reserved','reservation')", (mode,))
    maintenance = DailyMaintenance(app.claims, context.app, clock=lambda: context.clock.now() + timedelta(days=10))
    assert maintenance.cleanup() == 2
    with DatabaseUnitOfWork(context.player, read_only=True) as unit:
        assert unit.query_one("SELECT task_key FROM daily_task_history")["task_key"] == "daily_work"
        assert unit.query_one("SELECT status FROM daily_task_entitlements")["status"] == "reserved"


def test_recovery_job_has_one_shared_budget_and_alternates_priority():
    actor = DailyActor("test", "u")
    claims = SimpleNamespace(repository=SimpleNamespace(pending=lambda now, limit: [(actor, str(index), "all") for index in range(limit)]),
                             resume=Mock(return_value=(None, 1)))
    recovery = SimpleNamespace(recover=Mock(side_effect=lambda **kwargs: kwargs["limit"]))
    maintenance = DailyMaintenance(claims, recovery, clock=lambda: datetime.now(timezone.utc))
    assert maintenance.recover() == 50
    assert maintenance.recover() == 50
    assert claims.resume.call_count == 50
    assert [call.kwargs["limit"] for call in recovery.recover.call_args_list] == [25, 25]


def test_real_scheduler_handlers_can_be_removed_and_rebound():
    scheduler = SimpleNamespace(jobs={}, add_job=Mock(), get_job=lambda job_id: None, remove_job=Mock())
    bridge = DeferredScheduler(scheduler)
    bridge.activate()
    maintenance = SimpleNamespace(recover=Mock(return_value=7), cleanup=Mock(return_value=3))
    handlers = register_daily_jobs(bridge, maintenance)
    assert bridge.registered_ids == ("daily.cleanup", "daily.recover")
    assert asyncio.run(handlers["daily.recover"]()) == 7
    assert asyncio.run(handlers["daily.cleanup"]()) == 3
    bridge.remove_job("daily.recover")
    bridge.remove_job("daily.cleanup")
    assert not bridge.registered_ids
    register_daily_jobs(bridge, maintenance)
    assert scheduler.add_job.call_count == 4


def test_panel_uses_runtime_config_store_and_validates_before_any_write(runtime, tmp_path):
    from nonebot_plugin_xiuxian_2.features.plugin_config.application import PluginConfigApplication
    from nonebot_plugin_xiuxian_2.features.daily.manifest import FEATURE

    writer = Mock(return_value=(True, "配置保存成功"))
    panel = PluginConfigApplication(config_factory=lambda: SimpleNamespace(bot_uin=10),
                                    config_file=tmp_path / "main.py", writer=writer, runtime_context=runtime)
    assert {row["field_name"] for row in panel.config_by_category()["今日修行"]} == {spec.name for spec in FEATURE.config}
    ok, _ = panel.save_values({"bot_uin": "20", "daily_recovery_rate_bp": "10001"})
    assert not ok and not writer.called
    ok, text = panel.save_values({"daily_recovery_enabled": True, "daily_recovery_cost": "3"})
    assert ok and "已生效" in text and not writer.called
    assert runtime.services["daily_recovery"].enabled()
    assert runtime.services["daily_recovery"].rules().cost == 3
    assert json.loads(runtime.paths.config_file.read_text())["daily_recovery_cost"] == 3
    assert panel.get_values()["daily_recovery_cost"] == 3
    fresh = ConfigService(runtime.config_service.definitions.values(), config_path=runtime.paths.config_file, environment={})
    assert fresh.load().daily_recovery_cost == 3


@pytest.fixture(scope="module")
def daily_commands():
    import nonebot
    try:
        driver = nonebot.get_driver()
    except ValueError:
        nonebot.init(command_start={""})
        driver = nonebot.get_driver()
    with patch.object(driver.config, "command_start", {""}):
        from nonebot_plugin_xiuxian_2.features.daily.presentation import daily_commands as facade
        from nonebot_plugin_xiuxian_2.adapters.nonebot import daily as commands
        from nonebot_plugin_xiuxian_2.adapters.nonebot import matchers as routing
        from nonebot_plugin_xiuxian_2.adapters.nonebot import events

        for name in ("overview", "claim", "recovery", "confirmation", "cancellation", "history", "help_command"):
            assert getattr(facade, name) is getattr(commands, name)
        routing.rebuild_on_compat_index()
        yield commands, routing, events, driver


@pytest.mark.parametrize("transport", ("onebot", "qq_full", "qq_at"))
def test_real_command_journey_and_disabled_write_guard(overview_context, recovery, daily_commands, transport):
    commands, routing, events, driver = daily_commands
    runtime = overview_context.runtime
    from nonebot_plugin_xiuxian_2.infrastructure.database.game_storage import XiuxianDateManage

    XiuxianDateManage().close()
    from nonebot.message import handle_event
    from nonebot_plugin_xiuxian_2.features.daily.presentation.binding import configure_daily_application
    from nonebot_plugin_xiuxian_2.adapters.nonebot.command_control import apply_disable_targets, known_commands
    from nonebot_plugin_xiuxian_2.core.command_categories import command_category

    configure_daily_application(runtime.services["daily_player"])
    with DatabaseUnitOfWork(recovery.player, read_only=True) as unit:
        history = unit.query_all("SELECT * FROM daily_task_history")
    with DatabaseUnitOfWork(runtime.database.path("player_db"), immediate=True) as unit:
        for row in history:
            unit.execute(f"INSERT INTO daily_task_history({','.join(row)}) VALUES({','.join('?' for _ in row)})", tuple(row.values()))
    runtime.settings = runtime.config_service.update({"daily_recovery_enabled": True})
    with DatabaseUnitOfWork(runtime.database.path("game_db"), immediate=True) as unit:
        unit.execute("UPDATE user_xiuxian SET stone=10000")
        profile = unit.query_one("SELECT user_id,sect_id,level FROM user_xiuxian WHERE user_id='u'")
    if transport == "onebot":
        from nonebot.adapters.onebot.v11 import Adapter, Bot, GroupMessageEvent
        bot = Bot(Adapter(driver), "100")
        def event(text, sequence):
            return GroupMessageEvent(time=1000, self_id=100, post_type="message", message_type="group", sub_type="normal",
                                     group_id=1, user_id=10001, message_id=sequence, message=text, raw_message=text,
                                     font=0, sender={"user_id": 10001, "nickname": "test"})
    else:
        from nonebot.adapters.qq import Adapter, Bot, GroupMessageCreateEvent, GroupAtMessageCreateEvent
        from nonebot.adapters.qq.config import BotInfo
        from nonebot.adapters.qq.models import User
        adapter = Adapter.__new__(Adapter)
        adapter.driver = driver
        bot = Bot(adapter, "fixture-qq", BotInfo(id="fixture-qq", token="fixture", secret="fixture"))
        bot._self_info = User(id="fixture-qq", bot=True)
        event_type = GroupMessageCreateEvent if transport == "qq_full" else GroupAtMessageCreateEvent
        def event(text, sequence):
            return event_type(id=f"{transport}-{sequence}", content=text, author={"id": "user", "member_openid": "user"},
                              group_id="group", group_openid="group")

    delivered = AsyncMock(return_value=None)
    checked = Mock(return_value=(True, profile, ""))
    async def journey():
        sequence = 0
        seen_events = []
        async def dispatch(text):
            nonlocal sequence
            sequence += 1
            current = event(text, sequence)
            seen_events.append(current)
            with patch.object(commands, "assign_bot", AsyncMock(return_value=(bot, current))):
                await handle_event(bot, current)

        with patch.object(commands, "handle_send", delivered), patch.object(commands, "check_user", checked), \
             patch.object(routing, "prime_user_blackhouse_status", return_value=False), \
             patch.object(events, "put_bot", []), patch.object(events, "_check_command_ingress_rate_limit", AsyncMock()):
            await dispatch("今日修行")
            assert "共" in delivered.call_args.args[2] and checked.call_count == 1
            await dispatch("修行领取")
            assert "领取成功" in delivered.call_args.args[2]
            with DatabaseUnitOfWork(runtime.database.path("game_db"), read_only=True) as unit:
                after_claim = unit.query_one("SELECT stone FROM user_xiuxian")["stone"]
                assert unit.query_one("SELECT status FROM daily_claim_batches")["status"] == "completed"
                claim_operation = unit.query_one("SELECT operation_id FROM daily_claim_batches")["operation_id"]
            assert claim_operation == f"daily:claim:{bot.adapter.get_name()}:{bot.self_id}:u:{seen_events[1].message_id if transport == 'onebot' else seen_events[1].id}"
            assert delivered.call_args.args[1] is seen_events[1]
            await dispatch("修行追回")
            assert "总费用6000" in delivered.call_args.kwargs["fallback_msg"]
            await dispatch("取消修行追回")
            assert "已取消" in delivered.call_args.args[2]
            await dispatch("修行追回")
            await dispatch("确认修行追回")
            assert "已完成" in delivered.call_args.args[2]
            with DatabaseUnitOfWork(runtime.database.path("game_db"), read_only=True) as unit:
                assert unit.query_one("SELECT stone FROM user_xiuxian")["stone"] == after_claim + 12000
                assert unit.query_one("SELECT state FROM daily_recovery_operations")["state"] == "completed"
                recovery_operation = unit.query_one("SELECT operation_id FROM daily_recovery_operations")["operation_id"]
            assert recovery_operation == f"daily:confirm:{bot.adapter.get_name()}:{bot.self_id}:u:{seen_events[5].message_id if transport == 'onebot' else seen_events[5].id}"
            assert delivered.call_args.args[1] is seen_events[5]
            await dispatch("修行领取记录")
            assert "追回 · 已完成" in delivered.call_args.args[2]
            await dispatch("修行帮助")
            assert "修行帮助 总览" in delivered.call_args.kwargs["fallback_msg"]
            routing.rebuild_on_compat_index()
            assert apply_disable_targets("修行领取", disabled=True) == (["修行领取"], [])
            before = delivered.await_count
            await dispatch("修行领取")
            assert delivered.await_count == before
            assert apply_disable_targets("修行领取", disabled=False) == (["修行领取"], [])
            before = checked.call_count
            await dispatch("今日修行 活动 0")
            assert "页码" in delivered.call_args.args[2] and checked.call_count == before
            assert "修行帮助" in known_commands()
            assert command_category("xiuxian_daily", "今日修行")[0] == "activity"
            if transport == "qq_full":
                before = delivered.await_count
                await dispatch("<@other-user> 修行领取")
                assert delivered.await_count == before
            runtime.settings = runtime.config_service.update({"daily_relief_enabled": False})
            await dispatch("修行领取")
            assert "暂未开放" in delivered.call_args.args[2]
            with DatabaseUnitOfWork(runtime.database.path("game_db"), read_only=True) as unit:
                assert unit.query_one("SELECT COUNT(*) AS n FROM daily_claim_batches")["n"] == 1
    asyncio.run(journey())


@pytest.mark.parametrize("reference", ("parent", "legacy_normal"))
def test_cleanup_protects_active_claim_and_old_normal_reservation(recovery, reference):
    context = recovery
    app = player(context)
    if reference == "parent":
        app.claims.repository.create(context.actor, "active", "all", (), context.epoch[0])
        with DatabaseUnitOfWork(context.game, immediate=True) as unit:
            unit.execute("UPDATE daily_claim_batches SET status='retryable'")
    else:
        with DatabaseUnitOfWork(context.player, immediate=True) as unit:
            unit.execute("INSERT INTO task_reward_claim_reservations(user_id,cycle,period,task_key,operation_id) "
                         "VALUES('u','daily','2026-12-08','daily_work','old-normal')")
    maintenance = DailyMaintenance(app.claims, context.app, clock=lambda: context.clock.now() + timedelta(days=10))
    assert maintenance.cleanup() == (0 if reference == "parent" else 2)


def test_cleanup_caps_each_batch_and_only_removes_unbound_expired_previews(recovery):
    context = recovery
    app = player(context)
    preview = context.app.preview(context.actor)
    with DatabaseUnitOfWork(context.player, immediate=True) as unit:
        for index in range(210):
            unit.execute("INSERT INTO daily_task_history SELECT ?,period,task_key,rule_version,snapshot_revision,"
                         "eligibility,eligibility_checked_at,eligibility_reason,eligibility_subject,target,progress,claimed,"
                         "normal_reward_json,recovery_rule_json,last_event_at FROM daily_task_history WHERE user_id='u' AND task_key='daily_work'",
                         (f"expired-{index}",))
    maintenance = DailyMaintenance(app.claims, context.app, clock=lambda: context.clock.now() + timedelta(days=10))
    assert maintenance.cleanup() == 200
    assert maintenance.cleanup() == 14
    with DatabaseUnitOfWork(context.game, read_only=True) as unit:
        assert unit.query_one("SELECT token FROM daily_recovery_previews WHERE token=?", (preview.token,)) is None


def test_recovery_job_stops_at_shared_time_deadline():
    ticks = iter((0, 0, 11, 11))
    claims = SimpleNamespace(repository=SimpleNamespace(pending=Mock(return_value=[(None, 'one', 'all')])), resume=Mock())
    recovery = SimpleNamespace(recover=Mock())
    maintenance = DailyMaintenance(claims, recovery, clock=lambda: datetime.now(timezone.utc), monotonic=lambda: next(ticks))
    assert maintenance.recover() == 0
    claims.resume.assert_not_called()
    recovery.recover.assert_not_called()


def test_daily_jobs_are_real_apscheduler_intervals_and_can_rebind():
    from apscheduler.schedulers.asyncio import AsyncIOScheduler
    scheduler = AsyncIOScheduler()
    bridge = DeferredScheduler(scheduler)
    bridge.activate()
    maintenance = SimpleNamespace(recover=Mock(return_value=1), cleanup=Mock(return_value=2))
    register_daily_jobs(bridge, maintenance)
    assert {job.id for job in scheduler.get_jobs()} == {"daily.recover", "daily.cleanup"}
    for job_id, seconds in (("daily.recover", 30), ("daily.cleanup", 300)):
        job = scheduler.get_job(job_id)
        assert job.trigger.interval.total_seconds() == seconds and job.max_instances == 1 and job.coalesce
        assert asyncio.run(job.func()) == (1 if seconds == 30 else 2)
        bridge.remove_job(job_id)
    register_daily_jobs(bridge, maintenance)
    assert len(scheduler.get_jobs()) == 2
    scheduler.remove_all_jobs()


def test_daily_panel_fields_and_save_use_real_authenticated_routes(runtime, tmp_path, monkeypatch):
    from nonebot_plugin_xiuxian_2.adapters.web import server
    from nonebot_plugin_xiuxian_2.adapters.web import core, config as routes
    from nonebot_plugin_xiuxian_2.features.plugin_config.application import PluginConfigApplication
    panel = PluginConfigApplication(config_factory=lambda: SimpleNamespace(bot_uin=10), config_file=tmp_path / "main.py",
                                    writer=Mock(return_value=(True, "配置保存成功")), runtime_context=runtime)
    monkeypatch.setattr(routes, "plugin_config_application", panel)
    monkeypatch.setattr(core, "ADMIN_IDS", {"daily-admin"})
    monkeypatch.setitem(core.app.config, "TESTING", True)
    monkeypatch.setitem(core.app.config, "SECRET_KEY", "daily-panel-test")
    client = core.app.test_client()
    assert client.get("/config").status_code == 302
    with client.session_transaction() as session:
        session["admin_id"] = "daily-admin"
        session["_csrf_token"] = "daily-csrf"
    page = client.get("/config")
    assert page.status_code == 200 and 'name="daily_recovery_enabled"' in page.get_data(as_text=True)
    assert client.post("/save_config", json={"daily_recovery_enabled": True}).status_code == 403
    rejected = client.post("/save_config", json={"daily_recovery_rate_bp": 10001}, headers={"X-CSRF-Token": "daily-csrf"})
    assert rejected.get_json()["success"] is False
    saved = client.post("/save_config", json={"daily_recovery_enabled": True}, headers={"X-CSRF-Token": "daily-csrf"})
    assert saved.get_json()["success"] is True and runtime.services["daily_recovery"].enabled()
