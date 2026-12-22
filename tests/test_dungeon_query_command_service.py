import asyncio
from dataclasses import replace
from datetime import datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

import pytest
import nonebot

nonebot.init()

from nonebot_plugin_xiuxian_2.core.errors import DomainError
from nonebot_plugin_xiuxian_2.core.ports import CommandContext
from nonebot_plugin_xiuxian_2.features.dungeon.query_command_service import (
    DUNGEON_SHOP, STATUS_REJECTIONS, DungeonQueryCommandService, __dungeon_help__, __team_help__, reply,
)
from tests.test_dungeon_explore_history import HistoryFixture


def context(**changes):
    return replace(CommandContext("fake", "group", user_id="profile", group_id="group", account_id="account",
                                  message_id="message-real", reply_to_message_id="reference-real"), **changes)


@pytest.mark.parametrize("action,phrase", (("team_help", __team_help__), ("dungeon_help", __dungeon_help__),
                                           ("shop", "【副本商店】")))
def test_public_queries_need_neither_profile_nor_database(action, phrase):
    value = DungeonQueryCommandService().execute(context(user_id=None, message_id=None), action)
    assert phrase in "\n".join(value.content.lines)
    assert not value.content.reason and len(value.content.buttons) == 3


@pytest.mark.parametrize("phase,label", (("not_started", "未开始"), ("exploring", "探索中"),
                                        ("completed", "已完成"), ("exited", "已退出"), ("invalid", "未知")))
@pytest.mark.parametrize("total,current,percent", ((5, 2, "40.0%"), (0, 0, "0.0%")))
def test_status_preserves_phases_progress_and_resolved_identity(phase, label, total, current, percent):
    manager = Mock()
    manager.get_player_status.return_value = {"dungeon_name": "Trial", "dungeon_status": phase,
                                              "current_layer": current, "total_layers": total}
    value = DungeonQueryCommandService(manager=manager).execute(context(message_id=None), "status")
    assert value.content.lines == (f"【副本信息】\n副本：Trial\n状态：{label}\n层数：{current}/{total}层\n进度：{percent}",)
    manager.get_player_status.assert_called_once_with("profile")


@pytest.mark.parametrize("code", STATUS_REJECTIONS)
def test_status_known_rejection_retains_reason_and_subject_without_details(code):
    manager = Mock()
    manager.get_player_status.side_effect = DomainError(code, "SQL fixture secret", {"subject": "profile"})
    value = DungeonQueryCommandService(manager=manager).execute(context(), "status")
    assert (value.content.reason, value.content.subject) == (code, "profile")
    assert "本次初始化已撤销" in value.content.plain and "SQL fixture secret" not in value.content.plain
    assert not value.content.buttons


@pytest.mark.parametrize("error", (RuntimeError("fixture"), DomainError("unknown", "fixture", {"subject": "profile"})))
def test_unknown_failures_are_not_relabelled_or_swallowed(error):
    manager = Mock()
    manager.get_player_status.side_effect = error
    with pytest.raises(type(error)) as caught:
        DungeonQueryCommandService(manager=manager).execute(context(), "status")
    assert caught.value is error


@pytest.mark.parametrize("action", ("team", "status", "history"))
def test_missing_player_does_not_invoke_dependencies(action):
    dependency = Mock()
    value = DungeonQueryCommandService(manager=dependency, team=dependency, history=dependency).execute(context(user_id=None), action)
    assert (value.content.reason, value.content.subject) == ("user_missing", "actor")
    assert dependency.mock_calls == []


def test_history_reads_actual_receipts_without_rewriting_them(tmp_path):
    fixture = HistoryFixture(tmp_path)
    fixture.add("historical", "profile", updated_at="2026-01-09 12:00:00", message="legacy outcome")
    from nonebot_plugin_xiuxian_2.features.dungeon.explore_history import DungeonExploreHistoryApplication

    before = fixture.database.read_bytes()
    service = DungeonQueryCommandService(history=DungeonExploreHistoryApplication(
        fixture.database, clock=SimpleNamespace(now=lambda: datetime(2026, 1, 10, 12)),
    ))
    first = service.execute(context(message_id=None), "history")
    assert "legacy outcome" in first.content.plain and not first.content.buttons
    assert service.execute(context(message_id="another-real-message"), "history") == first
    assert fixture.database.read_bytes() == before


@pytest.mark.parametrize("invite,phrase,button", (
    (None, "你不在任何队伍中", "创建队伍"),
    (SimpleNamespace(team_id="team", inviter_id="leader", group_id="invite-group", expires_at=160), "邀请人：未知用户(leader)", "同意组队"),
    (SimpleNamespace(team_id="team", inviter_id="leader", group_id="invite-group", expires_at=100), "已过期", "同意组队"),
))
def test_invite_display_uses_injected_time_and_never_consumes_or_expires(invite, phrase, button):
    team = Mock()
    team.team_id_for_user.return_value = None
    team.pending_invite.return_value = invite
    team.team_info.return_value = None
    value = DungeonQueryCommandService(team=team, timestamp=lambda: 100, profile_lookup=lambda uid: None).execute(context(), "team")
    assert phrase in value.content.plain and value.content.buttons[0] == (button, button)
    team.pending_invite.assert_called_once_with("profile", 100)
    assert {call[0] for call in team.mock_calls} <= {"team_id_for_user", "pending_invite", "team_info"}


def test_query_shop_uses_the_same_catalog_as_effectful_purchase():
    from nonebot_plugin_xiuxian_2.features.dungeon.presentation import dungeon_commands as legacy

    assert legacy.DUNGEON_SHOP is DUNGEON_SHOP
    with patch.dict(DUNGEON_SHOP, {}, clear=True):
        value = DungeonQueryCommandService().execute(context(), "shop")
        assert value.content.lines == ("【副本商店】\n使用：副本兑换 物品ID 数量",)


@pytest.mark.parametrize("action,handler", (("info", "handle_dungeon_info"), ("shop", "handle_dungeon_shop"),
    ("team_help", "help_team_cmd_"), ("dungeon_help", "help_dungeon_cmd_"), ("team", "view_team_handler"),
    ("status", "handle_dungeon_status"), ("history", "dungeon_explore_history_")))
def test_adapter_passes_real_ids_and_fake_host_reply_without_text_rewriting(action, handler):
    from nonebot.exception import FinishedException
    from nonebot_plugin_xiuxian_2.adapters.nonebot import dungeon_queries as adapter

    event = SimpleNamespace(message_id="message-real", message_reference={"message_id": "reference-real"},
                            group_id="group", get_user_id=lambda: "event-user")
    bot = SimpleNamespace(self_id="account", adapter=SimpleNamespace(get_name=lambda: "fake"))
    service = Mock()
    service.execute.return_value = reply("body\nunchanged", (("label", "command"),))
    sent = AsyncMock(return_value={"message_id": "delivery-real"})
    with (patch.object(adapter, "query_service", return_value=service),
          patch.object(adapter, "assign_bot", AsyncMock(return_value=(bot, "group"))),
          patch.object(adapter, "check_user", return_value=(True, {"user_id": "profile"}, "")) as check,
          patch.object(adapter, "handle_send", sent), patch.object(adapter, "send_help_message", sent)):
        with pytest.raises(FinishedException):
            asyncio.run(getattr(adapter, handler)(bot, event))
    request, actual = service.execute.call_args.args
    assert (request.message_id, request.reply_to_message_id, request.account_id, actual) == (
        "message-real", "reference-real", "account", action,
    )
    assert request.user_id == ("profile" if action in {"team", "status", "history"} else "event-user")
    assert check.call_count == int(action in {"team", "status", "history"})
    if action in {"team", "status", "history"}:
        check.assert_called_once_with(event)
    assert sent.await_args.args == (bot, event, "body\nunchanged")
    assert sent.await_args.kwargs == ({"k1": "label", "v1": "command"} if action.endswith("help") else
                                     {"md_type": "team" if action == "team" else "副本", "k1": "label", "v1": "command"})


@pytest.mark.parametrize("handler", ("handle_dungeon_info", "handle_dungeon_shop", "help_team_cmd_",
                                   "help_dungeon_cmd_", "view_team_handler", "handle_dungeon_status", "dungeon_explore_history_"))
def test_adapter_unknown_failures_reply_with_logged_locator_and_do_not_claim_rollback(handler):
    from nonebot_plugin_xiuxian_2.adapters.nonebot import dungeon_queries as adapter, message_helpers

    event = SimpleNamespace(get_user_id=lambda: "profile")
    bot = SimpleNamespace(adapter=SimpleNamespace(get_name=lambda: "fake"))
    sent = AsyncMock()
    with (patch.object(adapter, "assign_bot", AsyncMock(side_effect=RuntimeError("fixture SQL secret"))),
          patch.object(message_helpers, "handle_send", sent)):
        asyncio.run(getattr(adapter, handler)(bot, event))
    text = sent.await_args.args[2]
    assert "定位号：" in text and "内部异常" in text and "fixture SQL secret" not in text
    assert "已回滚" not in text and "未消耗" not in text


@pytest.mark.parametrize("error_name", ("FinishedException", "SkippedException"))
def test_adapter_does_not_swallow_nonebot_flow_exceptions(error_name):
    from nonebot import exception
    from nonebot_plugin_xiuxian_2.adapters.nonebot import dungeon_queries as adapter

    error = getattr(exception, error_name)()
    with patch.object(adapter, "assign_bot", AsyncMock(side_effect=error)):
        with pytest.raises(type(error)) as caught:
            asyncio.run(adapter.handle_dungeon_info(object(), object()))
    assert caught.value is error


@pytest.mark.parametrize("handler", ("view_team_handler", "handle_dungeon_status", "dungeon_explore_history_"))
def test_adapter_rejects_missing_profile_before_binding_any_query(handler):
    from nonebot.exception import FinishedException
    from nonebot_plugin_xiuxian_2.adapters.nonebot import dungeon_queries as adapter

    bot, event = object(), object()
    sent = AsyncMock()
    with (patch.object(adapter, "assign_bot", AsyncMock(return_value=(bot, "group"))),
          patch.object(adapter, "check_user", return_value=(False, None, "existing rejection")),
          patch.object(adapter, "query_service", side_effect=AssertionError("must not bind")) as factory,
          patch.object(adapter, "handle_send", sent)):
        with pytest.raises(FinishedException):
            asyncio.run(getattr(adapter, handler)(bot, event))
    sent.assert_awaited_once_with(bot, event, "existing rejection", md_type="我要修仙")
    factory.assert_not_called()


@pytest.mark.parametrize("fields,message_id", (
    ({"id": "message-real"}, "message-real"),
    ({}, None),
))
def test_adapter_does_not_substitute_event_or_reference_for_message_id(fields, message_id):
    from nonebot_plugin_xiuxian_2.adapters.nonebot import dungeon_queries as adapter

    event = SimpleNamespace(event_id="event-real", message_reference={"message_id": "reference-real"}, **fields)
    bot = SimpleNamespace(self_id="account", adapter=SimpleNamespace(get_name=lambda: "fake"))

    request = adapter._context(bot, event)

    assert request.message_id == message_id
    assert request.event_id == "event-real"
    assert request.reply_to_message_id == "reference-real"


def test_adapter_send_returns_unmodified_real_delivery_ids():
    from nonebot_plugin_xiuxian_2.adapters.nonebot import dungeon_queries as adapter

    delivered = {"message_id": "delivery-real", "reference_id": "reference-real"}
    with patch.object(adapter, "handle_send", AsyncMock(return_value=delivered)):
        assert asyncio.run(adapter.send(object(), object(), reply("body"), "info")) is delivered


@pytest.mark.parametrize("matcher_name,command", (
    ("view_team_cmd", "查看队伍"), ("help_team_cmd", "队伍帮助"), ("help_dungeon_cmd", "副本帮助"),
    ("dungeon_info", "副本信息"), ("dungeon_shop", "副本商店"),
    ("dungeon_status", "我的副本状态"), ("dungeon_explore_history", "我的副本记录"),
))
def test_migrated_matchers_still_obey_shared_command_control_and_blackhouse(matcher_name, command):
    from nonebot_plugin_xiuxian_2.adapters.nonebot import dungeon_queries as adapter, matchers as routing

    matcher = getattr(adapter, matcher_name)
    assert matcher in routing._MATCHER_ROUTES
    assert not routing._matcher_exempt_command_disable(matcher)
    with patch.object(routing, "is_command_disabled", side_effect=lambda name: name == command):
        assert routing._filter_disabled_matchers([matcher], {matcher}, (command,), command) == []
    with patch.object(routing, "is_command_disabled", return_value=False):
        assert routing._filter_disabled_matchers([matcher], {matcher}, (command,), command) == [matcher]
    event = SimpleNamespace(get_user_id=lambda: "profile")
    with (patch.object(routing, "prime_user_blackhouse_status", return_value=True),
          patch.object(routing, "is_users_blackhoused", return_value=True)):
        assert routing._filter_blackhoused_matchers([matcher], event) == []
    with patch.object(routing, "prime_user_blackhouse_status", return_value=False):
        assert routing._filter_blackhoused_matchers([matcher], event) == [matcher]


@pytest.fixture
def real_manager(tmp_path):
    from nonebot_plugin_xiuxian_2.features.dungeon.migrations import apply_dungeon_explore_player_schema
    from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork
    from tests.test_dungeon_reset_clock_boundary import Clock, manager

    database = tmp_path / "player.db"
    with DatabaseUnitOfWork(database) as uow:
        apply_dungeon_explore_player_schema(uow)
        uow.execute("CREATE TABLE side_effect(value TEXT)")
    instance = manager(database, Clock(datetime(2026, 12, 12, 12)))
    return database, instance


def projection(database):
    from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork

    with DatabaseUnitOfWork(database, read_only=True) as uow:
        return {table: uow.query_all("SELECT * FROM " + table) for table in (
            "player_dungeon_status", "dungeon_reset_operations", "dungeon_global_state", "side_effect",
        )}


@pytest.mark.parametrize("body,reason", (
    ("SELECT RAISE(IGNORE)", "dungeon_status_initialization_write_rejected"),
    ("UPDATE player_dungeon_status SET current_layer=99 WHERE user_id=NEW.user_id", "dungeon_status_initialization_projection_mismatch"),
))
def test_fake_host_status_actual_transaction_rolls_back_then_recovers(real_manager, body, reason):
    from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork

    database, manager = real_manager
    service = DungeonQueryCommandService(manager=manager)
    service.execute(context(user_id=None), "info")
    before = projection(database)
    timing = "BEFORE" if "RAISE" in body else "AFTER"
    with DatabaseUnitOfWork(database) as uow:
        uow.execute(f"CREATE TRIGGER status_fault {timing} INSERT ON player_dungeon_status BEGIN "
                    f"INSERT INTO side_effect VALUES('touched'); {body}; END")
    failed = service.execute(context(), "status")
    assert (failed.content.reason, failed.content.subject) == (reason, "profile")
    assert projection(database) == before
    with DatabaseUnitOfWork(database) as uow:
        uow.execute("DROP TRIGGER status_fault")
    result = service.execute(context(), "status")
    assert "状态：未开始" in result.content.plain
    committed = projection(database)
    assert service.execute(context(message_id=None), "status") == result
    assert projection(database) == committed


def test_fake_host_info_initializes_once_and_failed_delivery_keeps_status_committed(real_manager):
    database, manager = real_manager
    service = DungeonQueryCommandService(manager=manager)
    first = service.execute(context(user_id=None), "info")
    assert "副本日期：2026-12-12" in first.content.plain
    initialized = projection(database)
    assert len(initialized["dungeon_reset_operations"]) == 1
    assert service.execute(context(message_id=None), "info") == first
    assert projection(database) == initialized
    status = service.execute(context(), "status")
    delivery = AsyncMock(side_effect=RuntimeError("fake host delivery failure"))
    with pytest.raises(RuntimeError):
        asyncio.run(delivery(context(), status))
    committed = projection(database)
    assert len(committed["player_dungeon_status"]) == 1
    assert service.execute(context(), "status") == status and projection(database) == committed
