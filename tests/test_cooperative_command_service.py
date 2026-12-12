import asyncio
import sqlite3
from dataclasses import replace
from datetime import timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, call, patch

import pytest

from nonebot_plugin_xiuxian_2.core.errors import DomainError, OperationConflictError
from nonebot_plugin_xiuxian_2.core.messaging import TextReply
from nonebot_plugin_xiuxian_2.core.ports.contracts import CommandContext
from nonebot_plugin_xiuxian_2.core.result import INTENT_MARKDOWN, ReplyPlan
from nonebot_plugin_xiuxian_2.features.dungeon import cooperative_command_service as module
from nonebot_plugin_xiuxian_2.features.dungeon.cooperative_binding import configure_cooperative_application
from nonebot_plugin_xiuxian_2.features.dungeon.cooperative_command_service import CooperativeCommandService, cooperative_help, parse
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork
from tests.test_cooperative_trial import commands, entered, next_stage, prepared, rows, trial, view


def context(**changes):
    return replace(CommandContext("test", "group", user_id="a", group_id="group", account_id="bot",
                                  message_id="real-message", reply_to_message_id="real-reference"), **changes)


def execute(application, text="", *, request=None, withdraw=False):
    return asyncio.run(CooperativeCommandService(application).execute(request or context(), parse(text, withdraw)))


@pytest.mark.parametrize("text,withdraw,action,options", (
    ("", False, "status", {}),
    ("发起", False, "prepare", {}),
    ("准备", False, "ready", {}),
    ("取消准备", False, "unready", {}),
    ("入场", False, "enter", {}),
    ("职责 破阵", False, "role", {"value": "破阵"}),
    ("选择 猛攻", False, "vote", {"value": "猛攻"}),
    ("战报", False, "report", {"stage": None, "page": 1}),
    ("战报 3 999", False, "report", {"stage": 3, "page": 999}),
    ("", True, "withdraw_preview", {}),
    ("确认", True, "withdraw", {}),
))
def test_parser_preserves_current_actions_and_page_limits(text, withdraw, action, options):
    command = parse(text, withdraw)
    assert (command.action, dict(command.options)) == (action, options)


@pytest.mark.parametrize("text,withdraw", (
    ("战报 0", False), ("战报 1 1000", False), ("战报 1 1 1", False),
    ("准备 extra", False), ("选择", False), ("职责 破阵 extra", False),
    ("确认 extra", True), ("发起", True), ("入场 凭证 bad 1 1", False),
    ("准备 凭证 " + "a" * 32 + " 1000000000 1", False),
    ("战报 凭证 " + "a" * 32 + " 1 1", False),
))
def test_parser_rejects_invalid_arguments_with_original_reason(text, withdraw):
    with pytest.raises(DomainError) as rejected:
        parse(text, withdraw)
    assert rejected.value.details == {"reason": "arguments_invalid", "subject": ""}


def test_tokens_remain_immutable_and_available_to_the_application(trial):
    trial_id = prepared(trial)
    current = view(trial)
    command = parse(f"入场 凭证 {trial_id} {current['version']} 0")
    with pytest.raises(TypeError):
        command.options["version"] = -1
    service = CooperativeCommandService(trial.app)
    result = asyncio.run(service.execute(context(), command))
    assert "共议破关" in result.content.plain
    assert "凭证" not in result.content.plain
    assert any("凭证" in command for _, command in result.content.links)
    assert command.options["stage"] == 0
    repeated = asyncio.run(service.execute(context(), command))
    assert "共议破关" in repeated.content.plain
    assert len(rows(trial, "cooperative_daily_entries")) == 3
    assert rows(trial, "cooperative_operations")[-1]["operation_id"] == "cooperative:test:bot:a:real-message"
    stale = execute(trial.app, f"选择 猛攻 凭证 {trial_id} {current['version']} 0",
                    request=context(message_id="new-real-message"))
    assert stale.content.reason == "version_changed"


@pytest.mark.parametrize("changes,reason,subject", (
    ({"user_id": None}, "user_missing", "actor"),
    ({"account_id": None}, "request_missing", "account"),
    ({"message_id": None, "event_id": "event-not-message"}, "request_missing", ""),
))
def test_missing_identity_does_not_call_the_application_or_use_reference_id(changes, reason, subject):
    application = SimpleNamespace(mutate=Mock(), status=Mock())
    result = execute(application, "发起", request=context(**changes))
    assert (result.content.reason, result.content.subject) == (reason, subject)
    application.mutate.assert_not_called()
    application.status.assert_not_called()


@pytest.mark.parametrize("scene,group_id,expected", (
    ("group", "group", "group:group"), ("private", None, "private"),
    ("channel_group", "guild", "private"), ("channel_private", None, "private"),
))
def test_normalized_scene_keeps_legacy_private_channel_access(scene, group_id, expected):
    application = SimpleNamespace(status=Mock(return_value={"status": "entry", "enabled": False,
                                                          "rules": {"entry": 10000, "reward": 3000000}}))
    result = execute(application, request=context(scene=scene, group_id=group_id, message_id=None))
    actor, actual_scene = application.status.call_args.args
    assert (actor.namespace, actor.user_id, actual_scene) == ("test:bot", "a", expected)
    assert isinstance(result, ReplyPlan) and result.intent == INTENT_MARKDOWN


def test_report_page_is_rendering_only_and_reusable_without_a_message_id():
    application = SimpleNamespace(report=Mock(return_value={
        "stage": 2, "decision": "绕行", "result": {"report": [f"line-{i}" for i in range(20)], "winner": 0},
    }))
    command = parse("战报 2 2")
    service = CooperativeCommandService(application)
    for _ in range(2):
        result = asyncio.run(service.execute(context(message_id=None), command))
        assert "第2页" in result.content.plain and "line-8\n" in result.content.plain
        assert "line-0\n" not in result.content.plain
    assert application.report.call_args.kwargs == {"stage": 2}
    assert command.options == {"stage": 2, "page": 2}


def test_withdrawal_preview_is_read_only_even_when_expired(trial):
    missing = execute(trial.app, withdraw=True)
    assert missing.content.reason == "trial_missing"
    prepared(trial)
    trial.now += timedelta(minutes=11)
    before = rows(trial, "cooperative_operations")
    trial.app.advance = Mock(side_effect=AssertionError("preview does not advance"))
    result = execute(trial.app, withdraw=True, request=context(message_id=None))
    assert "辞别同行" in result.content.plain and "凭证" not in result.content.plain
    assert "凭证" in result.content.buttons[0][1]
    assert rows(trial, "cooperative_operations") == before
    trial.app.advance.assert_not_called()


def test_expired_status_drives_battle_then_settlement_in_the_same_order():
    application = Mock()
    application.now.return_value = 100
    application.status.side_effect = [
        {"status": "battling", "deadline": 100, "trial_id": "trial-real"},
        {"status": "settling", "trial_id": "trial-real"},
        {"status": "cleared", "trial_id": "trial-real"},
    ]
    with patch.object(module, "status_message", side_effect=lambda view, uid: TextReply((view["status"],))):
        result = execute(application)
    actor = application.status.call_args.args[0]
    assert application.mock_calls == [
        call.status(actor, "group:group"), call.now(), call.advance("trial-real"),
        call.status(actor, "group:group", "trial-real"), call.advance("trial-real"),
        call.status(actor, "group:group", "trial-real"),
    ]
    assert result.content.plain == "cleared"


@pytest.mark.parametrize("state,deadline", (("voting", 101), ("cleared", 0), ("preparing", None)))
def test_status_does_not_advance_nonexpired_or_terminal_views(state, deadline):
    current = {"status": state, "trial_id": "trial-real"}
    if deadline is not None:
        current["deadline"] = deadline
    application = SimpleNamespace(status=Mock(return_value=current), now=lambda: 100, advance=Mock())
    with patch.object(module, "status_message", return_value=TextReply((state,))):
        assert execute(application).content.plain == state
    application.advance.assert_not_called()


def test_rejection_reason_subject_and_unknown_failure_cross_the_boundary():
    application = SimpleNamespace(status=Mock(side_effect=DomainError(
        "conflict", "fixture", {"reason": "not_member", "subject": "member-b"},
    )))
    result = execute(application)
    assert (result.content.reason, result.content.subject) == ("not_member", "member-b")
    assert "相关道友：member-b" in result.content.plain
    application.status.side_effect = OperationConflictError("real-operation", "prepare")
    assert execute(application).content.reason == "operation_conflict"
    application.status.side_effect = RuntimeError("private fixture details")
    with pytest.raises(RuntimeError, match="private fixture details"):
        execute(application)
    assert cooperative_help("extra").content.reason == "arguments_invalid"
    assert "三职同心" in cooperative_help("").content.plain


def test_fake_host_real_trial_journey_keeps_exact_receipts_and_money(trial):
    counter = 0
    def run(text, uid="a", message_id=None):
        nonlocal counter
        counter += 1
        return execute(trial.app, text, request=context(user_id=uid, message_id=message_id or f"message-{counter}"))
    assert "道友集结" in run("发起").content.plain
    for uid, role in zip("abc", ("破阵", "护持", "辅灵")):
        run(f"职责 {role}", uid)
        run("准备", uid)
    assert "共议破关" in run("入场", message_id="entry-message").content.plain
    assert "共议破关" in run("入场", message_id="entry-message").content.plain
    assert run("选择 猛攻", message_id="entry-message").content.reason == "operation_conflict"
    for choice in ("稳守", "绕行", "持久"):
        for uid in "abc":
            result = run(f"选择 {choice}", uid)
            assert not result.content.reason
    assert "已到账" in result.content.plain
    assert len(rows(trial, "cooperative_daily_entries")) == 3
    assert len(rows(trial, "cooperative_settlements")) == 1
    assert [row["stone"] for row in rows(trial, "user_xiuxian")[:3]] == [3090000] * 3
    receipt = next(row for row in rows(trial, "cooperative_operations") if row["operation_id"].endswith(":entry-message"))
    assert receipt["operation_id"] == "cooperative:test:bot:a:entry-message"


@pytest.mark.parametrize("failure", ("insufficient", "ignore", "abort"))
def test_service_second_member_rejection_rolls_back_whole_entry(trial, failure):
    prepared(trial)
    with DatabaseUnitOfWork(trial.database) as uow:
        if failure == "insufficient":
            uow.execute("UPDATE user_xiuxian SET stone=0 WHERE user_id='b'")
        else:
            rejection = "RAISE(IGNORE)" if failure == "ignore" else "RAISE(ABORT,'fixture rejection')"
            uow.execute("CREATE TRIGGER reject_money BEFORE UPDATE OF stone ON user_xiuxian "
                        f"WHEN OLD.user_id='b' BEGIN SELECT {rejection}; END")
    before = rows(trial, "user_xiuxian")
    receipts = rows(trial, "cooperative_operations")
    if failure == "abort":
        with pytest.raises(sqlite3.IntegrityError, match="fixture rejection"):
            execute(trial.app, "入场")
    else:
        result = execute(trial.app, "入场")
        assert (result.content.reason, result.content.subject) == (
            "stone_insufficient" if failure == "insufficient" else "stone_write_rejected", "b",
        )
    assert rows(trial, "user_xiuxian") == before
    assert rows(trial, "cooperative_operations") == receipts
    assert rows(trial, "cooperative_daily_entries") == []
    assert view(trial)["status"] == "ready"


def test_service_status_settlement_failure_retries_only_frozen_money(trial):
    entered(trial)
    for _ in range(3):
        next_stage(trial)
    trial.app.battle = Mock(side_effect=AssertionError("battle must not replay"))
    with DatabaseUnitOfWork(trial.database) as uow:
        uow.execute("CREATE TRIGGER reject_reward BEFORE UPDATE OF stone ON user_xiuxian "
                    "WHEN OLD.user_id='b' BEGIN SELECT RAISE(IGNORE); END")
    before = rows(trial, "user_xiuxian")
    result = execute(trial.app)
    assert (result.content.reason, result.content.subject) == ("stone_write_rejected", "b")
    assert rows(trial, "user_xiuxian") == before
    assert view(trial)["status"] == "settling"
    with DatabaseUnitOfWork(trial.database) as uow:
        uow.execute("DROP TRIGGER reject_reward")
    trial.enabled = False
    assert "已到账" in execute(trial.app).content.plain
    assert len(rows(trial, "cooperative_settlements")) == 1
    trial.app.battle.assert_not_called()


@pytest.mark.parametrize("mode", ("ignore", "rewrite", "abort"))
def test_entry_receipt_failure_rolls_back_assets_and_recovers_same_request(trial, mode):
    prepared(trial)
    with DatabaseUnitOfWork(trial.database) as uow:
        if mode == "rewrite":
            trigger = "AFTER INSERT ON cooperative_operations BEGIN UPDATE cooperative_operations " \
                      "SET result_json='{}' WHERE operation_id=NEW.operation_id; END"
        else:
            rejection = "RAISE(IGNORE)" if mode == "ignore" else "RAISE(ABORT,'fixture receipt failure')"
            trigger = f"BEFORE INSERT ON cooperative_operations BEGIN SELECT {rejection}; END"
        uow.execute("CREATE TRIGGER reject_receipt " + trigger)
    before = rows(trial, "user_xiuxian")
    receipts = rows(trial, "cooperative_operations")
    if mode == "abort":
        with pytest.raises(sqlite3.IntegrityError, match="fixture receipt failure"):
            execute(trial.app, "入场")
    else:
        result = execute(trial.app, "入场")
        assert result.content.reason == ("cooperative_write_rejected" if mode == "ignore" else "cooperative_receipt_mismatch")
        assert result.content.subject == ("trial" if mode == "ignore" else "cooperative:test:bot:a:real-message")
    assert rows(trial, "user_xiuxian") == before
    assert rows(trial, "cooperative_operations") == receipts
    assert rows(trial, "cooperative_daily_entries") == []
    assert view(trial)["status"] == "ready"
    with DatabaseUnitOfWork(trial.database) as uow:
        uow.execute("DROP TRIGGER reject_receipt")
    assert "共议破关" in execute(trial.app, "入场").content.plain
    assert "共议破关" in execute(trial.app, "入场").content.plain
    assert len(rows(trial, "cooperative_daily_entries")) == 3


def test_adapter_send_failure_propagates_and_same_real_message_replays_commit(trial, commands):
    from nonebot.adapters.onebot.v11 import Message

    adapter, _ = commands
    bot = SimpleNamespace(adapter=SimpleNamespace(get_name=lambda: "test"), self_id="bot")
    event = SimpleNamespace(group_id="group", user_id="original-actor", message_id="entry-message",
                            event_id="not-the-message", reference_id="reference-real")
    prepared(trial)
    configure_cooperative_application(trial.app)
    with patch.object(adapter, "assign_bot", AsyncMock(return_value=(bot, event))), \
         patch.object(adapter, "check_user", return_value=(True, {"user_id": "a"}, "")), \
         patch.object(adapter, "handle_send", AsyncMock(side_effect=RuntimeError("delivery failed"))) as failed_send:
        with pytest.raises(RuntimeError, match="delivery failed"):
            asyncio.run(adapter.execute(bot, event, Message("入场")))
    assert failed_send.await_count == 1
    assert len(rows(trial, "cooperative_daily_entries")) == 3
    before = rows(trial, "user_xiuxian")
    sent = AsyncMock(return_value=SimpleNamespace(message_id="sent-real", reference_id="sent-reference"))
    with patch.object(adapter, "assign_bot", AsyncMock(return_value=(bot, event))), \
         patch.object(adapter, "check_user", return_value=(True, {"user_id": "a"}, "")), \
         patch.object(adapter, "handle_send", sent):
        asyncio.run(adapter.execute(bot, event, Message("入场")))
    assert "共议破关" in sent.call_args.kwargs["fallback_msg"]
    assert rows(trial, "user_xiuxian") == before
    assert len(rows(trial, "cooperative_daily_entries")) == 3
    normalized = adapter._command_context(event, bot, "a")
    assert (normalized.user_id, normalized.message_id, normalized.reply_to_message_id) == ("a", "entry-message", "reference-real")


def test_adapter_refuses_event_only_id_and_preserves_profile_read_rejection(trial, commands):
    from nonebot.adapters.onebot.v11 import Message

    adapter, _ = commands
    bot = SimpleNamespace(adapter=SimpleNamespace(get_name=lambda: "test"), self_id="bot")
    event = SimpleNamespace(group_id="group", user_id="original", event_id="event-not-message",
                            reference_id="reference-not-request")
    configure_cooperative_application(trial.app)
    with patch.object(adapter, "assign_bot", AsyncMock(return_value=(bot, event))), \
         patch.object(adapter, "check_user", return_value=(True, {"user_id": "a"}, "")), \
         patch.object(adapter, "send", AsyncMock()) as sent:
        asyncio.run(adapter.execute(bot, event, Message("发起")))
    assert sent.call_args.args[2].content.reason == "request_missing"
    assert rows(trial, "cooperative_operations") == rows(trial, "cooperative_trials") == []
    error = DomainError("profile_read_failed", "fixture details", {"reason": "profile_read_failed", "subject": "player_profile"})
    with patch.object(adapter, "assign_bot", AsyncMock(return_value=(bot, event))), \
         patch.object(adapter, "check_user", side_effect=error) as guard, \
         patch.object(adapter, "send", AsyncMock()) as sent:
        asyncio.run(adapter.execute(bot, event, Message("发起")))
    assert guard.call_args.kwargs == {"raise_profile_errors": True}
    assert (sent.call_args.args[2].reason, sent.call_args.args[2].subject) == ("profile_read_failed", "player_profile")
    assert rows(trial, "cooperative_operations") == []


@pytest.mark.parametrize("fields,scene,group_id,message_id", (
    ({"group_id": "old-group", "group_openid": "new-group", "message_id": 7, "id": "other"}, "group", "old-group", "7"),
    ({"group_openid": "open-group", "id": "qq-real"}, "group", "open-group", "qq-real"),
    ({"channel_id": "channel", "guild_id": "guild", "id": "channel-real"}, "private", None, "channel-real"),
    ({"event_id": "event-only"}, "private", None, None),
))
def test_adapter_context_keeps_group_precedence_channel_scene_and_real_ids(commands, fields, scene, group_id, message_id):
    adapter, _ = commands
    bot = SimpleNamespace(adapter=SimpleNamespace(get_name=lambda: "test"), self_id="bot")
    normalized = adapter._command_context(SimpleNamespace(**fields), bot, "resolved-profile")
    assert (normalized.scene, normalized.group_id, normalized.message_id) == (scene, group_id, message_id)
    assert normalized.user_id == "resolved-profile" and normalized.account_id == "bot"
    assert adapter.scene_for(SimpleNamespace(**fields)) == (f"group:{group_id}" if group_id else "private")


def test_legacy_facade_and_send_return_the_actual_delivery_identifiers(commands):
    from nonebot_plugin_xiuxian_2.features.dungeon.presentation import cooperative_commands as facade

    adapter, _ = commands
    for name in facade.__all__:
        assert getattr(facade, name) is getattr(adapter, name)
    assert facade.parse("职责 破阵") == ("role", {"value": "破阵"})
    response = SimpleNamespace(message_id="message-from-platform", reference_id="reference-from-platform")
    with patch.object(adapter, "handle_send", AsyncMock(return_value=response)):
        assert asyncio.run(facade.send(None, None, cooperative_help(""))) is response
