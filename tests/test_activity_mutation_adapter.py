import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

import nonebot
import pytest

nonebot.init()

from nonebot_plugin_xiuxian_2.adapters.nonebot import activity_mutations as adapter
from nonebot_plugin_xiuxian_2.core.messaging import TextReply
from nonebot_plugin_xiuxian_2.core.result import ReplyPlan


PLAYER_HANDLERS = (
    ("activity_lottery", "lottery", True), ("activity_community_claim", "community", True),
    ("activity_stage_claim", "stage_claim", True), ("activity_claim", "claim_all", False),
    ("activity_task_claim", "task_claim", True), ("activity_pass_claim", "pass_claim", True),
    ("activity_sign", "sign", False), ("activity_rank_claim", "rank_claim", True),
    ("activity_exchange", "collect_exchange", True), ("activity_synthesis", "collect_synthesis", True),
    ("activity_buy", "point_shop", True), ("activity_boss_attack", "boss_attack", True),
    ("activity_boss_claim", "boss_claim", True),
)


def request():
    return SimpleNamespace(user_id="raw-user", get_user_id=lambda: "raw-user", message_id="real",
                           event_id="event", message_reference={"message_id": "reference"}, group_id="group")


def host():
    return SimpleNamespace(adapter=SimpleNamespace(get_name=lambda: "fake"), self_id="account")


@pytest.mark.parametrize("name,action,has_args", PLAYER_HANDLERS)
def test_each_player_handler_passes_profile_real_ids_and_original_event(name, action, has_args):
    event, bot, service = request(), host(), Mock()
    service.execute.return_value = ReplyPlan(TextReply(("body",)))
    sender = AsyncMock(return_value={"message_id": "sent-real"})
    with (patch.object(adapter, "assign_bot", AsyncMock()),
          patch.object(adapter, "_ensure_user", AsyncMock(return_value=(True, {"user_id": "active-profile"}, ""))),
          patch.object(adapter, "_mutation_service", return_value=service), patch.object(adapter, "handle_send", sender)):
        args = (SimpleNamespace(extract_plain_text=lambda: " query "),) if has_args else ()
        asyncio.run(getattr(adapter, name)(bot, event, *args))
    context, actual_action, query = service.execute.call_args.args
    assert (context.user_id, context.message_id, context.reply_to_message_id, context.event_id, context.account_id) == (
        "active-profile", "real", "reference", "event", "account",
    )
    assert (actual_action, query) == (action, " query " if has_args else "")
    assert sender.await_args.args == (bot, event, "body")
    assert sender.await_args.kwargs == ({"k1": "背包", "v1": "活动背包"} if action == "collect_synthesis" else {})


@pytest.mark.parametrize("name,action,has_args", PLAYER_HANDLERS)
def test_each_missing_player_replies_before_binding_application(name, action, has_args):
    with (patch.object(adapter, "assign_bot", AsyncMock()),
          patch.object(adapter, "_ensure_user", AsyncMock(return_value=(False, None, "original refusal"))),
          patch.object(adapter, "_mutation_service", side_effect=AssertionError("must not bind")) as factory,
          patch.object(adapter, "handle_send", AsyncMock()) as sender):
        args = (SimpleNamespace(extract_plain_text=lambda: "query"),) if has_args else ()
        asyncio.run(getattr(adapter, name)(host(), request(), *args))
    factory.assert_not_called()
    assert sender.await_args.args[2] == "original refusal"
    assert sender.await_args.kwargs == {"md_type": "我要修仙"}


@pytest.mark.parametrize("name,action,has_args", (*PLAYER_HANDLERS,
    ("activity_open", "config_open", True), ("activity_close", "config_close", True)))
def test_each_handler_reports_unknown_error_with_safe_reference(name, action, has_args):
    error = RuntimeError("/private/fixture/database.sqlite")
    with (patch.object(adapter, "assign_bot", AsyncMock()),
          patch.object(adapter, "_ensure_user", AsyncMock(side_effect=error)),
          patch.object(adapter, "_mutation_service", side_effect=error),
          patch("nonebot_plugin_xiuxian_2.adapters.nonebot.message_helpers.handle_send", AsyncMock()) as sender):
        args = (SimpleNamespace(extract_plain_text=lambda: "query"),) if has_args else ()
        asyncio.run(getattr(adapter, name)(host(), request(), *args))
    text = sender.await_args.args[2]
    assert "定位号" in text and "/private/" not in text
    assert "未扣" not in text and "未消耗" not in text


@pytest.mark.parametrize("error", (asyncio.CancelledError(), nonebot.exception.FinishedException()))
def test_normal_framework_flow_and_cancellation_are_not_converted_to_failure(error):
    with (patch.object(adapter, "assign_bot", AsyncMock(side_effect=error)),
          patch("nonebot_plugin_xiuxian_2.adapters.nonebot.message_helpers.handle_send", AsyncMock()) as sender):
        with pytest.raises(type(error)):
            asyncio.run(adapter.activity_claim(host(), request()))
    sender.assert_not_called()


def test_sender_returns_actual_delivery_and_keeps_config_and_legacy_text():
    event, bot = request(), host()
    result = {"message_id": "sent-real", "reference_id": "reference-real"}
    with patch.object(adapter, "handle_send", AsyncMock(return_value=result)) as sender:
        for action, reason in (("config_open", "operation_conflict"), ("boss_claim", "legacy_rejection")):
            reply = ReplyPlan(TextReply(("original text",), reason=reason, subject="operation"))
            assert asyncio.run(adapter.send(bot, event, reply, action)) is result
            assert sender.await_args.args == (bot, event, "original text")


def test_player_guard_preserves_profile_errors_instead_of_missing_player():
    with patch.object(adapter, "check_user", return_value=(True, {"user_id": "profile"}, "")) as check:
        event = request()
        asyncio.run(adapter._ensure_user(event))
    check.assert_called_once_with(event, raise_profile_errors=True)
