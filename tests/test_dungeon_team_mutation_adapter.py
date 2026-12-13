import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

import nonebot
import pytest

nonebot.init()

from nonebot_plugin_xiuxian_2.adapters.nonebot import dungeon_team_mutations as adapter
from nonebot_plugin_xiuxian_2.adapters.nonebot import dungeon_team_delivery as delivery
from nonebot_plugin_xiuxian_2.core.messaging import TextReply
from nonebot_plugin_xiuxian_2.core.result import ReplyPlan
from nonebot_plugin_xiuxian_2.features.dungeon.team_mutation_command_service import TeamMutationReply


HANDLERS = (
    ("create_team", "create", True), ("invite_team", "invite", True),
    ("agree_team", "join", False), ("reject_team", "reject", False),
    ("leave_team", "leave", False), ("kick_team", "kick", True),
    ("disband_team", "disband", False), ("transfer_team", "transfer", True),
)


def event():
    return SimpleNamespace(group_id="group", user_id="raw", message_id="real", event_id="event",
                           message_reference={"message_id": "reference"}, get_user_id=lambda: "raw")


def bot(account="origin"):
    return SimpleNamespace(self_id=account, adapter=SimpleNamespace(get_name=lambda: "fake"))


@pytest.mark.parametrize("name,action,has_args", HANDLERS)
def test_handlers_keep_profile_context_and_original_event(name, action, has_args):
    request, origin, assigned = event(), bot(), bot("assigned")
    service = Mock()
    service.execute.return_value = TeamMutationReply(ReplyPlan(TextReply(("body",), buttons=(("label", "cmd"),))))
    sender = AsyncMock()
    with (patch.object(adapter, "assign_bot", AsyncMock(return_value=(assigned, "group"))),
          patch.object(adapter, "check_user", return_value=(True, {"user_id": "profile", "user_name": "name"}, "")),
          patch.object(adapter, "get_chat_scene", return_value="channel_group"),
          patch.object(adapter, "get_at_user_id", return_value="at-target"),
          patch.object(adapter, "mutation_service", return_value=service), patch.object(adapter, "handle_send", sender),
          patch.object(getattr(adapter, name + "_cmd"), "finish", AsyncMock())):
        args = (SimpleNamespace(extract_plain_text=lambda: " query "),) if has_args else ()
        asyncio.run(getattr(adapter, name + "_handler")(origin, request, *args))
    context, actual_action, query = service.execute.call_args.args
    assert (context.user_id, context.message_id, context.reply_to_message_id, context.event_id, context.account_id) == (
        "profile", "real", "reference", "event", "assigned",
    )
    assert (actual_action, query) == (action, " query " if has_args else "")
    assert service.execute.call_args.kwargs["target_id"] == ("at-target" if action in {"invite", "kick", "transfer"} else "")
    if action == "invite":
        assert service.execute.call_args.kwargs["notification_bot_id"] == "origin"
        assert service.execute.call_args.kwargs["notification_scene"] == "channel_group"
    assert sender.await_args.args == (assigned, request, "body")
    assert sender.await_args.kwargs == {"md_type": "team", "k1": "label", "v1": "cmd"}


@pytest.mark.parametrize("name,action,has_args", HANDLERS)
def test_missing_player_stops_before_application(name, action, has_args):
    with (patch.object(adapter, "assign_bot", AsyncMock(return_value=(bot(), "group"))),
          patch.object(adapter, "check_user", return_value=(False, None, "original denial")),
          patch.object(adapter, "get_chat_scene", return_value="group"),
          patch.object(adapter, "mutation_service", side_effect=AssertionError("must not bind")) as factory,
          patch.object(adapter, "handle_send", AsyncMock()) as sender,
          patch.object(getattr(adapter, name + "_cmd"), "finish", AsyncMock())):
        args = (SimpleNamespace(extract_plain_text=lambda: "target"),) if has_args else ()
        asyncio.run(getattr(adapter, name + "_handler")(bot(), event(), *args))
    factory.assert_not_called()
    assert sender.await_args.args[2] == "original denial"


@pytest.mark.parametrize("has_message,has_id,expected", ((True, True, "real"), (False, True, "qq-id"), (False, False, None)))
def test_context_uses_only_real_message_identity(has_message, has_id, expected):
    request = event()
    if not has_message:
        del request.message_id
    if has_id:
        request.id = "qq-id"
    context = adapter._context(bot(), request, "profile")
    assert context.message_id == expected
    assert context.reply_to_message_id == "reference"
    assert context.event_id == "event"


@pytest.mark.parametrize("failure", (None, RuntimeError("send failed"), nonebot.exception.FinishedException()))
def test_notification_follows_successful_main_send_and_preserves_normal_flow(failure):
    order = []

    async def main_send(*args, **kwargs):
        order.append("main")
        if failure is not None:
            raise failure

    async def notify(*args, **kwargs):
        order.append("notify")

    service = Mock()
    service.execute.return_value = TeamMutationReply(ReplyPlan(TextReply(("committed",))), "target", "notice")
    with (patch.object(adapter, "assign_bot", AsyncMock(return_value=(bot("assigned"), "group"))),
          patch.object(adapter, "check_user", return_value=(True, {"user_id": "profile"}, "")),
          patch.object(adapter, "get_chat_scene", return_value="group"),
          patch.object(adapter, "get_at_user_id", return_value="target"),
          patch.object(adapter, "GroupMessageEvent", SimpleNamespace),
          patch.object(adapter, "mutation_service", return_value=service), patch.object(adapter, "send", main_send),
          patch.object(adapter, "notify_invitee", notify)):
        invocation = adapter.execute_player(bot(), event(), "invite", SimpleNamespace(extract_plain_text=lambda: ""))
        if failure is None:
            asyncio.run(invocation)
        else:
            with pytest.raises(type(failure)):
                asyncio.run(invocation)
    assert order == (["main", "notify"] if failure is None else ["main"])


@pytest.mark.parametrize("failure", (RuntimeError("private failed"), nonebot.exception.FinishedException(), asyncio.CancelledError()))
def test_notification_failure_never_changes_result_and_framework_flow_propagates(failure):
    value = TeamMutationReply(ReplyPlan(TextReply(("committed",))), "target", "notice")
    with (patch.object(adapter, "assign_bot", AsyncMock(return_value=(bot("assigned"), "group"))),
          patch.object(adapter, "check_user", return_value=(True, {"user_id": "profile"}, "")),
          patch.object(adapter, "get_chat_scene", return_value="group"),
          patch.object(adapter, "get_at_user_id", return_value="target"),
          patch.object(adapter, "GroupMessageEvent", SimpleNamespace),
          patch.object(adapter, "mutation_service", return_value=SimpleNamespace(execute=lambda *a, **k: value)),
          patch.object(adapter, "send", AsyncMock()),
          patch.object(delivery.delivery_service, "send_to_user", AsyncMock(side_effect=failure))):
        invocation = adapter.execute_player(bot(), event(), "invite", SimpleNamespace(extract_plain_text=lambda: ""))
        if isinstance(failure, RuntimeError):
            assert asyncio.run(invocation) is value
        else:
            with pytest.raises(type(failure)):
                asyncio.run(invocation)


@pytest.mark.parametrize("name,action,has_args", HANDLERS)
def test_unknown_errors_receive_safe_reference(name, action, has_args):
    with (patch.object(adapter, "assign_bot", AsyncMock(side_effect=RuntimeError("/private/fixture.db"))),
          patch.object(adapter, "get_chat_scene", return_value="group"),
          patch("nonebot_plugin_xiuxian_2.adapters.nonebot.message_helpers.handle_send", AsyncMock()) as sender):
        args = (SimpleNamespace(extract_plain_text=lambda: "target"),) if has_args else ()
        asyncio.run(getattr(adapter, name + "_handler")(bot(), event(), *args))
    text = sender.await_args.args[2]
    assert "定位号" in text and "/private/" not in text
    assert "未扣费" not in text and "未消耗" not in text


def test_sender_returns_actual_delivery_result():
    value = TeamMutationReply(ReplyPlan(TextReply(("original",), reason="operation_conflict", subject="operation")))
    delivered = {"message_id": "sent", "reference_id": "reference"}
    with patch.object(adapter, "handle_send", AsyncMock(return_value=delivered)):
        assert asyncio.run(adapter.send(bot(), event(), value)) is delivered
