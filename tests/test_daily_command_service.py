from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from nonebot_plugin_xiuxian_2.core.errors import DomainError
from nonebot_plugin_xiuxian_2.core.messaging import TextReply
from nonebot_plugin_xiuxian_2.core.ports.contracts import CommandContext
from nonebot_plugin_xiuxian_2.features.daily.arguments import DailyArgumentError
from nonebot_plugin_xiuxian_2.features.daily.command_service import (
    DailyCommandService,
    daily_help_reply,
    parse_daily_command,
)
from nonebot_plugin_xiuxian_2.features.daily.messages import message


def context(*, message_id="message-real", user_id="profile-42"):
    return CommandContext(
        platform="OneBot V11",
        scene="group",
        user_id=user_id,
        group_id="group-1",
        account_id="account-1",
        message_id=message_id,
        reply_to_message_id="quoted-real",
    )


def test_daily_command_parser_and_public_help_are_host_neutral():
    assert parse_daily_command("claim", "活动").arguments == "activity"
    assert parse_daily_command("confirm", "a" * 32).arguments == "a" * 32
    with pytest.raises(DailyArgumentError):
        parse_daily_command("overview", "活动 0")
    reply = daily_help_reply("追回")
    assert isinstance(reply.content, TextReply)
    assert reply.content.reason == reply.content.subject == ""
    assert "确认修行追回" in reply.content.plain


def test_daily_adapter_does_not_promote_event_id_to_a_message_id():
    import nonebot

    try:
        nonebot.get_driver()
    except ValueError:
        nonebot.init(_env_file=None, command_start={""})
    from nonebot_plugin_xiuxian_2.adapters.nonebot.daily import _command_context

    bot = SimpleNamespace(self_id="account-1", adapter=None)
    event = SimpleNamespace(event_id="event-only", user_id="actor-raw", group_id="group-1")
    context = _command_context(event, bot, "onebot", "profile-42")

    assert context.message_id is None
    assert context.event_id == "event-only"
    assert context.user_id == "profile-42"


def test_claim_uses_profile_and_real_context_message_id_in_historical_operation_id():
    app = SimpleNamespace(claim=Mock(return_value=message(("领取完成",))))
    service = DailyCommandService(app)
    result = service.execute(context(), parse_daily_command("claim", "活动"))

    app.claim.assert_called_once()
    actor, operation_id, scope = app.claim.call_args.args
    assert (actor.namespace, actor.user_id) == ("OneBot V11:account-1", "profile-42")
    assert operation_id == "daily:claim:OneBot V11:account-1:profile-42:message-real"
    assert scope == "activity" and "领取完成" in result.content.plain


@pytest.mark.parametrize(("action", "text"), (("claim", ""), ("confirm", "")))
def test_side_effecting_request_without_real_message_id_is_rejected_before_application(action, text):
    app = SimpleNamespace(claim=Mock(), confirm=Mock())
    result = DailyCommandService(app).execute(
        context(message_id=None), parse_daily_command(action, text)
    )

    assert result.content.reason == "request_missing"
    assert result.content.subject == "operation"
    assert "本次操作尚未开始" in result.content.plain
    app.claim.assert_not_called()
    app.confirm.assert_not_called()


def test_domain_rejection_reason_and_subject_survive_in_reply_plan():
    app = SimpleNamespace(
        preview=Mock(side_effect=DomainError(
            "conflict", "not enough stones", {"reason": "insufficient_stone", "subject": "actor"}
        ))
    )
    result = DailyCommandService(app).execute(context(), parse_daily_command("preview", "全部"))

    assert result.content.reason == "insufficient_stone"
    assert result.content.subject == "actor"
    assert "灵石不足" in result.content.plain


def test_overview_receives_resolved_profile_and_unknown_failures_propagate():
    profile = {"user_id": "profile-42", "marker": "resolved"}
    app = SimpleNamespace(read=Mock(return_value=message(("概览",))))
    result = DailyCommandService(app).execute(
        context(), parse_daily_command("overview", "活动 2"), profile=profile
    )
    app.read.assert_called_once_with(
        app.read.call_args.args[0], "活动", 2, profile=profile
    )
    assert "概览" in result.content.plain

    broken = SimpleNamespace(read=Mock(side_effect=RuntimeError("unexpected")))
    with pytest.raises(RuntimeError, match="unexpected"):
        DailyCommandService(broken).execute(
            context(), parse_daily_command("overview", ""), profile=profile
        )
