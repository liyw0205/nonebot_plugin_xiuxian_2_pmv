import asyncio
from dataclasses import FrozenInstanceError, replace
from pathlib import Path
import re
import subprocess
import sys
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, call, patch

import pytest
import nonebot

nonebot.init()

from nonebot_plugin_xiuxian_2.core.messaging import TextReply
from nonebot_plugin_xiuxian_2.core.ports import CommandContext
from nonebot_plugin_xiuxian_2.core.result import ReplyPlan
from nonebot_plugin_xiuxian_2.features.activity.messages import ActivityCommandLink, ActivityMessage, command_row
from nonebot_plugin_xiuxian_2.features.activity.query_command_service import ActivityQueryCommandService, OPTIONAL_PLAYER_QUERIES, PLAYER_QUERIES


def context(**changes):
    return replace(CommandContext("fake", "group", user_id="profile", group_id="group", account_id="account",
                                  message_id="real", reply_to_message_id="reference", event_id="event"), **changes)


def test_query_identity_requirements_match_the_reviewed_actions():
    assert PLAYER_QUERIES == {"info", "pass", "bag", "points", "shop"}
    assert OPTIONAL_PLAYER_QUERIES == {"center", "stage", "rewards", "tasks", "gameplay", "rank", "community"}


@pytest.mark.parametrize("action", sorted(PLAYER_QUERIES))
def test_player_query_missing_profile_keeps_reason_and_does_not_read_model(action):
    model = Mock()
    reply = ActivityQueryCommandService(model).execute(context(user_id=None), action)
    assert (reply.content.reason, reply.content.subject) == ("user_missing", "actor")
    assert model.mock_calls == []


@pytest.mark.parametrize("action,method,args,text", (
    ("info", "activity_info_text", ("profile",), ""),
    ("center", "activity_center_message", ("profile",), ""),
    ("stage", "activity_stage_text", ("profile",), ""),
    ("rewards", "reward_catalog_message", ("profile",), ""),
    ("tasks", "task_progress_text", ("profile",), ""),
    ("pass", "pass_text", ("profile",), ""),
    ("gameplay", "gameplay_personal_message", ("profile",), ""),
    ("rank", "rank_overview_text", ("profile",), "  "),
    ("rank", "rank_board_text", ("profile", "board"), " board "),
    ("bag", "collect_bag_guidance_message", ("profile",), ""),
    ("points", "points_text", ("profile",), ""),
    ("shop", "point_shop_guidance_text", ("profile",), ""),
    ("boss", "boss_status_text", ("profile",), ""),
    ("boss_rank", "boss_rank_text", ("", 15), ""),
))
def test_each_query_preserves_real_model_method_and_arguments(action, method, args, text):
    model = Mock()
    value = ActivityMessage.from_lines(("body",)) if action in {"center", "bag", "rewards", "gameplay"} else "body"
    getattr(model, method).return_value = value
    reply = ActivityQueryCommandService(model).execute(context(), action, text)
    assert reply.content.plain == "body"
    assert model.mock_calls == [getattr(call, method)(*args)]
    if isinstance(value, ActivityMessage):
        assert reply.content is value


@pytest.mark.parametrize("action,method,args,text", (
    ("center", "activity_center_message", (None,), ""),
    ("stage", "activity_stage_text", (None,), ""),
    ("rewards", "rewards_text", (), ""),
    ("tasks", "task_catalog_text", (), ""),
    ("gameplay", "gameplay_text", (), ""),
    ("rank", "rank_overview_text", ("",), ""),
    ("rank", "rank_board_text", ("", "榜"), " 榜 "),
))
def test_public_queries_without_profile_select_the_original_catalog(action, method, args, text):
    model = Mock()
    getattr(model, method).return_value = ActivityMessage.from_lines(("public",)) if action == "center" else "public"
    reply = ActivityQueryCommandService(model).execute(context(user_id=None), action, text)
    assert reply.content.plain == "public" and not getattr(reply.content, "reason", "")
    assert model.mock_calls == [getattr(call, method)(*args)]


@pytest.mark.parametrize("uid", (None, "profile"))
def test_community_preserves_kind_query_and_optional_identity(uid):
    model = Mock()
    model.festival_progress_message.return_value = ActivityMessage.from_lines(("community",))
    reply = ActivityQueryCommandService(model).execute(context(user_id=uid), "community", " 未裁剪 ")
    assert reply.content.plain == "community"
    model.festival_progress_message.assert_called_once_with(uid, kind="community_goal", query=" 未裁剪 ")


@pytest.mark.parametrize("action,method,fallback", (
    ("bag", "collect_bag_guidance_message", "collect_bag_text"),
    ("shop", "point_shop_guidance_text", "point_shop_text"),
))
def test_empty_guidance_uses_original_fallback(action, method, fallback):
    model = Mock()
    getattr(model, method).return_value = ActivityMessage.from_lines(()) if action == "bag" else ""
    getattr(model, fallback).return_value = "fallback"
    reply = ActivityQueryCommandService(model).execute(context(), action)
    assert reply.content.plain == "fallback"
    assert model.mock_calls == [getattr(call, method)("profile"), getattr(call, fallback)("profile")]


@pytest.mark.parametrize("action,buttons", (
    ("help", (("信息", "活动"), ("签到", "活动签到"), ("背包", "活动背包"))),
    ("manage", (("开启", "开启活动 集字"), ("关闭", "关闭活动 集字"))),
))
def test_help_needs_no_profile_or_model(action, buttons):
    value = ActivityQueryCommandService(help_text="help", manage_text="manage").execute(context(user_id=None), action)
    assert value.content.lines == (action,) and value.content.buttons == buttons


def test_message_inline_positions_plain_labels_and_blank_lines_are_stable():
    message = ActivityMessage.from_lines(("", "", "title", "", "", ("group: ", *command_row((("a", "a 1"), ("b", "b & 2")))), ""), compact=True)
    assert message.plain == "title\n\ngroup: a | b\n"
    assert message.command_links == (ActivityCommandLink("a", "a 1"), ActivityCommandLink("b", "b & 2"))
    assert message.render(lambda label, command: f"<{label}:{command}>") == "title\n\ngroup: <a:a 1> | <b:b & 2>\n"
    with pytest.raises(FrozenInstanceError):
        message.trim = True
    assert ActivityMessage.from_lines(("", "title", ""), trim=True).plain == "title"


def test_message_copies_nested_lines_and_keeps_link_content_until_host_rendering():
    source = [["before ", ActivityCommandLink("[label]\r\nsecond", "活动换字 福 运 collect & ?#%"), " after"]]
    message = ActivityMessage(source)
    source[0][0] = "changed"
    source.append(["new line"])
    assert message.plain == "before [label]\r\nsecond after"
    assert message.command_links == (ActivityCommandLink("[label]\r\nsecond", "活动换字 福 运 collect & ?#%"),)

    from nonebot_plugin_xiuxian_2.adapters.nonebot.activity_messages import render_activity_message

    assert render_activity_message(message) == (
        "before [label  second](mqqapi://aio/inlinecmd?command="
        "%E6%B4%BB%E5%8A%A8%E6%8D%A2%E5%AD%97%20%E7%A6%8F%20%E8%BF%90%20collect%20%26%20%3F%23%25"
        "&enter=false&reply=false) after"
    )


def test_noncompact_message_keeps_leading_trailing_and_repeated_blank_lines():
    message = ActivityMessage.from_lines(("", "", "body", "", ""))
    assert message.plain == "\n\nbody\n\n"
    assert message.render(lambda *_: pytest.fail("no command links")) == message.plain
    assert command_row(()) == ()


def test_unknown_model_exception_stays_available_to_host():
    model = Mock()
    error = RuntimeError("fixture failure")
    model.activity_info_text.side_effect = error
    with pytest.raises(RuntimeError) as caught:
        ActivityQueryCommandService(model).execute(context(), "info")
    assert caught.value is error
    with pytest.raises(ValueError, match="Unknown activity query"):
        ActivityQueryCommandService(model).execute(context(), "unknown")


def test_nested_festival_message_keeps_inline_links_and_original_blank_lines():
    nested = ActivityMessage.from_lines(("  festival", ActivityCommandLink("claim", "claim real"), "", ""), trim=True)
    message = ActivityMessage.from_lines(("catalog", "", "", nested, ""), compact=True)
    assert message.plain == "catalog\n\nfestival\nclaim\n"
    assert message.command_links == nested.command_links
    assert message.render(lambda label, command: f"[{label}]({command})") == "catalog\n\nfestival\n[claim](claim real)\n"


HANDLERS = (
    ("help", "help_"), ("manage", "manage_"), ("info", "info_"), ("center", "center_"),
    ("stage", "stage_"), ("rewards", "rewards_"), ("tasks", "tasks_"), ("pass", "pass_"),
    ("gameplay", "gameplay_"), ("rank", "rank_"), ("bag", "bag_"), ("points", "points_"),
    ("shop", "shop_"), ("boss", "boss_"), ("boss_rank", "boss_rank_"), ("community", "community_"),
)


def event(**changes):
    return SimpleNamespace(get_user_id=lambda: "raw-user", group_id="group", message_id=changes.get("message_id", "real"),
                           event_id="event", message_reference={"message_id": "reference"})


def bot():
    return SimpleNamespace(self_id="account", adapter=SimpleNamespace(get_name=lambda: "fake"))


@pytest.mark.parametrize("action,name", HANDLERS)
def test_adapter_passes_actual_ids_profile_and_original_event_to_sender(action, name):
    from nonebot_plugin_xiuxian_2.adapters.nonebot import activity_queries as adapter

    request, host, service = event(), bot(), Mock()
    service.execute.return_value = ReplyPlan(TextReply(("body\nunchanged",)))
    sent = AsyncMock(return_value={"message_id": "delivery-real"})
    with (patch.object(adapter, "query_service", return_value=service),
          patch.object(adapter, "assign_bot", AsyncMock(return_value=("ignored", "ignored"))),
          patch.object(adapter, "check_user", return_value=(True, {"user_id": "profile"}, "")) as check,
          patch.object(adapter, "handle_send", sent), patch.object(adapter, "send_help_message", sent)):
        args = (SimpleNamespace(extract_plain_text=lambda: " query "),) if action in {"rank", "community"} else ()
        asyncio.run(getattr(adapter, name)(host, request, *args))
    ctx, actual, text = service.execute.call_args.args
    assert isinstance(ctx, CommandContext) and actual == action
    assert (ctx.message_id, ctx.reply_to_message_id, ctx.event_id, ctx.account_id) == ("real", "reference", "event", "account")
    assert ctx.user_id == ("raw-user" if action == "boss" else None if action in {"help", "manage", "boss_rank"} else "profile")
    assert text == (" query " if action in {"rank", "community"} else "")
    assert check.call_count == int(action not in {"help", "manage", "boss", "boss_rank"})
    assert sent.await_args.args == (host, request, "body\nunchanged")
    expected = {} if action in {"help", "manage", "pass", "points"} else {"native_markdown": True, "fallback_msg": "body\nunchanged"}
    assert sent.await_args.kwargs == expected


@pytest.mark.parametrize("action", sorted(PLAYER_QUERIES))
def test_adapter_missing_profile_replies_before_binding_application(action):
    from nonebot_plugin_xiuxian_2.adapters.nonebot import activity_queries as adapter

    with (patch.object(adapter, "assign_bot", AsyncMock()),
          patch.object(adapter, "check_user", return_value=(False, None, "original refusal")),
          patch.object(adapter, "query_service", side_effect=AssertionError("must not bind")) as factory,
          patch.object(adapter, "handle_send", AsyncMock()) as sent):
        asyncio.run(getattr(adapter, action + "_")(bot(), event()))
    factory.assert_not_called()
    assert sent.await_args.args[2] == "original refusal" and sent.await_args.kwargs == {"md_type": "我要修仙"}


@pytest.mark.parametrize("action", sorted(OPTIONAL_PLAYER_QUERIES))
def test_adapter_public_queries_continue_without_profile_and_do_not_send_profile_refusal(action):
    from nonebot_plugin_xiuxian_2.adapters.nonebot import activity_queries as adapter

    service = Mock()
    service.execute.return_value = ReplyPlan(TextReply(("public body",)))
    request, host = event(), bot()
    with (patch.object(adapter, "assign_bot", AsyncMock()),
          patch.object(adapter, "check_user", return_value=(False, None, "must not send this refusal")),
          patch.object(adapter, "query_service", return_value=service),
          patch.object(adapter, "handle_send", AsyncMock()) as sent):
        args = (SimpleNamespace(extract_plain_text=lambda: " query "),) if action in {"rank", "community"} else ()
        asyncio.run(getattr(adapter, action + "_")(host, request, *args))
    ctx, actual, text = service.execute.call_args.args
    assert ctx.user_id is None and actual == action
    assert text == (" query " if args else "")
    sent.assert_awaited_once_with(host, request, "public body", native_markdown=True, fallback_msg="public body")


def test_adapter_missing_real_message_id_does_not_use_event_or_reference_id():
    from nonebot_plugin_xiuxian_2.adapters.nonebot import activity_queries as adapter

    service = Mock()
    service.execute.return_value = ReplyPlan(TextReply(("public",)))
    with (patch.object(adapter, "query_service", return_value=service), patch.object(adapter, "handle_send", AsyncMock())):
        asyncio.run(adapter.execute(bot(), event(message_id=None), "center"))
    ctx = service.execute.call_args.args[0]
    assert ctx.message_id is None and (ctx.reply_to_message_id, ctx.event_id) == ("reference", "event")


@pytest.mark.parametrize("fields,expected", (
    ({"message_id": 17, "id": "other", "event_id": "event", "message_reference": {"message_id": "ref"}},
     ("17", "ref", "event")),
    ({"id": "qq-real", "event_id": "event", "reference_id": "ref"}, ("qq-real", "ref", "event")),
    ({"event_id": "event", "reference_id": "ref"}, (None, "ref", "event")),
    ({}, (None, None, None)),
))
def test_adapter_distinguishes_real_message_reference_and_event_ids_in_private_context(fields, expected):
    from nonebot_plugin_xiuxian_2.adapters.nonebot import activity_queries as adapter

    service = Mock()
    reply = ReplyPlan(TextReply(("public",)))
    service.execute.return_value = reply
    request = SimpleNamespace(get_user_id=lambda: "raw", **fields)
    with (patch.object(adapter, "query_service", return_value=service),
          patch.object(adapter, "send", AsyncMock(return_value={"message_id": "delivery"}))):
        assert asyncio.run(adapter.execute(bot(), request, "center")) is reply
    ctx = service.execute.call_args.args[0]
    assert (ctx.message_id, ctx.reply_to_message_id, ctx.event_id) == expected
    assert ctx.scene == "private" and ctx.group_id is None and ctx.user_id is None


@pytest.mark.parametrize("action,text,buttons", (
    ("help", "original help", (("信息", "活动"), ("签到", "活动签到"), ("背包", "活动背包"))),
    ("manage", "original manage", (("开启", "开启活动 集字"), ("关闭", "关闭活动 集字"))),
))
def test_help_sender_preserves_real_buttons_and_only_renders_original_lines(action, text, buttons):
    from nonebot_plugin_xiuxian_2.adapters.nonebot import activity_queries as adapter

    service = ActivityQueryCommandService(help_text="original help", manage_text="original manage")
    reply = service.execute(context(user_id=None), action)
    assert "操作：" in reply.content.plain
    host, request, result = bot(), event(), {"message_id": "help-real"}
    expected = {f"{prefix}{index}": value for index, pair in enumerate(buttons, 1)
                for prefix, value in zip(("k", "v"), pair)}
    with patch.object(adapter, "send_help_message", AsyncMock(return_value=result)) as sender:
        assert asyncio.run(adapter.send(host, request, reply, action)) is result
    sender.assert_awaited_once_with(host, request, text, **expected)


@pytest.mark.parametrize("action", [action for action, _ in HANDLERS if action not in {"help", "manage"}])
def test_sender_preserves_action_specific_markdown_and_fallback_contract(action):
    from nonebot_plugin_xiuxian_2.adapters.nonebot import activity_queries as adapter

    text = "# Heading\n[inline](mqqapi://aio/inlinecmd?command=command&enter=false&reply=false)\n**body**"
    reply, host, request = ReplyPlan(TextReply((text,))), bot(), event()
    with patch.object(adapter, "handle_send", AsyncMock()) as sender:
        asyncio.run(adapter.send(host, request, reply, action))
    options = {} if action in {"pass", "points"} else {
        "native_markdown": True,
        "fallback_msg": text if action in {"info", "tasks"} else "Heading\ninline\nbody",
    }
    sender.assert_awaited_once_with(host, request, text, **options)


def test_sender_keeps_structured_rejection_reason_subject_and_original_body():
    from nonebot_plugin_xiuxian_2.adapters.nonebot import activity_queries as adapter

    reply = ActivityQueryCommandService().execute(context(user_id=None), "info")
    host, request, result = bot(), event(), {"message_id": "refusal-real"}
    with (patch.object(adapter, "logger") as log,
          patch.object(adapter, "handle_send", AsyncMock(return_value=result)) as sender):
        assert asyncio.run(adapter.send(host, request, reply, "info")) is result
    log.warning.assert_called_once_with("Activity query rejected: reason=%s subject=%s", "user_missing", "actor")
    sender.assert_awaited_once_with(host, request, reply.content.lines[0], md_type="我要修仙")
    assert (reply.content.reason, reply.content.subject) == ("user_missing", "actor")


@pytest.mark.parametrize("status", ("sent", "pending_audit", "failed"))
def test_adapter_sender_returns_real_delivery_and_propagates_failure(status):
    from nonebot_plugin_xiuxian_2.adapters.nonebot import activity_queries as adapter

    result = {"status": status, "message_id": "actual", "reference_id": "original"}
    reply = ReplyPlan(ActivityMessage.from_lines((ActivityCommandLink("label", "command & 1"),)))
    with patch.object(adapter, "handle_send", AsyncMock(return_value=result)):
        assert asyncio.run(adapter.send(bot(), event(), reply, "center")) is result
    with patch.object(adapter, "handle_send", AsyncMock(side_effect=RuntimeError("send failed"))):
        with pytest.raises(RuntimeError, match="send failed"):
            asyncio.run(adapter.send(bot(), event(), reply, "center"))


@pytest.mark.parametrize("error_name", ("FinishedException", "PausedException", "RejectedException", "SkippedException", "StopPropagation"))
def test_nonebot_normal_flow_exceptions_are_not_relabelled(error_name):
    import nonebot.exception
    from nonebot_plugin_xiuxian_2.adapters.nonebot import activity_queries as adapter

    error = getattr(nonebot.exception, error_name)()
    with (patch.object(adapter, "assign_bot", AsyncMock(side_effect=error)),
          patch.object(adapter, "handle_send", AsyncMock()) as sent):
        with pytest.raises(type(error)) as caught:
            asyncio.run(adapter.center_(bot(), event()))
    assert caught.value is error
    sent.assert_not_awaited()


@pytest.mark.parametrize("error_name", ("FinishedException", "PausedException", "RejectedException", "SkippedException", "StopPropagation"))
def test_nonebot_normal_flow_from_query_or_primary_sender_is_not_relabelled(error_name):
    import nonebot.exception
    from nonebot_plugin_xiuxian_2.adapters.nonebot import activity_queries as adapter
    from nonebot_plugin_xiuxian_2.adapters.nonebot import command_guard

    for phase in ("query", "send"):
        error = getattr(nonebot.exception, error_name)()
        service = Mock()
        service.execute.return_value = ReplyPlan(TextReply(("body",)))
        if phase == "query":
            service.execute.side_effect = error
        with (patch.object(adapter, "assign_bot", AsyncMock()),
              patch.object(adapter, "check_user", return_value=(False, None, "ignored public hint")),
              patch.object(adapter, "query_service", return_value=service),
              patch.object(adapter, "handle_send", AsyncMock(side_effect=error if phase == "send" else None)),
              patch.object(command_guard, "report_exception") as report):
            with pytest.raises(type(error)) as caught:
                asyncio.run(adapter.center_(bot(), event()))
        assert caught.value is error
        report.assert_not_called()


def test_cancelled_handler_is_not_converted_into_a_failure_reply():
    from nonebot_plugin_xiuxian_2.adapters.nonebot import activity_queries as adapter

    cancelled = asyncio.CancelledError()
    with (patch.object(adapter, "assign_bot", AsyncMock(side_effect=cancelled)),
          patch.object(adapter, "handle_send", AsyncMock()) as sender):
        with pytest.raises(asyncio.CancelledError) as caught:
            asyncio.run(adapter.center_(bot(), event()))
    assert caught.value is cancelled
    sender.assert_not_awaited()


@pytest.mark.parametrize("error_name", ("FinishedException", "PausedException", "RejectedException", "SkippedException", "StopPropagation"))
def test_nonebot_normal_flow_from_failure_reply_sender_remains_available_to_framework(error_name):
    import nonebot.exception
    from nonebot_plugin_xiuxian_2.adapters.nonebot import activity_queries as adapter
    from nonebot_plugin_xiuxian_2.adapters.nonebot import command_guard

    error = getattr(nonebot.exception, error_name)()
    original = RuntimeError("fixture original failure")
    with (patch.object(adapter, "assign_bot", AsyncMock(side_effect=original)),
          patch.object(command_guard, "report_exception", return_value="safe failure locator") as report,
          patch("nonebot_plugin_xiuxian_2.adapters.nonebot.message_helpers.handle_send", AsyncMock(side_effect=error)) as failure):
        with pytest.raises(type(error)) as caught:
            asyncio.run(adapter.center_(bot(), event()))
    assert caught.value is error
    assert report.call_args.args == ("活动中心", original)
    assert report.call_count == 1
    failure.assert_awaited_once()


def test_unknown_failure_keeps_log_locator_and_failed_reply_is_not_silent():
    from nonebot_plugin_xiuxian_2.adapters.nonebot import activity_queries as adapter
    from nonebot_plugin_xiuxian_2.adapters.nonebot import command_guard

    error = RuntimeError("private fixture detail")
    with (patch.object(adapter, "assign_bot", AsyncMock(side_effect=error)),
          patch.object(command_guard, "logger") as log,
          patch("nonebot_plugin_xiuxian_2.adapters.nonebot.message_helpers.handle_send", AsyncMock()) as sent):
        asyncio.run(adapter.center_(bot(), event()))
    assert log.opt.called and "定位号" in sent.await_args.args[2]
    assert "private fixture detail" not in sent.await_args.args[2]
    log.opt.assert_called_once_with(exception=error)
    logged = log.opt.return_value.error.call_args.args[0]
    assert "[command] 活动中心 actor=raw-user subject=actor phase=处理或回复" in logged
    reference = re.search(r"reference=([a-f0-9]{12})", logged).group(1)
    assert f"定位号：{reference}" in sent.await_args.args[2]
    sent.assert_awaited_once()
    with (patch.object(adapter, "assign_bot", AsyncMock(side_effect=RuntimeError("fixture"))),
          patch.object(command_guard, "report_exception", return_value="safe locator") as report,
          patch("nonebot_plugin_xiuxian_2.adapters.nonebot.message_helpers.handle_send", AsyncMock(side_effect=RuntimeError("failure reply")))):
        asyncio.run(adapter.center_(bot(), event()))
    assert report.call_count == 2
    assert report.call_args.kwargs["phase"] == "失败回复投递"


def test_unknown_model_and_primary_delivery_failures_keep_the_original_exception_and_reply_once():
    from nonebot_plugin_xiuxian_2.adapters.nonebot import activity_queries as adapter
    from nonebot_plugin_xiuxian_2.adapters.nonebot import command_guard

    for phase in ("query", "send"):
        error = RuntimeError("private model or delivery fixture detail")
        service = Mock()
        service.execute.return_value = ReplyPlan(TextReply(("body",)))
        if phase == "query":
            service.execute.side_effect = error
        with (patch.object(adapter, "assign_bot", AsyncMock()),
              patch.object(adapter, "check_user", return_value=(False, None, "public hint")),
              patch.object(adapter, "query_service", return_value=service),
              patch.object(adapter, "handle_send", AsyncMock(side_effect=error if phase == "send" else None)) as primary,
              patch.object(command_guard, "report_exception", return_value="safe failure locator") as report,
              patch("nonebot_plugin_xiuxian_2.adapters.nonebot.message_helpers.handle_send", AsyncMock()) as failure):
            assert asyncio.run(adapter.center_(bot(), event())) is None
        report.assert_called_once()
        assert report.call_args.args == ("活动中心", error)
        assert report.call_args.kwargs["event"].get_user_id() == "raw-user"
        assert primary.await_count == int(phase == "send")
        failure.assert_awaited_once()
        assert failure.await_args.args[2] == "safe failure locator"


def test_fresh_neutral_queries_and_real_public_read_model_without_host_or_database():
    script = r'''
import importlib.abc
from pathlib import Path
import sqlite3
import sys
import types
from datetime import datetime
package = types.ModuleType("nonebot_plugin_xiuxian_2")
package.__path__ = [str(Path.cwd() / "nonebot_plugin_xiuxian_2")]
sys.modules[package.__name__] = package
class RejectHost(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname.split(".")[0] in {"nonebot", "flask", "astrbot"} or fullname.startswith((
            "nonebot_plugin_xiuxian_2.adapters", "nonebot_plugin_xiuxian_2.compatibility",
        )):
            raise AssertionError(fullname)
sys.meta_path.insert(0, RejectHost())
sqlite3.connect = lambda *a, **k: (_ for _ in ()).throw(AssertionError("database opened"))
from nonebot_plugin_xiuxian_2.core.ports import CommandContext
from nonebot_plugin_xiuxian_2.features.activity.query_command_service import ActivityQueryCommandService
from nonebot_plugin_xiuxian_2.features.activity.read_model_application import ActivityReadModelApplication
from nonebot_plugin_xiuxian_2.features.activity.collect_synthesis import synthesis_hint_lines
from nonebot_plugin_xiuxian_2.features.activity.messages import ActivityMessage
config = {"enabled": True, "name": "fixture", "start_time": "0", "end_time": "无限", "daily_tasks": [],
          "weekly_tasks": [], "gameplay_activities": [], "extensions": {"activity_pass": {"enabled": False}}}
model = ActivityReadModelApplication("/unused/fixture.db", config_loader=lambda: config,
                                   clock=types.SimpleNamespace(now=lambda: datetime(2026, 12, 8, 12)))
service = ActivityQueryCommandService(model, help_text="help")
context = CommandContext("fake", "private", message_id="real", reply_to_message_id="reference", event_id="event")
center = service.execute(context, "center").content
assert "fixture" in center.plain and center.command_links and "mqqapi" not in center.plain
assert service.execute(context, "help").content.lines == ("help",)
assert service.execute(context, "info").content.reason == "user_missing"
activity = {"key": "collect", "synthesis": {"enabled": True, "cost": 5}, "letters": [{"char": "福"}, {"char": "运"}],
            "phrases": [{"phrase": "福运", "limit": 1}]}
message = ActivityMessage.from_lines(synthesis_hint_lines(activity, {"福": 6}, {}))
assert message.command_links[0].command == "活动换字 福 运 collect"
assert (context.message_id, context.reply_to_message_id, context.event_id) == ("real", "reference", "event")
assert not any(name.split(".")[0] in {"nonebot", "flask", "astrbot"} or name.startswith((
    "nonebot_plugin_xiuxian_2.adapters", "nonebot_plugin_xiuxian_2.compatibility",
)) for name in sys.modules)
'''
    result = subprocess.run([sys.executable, "-c", script], cwd=Path(__file__).resolve().parents[1],
                            text=True, capture_output=True, timeout=30)
    assert result.returncode == 0, result.stdout + result.stderr
