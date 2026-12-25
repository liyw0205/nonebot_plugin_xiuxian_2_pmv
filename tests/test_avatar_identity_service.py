import asyncio
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

import pytest

from nonebot_plugin_xiuxian_2.core.ports import CommandContext
from nonebot_plugin_xiuxian_2.features.info.avatar_identity_service import AvatarIdentityCommandService


def context(**changes):
    values = {
        "platform": "fake",
        "scene": "group",
        "user_id": "real",
        "group_id": "group",
        "account_id": "account",
        "message_id": "message",
        "reply_to_message_id": "reference",
    }
    values.update(changes)
    return CommandContext(**values)


def test_identity_query_keeps_avatar_and_impersonation_precedence():
    application = Mock()
    application.get_active_user_id.return_value = "avatar"
    service = AvatarIdentityCommandService(application)

    result = service.query(
        context(), group_label="group", impersonated_id="impersonated"
    )

    assert result.content.plain == (
        "你的ID信息如下：\n用户ID：real\n当前ID：impersonated\n群ID：group\n"
        "状态：伪装中 -> impersonated；化身中 -> avatar"
    )
    application.get_active_user_id.assert_called_once_with("real")


def test_identity_query_reports_avatar_or_normal_state_without_impersonation():
    application = Mock()
    application.get_active_user_id.side_effect = ["avatar", "real"]
    service = AvatarIdentityCommandService(application)

    avatar = service.query(context(), group_label="group")
    normal = service.query(context(user_id="real"), group_label="私聊无群号")

    assert "当前ID：avatar" in avatar.content.plain
    assert avatar.content.plain.endswith("状态：化身中 -> avatar")
    assert normal.content.plain.endswith("状态：正常（本体）")
    assert "群ID：私聊无群号" in normal.content.plain


def test_service_import_and_execution_need_no_framework_or_database():
    script = r'''
import importlib.abc
import sqlite3
import sys
import types
from pathlib import Path

package = types.ModuleType("nonebot_plugin_xiuxian_2")
package.__path__ = [str(Path.cwd() / "nonebot_plugin_xiuxian_2")]
sys.modules[package.__name__] = package

class NoHostImports(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname.split(".", 1)[0] in {"nonebot", "flask", "astrbot"} or fullname.startswith(
            ("nonebot_plugin_xiuxian_2.adapters", "nonebot_plugin_xiuxian_2.compatibility")
        ):
            raise AssertionError("unexpected host import: " + fullname)
        return None

sys.meta_path.insert(0, NoHostImports())
sqlite3.connect = lambda *args, **kwargs: (_ for _ in ()).throw(AssertionError("database opened"))
from nonebot_plugin_xiuxian_2.core.ports import CommandContext
from nonebot_plugin_xiuxian_2.features.info.avatar_identity_service import AvatarIdentityCommandService

class FakeAvatarApplication:
    def get_active_user_id(self, user_id):
        assert user_id == "real"
        return "avatar"

value = AvatarIdentityCommandService(FakeAvatarApplication()).query(
    CommandContext("fake", "group", user_id="real", message_id="message-real",
                   reply_to_message_id="reference-real"),
    group_label="group",
    impersonated_id="impersonated",
)
assert "当前ID：impersonated" in value.content.plain
assert "伪装中 -> impersonated；化身中 -> avatar" in value.content.plain
calls = []
value = AvatarIdentityCommandService(
    FakeAvatarApplication(), profile_lookup=lambda user_id: {"user_id": user_id},
    toggle=lambda user_id, **kw: (calls.append((user_id, kw)) or
                                 ("avatar", {"avatar_id": "avatar"})),
).switch(CommandContext("fake", "group", user_id="real", message_id="message-real"))
assert "化身角色已创建" in value.content.plain
assert calls == [("real", {"operation_id": "info:avatar-switch:message-real:real"})]
'''
    result = subprocess.run(
        [sys.executable, "-c", script],
        cwd=Path(__file__).resolve().parents[1],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stdout + result.stderr


def test_adapter_uses_event_identity_and_preserves_real_message_ids():
    import nonebot
    from nonebot.exception import FinishedException

    try:
        nonebot.get_driver()
    except ValueError:
        nonebot.init()

    from nonebot_plugin_xiuxian_2.adapters.nonebot import avatar_identity as adapter

    event = SimpleNamespace(
        user_id="normalized-user",
        message_id="message-real",
        message_reference={"message_id": "reference-real"},
        event_id="event-real",
        group_id="group-real",
        get_user_id=lambda: "event-user",
    )
    bot = SimpleNamespace(adapter=SimpleNamespace(get_name=lambda: "fake"))
    service = Mock()
    service.query.return_value = SimpleNamespace(
        content=SimpleNamespace(plain="identity")
    )
    send = AsyncMock()
    with (
        patch.object(adapter, "assign_bot", AsyncMock(return_value=(bot, "group-real"))),
        patch.object(adapter, "identity_service", return_value=service),
        patch.object(adapter, "get_impersonating_target", return_value="impersonated"),
        patch.object(adapter, "is_group_event", return_value=True),
        patch.object(adapter, "handle_send", send),
    ):
        with pytest.raises(FinishedException):
            asyncio.run(adapter.my_id_cmd_(bot, event))

    context = service.query.call_args.args[0]
    assert (
        context.user_id,
        context.message_id,
        context.reply_to_message_id,
        context.event_id,
    ) == ("event-user", "message-real", "reference-real", "event-real")
    service.query.assert_called_once_with(
        context, group_label="group-real", impersonated_id="impersonated"
    )
    send.assert_awaited_once_with(bot, event, "identity")


def test_adapter_never_substitutes_event_id_for_missing_message_id():
    import nonebot

    try:
        nonebot.get_driver()
    except ValueError:
        nonebot.init()
    from nonebot_plugin_xiuxian_2.adapters.nonebot import avatar_identity as adapter

    bot = SimpleNamespace(adapter=SimpleNamespace(get_name=lambda: "fake"))
    event = SimpleNamespace(event_id="event-only", get_user_id=lambda: "real")
    value = adapter._context(bot, event)
    assert value.message_id is None
    assert value.event_id == "event-only"


@pytest.mark.parametrize("message_id", [None, "", "   "])
def test_switch_requires_real_message_id_before_reads_or_writes(message_id):
    application, lookup, initialize, toggle = Mock(), Mock(), Mock(), Mock()
    service = AvatarIdentityCommandService(application, profile_lookup=lookup,
                                           initialize=initialize, toggle=toggle)
    result = service.switch(context(message_id=message_id), "本体")
    assert (result.content.reason, result.content.subject) == ("request_missing", "operation")
    assert "消息" in result.content.plain or "指令" in result.content.plain
    assert not application.mock_calls
    lookup.assert_not_called()
    initialize.assert_not_called()
    toggle.assert_not_called()


@pytest.mark.parametrize("text", ["本体", "回来", "返回", "切回"])
def test_restore_does_not_require_main_or_avatar_registration(text):
    from nonebot_plugin_xiuxian_2.features.info.avatar_repository import AvatarStateResult

    application, lookup, initialize, toggle = Mock(), Mock(), Mock(return_value={}), Mock()
    application.restore_active.return_value = AvatarStateResult("applied", active_id="real", role="main")
    service = AvatarIdentityCommandService(application, profile_lookup=lookup,
                                           initialize=initialize, toggle=toggle)
    result = service.switch(context(), text)
    assert "已切回本体" in result.content.plain
    initialize.assert_called_once_with("real", operation_id="info:avatar-switch:message:real")
    application.restore_active.assert_called_once_with(operation_id="info:avatar-switch:message:real", user_id="real")
    lookup.assert_not_called()
    toggle.assert_not_called()


@pytest.mark.parametrize("registered", [False, True])
def test_switch_checks_real_main_then_avatar_profile(registered):
    lookup = Mock(side_effect=[{"user_id": "real"}, {"user_id": "avatar"} if registered else None])
    toggle = Mock(return_value=("avatar", {"avatar_id": "avatar"}))
    service = AvatarIdentityCommandService(Mock(), profile_lookup=lookup, toggle=toggle)
    result = service.switch(context(), "ignored-old-argument")
    assert ("化身角色已创建" if registered else "化身角色尚未创建") in result.content.plain
    assert [call.args[0] for call in lookup.call_args_list] == ["real", "avatar"]
    toggle.assert_called_once_with("real", operation_id="info:avatar-switch:message:real")


def test_unregistered_main_is_rejected_before_initialization():
    initialize, toggle = Mock(), Mock()
    service = AvatarIdentityCommandService(Mock(), profile_lookup=Mock(return_value=None),
                                           initialize=initialize, toggle=toggle)
    result = service.switch(context())
    assert (result.content.reason, result.content.subject) == ("user_missing", "actor")
    assert "请先使用【我要修仙】" in result.content.plain
    initialize.assert_not_called()
    toggle.assert_not_called()


@pytest.mark.parametrize("reason,subject", [
    ("schema_missing", "avatar"), ("avatar_init_plan_missing", "avatar_initialization_plan"),
    ("avatar_id_conflict", "avatar_id"), ("avatar_missing", "avatar"),
    ("stale_snapshot", "avatar"), ("legacy_rejection", "receipt"),
])
def test_switch_preserves_known_rejection_reason_and_subject(reason, subject):
    toggle = Mock(return_value=(None, {"operation_status": "rejected", "operation_reason": reason,
                                     "operation_subject": subject}))
    service = AvatarIdentityCommandService(Mock(), profile_lookup=Mock(return_value={"user_id": "real"}),
                                           toggle=toggle)
    result = service.switch(context())
    assert (result.content.reason, result.content.subject) == (reason, subject)


def test_adapter_switch_reuses_facade_bindings_and_real_ids():
    import nonebot
    from nonebot.exception import FinishedException

    try:
        nonebot.get_driver()
    except ValueError:
        nonebot.init()
    from nonebot_plugin_xiuxian_2.adapters.nonebot import avatar_identity as adapter
    from nonebot_plugin_xiuxian_2.features.info.presentation import avatar as legacy
    from nonebot_plugin_xiuxian_2.core.messaging import TextReply
    from nonebot_plugin_xiuxian_2.core.result import ReplyPlan

    application = Mock()
    with patch.object(legacy, "_player_avatar_application", return_value=application):
        service = adapter.identity_service()
    assert service.application is application
    assert service.initialize is legacy.init_avatar_if_needed
    assert service.toggle is legacy.toggle_avatar
    assert legacy.avatar_switch_cmd is adapter.avatar_switch_cmd
    assert legacy.my_id_cmd is adapter.my_id_cmd
    event = SimpleNamespace(user_id="normalized", id="qq-message-real", event_id="event-real",
                            message_reference={"message_id": "reference-real"}, get_user_id=lambda: "real")
    bot = SimpleNamespace(adapter=SimpleNamespace(get_name=lambda: "QQ"))
    service = Mock()
    service.switch.return_value = ReplyPlan(TextReply(("switched",)))
    send = AsyncMock()
    with (
        patch.object(adapter, "identity_service", return_value=service),
        patch.object(adapter, "assign_bot", AsyncMock(return_value=(bot, None))),
        patch.object(adapter, "handle_send", send),
    ):
        with pytest.raises(FinishedException):
            asyncio.run(adapter.avatar_switch_cmd_(bot, event, SimpleNamespace(extract_plain_text=lambda: " 本体 ")))
    value = service.switch.call_args.args[0]
    assert (value.user_id, value.message_id, value.reply_to_message_id, value.event_id) == (
        "real", "qq-message-real", "reference-real", "event-real",
    )
    assert service.switch.call_args.args[1] == "本体"
    send.assert_awaited_once_with(bot, event, "switched")
