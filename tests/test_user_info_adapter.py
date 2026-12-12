import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

import pytest

from nonebot_plugin_xiuxian_2.core.messaging import TextReply
from nonebot_plugin_xiuxian_2.core.result import ReplyPlan
from nonebot_plugin_xiuxian_2.features.info.user_info_command_service import UserInfoView


@pytest.fixture
def adapter(monkeypatch):
    import nonebot

    try:
        nonebot.get_driver()
    except ValueError:
        nonebot.init()
    from nonebot_plugin_xiuxian_2.adapters.nonebot import user_info
    from nonebot_plugin_xiuxian_2.features.info.presentation import user_info as legacy

    config = SimpleNamespace(user_info_image=False, xiuxian_info_img=False, markdown_status=False,
                             markdown_id="", markdown_id2="")
    monkeypatch.setattr(legacy, "XiuConfig", lambda: config)
    monkeypatch.setattr(legacy, "get_title_by_id", Mock(return_value=None))
    return user_info, legacy, config


def bot_event():
    bot = SimpleNamespace(adapter=SimpleNamespace(get_name=lambda: "fake"))
    event = SimpleNamespace(user_id="real", get_user_id=lambda: "real", group_id="group",
                            message_id="message-real", message_reference={"message_id": "reference-real"},
                            event_id="event-real")
    return bot, event


def view(title_id=None):
    return UserInfoView("active", {"ID": "active", "道号": "道友", "称号": "无"}, "text", title_id)


@pytest.mark.parametrize("image", [False, True])
def test_both_handlers_use_shared_service_effective_context_and_original_event(adapter, image):
    from nonebot.exception import FinishedException

    module, legacy, _ = adapter
    bot, event = bot_event()
    profile = {"user_id": "active"}
    service = SimpleNamespace(execute=AsyncMock(return_value=ReplyPlan(view())))
    send_text, send_image = AsyncMock(), AsyncMock()
    with (
        patch.object(module, "assign_bot", AsyncMock(return_value=(bot, "group"))),
        patch.object(module, "check_user", Mock(return_value=(True, profile, ""))) as check,
        patch.object(module, "command_service", return_value=service),
        patch.object(module, "_send_user_info_text", send_text),
        patch.object(module, "_send_user_info_image", send_image),
    ):
        handler = module.xiuxian_message_img_ if image else module.xiuxian_message_
        with pytest.raises(FinishedException):
            asyncio.run(handler(bot, event))
    check.assert_called_once_with(event, raise_profile_errors=True)
    context = service.execute.await_args.args[0]
    assert (context.user_id, context.group_id, context.message_id, context.reply_to_message_id, context.event_id) == (
        "active", "group", "message-real", "reference-real", "event-real",
    )
    assert service.execute.await_args.kwargs["profile"] is profile
    if image:
        send_image.assert_awaited_once_with(bot, event, "active", view().details)
        send_text.assert_not_awaited()
    else:
        send_text.assert_awaited_once_with(bot, event, view())
        send_image.assert_not_awaited()
    assert legacy.xiuxian_message is module.xiuxian_message
    assert legacy.xiuxian_message_img is module.xiuxian_message_img


def test_factory_reuses_projection_title_and_readonly_impart_bindings(adapter):
    module, legacy, _ = adapter
    service = module.command_service()
    assert service.projection is legacy.get_user_xiuxian_info
    assert service.equipped_title is legacy.get_user_equipped_title
    assert service.impart_provider is legacy._profile_impart_data


def test_context_keeps_qq_message_id_reference_and_event_id_separate(adapter):
    module, _, _ = adapter
    bot, _ = bot_event()
    event = SimpleNamespace(id="qq-message", event_id="event-only", user_id="real",
                            get_user_id=lambda: "real", message_reference={"message_id": "reference"})
    context = module._context(bot, event, "active")
    assert (context.user_id, context.message_id, context.reply_to_message_id, context.event_id) == (
        "active", "qq-message", "reference", "event-only",
    )
    del event.id
    assert module._context(bot, event, "active").message_id is None


@pytest.mark.parametrize("image", [False, True])
def test_unregistered_player_is_rejected_before_factory_or_rendering(adapter, image):
    module, _, _ = adapter
    bot, event = bot_event()
    send = AsyncMock()
    with (
        patch.object(module, "assign_bot", AsyncMock(return_value=(bot, None))),
        patch.object(module, "check_user", return_value=(False, None, "未注册")),
        patch.object(module, "command_service") as factory,
        patch.object(module, "handle_send", send),
    ):
        asyncio.run(module.execute(bot, event, image=image))
    factory.assert_not_called()
    send.assert_awaited_once_with(bot, event, "未注册", md_type="我要修仙")


def test_text_entry_image_setting_uses_the_same_projection_once(adapter):
    module, _, config = adapter
    config.user_info_image = True
    bot, event = bot_event()
    service = SimpleNamespace(execute=AsyncMock(return_value=ReplyPlan(view())))
    send = AsyncMock()
    with (
        patch.object(module, "assign_bot", AsyncMock(return_value=(bot, None))),
        patch.object(module, "check_user", return_value=(True, {"user_id": "active"}, "")),
        patch.object(module, "command_service", return_value=service),
        patch.object(module, "_send_user_info_image", send),
    ):
        asyncio.run(module.execute(bot, event))
    service.execute.assert_awaited_once()
    send.assert_awaited_once_with(bot, event, "active", view().details)


def test_known_failure_content_is_sent_without_rendering(adapter, caplog):
    module, _, _ = adapter
    bot, event = bot_event()
    rejection = TextReply(("具体拒绝",), reason="profile_impart_read_failed", subject="player_impart")
    service = SimpleNamespace(execute=AsyncMock(return_value=ReplyPlan(rejection)))
    send = AsyncMock()
    with (
        patch.object(module, "assign_bot", AsyncMock(return_value=(bot, None))),
        patch.object(module, "check_user", return_value=(True, {"user_id": "active"}, "")),
        patch.object(module, "command_service", return_value=service),
        patch.object(module, "_send_user_info_image") as render,
        patch.object(module, "handle_send", send),
    ):
        asyncio.run(module.execute(bot, event, image=True))
    render.assert_not_called()
    send.assert_awaited_once_with(bot, event, "我的修仙信息图片版处理提示：具体拒绝")
    assert "reason=profile_impart_read_failed subject=player_impart" in caplog.text


def test_native_markdown_failure_actually_sends_plain_fallback(adapter):
    module, _, config = adapter
    config.markdown_status = True
    bot, event = bot_event()
    send = AsyncMock(side_effect=[RuntimeError("fixture send failure"), None])
    with patch.object(module, "handle_send", send), patch.object(module, "is_channel_event", return_value=False):
        asyncio.run(module._send_user_info_text(bot, event, view()))
    assert send.await_count == 2
    assert send.await_args_list[0].kwargs["native_markdown"] is True
    assert send.await_args_list[0].kwargs["fallback_msg"] == "text"
    assert send.await_args_list[1].args == (bot, event, "text")
    assert send.await_args_list[1].kwargs["md_type"] == "修仙信息"


@pytest.mark.parametrize("channel", [False, True])
def test_native_markdown_and_channel_choice_remains_host_owned(adapter, channel):
    module, _, config = adapter
    config.markdown_status = True
    bot, event = bot_event()
    send = AsyncMock()
    with patch.object(module, "handle_send", send), patch.object(module, "is_channel_event", return_value=channel):
        asyncio.run(module._send_user_info_text(bot, event, view()))
    send.assert_awaited_once()
    assert bool(send.await_args.kwargs.get("native_markdown")) is not channel


@pytest.mark.parametrize("success", [False, True])
def test_title_image_success_or_plain_fallback(adapter, success):
    module, legacy, _ = adapter
    legacy.get_title_by_id.return_value = {"url": "fixture-title.png", "name": "title"}
    bot, event = bot_event()
    image = AsyncMock(side_effect=None if success else RuntimeError("fixture failure"))
    text = AsyncMock()
    with patch.object(module, "handle_pic_msg_send", image), patch.object(module, "handle_send", text):
        asyncio.run(module._send_user_info_text(bot, event, view("title-id")))
    image.assert_awaited_once_with(bot, event, "fixture-title.png", "称号：title\ntext")
    assert text.await_count == (0 if success else 1)


@pytest.mark.parametrize("random_background", [False, True])
def test_image_caption_failure_uses_same_rendered_bytes_for_pure_image(adapter, random_background):
    module, legacy, config = adapter
    config.xiuxian_info_img = random_background
    default, random = AsyncMock(return_value=b"image"), AsyncMock(return_value=b"image")
    caption, pure = AsyncMock(side_effect=RuntimeError("fixture caption failure")), AsyncMock()
    bot, event = bot_event()
    with (
        patch.object(legacy, "draw_user_info_img", random),
        patch.object(legacy, "draw_user_info_img_with_default_bg", default),
        patch.object(module, "handle_pic_msg_send", caption),
        patch.object(module, "handle_pic_send", pure),
    ):
        asyncio.run(module._send_user_info_image(bot, event, "active", {"称号": "title"}))
    assert random.await_count == int(random_background)
    assert default.await_count == int(not random_background)
    caption.assert_awaited_once_with(bot, event, b"image", "称号：title")
    pure.assert_awaited_once_with(bot, event, b"image")


@pytest.mark.parametrize("path", ["native", "title", "caption"])
def test_nonebot_control_flow_is_not_treated_as_delivery_failure(adapter, path):
    from nonebot.exception import FinishedException

    module, legacy, config = adapter
    bot, event = bot_event()
    config.markdown_status = path == "native"
    legacy.get_title_by_id.return_value = {"url": "fixture.png", "name": "title"}
    with (
        patch.object(module, "handle_send", AsyncMock(side_effect=FinishedException())),
        patch.object(module, "handle_pic_msg_send", AsyncMock(side_effect=FinishedException())),
        patch.object(module, "handle_pic_send", AsyncMock()) as pure,
        patch.object(module, "is_channel_event", return_value=False),
        patch.object(legacy, "draw_user_info_img_with_default_bg", AsyncMock(return_value=b"image")),
    ):
        with pytest.raises(FinishedException):
            if path == "caption":
                asyncio.run(module._send_user_info_image(bot, event, "active", {"称号": "title"}))
            else:
                asyncio.run(module._send_user_info_text(bot, event, view("title-id")))
    pure.assert_not_awaited()


def test_failed_primary_and_fallback_reply_are_logged_with_reference(adapter, caplog):
    module, _, _ = adapter
    bot, event = bot_event()
    service = SimpleNamespace(execute=AsyncMock(side_effect=RuntimeError("fixture projection")))
    send = AsyncMock(side_effect=RuntimeError("fixture delivery"))
    with (
        patch.object(module, "assign_bot", AsyncMock(return_value=(bot, None))),
        patch.object(module, "check_user", return_value=(True, {"user_id": "active"}, "")),
        patch.object(module, "command_service", return_value=service),
        patch("nonebot_plugin_xiuxian_2.adapters.nonebot.command_guard.report_exception", return_value="定位号：reference-real") as report,
        patch("nonebot_plugin_xiuxian_2.adapters.nonebot.message_helpers.handle_send", send),
    ):
        asyncio.run(module.xiuxian_message_(bot, event))
    assert report.call_count == 2
    assert report.call_args.kwargs["phase"] == "失败回复投递"
    send.assert_awaited_once_with(bot, event, "定位号：reference-real")


def test_native_links_keep_old_escaping_effect_names_and_buttons(adapter):
    module, _, _ = adapter
    assert module._md_cmd_link("[道友]\n下一行", "查看效果 技能") == (
        "[道友 下一行](mqqapi://aio/inlinecmd?command=%E6%9F%A5%E7%9C%8B%E6%95%88%E6%9E%9C%20%E6%8A%80%E8%83%BD&enter=false&reply=false)"
    )
    value = module._build_native_md_info({"道号": "道友", "称号": "无", "主修功法": "技能(一阶)", "修为": "100"})
    assert "称号:" not in value
    assert module._md_cmd_link("技能(一阶)", "查看效果 技能") in value
    assert module._md_cmd_link("图片版", "我的修仙信息图片版") in value
    assert value.split("\r")[0] == "道号: " + module._md_cmd_link("道友", "修仙改名")
