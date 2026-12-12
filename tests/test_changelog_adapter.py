import asyncio
from io import BytesIO
from types import SimpleNamespace
import threading
from unittest.mock import AsyncMock, Mock, patch

import pytest

from nonebot_plugin_xiuxian_2.core.result import ReplyPlan
from nonebot_plugin_xiuxian_2.features.info.changelog_command_service import ChangelogImage


@pytest.fixture
def adapter():
    import nonebot

    try:
        nonebot.get_driver()
    except ValueError:
        nonebot.init()
    from nonebot_plugin_xiuxian_2.adapters.nonebot import changelog
    from nonebot_plugin_xiuxian_2.features.info.presentation import changelog_command

    return changelog, changelog_command


def bot_event():
    bot = SimpleNamespace(self_id="account", adapter=SimpleNamespace(get_name=lambda: "fake"))
    event = SimpleNamespace(get_user_id=lambda: "real", user_id="real", group_id="group",
                            message_id="message", message_reference={"message_id": "reference"}, event_id="event")
    return bot, event


def test_factory_and_facade_keep_original_bindings_and_same_matcher(adapter):
    module, legacy = adapter
    service = module.command_service()
    assert service.commits is legacy.get_commits and service.render is legacy.create_changelog_image
    assert module.changelog is legacy.changelog and module.changelog_ is legacy.changelog_
    assert module._read_generated_image is legacy._read_generated_image
    assert module._delete_generated_image is legacy._delete_generated_image
    assert not hasattr(module, "check_user")


def test_context_keeps_qq_message_reference_and_event_ids_separate(adapter):
    module, _ = adapter
    bot, event = bot_event()
    del event.message_id
    event.id = "qq-message"
    value = module._context(bot, event)
    assert (value.user_id, value.account_id, value.group_id, value.message_id,
            value.reply_to_message_id, value.event_id) == ("real", "account", "group", "qq-message", "reference", "event")
    del event.id
    assert module._context(bot, event).message_id is None


def test_handler_keeps_loading_query_render_send_order_original_event_and_finish(adapter):
    from nonebot.exception import FinishedException

    module, legacy = adapter
    bot, event = bot_event()
    calls, observed = [], []
    bridge = module._context

    def context(bot, event):
        value = bridge(bot, event)
        observed.append(value)
        return value

    async def text(bot_value, event_value, value):
        assert bot_value is bot and event_value is event
        calls.append("loading")

    async def image(bot_value, event_value, value):
        assert bot_value is bot and event_value is event and value.getvalue() == b"image"
        calls.append("image")

    with (
        patch.object(module, "assign_bot", AsyncMock(return_value=(bot, None))),
        patch.object(module, "_context", context),
        patch.object(legacy, "get_commits", side_effect=lambda page: calls.append(("query", page)) or [{}]),
        patch.object(legacy, "create_changelog_image", side_effect=lambda rows, page: calls.append(("render", page)) or b"image"),
        patch.object(module, "handle_send", text), patch.object(module, "handle_pic_send", image),
    ):
        with pytest.raises(FinishedException):
            asyncio.run(module.changelog_(bot, event, SimpleNamespace(extract_plain_text=lambda: " 2 ")))
    assert calls == ["loading", ("query", 2), ("render", 2), "image"]
    assert (observed[0].message_id, observed[0].reply_to_message_id, observed[0].event_id) == ("message", "reference", "event")


@pytest.mark.parametrize("argument", ["-1", "abc", "²"])
def test_known_parameter_rejection_sends_once_before_external_work(adapter, argument, caplog):
    from nonebot.exception import FinishedException

    module, legacy = adapter
    bot, event = bot_event()
    with (
        patch.object(module, "assign_bot", AsyncMock(return_value=(bot, None))),
        patch.object(legacy, "get_commits") as query, patch.object(legacy, "create_changelog_image") as render,
        patch.object(module, "handle_send", AsyncMock()) as send,
    ):
        with pytest.raises(FinishedException):
            asyncio.run(module.changelog_(bot, event, SimpleNamespace(extract_plain_text=lambda: argument)))
    send.assert_awaited_once_with(bot, event, "页码格式错误，请发送：更新日志 1")
    query.assert_not_called()
    render.assert_not_called()
    assert "reason=changelog_page_invalid subject=page" in caplog.text


def test_unsupported_image_keeps_specific_reply_and_no_image_send(adapter, caplog):
    module, _ = adapter
    bot, event = bot_event()
    with patch.object(module, "handle_send", AsyncMock()) as text, patch.object(module, "handle_pic_send", AsyncMock()) as image:
        asyncio.run(module.send(bot, event, ReplyPlan(ChangelogImage(1, object()))))
    assert "生成更新日志图片失败：不支持的图片类型 <class 'object'>" == text.await_args.args[2]
    image.assert_not_awaited()
    assert "reason=changelog_image_type_invalid subject=image" in caplog.text


@pytest.mark.parametrize("as_string", [False, True])
def test_generated_path_is_deleted_only_after_success_and_real_send_result_is_preserved(adapter, tmp_path, as_string):
    module, _ = adapter
    bot, event = bot_event()
    path = tmp_path / "generated.png"
    path.write_bytes(b"image")
    response = {"message_id": "real-send-response"}

    async def image(bot_value, event_value, buffer):
        assert bot_value is bot and event_value is event and path.exists() and buffer.getvalue() == b"image"
        return response

    with patch.object(module, "handle_pic_send", image):
        result = asyncio.run(module.send(bot, event, ReplyPlan(ChangelogImage(1, str(path) if as_string else path))))
    assert result is response and not path.exists()


def test_delivery_failure_does_not_delete_generated_path(adapter, tmp_path):
    module, _ = adapter
    bot, event = bot_event()
    path = tmp_path / "generated.png"
    path.write_bytes(b"image")
    with patch.object(module, "handle_pic_send", AsyncMock(side_effect=RuntimeError("delivery"))):
        with pytest.raises(RuntimeError, match="delivery"):
            asyncio.run(module.send(bot, event, ReplyPlan(ChangelogImage(1, path))))
    assert path.read_bytes() == b"image"


def test_file_read_and_delete_run_off_event_loop(adapter, tmp_path):
    module, _ = adapter
    bot, event = bot_event()
    main = threading.get_ident()
    path = tmp_path / "generated.png"
    workers = []

    def read(value):
        workers.append(threading.get_ident())
        return BytesIO(b"image"), path

    def delete(value):
        assert value is path
        workers.append(threading.get_ident())

    with patch.object(module, "_read_generated_image", read), patch.object(module, "_delete_generated_image", delete), \
            patch.object(module, "handle_pic_send", AsyncMock()):
        asyncio.run(module.send(bot, event, ReplyPlan(ChangelogImage(1, path))))
    assert len(workers) == 2 and all(worker != main for worker in workers)


def test_cleanup_failure_is_logged_without_resending_or_faking_delivery_failure(adapter, tmp_path, caplog):
    module, _ = adapter
    bot, event = bot_event()
    path = tmp_path / "generated.png"
    path.write_bytes(b"image")
    response = object()
    with patch.object(module, "_delete_generated_image", side_effect=OSError("fixture cleanup")), \
            patch.object(module, "handle_pic_send", AsyncMock(return_value=response)) as image:
        result = asyncio.run(module.send(bot, event, ReplyPlan(ChangelogImage(1, path))))
    assert result is response and path.exists() and image.await_count == 1
    assert "删除更新日志缓存图片失败" in caplog.text and "fixture cleanup" in caplog.text


@pytest.mark.parametrize("phase", ["loading", "query", "render", "image", "cleanup"])
def test_nonebot_control_flow_remains_raising_not_a_failure_reply(adapter, tmp_path, phase):
    from nonebot.exception import FinishedException

    module, legacy = adapter
    bot, event = bot_event()
    path = tmp_path / "generated.png"
    path.write_bytes(b"image")
    error = FinishedException()
    with (
        patch.object(module, "assign_bot", AsyncMock(return_value=(bot, None))),
        patch.object(legacy, "get_commits", Mock(return_value=[{}], side_effect=error if phase == "query" else None)),
        patch.object(legacy, "create_changelog_image", Mock(return_value=path, side_effect=error if phase == "render" else None)),
        patch.object(module, "handle_send", AsyncMock(side_effect=error if phase == "loading" else None)),
        patch.object(module, "handle_pic_send", AsyncMock(side_effect=error if phase == "image" else None)),
        patch.object(module, "_delete_generated_image", Mock(side_effect=error if phase == "cleanup" else None)),
        patch("nonebot_plugin_xiuxian_2.adapters.nonebot.command_guard.report_exception") as report,
    ):
        with pytest.raises(FinishedException) as caught:
            asyncio.run(module.changelog_(bot, event, SimpleNamespace(extract_plain_text=lambda: "")))
    assert caught.value is error
    report.assert_not_called()


def test_failed_loading_and_failed_diagnostic_are_both_reported_without_starting_query(adapter):
    module, legacy = adapter
    bot, event = bot_event()
    with (
        patch.object(module, "assign_bot", AsyncMock(return_value=(bot, None))),
        patch.object(module, "handle_send", AsyncMock(side_effect=RuntimeError("loading"))),
        patch.object(legacy, "get_commits") as query,
        patch("nonebot_plugin_xiuxian_2.adapters.nonebot.message_helpers.handle_send", AsyncMock(side_effect=RuntimeError("diagnostic"))) as diagnostic,
        patch("nonebot_plugin_xiuxian_2.adapters.nonebot.command_guard.report_exception", return_value="定位号：fixture") as report,
    ):
        asyncio.run(module.changelog_(bot, event, SimpleNamespace(extract_plain_text=lambda: "")))
    query.assert_not_called()
    diagnostic.assert_awaited_once_with(bot, event, "定位号：fixture")
    assert report.call_count == 2 and report.call_args.kwargs["phase"] == "失败回复投递"


def test_real_image_helper_preserves_transport_response(adapter):
    from nonebot_plugin_xiuxian_2.adapters.nonebot import message_helpers
    from nonebot_plugin_xiuxian_2.core.messaging import SendResult

    module, _ = adapter
    bot, event = bot_event()
    response = SendResult("transport-message", "transport-reference", {"id": "transport-message"})
    with patch.object(message_helpers, "_should_reference_reply", return_value=False), \
            patch.object(message_helpers.delivery_service, "reply", AsyncMock(return_value=response)):
        result = asyncio.run(module.send(bot, event, ReplyPlan(ChangelogImage(1, b"image"))))
    assert result is response


def test_real_image_delivery_failure_keeps_cache_and_does_not_send_raw_exception(adapter, tmp_path):
    from nonebot_plugin_xiuxian_2.adapters.nonebot import message_helpers

    module, _ = adapter
    bot, event = bot_event()
    path = tmp_path / "generated.png"
    path.write_bytes(b"image")
    with patch.object(message_helpers, "_should_reference_reply", return_value=False), \
            patch.object(message_helpers.delivery_service, "reply", AsyncMock(
                side_effect=[RuntimeError("private transport fixture"), {"message_id": "raw-error-reply"}],
            )) as delivery:
        with pytest.raises(RuntimeError, match="private transport fixture"):
            asyncio.run(module.send(bot, event, ReplyPlan(ChangelogImage(1, path))))
    assert path.exists() and delivery.await_count == 1


def test_missing_image_transport_response_is_not_claimed_as_success(adapter, tmp_path):
    from nonebot_plugin_xiuxian_2.adapters.nonebot import message_helpers

    module, _ = adapter
    bot, event = bot_event()
    path = tmp_path / "generated.png"
    path.write_bytes(b"image")
    with patch.object(message_helpers, "_should_reference_reply", return_value=False), \
            patch.object(message_helpers.delivery_service, "reply", AsyncMock(return_value=None)):
        with pytest.raises(RuntimeError, match="no response"):
            asyncio.run(module.send(bot, event, ReplyPlan(ChangelogImage(1, path))))
    assert path.exists()


@pytest.mark.parametrize("reference", [False, True])
def test_real_image_helper_does_not_retry_nonebot_control_flow(adapter, reference):
    from nonebot.exception import FinishedException
    from nonebot_plugin_xiuxian_2.adapters.nonebot import message_helpers

    module, _ = adapter
    bot, event = bot_event()
    error = FinishedException()
    with patch.object(message_helpers, "_should_reference_reply", return_value=reference), \
            patch.object(message_helpers.delivery_service, "reply", AsyncMock(side_effect=error)) as delivery:
        with pytest.raises(FinishedException) as caught:
            asyncio.run(module.send(bot, event, ReplyPlan(ChangelogImage(1, b"image"))))
    assert caught.value is error and delivery.await_count == 1


def test_real_image_reference_failure_keeps_plain_fallback_and_result(adapter):
    from nonebot_plugin_xiuxian_2.adapters.nonebot import message_helpers
    from nonebot_plugin_xiuxian_2.core.messaging import SendResult

    module, _ = adapter
    bot, event = bot_event()
    response = SendResult("sent-message", None, {"message_id": "sent-message"})
    with patch.object(message_helpers, "_should_reference_reply", return_value=True), \
            patch.object(message_helpers.delivery_service, "reply", AsyncMock(
                side_effect=[RuntimeError("reference fixture"), response],
            )) as delivery:
        result = asyncio.run(module.send(bot, event, ReplyPlan(ChangelogImage(1, b"image"))))
    assert result is response
    assert [call.kwargs["include_reference"] for call in delivery.await_args_list] == [True, False]
    assert all(call.args[:2] == (bot, event) for call in delivery.await_args_list)


def test_real_image_not_group_member_failure_is_not_retried_or_reported_as_success(adapter):
    from nonebot_plugin_xiuxian_2.adapters.nonebot import message_helpers

    module, _ = adapter
    bot, event = bot_event()
    error = RuntimeError("not group member fixture")
    with patch.object(message_helpers, "_should_reference_reply", return_value=True), \
            patch.object(message_helpers, "is_qq_bot_not_group_member", return_value=True), \
            patch.object(message_helpers.delivery_service, "reply", AsyncMock(side_effect=error)) as delivery:
        with pytest.raises(RuntimeError) as caught:
            asyncio.run(module.send(bot, event, ReplyPlan(ChangelogImage(1, b"image"))))
    assert caught.value is error and delivery.await_count == 1
