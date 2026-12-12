from __future__ import annotations

import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

from nonebot_plugin_xiuxian_2.core.messaging import SendRequest
from nonebot_plugin_xiuxian_2.infrastructure.messaging.delivery import MessageDeliveryService
from nonebot_plugin_xiuxian_2.infrastructure.messaging.media import MediaInput, ResolvedMedia


class _Capabilities:
    def get(self, _bot):
        return SimpleNamespace(markdown=True, keyboard=True)


class _FakeTransport:
    def __init__(self):
        self.capabilities = _Capabilities()
        self.send_group_message = AsyncMock(
            return_value={"id": "sent-message", "ref_idx": "sent-reference"}
        )
        self.send_private_message = AsyncMock(return_value={"id": "private-message"})
        self.send_channel_message = AsyncMock(return_value={"id": "channel-message"})
        self.send_channel_private_message = AsyncMock(return_value={"id": "dm-message"})
        self.send_event_message = AsyncMock(return_value={"id": "event-message"})
        self.record_send_message = Mock()
        self.build_markdown = Mock(side_effect=lambda _bot, text, button: ("markdown", text, button))
        self.build_markdown_keyboard = Mock(
            side_effect=lambda _bot, text, rows: ("keyboard", text, rows)
        )
        self.build_media_segment = Mock(
            side_effect=lambda _bot, media: ("media", media.media_type, media.filename)
        )
        self.delete_message = AsyncMock(return_value=True)
        self.next_message_sequence = Mock(return_value=1234)
        self.classify_error = Mock(return_value=("unknown", False))
        self.is_sequence_conflict = Mock(return_value=False)

    def get_chat_scene(self, event):
        return event.scene

    def get_group_id(self, event):
        return event.group_id

    def get_message_reference_id(self, event):
        return event.reference_id

    def get_source_message_id(self, event):
        return event.message_id

    def get_event_id(self, event):
        return getattr(event, "event_id", None)

    def get_guild_id(self, event):
        return getattr(event, "guild_id", None)

    def get_user_id(self, event):
        return event.user_id

    def is_qq_bot(self, _bot):
        return True

    def supports(self, _bot, capability):
        return capability in {"message_sequence", "markdown", "keyboard"}

    @staticmethod
    def prepare_markdown(markdown, rows):
        return markdown, rows

    @staticmethod
    def extract_result_message_id(result):
        return str(result.get("id") or "")

    @staticmethod
    def extract_result_reference_id(result):
        return str(result.get("ref_idx") or "")

    @staticmethod
    def is_audit_exception(exc):
        return hasattr(exc, "audit_id")

    @staticmethod
    def get_audit_id(exc):
        return str(getattr(exc, "audit_id", "") or "") or None

    @staticmethod
    async def resolve_audit_result(_exc, _timeout):
        return False, None

    @staticmethod
    def is_audit_passed(_result):
        return False

    @staticmethod
    def audit_failure_detail(_result):
        return ""


class DeliveryTransportTests(unittest.IsolatedAsyncioTestCase):
    async def test_reply_preserves_host_source_reference_and_result_ids(self):
        transport = _FakeTransport()
        service = MessageDeliveryService(transport=transport)
        event = SimpleNamespace(
            scene="group",
            group_id="group-1",
            user_id="user-1",
            message_id="source-message",
            reference_id="reply-reference",
        )

        result = await service.reply(object(), event, "hello")

        self.assertEqual(result.message_id, "sent-message")
        self.assertEqual(result.reference_id, "sent-reference")
        transport.send_group_message.assert_awaited_once()
        sent = transport.send_group_message.await_args.kwargs
        self.assertEqual(sent["group_id"], "group-1")
        self.assertEqual(sent["message"], "hello")
        self.assertEqual(sent["message_reference_id"], "reply-reference")
        self.assertEqual(sent["source_message_id"], "source-message")

    async def test_markdown_keyboard_is_built_by_host_transport(self):
        transport = _FakeTransport()
        service = MessageDeliveryService(transport=transport)
        event = SimpleNamespace(
            scene="group",
            group_id="group-2",
            user_id="user-2",
            message_id="source-2",
            reference_id="reference-2",
        )

        await service.reply_enhanced(
            object(),
            event,
            markdown="**state**",
            fallback_text="state",
            keyboard_rows=[[ ("View", "/state") ]],
            button_id="fallback-button",
        )

        transport.build_markdown_keyboard.assert_called_once_with(
            unittest.mock.ANY, "**state**", [[("View", "/state")]]
        )
        self.assertEqual(
            transport.send_group_message.await_args.kwargs["message"],
            ("keyboard", "**state**", [[("View", "/state")]]),
        )
        self.assertNotIn(
            "message_reference_id", transport.send_group_message.await_args.kwargs
        )

    async def test_channel_result_recording_and_recall_keep_real_ids(self):
        transport = _FakeTransport()
        service = MessageDeliveryService(transport=transport)
        bot = object()

        result = await service.send(
            bot,
            SendRequest("channel_group", "channel-1", "hello", source_message_id="source-3"),
        )
        recalled = await service.recall(
            bot,
            scene="channel_group",
            message_id=result.message_id,
            group_id="channel-1",
        )

        self.assertEqual(result.message_id, "channel-message")
        self.assertTrue(recalled)
        transport.send_channel_message.assert_awaited_once_with(
            bot, channel_id="channel-1", message="hello", msg_id="source-3"
        )
        self.assertEqual(
            transport.record_send_message.call_args.kwargs["message_id"],
            "channel-message",
        )
        transport.delete_message.assert_awaited_once_with(
            bot,
            scene="channel_group",
            message_id="channel-message",
            group_id="channel-1",
            user_id="",
        )

    async def test_media_resolution_stays_neutral_and_segment_is_host_built(self):
        transport = _FakeTransport()
        resolver = SimpleNamespace(
            resolve=AsyncMock(
                return_value=ResolvedMedia(
                    media_type="image",
                    content=b"image-bytes",
                    filename="portrait.png",
                    content_type="image/png",
                    cache_key="cache-key",
                )
            )
        )
        service = MessageDeliveryService(transport=transport, media=resolver)
        event = SimpleNamespace(
            scene="private",
            group_id=None,
            user_id="user-4",
            message_id="source-4",
            reference_id=None,
        )

        result = await service.reply_media(
            object(), event, MediaInput(b"image-bytes", "image", "portrait.png")
        )

        resolver.resolve.assert_awaited_once()
        transport.build_media_segment.assert_called_once()
        self.assertEqual(
            transport.build_media_segment.call_args.args[1].filename,
            "portrait.png",
        )
        self.assertEqual(result.message_id, "private-message")


if __name__ == "__main__":
    unittest.main()
