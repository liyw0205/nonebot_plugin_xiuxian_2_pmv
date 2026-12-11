from __future__ import annotations

import unittest

from nonebot_plugin_xiuxian_2.adapters.nonebot.context import CommandContext
from nonebot_plugin_xiuxian_2.core import DeliveryResult
from nonebot_plugin_xiuxian_2.core.ports import (
    PlatformCapabilities,
    PlatformContext,
)


class PlatformContractTests(unittest.TestCase):
    def test_context_keeps_real_identity_without_framework_objects(self) -> None:
        command = CommandContext(
            platform="onebot",
            scene="group",
            group_id="g-7",
            user_id="u-9",
            message_id="m-11",
            raw_event=object(),
            bot=object(),
        )

        context = command.to_platform_context()

        self.assertEqual(
            context,
            PlatformContext(
                platform="onebot",
                scene="group",
                group_id="g-7",
                user_id="u-9",
                message_id="m-11",
            ),
        )
        self.assertFalse(hasattr(context, "raw_event"))
        self.assertFalse(hasattr(context, "bot"))

        source = {"tenant": "onebot"}
        normalized = PlatformContext("onebot", "private", extensions=source)
        source["tenant"] = "changed"
        self.assertEqual(normalized.extensions["tenant"], "onebot")
        with self.assertRaises(TypeError):
            normalized.extensions["tenant"] = "changed"

    def test_context_can_represent_channel_and_reply_identity(self) -> None:
        context = PlatformContext(
            platform="qq",
            scene="channel",
            user_id="u-1",
            channel_id="c-1",
            account_id="bot-1",
            message_id="m-1",
            reply_to_message_id="m-0",
            event_id="e-1",
        )

        self.assertEqual(context.channel_id, "c-1")
        self.assertEqual(context.reply_to_message_id, "m-0")
        self.assertEqual(context.event_id, "e-1")

    def test_context_preserves_channel_ids_and_real_reply_references(self) -> None:
        class QQChannelEvent:
            __module__ = "nonebot.adapters.qq.event"

            type = "AT_MESSAGE_CREATE"
            channel_id = "channel-1"
            guild_id = "guild-1"
            user_id = "user-1"
            message_id = "message-1"
            message_reference_id = "reference-1"

        context = CommandContext(
            platform="qq",
            scene="channel",
            group_id="guild-1",
            user_id="user-1",
            message_id="message-1",
            raw_event=QQChannelEvent(),
        ).to_platform_context()

        self.assertEqual(context.scene, "channel_group")
        self.assertIsNone(context.group_id)
        self.assertEqual(context.channel_id, "channel-1")
        self.assertEqual(context.reply_to_message_id, "reference-1")

    def test_capabilities_are_explicit_and_unknown_features_are_unsupported(self) -> None:
        capabilities = PlatformCapabilities(
            "qq",
            frozenset({"text", "image", "reply"}),
        )

        self.assertTrue(capabilities.supports("reply"))
        self.assertFalse(capabilities.supports("group_member"))

    def test_delivery_result_preserves_known_rejection_reason_and_subject(self) -> None:
        result = DeliveryResult(
            status="rejected",
            reason="platform capability is unavailable",
            subject="markdown",
            error_code="unsupported_capability",
        )

        self.assertFalse(result.ok)
        self.assertEqual(result.reason, "platform capability is unavailable")
        self.assertEqual(result.subject, "markdown")
        self.assertEqual(result.error_code, "unsupported_capability")


if __name__ == "__main__":
    unittest.main()
