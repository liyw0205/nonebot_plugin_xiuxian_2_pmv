from __future__ import annotations

import unittest

from nonebot_plugin_xiuxian_2.adapters.nonebot.context import (
    CommandContext as NoneBotContextCompatibilityName,
    NoneBotCommandContext,
    context_from_event,
)
from nonebot_plugin_xiuxian_2.core import DeliveryOutcome, DeliveryResult, SendRequest, SendResult
from nonebot_plugin_xiuxian_2.core.messaging import DeliveryOutcome as CoreDeliveryOutcome
from nonebot_plugin_xiuxian_2.core.messaging import SendRequest as CoreSendRequest
from nonebot_plugin_xiuxian_2.core.messaging import SendResult as CoreSendResult
from nonebot_plugin_xiuxian_2.infrastructure.messaging import DeliveryOutcome as LegacyDeliveryOutcome
from nonebot_plugin_xiuxian_2.infrastructure.messaging.models import (
    SendRequest as LegacySendRequest,
    SendResult as LegacySendResult,
)
from nonebot_plugin_xiuxian_2.core.ports import (
    CommandContext,
    PlatformCapabilities,
    PlatformContext,
)


class PlatformContractTests(unittest.TestCase):
    def test_context_keeps_real_identity_without_framework_objects(self) -> None:
        context = CommandContext(
            platform="onebot",
            scene="group",
            group_id="g-7",
            user_id="u-9",
            message_id="m-11",
        )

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
        self.assertIs(CommandContext, PlatformContext)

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

    def test_nonebot_context_wrapper_stays_adapter_owned(self) -> None:
        wrapper = NoneBotContextCompatibilityName(
            platform="onebot", scene="group", group_id="g-1", user_id="u-1",
            message_id="m-1", raw_event=object(), bot=object(),
        )

        self.assertIs(NoneBotContextCompatibilityName, NoneBotCommandContext)
        self.assertIsInstance(wrapper.to_command_context(), CommandContext)
        self.assertFalse(hasattr(wrapper.to_command_context(), "raw_event"))

    def test_context_preserves_channel_ids_and_real_reply_references(self) -> None:
        class QQChannelEvent:
            __module__ = "nonebot.adapters.qq.event"

            type = "AT_MESSAGE_CREATE"
            channel_id = "channel-1"
            guild_id = "guild-1"
            user_id = "user-1"
            message_id = "message-1"
            message_reference_id = "reference-1"

        context = context_from_event(QQChannelEvent()).to_command_context()

        self.assertEqual(context.scene, "channel_group")
        self.assertIsNone(context.group_id)
        self.assertEqual(context.channel_id, "channel-1")
        self.assertEqual(context.reply_to_message_id, "reference-1")

    def test_messaging_dtos_are_core_owned_with_legacy_imports_preserved(self) -> None:
        self.assertIs(DeliveryOutcome, CoreDeliveryOutcome)
        self.assertIs(LegacyDeliveryOutcome, CoreDeliveryOutcome)
        self.assertIs(SendRequest, CoreSendRequest)
        self.assertIs(LegacySendRequest, CoreSendRequest)
        self.assertIs(SendResult, CoreSendResult)
        self.assertIs(LegacySendResult, CoreSendResult)

        request = SendRequest(
            "group", "g-1", "hello", reference_id="ref-1", source_message_id="source-1"
        )
        result = SendResult("out-1", "ref-2", {"message_id": "out-1"})
        self.assertEqual((request.reference_id, request.source_message_id), ("ref-1", "source-1"))
        self.assertEqual((result.message_id, result.reference_id), ("out-1", "ref-2"))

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
