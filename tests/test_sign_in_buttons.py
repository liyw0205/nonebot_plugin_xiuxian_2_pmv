"""Sign-in actions survive both Markdown keyboards and plain-text fallback."""

import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from nonebot_plugin_xiuxian_2.adapters.nonebot.gateway import NoneBotMessageGateway
from nonebot_plugin_xiuxian_2.core.result import INTENT_MARKDOWN, OperationOutcome, ReplyPlan
from nonebot_plugin_xiuxian_2.features.sign_in.application import SignInApplication


ACTIONS = (("修仙签到", "修仙签到"), ("鸿运", "鸿运"), ("帮助", "修仙帮助"))


class SignInButtonTests(unittest.IsolatedAsyncioTestCase):
    def make_plan(self, outcome):
        # Exercise the actual reply builder without writing a database or claiming a reward.
        application = SimpleNamespace(
            claim=lambda **kwargs: outcome,
            calendar_text=lambda user_id: "签到日历",
        )
        return SignInApplication.reply(application, user_id="test-user")

    def test_success_and_already_signed_keep_text_calendar_and_buttons(self):
        for outcome in (
            OperationOutcome.applied("op", "sign_in", granted={"stone": 100}),
            OperationOutcome.rejected("op", "sign_in", "今天已签到", code="already_signed"),
        ):
            with self.subTest(status=outcome.status):
                plan = self.make_plan(outcome)
                self.assertEqual(plan.buttons, ACTIONS)
                self.assertEqual(plan.intent, INTENT_MARKDOWN)
                self.assertIn("签到日历", plan.content)
                self.assertIn(outcome.message or "获取100块灵石", plan.content)

    async def test_markdown_forwards_three_actions_without_changing_body(self):
        delivery = SimpleNamespace(reply=AsyncMock(), reply_enhanced=AsyncMock(return_value="sent"))
        context = SimpleNamespace(bot=object(), raw_event=object())
        plan = self.make_plan(OperationOutcome.applied("op", "sign_in", granted={"stone": 100}))
        with patch("nonebot_plugin_xiuxian_2.adapters.nonebot.gateway.plain_text_fallback", return_value="签到成功"):
            await NoneBotMessageGateway(delivery).send(context, plan)
        kwargs = delivery.reply_enhanced.call_args.kwargs
        self.assertEqual(kwargs["markdown"], plan.content)
        self.assertEqual(kwargs["keyboard_rows"], [list(ACTIONS)])
        self.assertIn("操作：修仙签到；鸿运；修仙帮助", kwargs["fallback_text"])
        delivery.reply.assert_not_called()

    async def test_no_enhanced_sender_keeps_commands_in_plain_reply(self):
        delivery = SimpleNamespace(reply=AsyncMock(return_value="sent"))
        context = SimpleNamespace(bot=object(), raw_event=object())
        plan = ReplyPlan("今天已签到", intent=INTENT_MARKDOWN, buttons=ACTIONS)
        await NoneBotMessageGateway(delivery).send(context, plan)
        self.assertEqual(delivery.reply.call_args.args[2], "今天已签到\n操作：修仙签到；鸿运；修仙帮助")

    async def test_existing_plain_plan_does_not_gain_buttons(self):
        delivery = SimpleNamespace(reply=AsyncMock(return_value="sent"))
        context = SimpleNamespace(bot=object(), raw_event=object())
        await NoneBotMessageGateway(delivery).send(context, ReplyPlan("原有回复"))
        self.assertEqual(delivery.reply.call_args.args[2], "原有回复")
