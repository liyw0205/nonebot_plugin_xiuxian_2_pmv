import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from nonebot_plugin_xiuxian_2.adapters.nonebot.void_realm import render
from nonebot_plugin_xiuxian_2.features.void_realm.screens import Screen, trace_lines


class DeliveryTests(unittest.IsolatedAsyncioTestCase):
    async def test_real_delivery_constructs_qq_segments_and_falls_back_with_same_actions(self):
        import nonebot
        nonebot.init()
        from nonebot_plugin_xiuxian_2.infrastructure.messaging.delivery import MessageDeliveryService
        from nonebot_plugin_xiuxian_2.adapters.nonebot.event_bridge import CompatMessageSegment

        screen = Screen(["旅人[甲] · 第1轮"], [("普攻", "虚空幻境 攻击 @run.2.1000.vr_1")], [("技能详情", "虚空幻境 技能 S01")])
        markdown, fallback, rows = render(screen)
        bot = SimpleNamespace(self_id="void-mock")
        delivery = MessageDeliveryService()
        delivery.reply = AsyncMock(return_value="sent")
        for scene in ("group", "private"):
            with patch("nonebot_plugin_xiuxian_2.infrastructure.messaging.delivery.is_qq_bot", return_value=True), patch.object(CompatMessageSegment, "_is_qq_bot", return_value=True):
                await delivery.reply_enhanced(bot, SimpleNamespace(scene=scene), markdown=markdown, fallback_text=fallback, keyboard_rows=rows)
            message = delivery.reply.await_args.args[2]
            self.assertEqual([segment.type for segment in message], ["markdown", "keyboard"])
            self.assertIn("mqqapi://aio/inlinecmd", str(message[0].data))
            keyboard = message[1].data["keyboard"].model_dump()
            self.assertIn("虚空幻境 攻击", str(keyboard))
            self.assertNotIn("虚空幻境 技能", str(keyboard))
        delivery.reply.reset_mock()
        delivery.reply.side_effect = [RuntimeError("mock send failure"), "fallback sent"]
        with patch("nonebot_plugin_xiuxian_2.infrastructure.messaging.delivery.is_qq_bot", return_value=True), patch.object(CompatMessageSegment, "_is_qq_bot", return_value=True):
            await delivery.reply_enhanced(bot, SimpleNamespace(), markdown=markdown, fallback_text=fallback, keyboard_rows=rows)
        self.assertEqual(delivery.reply.await_args.args[2], fallback)
        self.assertIn("@run.2.1000.vr_1", fallback)
        delivery.reply.side_effect = None
        with patch("nonebot_plugin_xiuxian_2.infrastructure.messaging.delivery.is_qq_bot", return_value=False):
            await delivery.reply_enhanced(bot, SimpleNamespace(), markdown=markdown, fallback_text=fallback, keyboard_rows=rows)
        self.assertEqual(delivery.reply.await_args.args[2], fallback)

    async def test_retreat_trace_uses_percent_not_basis_points(self):
        self.assertIn("30%", trace_lines([{"turn": 2, "actor": "player", "event": "retreat", "probability": 3000, "success": True}])[0])
