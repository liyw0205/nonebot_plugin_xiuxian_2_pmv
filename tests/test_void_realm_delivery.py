import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from nonebot_plugin_xiuxian_2.adapters.nonebot.void_realm import render
from nonebot_plugin_xiuxian_2.adapters.nonebot.delivery_transport import (
    NoneBotMessageTransport,
    configure_default_delivery_transport,
)
from nonebot_plugin_xiuxian_2.features.void_realm.screens import Screen, trace_lines

configure_default_delivery_transport()


class DeliveryTests(unittest.IsolatedAsyncioTestCase):
    async def test_capability_without_keyboard_keeps_footer_links_and_onebot_keeps_commands(self):
        from urllib.parse import parse_qs, urlsplit
        import re
        from nonebot_plugin_xiuxian_2.adapters.nonebot.void_realm import deliver_screen
        from nonebot_plugin_xiuxian_2.adapters.nonebot.qq.capabilities import QQCapabilities, QQCapabilityRegistry
        from nonebot_plugin_xiuxian_2.infrastructure.messaging.delivery import MessageDeliveryService
        from nonebot_plugin_xiuxian_2.adapters.nonebot.event_bridge import CompatMessageSegment
        screen = Screen(["旅人[甲](客)*"], [("撤退", "虚空幻境 撤退"), ("道具", "虚空幻境 道具")])
        screen.action("技能[甲]&乙", "虚空幻境 施放 技能[甲]&乙", "一次行动")
        delivery = MessageDeliveryService(
            transport=NoneBotMessageTransport(
                QQCapabilityRegistry(default=QQCapabilities(keyboard=False))
            )
        )
        delivery.reply = AsyncMock()
        bot = SimpleNamespace(self_id="no-keyboard")
        with patch("nonebot_plugin_xiuxian_2.adapters.nonebot.delivery_transport.is_qq_bot", return_value=True), patch.object(CompatMessageSegment, "_is_qq_bot", return_value=True):
            await deliver_screen(screen, bot, SimpleNamespace(), delivery)
        message = delivery.reply.await_args.args[2]
        self.assertEqual(message.type, "markdown")
        urls = re.findall(r"mqqapi://[^)]+", message.data["markdown"].content)
        targets = [parse_qs(urlsplit(url).query)["command"][0] for url in urls]
        self.assertEqual(len(targets), 3)
        self.assertTrue(targets[0].endswith("虚空幻境 施放 技能[甲]&乙"))
        self.assertTrue(targets[1].endswith("虚空幻境 撤退"))
        self.assertTrue(targets[2].endswith("虚空幻境 道具"))
        with patch("nonebot_plugin_xiuxian_2.adapters.nonebot.delivery_transport.is_qq_bot", return_value=False):
            await deliver_screen(screen, bot, SimpleNamespace(), delivery)
        fallback = delivery.reply.await_args.args[2]
        for command in ("虚空幻境 施放 技能[甲]&乙", "虚空幻境 撤退", "虚空幻境 道具"):
            self.assertEqual(fallback.count(command), 1)
        self.assertNotIn("mqqapi", fallback)

    async def test_inline_titles_prefix_and_literal_fields_do_not_repeat_actions(self):
        from urllib.parse import parse_qs, urlsplit
        import re
        screen = Screen(["旅人[甲](客)* · 战斗"], [("撤退（50%）", "虚空幻境 撤退"), ("战斗道具", "虚空幻境 道具")])
        screen.heading("本回合")
        screen.action("攻击", "虚空幻境 攻击", "不消耗能量")
        screen.action("棘毒刺", "虚空幻境 施放 棘毒刺", "攻击倍率70%，命中加2毒；耗1能量")
        markdown, fallback, rows = render(screen, {"/"})
        self.assertIn("**本回合**", markdown)
        self.assertIn(r"旅人\[甲\]\(客\)\*", markdown)
        urls = re.findall(r"mqqapi://[^)]+", markdown)
        decoded = [parse_qs(urlsplit(url).query) for url in urls]
        self.assertEqual([entry["command"][0] for entry in decoded], ["/虚空幻境 攻击", "/虚空幻境 施放 棘毒刺"])
        self.assertTrue(all(entry["enter"] == ["false"] and entry["reply"] == ["false"] for entry in decoded))
        self.assertEqual(rows[0][0][1], "/虚空幻境 撤退")
        self.assertNotIn("mqqapi", fallback)
        self.assertNotIn("**", fallback)
        self.assertIn("攻击：/虚空幻境 攻击", fallback)
        self.assertNotIn("%40", markdown)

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
            with patch("nonebot_plugin_xiuxian_2.adapters.nonebot.delivery_transport.is_qq_bot", return_value=True), patch.object(CompatMessageSegment, "_is_qq_bot", return_value=True):
                await delivery.reply_enhanced(bot, SimpleNamespace(scene=scene), markdown=markdown, fallback_text=fallback, keyboard_rows=rows)
            message = delivery.reply.await_args.args[2]
            self.assertEqual([segment.type for segment in message], ["markdown", "keyboard"])
            self.assertIn("mqqapi://aio/inlinecmd", str(message[0].data))
            keyboard = message[1].data["keyboard"].model_dump()
            for row in keyboard["content"]["rows"]:
                for button in row["buttons"]:
                    self.assertFalse(button["action"]["enter"])
                    self.assertFalse(button["action"]["reply"])
            self.assertIn("虚空幻境 攻击", str(keyboard))
            self.assertNotIn("虚空幻境 技能", str(keyboard))
        delivery.reply.reset_mock()
        delivery.reply.side_effect = [RuntimeError("mock send failure"), "fallback sent"]
        with patch("nonebot_plugin_xiuxian_2.adapters.nonebot.delivery_transport.is_qq_bot", return_value=True), patch.object(CompatMessageSegment, "_is_qq_bot", return_value=True):
            await delivery.reply_enhanced(bot, SimpleNamespace(), markdown=markdown, fallback_text=fallback, keyboard_rows=rows)
        self.assertEqual(delivery.reply.await_args.args[2], fallback)
        self.assertNotIn("@run.2.1000.vr_1", fallback)
        delivery.reply.side_effect = None
        with patch("nonebot_plugin_xiuxian_2.adapters.nonebot.delivery_transport.is_qq_bot", return_value=False):
            await delivery.reply_enhanced(bot, SimpleNamespace(), markdown=markdown, fallback_text=fallback, keyboard_rows=rows)
        self.assertEqual(delivery.reply.await_args.args[2], fallback)

    async def test_retreat_trace_uses_percent_not_basis_points(self):
        self.assertIn("30%", trace_lines([{"turn": 2, "actor": "player", "event": "retreat", "probability": 3000, "success": True}])[0])
