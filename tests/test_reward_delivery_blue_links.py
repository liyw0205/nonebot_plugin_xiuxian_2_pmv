import asyncio
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

import nonebot

nonebot.init()

from nonebot_plugin_xiuxian_2.adapters.nonebot.markdown import build_md_command_link, strip_md_command_links
from nonebot_plugin_xiuxian_2.features.boss.purchase_command_replies import render_boss_purchase_reply
from nonebot_plugin_xiuxian_2.features.illusion.presentation import illusion_commands as illusion


class RewardDeliveryLinks(unittest.TestCase):
    def test_purchase_display_preserves_receipt(self):
        receipt = dict(status="applied", item_id=1, item_name="灵草", quantity=2)
        text = render_boss_purchase_reply(receipt)
        self.assertIn(build_md_command_link("灵草", "查看效果 灵草"), text)
        self.assertEqual(strip_md_command_links(text), "道友成功兑换获得：灵草2个")
        self.assertEqual(receipt["item_name"], "灵草")
        for name in ("未知物品", "未知奖励", "灵石"):
            self.assertEqual(render_boss_purchase_reply(dict(receipt, item_name=name)), f"道友成功兑换获得：{name}2个")

    def test_illusion_first_and_both_replay_paths(self):
        app = Mock()
        app.get_state.return_value = dict(question_index=0, today_choice=None)
        app.get_question_stats.return_value = [0, 0, 0]
        reward = dict(id=1, name="灵草", type="药材", level="一品")
        receipt = dict(succeeded=True, question_index=0, selected_option="甲", choice_count=1,
                       exp=0, stone=0, item_id=1, item_type="药材", item_name="灵草")
        event = SimpleNamespace(message_id="test")
        args = SimpleNamespace(extract_plain_text=lambda: "1")
        send = AsyncMock()
        handler = illusion.illusion_choice.handlers[0].call
        with patch.multiple(
            illusion, illusion_application=app, assign_bot=AsyncMock(return_value=(None, None)),
            check_user=lambda event: (True, dict(user_id="u", level="练气"), ""),
            handle_send=send, update_statistics_value=Mock(), _select_random_item=lambda level: reward,
            random=SimpleNamespace(choices=lambda *args, **kwargs: ["item"]),
        ), patch.object(illusion.illusion_choice, "finish", AsyncMock(side_effect=StopAsyncIteration)):
            for path in ("applied", "duplicate", "prior", "unknown"):
                with self.subTest(path=path):
                    saved = dict(receipt, item_name="未知物品" if path == "unknown" else "灵草")
                    app.get_result.return_value = SimpleNamespace(**saved) if path in ("prior", "unknown") else None
                    app.execute.return_value = SimpleNamespace(data=saved, replayed=path == "duplicate", status=path, ok=True)
                    with self.assertRaises(StopAsyncIteration):
                        asyncio.run(handler(None, event, args))
                    text = send.await_args.args[2]
                    prefix = "获得：一品:" if path == "applied" else "获得：药材:"
                    label = "未知物品" if path == "unknown" else build_md_command_link("灵草", "查看效果 灵草")
                    self.assertIn(prefix + label, text)
                    self.assertIn(prefix + saved["item_name"], strip_md_command_links(text))
