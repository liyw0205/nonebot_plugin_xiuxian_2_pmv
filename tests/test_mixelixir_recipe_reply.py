from __future__ import annotations

import asyncio
import inspect
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, Mock, patch

import nonebot

nonebot.init()

from nonebot.exception import FinishedException
from nonebot_plugin_xiuxian_2.adapters.nonebot import message_helpers
from nonebot_plugin_xiuxian_2.core.player_reasons import reason_text
from nonebot_plugin_xiuxian_2.features.mixelixir.presentation import mixelixir_commands as commands
from nonebot_plugin_xiuxian_2.features.mixelixir.transaction_service import MixelixirRecipeSaveResult


class RecipeReplyTests(unittest.TestCase):
    def setUp(self):
        self.catalog = {
            1: {"name": "主草", "level": "七品药材"},
            2: {"name": "引草", "level": "五品药材"},
            3: {"name": "辅草", "level": "六品药材"},
            4: {"name": "丹药", "desc": "丹药效果"},
        }
        self.items = SimpleNamespace(
            get_data_by_item_id=lambda key: dict(self.catalog[int(key)]),
            get_data_by_item_name=lambda name: next(((key, dict(row)) for key, row in self.catalog.items() if row["name"] == name), (None, None)),
        )
        self.raw = {"id": 4, "配方简写": "主药主草1药引引草2辅药辅草3",
                    "主药": "主草", "主药_level": "七品药材", "主药_num": 1,
                    "药引": "引草", "药引_level": "五品药材", "药引_num": 2,
                    "辅药": "辅草", "辅药_level": "六品药材", "辅药_num": 3}
        self.body = ("名字：丹药\n效果：丹药效果\n配方：主药主草1药引引草2辅药辅草3丹炉炉\n"
                     "【药材清单】\n主药：主草,七品药材，数量：1\n药引：引草,五品药材，数量：2\n辅药：辅草,六品药材，数量：3\n")
        with patch.object(commands, "items", self.items):
            self.recipe = commands._saved_recipe(self.raw, 5, "炉", "【丹药】配方")

    def test_frozen_and_historical_receipts_keep_original_layout(self):
        with patch.object(commands, "items", self.items):
            self.assertEqual(commands._saved_recipe_messages([self.recipe]), ("【丹药】配方", ["配方1：\n" + self.body]))
            old = {key: value for key, value in self.recipe.items() if key != "reply"}
            self.assertEqual(commands._saved_recipe_messages([old]), ("炼丹配方", ["配方1：\n" + self.body]))
        self.catalog.clear()
        with patch.object(commands, "items", self.items):
            self.assertEqual(commands._saved_recipe_messages([self.recipe])[1], ["配方1：\n" + self.body])

    def test_no_auxiliary_material_keeps_key_but_omits_list_row(self):
        raw = {**self.raw, "辅药": "无", "辅药_num": 0, "配方简写": "主药主草1药引引草2辅药无0"}
        with patch.object(commands, "items", self.items):
            recipe = commands._saved_recipe(raw, 5, "炉")
            expected = self.body.replace("辅药辅草3", "辅药无0").replace("辅药：辅草,六品药材，数量：3\n", "")
            self.assertEqual(commands._saved_recipe_messages([recipe]), ("炼丹配方", ["配方1：\n" + expected]))
            recipe.pop("reply")
            self.assertEqual(commands._saved_recipe_messages([recipe])[1], ["配方1：\n" + expected])

    def run_handler(self, *, previous=None, save_result=None, failure=None):
        service = Mock()
        service.get_result.return_value = previous
        service.save.return_value = save_result or MixelixirRecipeSaveResult("applied", "op", (self.recipe,))
        if failure:
            service.save.side_effect = failure
        inventory = [
            {"goods_id": 1, "goods_name": "主草", "goods_type": "药材", "goods_num": 100},
            {"goods_id": 5, "goods_name": "炉", "goods_type": "炼丹炉", "goods_num": 1},
        ]
        reader = Mock()
        reader.get_back_msg.return_value = inventory
        generated, sent, notice = AsyncMock(return_value=[self.raw]), AsyncMock(), AsyncMock()
        with (
            patch.object(commands, "items", self.items),
            patch.object(commands, "assign_bot", AsyncMock(return_value=(SimpleNamespace(self_id="bot"), None))),
            patch.object(commands, "check_user", return_value=(True, {"user_id": "u", "mixelixir_num": 1}, "")),
            patch.object(commands, "_mixelixir_recipe_service", return_value=service),
            patch.object(commands, "_sql_message", return_value=reader),
            patch.object(commands, "make_dict", AsyncMock(side_effect=lambda value: value)),
            patch.object(commands, "get_mix_elixir_msg", generated),
            patch.object(commands, "send_msg_handler", sent),
            patch.object(commands, "handle_send", notice),
            patch.object(message_helpers, "handle_send", notice),
            patch.object(commands.mix_elixir, "finish", AsyncMock(side_effect=FinishedException)),
        ):
            try:
                asyncio.run(commands.mix_elixir_("bot", SimpleNamespace(message_id=123), SimpleNamespace(extract_plain_text=lambda: "")))
            except FinishedException:
                pass
        return service, reader, generated, sent, notice

    def test_replay_skips_inventory_random_and_save(self):
        result = MixelixirRecipeSaveResult("duplicate", "op", (self.recipe,))
        service, reader, generated, sent, notice = self.run_handler(previous=result)
        service.get_result.assert_called_once_with("mixelixir-recipe:123:u")
        reader.get_back_msg.assert_not_called()
        generated.assert_not_awaited()
        service.save.assert_not_called()
        notice.assert_not_awaited()
        self.assertEqual(sent.await_args.args[4], ["配方1：\n" + self.body])
        self.assertEqual(sent.await_args.kwargs["title"], "【丹药】配方")
        self.assertEqual(list(inspect.signature(commands.mix_elixir_).parameters), ["bot", "event", "args"])

    def test_save_race_renders_receipt_not_new_roll(self):
        result = MixelixirRecipeSaveResult("duplicate", "op", (self.recipe,))
        service, _, generated, sent, _ = self.run_handler(save_result=result)
        service.save.assert_called_once()
        generated.assert_awaited_once()
        self.assertEqual(sent.await_args.args[4], ["配方1：\n" + self.body])
        self.assertEqual(sent.await_args.kwargs["title"], "【丹药】配方")

    def test_new_event_uses_current_furnace_not_previous_request(self):
        with patch.object(commands, "user_ldl_dict", {"u": {0: "旧炉"}}, create=True):
            service, _, _, _, _ = self.run_handler()
        self.assertEqual(service.save.call_args.args[-1][0]["furnace"], {"id": 5, "name": "炉"})

    def test_specific_rejection_replies_do_not_claim_count_changed(self):
        for reason, subject in (("mixelixir_recipe_materials_changed", "source"),
                                ("mixelixir_recipe_furnaces_changed", "source"),
                                ("mixelixir_recipe_receipt_write_rejected", "receipt")):
            with self.subTest(reason=reason):
                result = MixelixirRecipeSaveResult("state_changed", "", (), reason, subject)
                _, _, _, sent, notice = self.run_handler(save_result=result)
                sent.assert_not_awaited()
                self.assertIn(reason_text(reason), notice.await_args.args[2])
                self.assertNotIn("炼丹次数已更新", notice.await_args.args[2])

    def test_unknown_exception_has_safe_reference_and_cancellation_propagates(self):
        _, _, _, sent, notice = self.run_handler(failure=RuntimeError("private database detail"))
        sent.assert_not_awaited()
        text = notice.await_args.args[2]
        self.assertIn("定位号", text)
        self.assertNotIn("private database detail", text)
        with self.assertRaises(asyncio.CancelledError):
            self.run_handler(failure=asyncio.CancelledError())


if __name__ == "__main__":
    unittest.main()
