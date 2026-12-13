from __future__ import annotations

import unittest
from datetime import datetime
from types import SimpleNamespace
from unittest.mock import Mock, patch

import nonebot

nonebot.init()

from nonebot_plugin_xiuxian_2.adapters.nonebot.event_bridge import command_message_id
from nonebot_plugin_xiuxian_2.features.back.presentation import back_commands as back
from nonebot_plugin_xiuxian_2.features.trade.presentation import trade_commands as trade
from nonebot_plugin_xiuxian_2.features.back.presentation import accessory
from nonebot_plugin_xiuxian_2.adapters.nonebot import activity_mutations
from nonebot_plugin_xiuxian_2.features.activity.mutation_command_service import ActivityMutationCommandService


STAMP = "20261129123456789012"
# module, wrapper, arguments, message-backed key, fallback key, fallback source
CASES = (
    (back, "_equipment_operation_id", ("equip", 7), "equipment:{event}:equip:7", "equipment:equip:7:uuid", "ids"),
    (back, "_backpack_repair_operation_id", (), "backpack-repair:{event}", "backpack-repair:uuid", "ids"),
    (back, "_stone_reward_operation_id", ("stone", "u"), "stone-reward:{event}:stone:u", "stone-reward:stone:u:uuid", "ids"),
    (back, "_cultivation_item_operation_id", ("u", 7), "cultivation-item:{event}:u:7", "cultivation-item:u:7:uuid", "ids"),
    (back, "_alchemy_operation_id", ("u", "fast"), "alchemy:{event}:u:fast", "alchemy:u:fast:uuid", "ids"),
    (back, "_lottery_talisman_operation_id", ("u", 7), "lottery-talisman:{event}:u:7", "lottery-talisman:u:7:uuid", "ids"),
    (back, "_skill_learning_operation_id", ("invite", "u", 7), "skill-learning:{event}:u:7", "skill-learning:invite:u:7", None),
    (back, "_package_reward_operation_id", ("u", 7), "package-reward:{event}:u:7", "package-reward:u:7:uuid", "ids"),
    (back, "_tianti_item_reward_operation_id", ("u", 7), "tianti-item-reward:{event}:u:7", "tianti-item-reward:u:7:uuid", "ids"),
    (back, "_batch_item_use_operation_id", ("u", 7), "batch-item-use:{event}:u:7", "batch-item-use:u:7:uuid", "ids"),
    (accessory, "_accessory_operation_id", ("equip", "u", "target"), "accessory:{event}:equip:u:target", "accessory:equip:u:target:uuid", "ids"),
    (trade, "_xianshi_removal_operation_id", ("listing",), "xianshi-remove:{event}:listing", "xianshi-remove:listing:uuid", "ids"),
    (trade, "_xianshi_clear_operation_id", (), "xianshi-clear:{event}", "xianshi-clear:uuid", "ids"),
    (trade, "_xianshi_name_removal_operation_id", ("u", "物品", 2), "xianshi-remove-name:{event}:u:物品:2", "xianshi-remove-name:u:物品:2:uuid", "ids"),
    (trade, "_xianshi_watch_operation_id", ("add", "u", "  A\u3000B\n  C "), "xianshi-watch:add:{event}:u:A B C", "xianshi-watch:add:u:A B C:uuid", "ids"),
    (trade, "_xianshi_operation_id", ("listing", "suffix"), "xianshi-buy:{event}:listing:suffix", None, None),
    (trade, "_xianshi_fast_purchase_stamina_operation_id", ("u",), "xianshi-fast-buy-stamina:{event}:u", "xianshi-fast-buy-stamina:u:uuid", "ids"),
    (trade, "_xianshi_listing_operation_id", ("u", 7, 600001, 2, "suffix"), "xianshi-list:{event}:u:7:600001:2:suffix", f"xianshi-list:u:7:600001:2:{STAMP}:suffix", "clock"),
    (trade, "_guishi_stone_operation_id", ("deposit", "u"), "guishi-stone:deposit:{event}:u", f"guishi-stone:deposit:u:{STAMP}", "clock"),
    (trade, "_guishi_take_item_operation_id", ("u", 7), "guishi-item-take:{event}:u", f"guishi-item-take:u:7:{STAMP}", "clock"),
    (trade, "_guishi_order_operation_id", ("qiugou", "u", 7, 8, 2), "guishi-order:qiugou:{event}:u", "guishi-order:qiugou:u:7:8:2:uuid", "ids"),
    (trade, "_guishi_cancel_operation_id", ("qiugou", "u", "order"), "guishi-cancel:qiugou:{event}:u", "guishi-cancel:qiugou:u:order:uuid", "ids"),
    (trade, "_auction_queue_operation_id", ("add", "u", 7), "auction-queue:add:{event}:u:7", f"auction-queue:add:u:7:{STAMP}", "clock"),
    (trade, "_auction_pending_claim_operation_id", ("u", None), "auction-claim:{event}:u:all", "auction-claim:u:all:uuid", "ids"),
    (trade, "_auction_session_operation_id", ("start",), "auction-session:start:{event}", "auction-session:start:uuid", "ids"),
)

EVENTS = (
    ({"id": " qq "}, "qq"),
    ({"message_id": 123}, "123"),
    ({"message_id": " ob ", "id": "qq"}, "ob"),
    ({}, ""),
    ({"message_id": None, "id": "qq"}, "qq"),
    ({"message_id": 0, "id": 321}, "321"),
    ({"message_id": 0, "id": 0}, ""),
    ({"message_id": "", "id": "qq"}, "qq"),
    ({"message_id": "  ", "id": "qq"}, ""),
    ({"message_id": "0", "id": "qq"}, "0"),
    ({"id": " \t "}, ""),
    ({"event_id": "must-not-fallback"}, ""),
)


class CommandMessageIDTests(unittest.TestCase):
    def test_field_selection_precedes_strip_and_never_uses_event_id(self):
        for fields, expected in EVENTS:
            with self.subTest(fields=fields):
                self.assertEqual(command_message_id(SimpleNamespace(**fields)), expected)

    def test_all_25_wrappers_keep_complete_keys_and_fallback_call_counts(self):
        self.assertEqual(len(CASES), 25)
        for module, name, args, template, fallback, source in CASES:
            for fields, event_id in EVENTS:
                with self.subTest(wrapper=name, fields=fields):
                    ids = Mock(new_id=Mock(return_value="uuid"))
                    clock = Mock(now=Mock(return_value=datetime(2026, 11, 29, 12, 34, 56, 789012)))
                    with (
                        patch.object(module, "runtime_ids", ids),
                        patch.object(trade, "runtime_clock", clock),
                        patch.object(module, "command_message_id", wraps=command_message_id) as extract,
                    ):
                        event = SimpleNamespace(**fields)
                        result = getattr(module, name)(event, *args)
                        self.assertEqual(result, template.format(event=event_id) if event_id else fallback)
                        extract.assert_called_once_with(event)
                        self.assertEqual(ids.new_id.call_count, int(not event_id and source == "ids"))
                        self.assertEqual(clock.now.call_count, int(not event_id and source == "clock"))

    def test_optional_suffix_scope_and_cancel_variants(self):
        event = SimpleNamespace(id="m")
        self.assertEqual(trade._xianshi_operation_id(event, "listing"), "xianshi-buy:m:listing")
        self.assertEqual(trade._xianshi_listing_operation_id(event, "u", 7, 8, 2), "xianshi-list:m:u:7:8:2")
        self.assertEqual(trade._auction_pending_claim_operation_id(event, "u", "auction"), "auction-claim:m:u:auction")
        self.assertEqual(trade._guishi_cancel_operation_id(event, "baitan", "u", "order"), "guishi-cancel:baitan:m:u:order")

    def test_replay_and_conflict_identity_domains_stay_unchanged(self):
        qq, onebot = SimpleNamespace(id="same"), SimpleNamespace(message_id="same")
        self.assertEqual(back._alchemy_operation_id(qq, "u", "fast"), back._alchemy_operation_id(onebot, "u", "fast"))
        self.assertNotEqual(back._alchemy_operation_id(qq, "u", "fast"), back._alchemy_operation_id(qq, "u", "single"))
        self.assertEqual(trade._guishi_order_operation_id(qq, "qiugou", "u", 1, 2, 3), trade._guishi_order_operation_id(qq, "qiugou", "u", 4, 5, 6))
        self.assertNotEqual(trade._xianshi_listing_operation_id(qq, "u", 1, 2, 3), trade._xianshi_listing_operation_id(qq, "u", 1, 5, 3))

    def test_activity_operation_ids_use_message_id_and_never_event_id(self):
        for fields, message_id in EVENTS:
            with self.subTest(fields=fields):
                event = SimpleNamespace(**fields)
                context = activity_mutations._command_context(event, SimpleNamespace(adapter=None), "u")
                result = ActivityMutationCommandService._operation_id(context, "claim-all", "u")
                self.assertEqual(message_id or None, context.message_id)
                self.assertEqual(f"activity:claim-all:u:{message_id}" if message_id else None, result)


if __name__ == "__main__":
    unittest.main()
