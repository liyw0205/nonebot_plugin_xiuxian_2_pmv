"""Shared player replies explain the cause without exposing implementation terms."""

import unittest

from nonebot_plugin_xiuxian_2.core.player_reasons import reason_text
from nonebot_plugin_xiuxian_2.features.dungeon.cooperative_domain import REASONS


class GameplayPlayerCopyTests(unittest.TestCase):
    def test_quantity_rejections_keep_distinct_causes(self):
        lost = reason_text("stone_precision_lost_real")
        invalid = reason_text("stone_invalid_numeric_value")
        self.assertIn("丢失精度", lost)
        self.assertIn("无法确认准确数量", lost)
        self.assertIn("数量记录有误", invalid)
        self.assertNotEqual(lost, invalid)
        for text in (lost, invalid):
            self.assertIn("本次未处理", text)
            self.assertIn("管理员", text)
            for term in ("REAL", "字段", "精确整数"):
                self.assertNotIn(term, text)

    def test_cooperative_rejection_preserves_rollback_and_rule_cause(self):
        self.assertIn("记录与结果对不上", REASONS["cooperative_receipt_mismatch"])
        self.assertIn("已撤销", REASONS["cooperative_receipt_mismatch"])
        self.assertNotIn("回执校验", REASONS["cooperative_receipt_mismatch"])
        self.assertIn("原有的规则", REASONS["rule_unsupported"])
