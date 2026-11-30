from __future__ import annotations

import unittest

import nonebot

nonebot.init()

from nonebot_plugin_xiuxian_2.features.trade.xianshi_listing_repository import XianshiListingSqlRepository
from nonebot_plugin_xiuxian_2.features.trade.xianshi_plan_listing_repository import XianshiPlanListingSqlRepository
from nonebot_plugin_xiuxian_2.features.trade.xianshi_listing_rules import listing_fee, listing_id
from nonebot_plugin_xiuxian_2.features.trade.presentation.trade_commands import get_fee_price


class XianshiListingRuleTests(unittest.TestCase):
    def test_preview_and_both_repositories_keep_exact_fee_boundaries(self):
        cases = (
            (0, 0), (1, 0), (19, 1),
            (4_999_999, 499_999), (5_000_000, 500_000), (5_000_001, 750_000),
            (9_999_999, 1_499_999), (10_000_000, 1_500_000), (10_000_001, 2_000_000),
            (19_999_999, 3_999_999), (20_000_000, 4_000_000), (20_000_001, 6_000_000),
            (9_223_372_036_854_775_809, 2_767_011_611_056_432_742),
            (1_000_000_000_000_000_000_000_000_000_001, 300_000_000_000_000_000_000_000_000_000),
        )
        for calculate in (listing_fee, get_fee_price, XianshiListingSqlRepository._fee, XianshiPlanListingSqlRepository._fee):
            for amount, expected in cases:
                with self.subTest(calculate=calculate, amount=amount):
                    self.assertEqual(calculate(amount), expected)
                    self.assertIsInstance(calculate(amount), int)

    def test_fixed_hex_mapping_keeps_modulus_prefix_and_output_type(self):
        cases = (
            ("0", "1000000000000"), ("1", "1000000000001"),
            ("abcdef", "1000011259375"),
            ("ffffffffffffffffffffffffffffffff", "2431768211455"),
            ("-1", "9999999999999"), ("0x10", "1000000000016"),
            ("  FF  ", "1000000000255"),
        )
        for convert in (listing_id, XianshiListingSqlRepository._listing_id, XianshiPlanListingSqlRepository._listing_id):
            for raw_id, expected in cases:
                with self.subTest(convert=convert, raw_id=raw_id):
                    self.assertEqual(convert(raw_id), expected)

    def test_invalid_hex_keeps_error_text_and_cause(self):
        for convert in (listing_id, XianshiListingSqlRepository._listing_id, XianshiPlanListingSqlRepository._listing_id):
            for raw_id in ("", "not-hex", None):
                with self.subTest(convert=convert, raw_id=raw_id):
                    with self.assertRaisesRegex(ValueError, "^ID generator must return a hexadecimal identifier$") as raised:
                        convert(raw_id)
                    self.assertIsInstance(raised.exception.__cause__, ValueError)


if __name__ == "__main__":
    unittest.main()
