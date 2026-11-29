import json
import unittest

from nonebot_plugin_xiuxian_2.features.economy_ledger.item_delta import parse_item_delta


class ItemDeltaParserTests(unittest.TestCase):
    def test_two_display_contracts_remain_distinct(self):
        raw = json.dumps([{"id": 0, "amount": 1}, {"name": " ", "type": " ", "amount": -2},
                          {"name": " a ", "type": " b ", "amount": 3}, {"amount": 4}])
        self.assertEqual(parse_item_delta(raw, view="item_flow"), [
            {"name": "物品#0", "type": "其他", "amount": 1},
            {"name": "未知物品", "type": "其他", "amount": -2},
            {"name": "a", "type": "b", "amount": 3},
            {"name": "未知物品", "type": "其他", "amount": 4}])
        self.assertEqual(parse_item_delta(raw, view="weekly_report"), [
            {"name": "物品#?", "type": "", "amount": 1},
            {"name": " ", "type": " ", "amount": -2},
            {"name": " a ", "type": " b ", "amount": 3},
            {"name": "物品#?", "type": "", "amount": 4}])

    def test_corrupt_shapes_counts_single_dict_and_large_integer(self):
        for view in ("item_flow", "weekly_report"):
            for raw in (None, "", " NULL ", "none", "[]", "{}", "{", "42", '"abc"'):
                self.assertEqual(parse_item_delta(raw, view=view), [])
            raw = json.dumps([None, 1, [], {"amount": "bad"}, {"amount": 0},
                              {"name": "ok", "amount": str(10**90)}, {"name": "minus", "amount": -3}])
            self.assertEqual([row["amount"] for row in parse_item_delta(raw, view=view)], [10**90, -3])
            self.assertEqual(parse_item_delta('{"name":"ok","type":"pill","amount":2}', view=view),
                             [{"name": "ok", "type": "pill", "amount": 2}])
        with self.assertRaises(ValueError):
            parse_item_delta("[]", view="arbitrary")
