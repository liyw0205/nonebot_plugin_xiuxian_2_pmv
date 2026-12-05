import ast
from itertools import islice
from pathlib import Path
from types import SimpleNamespace
import unittest

from nonebot_plugin_xiuxian_2.features.base.keyword_page import (
    empty_notice,
    matches_keyword,
    page_command,
    parse_typed_page_arg,
)


class Finished(Exception):
    pass


class CatalogPageProjectionTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.rows = {
            str(i): {"name": f"skill{i}", "type": "神通", "item_type": "神通"}
            for i in range(1, 33)
        }
        self.formatted, self.requested, self.replies = [], [], []
        self.holding = 7
        self.namespace = {
            "islice": islice, "CommandArg": lambda: None,
            "parse_typed_page_arg": parse_typed_page_arg, "matches_keyword": matches_keyword,
            "empty_notice": empty_notice, "page_command": page_command,
            "number_to": str,
        }

        async def assign_bot(*, bot, event):
            return bot, None

        async def finish():
            raise Finished

        async def send(*args, **kwargs):
            self.replies.append((args[4], kwargs))

        async def handle_send(*args, **kwargs):
            self.replies.append((args[2], kwargs))

        def totals(ids):
            self.requested.append(list(ids))
            return dict.fromkeys(ids, self.holding)

        def formatter(item_id, *, goods_total):
            self.formatted.append(item_id)
            return f"{self.rows[item_id]['name']}: {goods_total}"

        self.namespace.update(
            assign_bot=assign_bot, chakan_wupin=SimpleNamespace(finish=finish),
            send_msg_handler=send, handle_send=handle_send, get_item_msg=formatter,
            _sql_message=lambda: SimpleNamespace(goods_max_nums=totals),
            items=SimpleNamespace(get_data_by_item_type=lambda types: {
                key: value for key, value in self.rows.items() if value["item_type"] in types
            }),
        )
        source = Path(__file__).resolve().parents[1] / "nonebot_plugin_xiuxian_2/features/back/presentation/back_commands.py"
        node = next(item for item in ast.parse(source.read_text()).body
                    if isinstance(item, ast.AsyncFunctionDef) and item.name == "chakan_wupin_")
        node.decorator_list = []
        tree = ast.Module(body=[ast.ImportFrom(module="__future__", names=[ast.alias(name="annotations")], level=0), node], type_ignores=[])
        exec(compile(ast.fix_missing_locations(tree), str(source), "exec"), self.namespace)

    async def invoke(self, argument):
        self.formatted.clear()
        self.requested.clear()
        self.replies.clear()
        with self.assertRaises(Finished):
            await self.namespace["chakan_wupin_"](
                SimpleNamespace(self_id="bot"), SimpleNamespace(),
                SimpleNamespace(extract_plain_text=lambda: argument),
            )

    async def test_first_middle_last_and_clamped_pages_only_project_visible_items(self):
        for argument, keys, page in (
            ("神通", list(self.rows)[:15], 1),
            ("神通2", list(self.rows)[15:30], 2),
            ("神通 3", ["31", "32"], 3),
            ("神通 999", ["31", "32"], 3),
        ):
            with self.subTest(argument=argument):
                await self.invoke(argument)
                self.assertEqual(self.requested, [keys])
                self.assertEqual(self.formatted, keys)
                texts, metadata = self.replies[0]
                self.assertEqual([text.split("\n", 1)[0] for text in texts if text.startswith("ID：")],
                                 [f"ID：{key}" for key in keys])
                self.assertEqual(texts[-2], f"\n第 {page}/3 页")
                self.assertEqual(metadata["page"][-1], f"{page}/3")

    async def test_keyword_precedes_page_and_each_call_reads_live_totals(self):
        await self.invoke("神通 skill1 99")
        keys = [key for key, item in self.rows.items() if "skill1" in item["name"]]
        self.assertEqual(self.requested, [keys])
        self.assertIn("skill1: 7", self.replies[0][0][0])
        self.holding = 19
        await self.invoke("神通 skill1")
        self.assertIn("skill1: 19", self.replies[0][0][0])
        self.assertEqual(self.replies[0][1]["page"][-1], "1/1")

    async def test_invalid_empty_and_unmatched_inputs_do_not_query_holdings(self):
        for argument in ("not-a-type", "神通 nonexistent"):
            await self.invoke(argument)
            self.assertEqual(self.requested, [])
            self.assertEqual(self.formatted, [])
        self.rows.clear()
        await self.invoke("神通")
        self.assertEqual(self.requested, [])
        self.assertEqual(self.replies[0][0], ["\n第 1/0 页"])

    async def test_special_items_keep_category_merge_order_and_pills_skip_totals(self):
        self.rows = {
            str(i): {"name": f"item{i}", "type": kind, "item_type": kind, "desc": "desc",
                     "修炼速度": 1, "药材速度": 1}
            for i, kind in enumerate(["炼丹炉", "特殊道具", "聚灵旗"] * 8, 1)
        }
        await self.invoke("特殊物品2")
        expected = [row for kind in ("聚灵旗", "炼丹炉", "特殊道具")
                    for row in self.rows.values() if row["item_type"] == kind][15:]
        self.assertEqual([text.split("\n", 1)[0] for text in self.replies[0][0][:-2]],
                         [f"名字：{row['name']}" for row in expected])
        self.assertEqual(self.requested, [])
        self.rows = {str(i): {"name": f"pill{i}", "type": "丹药", "item_type": "丹药"} for i in range(32)}
        await self.invoke("丹药3")
        self.assertEqual(self.requested, [])
        self.assertEqual(len(self.replies[0][0]), 4)

    async def test_each_catalog_type_projects_the_last_page_without_extra_holdings(self):
        holding_types = {"功法", "辅修功法", "神通", "身法", "瞳术", "法器", "防具"}
        for kind in (*sorted(holding_types), "饰品", "丹药", "合成丹药", "神物"):
            with self.subTest(kind=kind):
                self.rows = {str(i): {"name": f"item{i}", "type": kind, "item_type": kind,
                                     "desc": "desc"} for i in range(32)}
                await self.invoke(f"{kind}3")
                self.assertEqual(self.requested, [["30", "31"]] if kind in holding_types else [])
                self.assertEqual(len(self.replies[0][0]), 4)
                self.assertEqual(self.replies[0][1]["page"][-1], "3/3")
