"""Exercise the exact render/handler bodies without registering a plugin."""
import ast
import asyncio
import builtins
import copy
from functools import lru_cache
import importlib.util
from pathlib import Path
from types import SimpleNamespace
import unittest
from urllib.parse import quote


ROOT = Path(__file__).resolve().parents[1]
SOURCE = ROOT / "nonebot_plugin_xiuxian_2/features/pet/presentation/pet_commands.py"


@lru_cache(maxsize=1)
def render_code():
    tree = ast.parse(SOURCE.read_text(encoding="utf-8"))
    names = {"_filter_pet_rows", "_format_pet_bag", "_build_pet_bag_md_text", "_build_pet_bag_plain_text"}
    nodes = [node for node in tree.body if isinstance(node, ast.FunctionDef) and node.name in names]
    handler, = [node for node in tree.body if isinstance(node, ast.AsyncFunctionDef)
                and any(ast.unparse(value).startswith("pet_bag.handle(") for value in node.decorator_list)]
    handler.name, handler.decorator_list, handler.returns = "handler", [], None
    handler.args.defaults = []
    for argument in handler.args.args:
        argument.annotation = None
    return compile(ast.Module(body=nodes + [handler], type_ignores=[]), str(SOURCE), "exec")


def load_handler():
    spec = importlib.util.spec_from_file_location(
        "pet_bag_keyword_page", ROOT / "nonebot_plugin_xiuxian_2/features/base/keyword_page.py",
    )
    keyword_page = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(keyword_page)
    state = SimpleNamespace(doc={"rows": [], "total": 0}, markdown=False, fail_markdown=False,
                            registered=True, rows_calls=0, count_calls=0, reads=0, sent=[])

    def rows(data):
        state.rows_calls += 1
        return data["rows"]

    def total(data):
        state.count_calls += 1
        return data["total"]

    def read(_user_id):
        state.reads += 1
        return state.doc

    async def send(_bot, _event, text, **_kwargs):
        state.sent.append(("plain", text))

    async def reply(_bot, _event, text):
        if state.fail_markdown:
            raise RuntimeError("test transport unavailable")
        state.sent.append(("markdown", text))

    def scoped_import(name, globals=None, locals=None, fromlist=(), level=0):
        if name == "base.keyword_page":
            return keyword_page
        return builtins.__import__(name, globals, locals, fromlist, level)

    namespace = dict(
        __builtins__=dict(vars(builtins), __import__=scoped_import),
        check_user=lambda _event: (state.registered, {"user_id": "fixture", "user_name": "道友"}, "请先我要修仙"),
        get_pet_doc=read, get_pet_bag_rows=rows, get_pet_total_count=total,
        PET_BAG_LIMIT=1000, format_stars=lambda value: str(value), quote=quote,
        next_page_command=keyword_page.next_page_command,
        XiuConfig=lambda: SimpleNamespace(markdown_status=state.markdown), handle_send=send,
        delivery_service=SimpleNamespace(reply=reply),
        MessageSegment=SimpleNamespace(markdown=lambda _bot, text: text),
    )
    exec(render_code(), namespace)
    return state, namespace


class PetBagRenderReuseTests(unittest.TestCase):
    def setUp(self):
        self.state, self.functions = load_handler()
        self.state.doc = dict(total=31, rows=[
            dict(uid=f"uid-{index:02d}", name="龙", form_name=f"龙{index:02d}", rarity="常见",
                 type="攻击", stars=1, is_active=index == 0) for index in range(31)
        ])

    def run_handler(self, text=""):
        asyncio.run(self.functions["handler"]("bot", "event", SimpleNamespace(extract_plain_text=lambda: text)))

    def test_plain_page_order_and_current_capacity(self):
        self.run_handler("2")
        text = self.state.sent[0][1]
        self.assertIn("容量：31/1000", text)
        self.assertIn("第 2/3 页", text)
        self.assertIn("宠物背包 3", text)
        self.assertEqual([line.rsplit("UID:", 1)[1] for line in text.splitlines() if "UID:" in line],
                         [f"uid-{index:02d}" for index in range(15, 30)])
        self.assertEqual((self.state.rows_calls, self.state.count_calls, self.state.reads), (1, 1, 1))

    def test_markdown_and_failed_markdown_use_identical_filtered_page(self):
        for failure in (False, True):
            with self.subTest(failure=failure):
                self.setUp()
                self.state.markdown, self.state.fail_markdown = True, failure
                before = copy.deepcopy(self.state.doc)
                self.run_handler("uid-30 999")
                kind, text = self.state.sent[0]
                self.assertEqual(kind, "plain" if failure else "markdown")
                self.assertIn("UID:uid-30", text)
                self.assertNotIn("UID:uid-00", text)
                self.assertIn("容量：31/1000", text)
                self.assertIn("第 1/1 页", text)
                self.assertEqual(self.state.doc, before)
                self.assertEqual((self.state.rows_calls, self.state.count_calls, self.state.reads), (1, 1, 1))

    def test_empty_and_filter_miss_skip_capacity_and_distinguish_replies(self):
        self.run_handler("不存在")
        self.assertIn("没有包含「不存在」", self.state.sent[-1][1])
        self.assertEqual(self.state.count_calls, 0)
        self.state.doc = dict(total=0, rows=[])
        self.run_handler()
        self.assertIn("空空如也", self.state.sent[-1][1])
        self.assertEqual(self.state.count_calls, 0)

    def test_next_request_reads_changed_rows_and_capacity(self):
        self.run_handler()
        self.state.doc = dict(total=1, rows=[dict(uid="new", form_name="新宠", rarity="稀有", type="辅助", stars=2)])
        self.run_handler()
        text = self.state.sent[-1][1]
        self.assertIn("容量：1/1000", text)
        self.assertIn("UID:new", text)
        self.assertNotIn("UID:uid-", text)
        self.assertEqual((self.state.rows_calls, self.state.count_calls, self.state.reads), (2, 2, 2))

    def test_unregistered_does_not_read_pet_state(self):
        self.state.registered = False
        self.run_handler()
        self.assertIn("我要修仙", self.state.sent[-1][1])
        self.assertEqual((self.state.rows_calls, self.state.count_calls, self.state.reads), (0, 0, 0))

    def test_direct_formatters_keep_default_behavior_and_explicit_empty_rows(self):
        for name in ("_format_pet_bag", "_build_pet_bag_md_text", "_build_pet_bag_plain_text"):
            with self.subTest(name=name):
                function = self.functions[name]
                args = (self.state.doc,) if name == "_format_pet_bag" else ("标题", self.state.doc, 1)
                original = function(*args, keyword="uid-30")
                supplied = function(*args, keyword="uid-30", rows=self.state.doc["rows"][-1:], total_count=31)
                self.assertEqual(original, supplied)
                empty = function(*args, rows=[], total_count=0)
                rendered = empty[0] if isinstance(empty, tuple) else empty
                self.assertNotIn("UID:", rendered)

    def test_filtered_next_page_preserves_keyword(self):
        self.run_handler("龙 1")
        self.assertIn("宠物背包 龙 2", self.state.sent[-1][1])
        self.assertIn("【出战中】龙00", self.state.sent[-1][1])


if __name__ == "__main__":
    unittest.main()
