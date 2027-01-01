"""Real catalog views reject empty IDs before sorting and never mutate assets."""
from __future__ import annotations

import ast
import asyncio
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, patch

from nonebot_plugin_xiuxian_2.adapters.nonebot import message_helpers
from nonebot_plugin_xiuxian_2.core.numeric import bind_sqlite_param
from nonebot_plugin_xiuxian_2.features.admin.item_catalog_repository import AdminItemCatalogRepository
from nonebot_plugin_xiuxian_2.features.sect.application import SectApplication
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork, OperationLedger
from tests.test_sect_read_stage import Finished, load


ROOT = Path(__file__).resolve().parents[1]
SOURCE = ROOT / "nonebot_plugin_xiuxian_2"
COMMANDS = SOURCE / "features/sect/presentation/sect_commands.py"


class SectBuffViewEmptyCatalogTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.database = Path(temp.name) / "sect.db"
        with DatabaseUnitOfWork(self.database) as uow:
            uow.execute("CREATE TABLE user_xiuxian(user_id TEXT PRIMARY KEY,sect_id INTEGER,"
                        "sect_position INTEGER,stone INTEGER)")
            uow.execute("INSERT INTO user_xiuxian VALUES('u',1,0,?)", (bind_sqlite_param(10**30 + 7, exact=True),))
            uow.execute("CREATE TABLE sects(sect_id INTEGER PRIMARY KEY,mainbuff TEXT,secbuff TEXT,"
                        "sect_materials INTEGER,sect_used_stone INTEGER)")
            uow.execute("INSERT INTO sects VALUES(1,'[]','[]',?,?)",
                        (bind_sqlite_param(10**30 + 13, exact=True), bind_sqlite_param(10**30 + 17, exact=True)))
            uow.execute("CREATE TABLE BuffInfo(user_id TEXT PRIMARY KEY,main_buff INTEGER,sec_buff INTEGER)")
            uow.execute("INSERT INTO BuffInfo VALUES('u',0,0)")
            OperationLedger().ensure_schema(uow)
        self.app = SectApplication(self.database)
        paths = {"功法": ROOT / "data/xiuxian/功法/主功法.json",
                 "神通": ROOT / "data/xiuxian/功法/神通.json",
                 "法器": ROOT / "data/xiuxian/装备/法器.json"}
        self.catalog = AdminItemCatalogRepository(paths)
        self.catalog.reload()
        self.raw = {branch: json.loads(paths[label].read_text(encoding="utf-8"))
                    for branch, label in (("main", "功法"), ("secondary", "神通"))}
        tree = ast.parse(COMMANDS.read_text(encoding="utf-8"))
        self.ranks = ast.literal_eval(next(node.value for node in tree.body if isinstance(node, ast.Assign)
            and any(isinstance(target, ast.Name) and target.id == "buffrankkey" for target in node.targets)))

    def set_catalog(self, value):
        with DatabaseUnitOfWork(self.database) as uow:
            uow.execute("UPDATE sects SET mainbuff=?,secbuff=? WHERE sect_id=1", (value, value))

    def snapshot(self):
        with DatabaseUnitOfWork(self.database, read_only=True) as uow:
            tables = uow.query_all("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name")
            return {row["name"]: uow.query_all(f'SELECT * FROM "{row["name"]}" ORDER BY rowid') for row in tables}

    def run_view(self, branch, mode):
        async def finish():
            raise Finished

        class GroupEvent:
            group_id = 71

        direct, text, forward = AsyncMock(), AsyncMock(), AsyncMock()
        bot = SimpleNamespace(self_id="bot", call_api=forward)
        namespace = dict(assign_bot=AsyncMock(return_value=(bot, None)),
            check_user=lambda event: (True, self.app.get_user_profile("u"), ""),
            sect_application=self.app, items=self.catalog, buffrankkey=self.ranks,
            sect_buff_info=SimpleNamespace(finish=finish), sect_buff_info2=SimpleNamespace(finish=finish),
            handle_send=direct, handle_send2=text, GroupMessageEvent=GroupEvent,
            is_group_event=lambda event: True, get_chat_scene=lambda event: "group",
            _is_onebot_v11_bot=lambda bot: True, _should_reference_reply=lambda bot, event: False,
            XiuConfig=lambda: SimpleNamespace(merge_forward_send=mode, markdown_status=False, message_optimization=False))
        load(SOURCE / "features/sect/sect_member_utils.py", {"sect_catalog_ids"}, namespace)
        load(SOURCE / "features/back/item_info_messages.py", {"get_main_info_msg", "get_sec_msg"}, namespace)
        namespace['send_msg_handler'] = message_helpers.send_msg_handler
        name = "sect_buff_info_" if branch == "main" else "sect_buff_info2_"
        load(COMMANDS, {name}, namespace)
        transport = ('handle_send2', 'XiuConfig', 'GroupMessageEvent', 'is_group_event',
                     'get_chat_scene', '_is_onebot_v11_bot', '_should_reference_reply')
        with patch.multiple(message_helpers, **{key: namespace[key] for key in transport}), \
                patch.object(self.app, "get_sect_info", wraps=self.app.get_sect_info) as reads:
            with self.assertRaises(Finished):
                asyncio.run(namespace[name](bot, GroupEvent()))
            self.assertEqual(1, reads.call_count)
        return direct, text, forward

    def assert_output(self, branch, ids, mode, senders):
        direct, text, forward = senders
        ordered = sorted(ids, key=lambda key: self.ranks.get(self.raw[branch][key]["rank"], 999))
        lines = [self.raw[branch][key]["rank"] + ("" if branch == "main" else ":")
                 + self.raw[branch][key]["name"] for key in ordered]
        direct.assert_not_awaited()
        if mode == 1:
            label = "功法" if branch == "main" else "神通"
            expected = ['\n'.join(lines[i:i + 25]) for i in range(0, len(lines), 25)]
            expected[0] = '【宗门' + label + '】' + expected[0]
            self.assertEqual(len(expected), text.await_count)
            for call, page in zip(text.await_args_list, expected):
                self.assertEqual(page, call.args[2])
                self.assertEqual({}, call.kwargs)
                self.assertLessEqual(len(page), 3500)
            forward.assert_not_awaited()
        else:
            text.assert_not_awaited()
            self.assertEqual(("send_group_forward_msg",), forward.await_args.args)
            self.assertEqual(dict(group_id=71, messages=[dict(type="node", data=dict(
                name="宗门功法" if branch == "main" else "宗门速通", uin="bot", content=line)) for line in lines]),
                forward.await_args.kwargs)
            self.assertEqual(1, forward.await_count)

    def test_empty_and_unset_catalogs_send_specific_reply_without_lookup_or_writes(self):
        for branch in ("main", "secondary"):
            label = "功法" if branch == "main" else "神通"
            for mode in (1, 2):
                for value in (None, "", "[]", "[,]", "[,,]", 0):
                    with self.subTest(branch=branch, mode=mode, value=value):
                        self.set_catalog(value)
                        before = self.snapshot()
                        with patch.object(self.catalog, "get_data_by_item_id", wraps=self.catalog.get_data_by_item_id) as lookup:
                            direct, text, forward = self.run_view(branch, mode)
                        lookup.assert_not_called()
                        message = (f"本宗尚未获得任何{label}，请宗主发送【宗门{label}搜寻】来获取！"
                                   if value is None or value == "" else f"本宗{label}列表为空！")
                        self.assertEqual(message, direct.await_args.args[2])
                        self.assertEqual(dict(md_type="宗门", k1="搜寻", v1=f"宗门{label}搜寻",
                            k2="查看", v2=f"宗门{label}查看", k3="捐献", v3="宗门捐献"), direct.await_args.kwargs)
                        self.assertEqual(1, direct.await_count)
                        text.assert_not_awaited()
                        forward.assert_not_awaited()
                        self.assertEqual(before, self.snapshot())

    def test_mixed_empty_ids_preserve_duplicates_stable_order_and_full_output(self):
        for branch, rows in self.raw.items():
            keys = list(rows)
            ids = [keys[-1], keys[0], keys[-1], keys[1]]
            self.set_catalog("[" + ",,".join(ids) + ",]")
            before = self.snapshot()
            for mode in (1, 2):
                with self.subTest(branch=branch, mode=mode):
                    self.assert_output(branch, ids, mode, self.run_view(branch, mode))
                    self.assertEqual(before, self.snapshot())

    def test_full_real_catalog_and_next_request_update_are_zero_write(self):
        for branch, rows in self.raw.items():
            ids = list(reversed(list(rows)))
            self.set_catalog("[" + ",".join(ids) + "]")
            before = self.snapshot()
            for mode in (1, 2):
                with self.subTest(branch=branch, mode=mode):
                    self.assert_output(branch, ids, mode, self.run_view(branch, mode))
                    self.assertEqual(before, self.snapshot())
            replacement = [ids[-1]]
            self.set_catalog("[" + replacement[0] + "]")
            updated = self.snapshot()
            self.assert_output(branch, replacement, 1, self.run_view(branch, 1))
            self.assertEqual(updated, self.snapshot())


if __name__ == "__main__":
    unittest.main()
