from __future__ import annotations

import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch
from urllib.parse import quote

import nonebot
from nonebot.exception import FinishedException

nonebot.init()

from nonebot_plugin_xiuxian_2.features.back.presentation import back_commands as back
from nonebot_plugin_xiuxian_2.features.back.backpack_render import (
    _build_backpack_fallback_with_sections,
    _build_backpack_md_with_sections,
    build_backpack_markdown_page,
)
from nonebot_plugin_xiuxian_2.features.back.backpack_search import filter_lines, parse_backpack_arg


# handler, ordinary reader, Markdown reader, title, command, send type, empty label
VIEWS = (
    ("main_back", "get_user_main_back_msg", "_build_main_backpack_sections_for_md", "背包", "我的背包", "背包", "背包"),
    ("danyao_back", "get_user_danyao_back_msg", "_build_danyao_sections_for_md", "丹药背包", "丹药背包", "丹药背包", "丹药背包"),
    ("yaocai_back", "get_user_yaocai_back_msg", "_build_yaocai_sections_for_md", "药材背包", "药材背包", "药材背包", "药材背包"),
    ("my_equipment", "get_user_equipment_msg", None, "装备", "我的装备", "我的装备", "装备"),
    ("yaocai_detail_back", "get_user_yaocai_detail_back_msg", None, "药材背包详情", "药材背包详情", "药材背包详情", "药材背包详情"),
)


class BackpackPageHandlerTests(unittest.IsolatedAsyncioTestCase):
    async def invoke(self, view, rows, argument, markdown=False, registered=True):
        name, reader, md_reader, *_ = view
        bot = SimpleNamespace(self_id="bot")
        event = object()
        args = SimpleNamespace(extract_plain_text=lambda: argument)
        with (
            patch.object(back, "assign_bot", AsyncMock(return_value=(bot, None))),
            patch.object(back, "check_user", return_value=(registered, {"user_id": "u", "user_name": "甲"}, "未注册")),
            patch.object(back, "XiuConfig", return_value=SimpleNamespace(markdown_status=markdown)),
            patch.object(back, reader, side_effect=lambda _, keyword="": filter_lines(rows, keyword)) as plain_read,
            patch.object(back, md_reader or reader, **({"return_value": rows} if md_reader else
                         {"side_effect": lambda _, keyword="": filter_lines(rows, keyword)})) as selected_read,
            patch.object(back, "handle_send", AsyncMock()) as send,
            patch.object(back, "send_msg_handler", AsyncMock()) as send_page,
            patch.object(getattr(back, name), "finish", AsyncMock(side_effect=FinishedException)),
        ):
            with self.assertRaises(FinishedException):
                await getattr(back, name + "_")(bot, event, args)
            if registered:
                active = selected_read if markdown or md_reader is None else plain_read
                if markdown and md_reader:
                    active.assert_called_once_with("u")
                else:
                    active.assert_called_once_with("u", keyword=parse_backpack_arg(argument)["keyword"])
                if md_reader:
                    (plain_read if markdown else selected_read).assert_not_called()
            else:
                plain_read.assert_not_called()
                selected_read.assert_not_called()
            return bot, event, send, send_page

    async def test_all_five_plain_views_keep_complete_text_and_buttons(self):
        for view in VIEWS:
            for count, requested, page, total in ((1, 1, 1, 1), (15, 1, 1, 1), (16, 1, 1, 2), (16, 2, 2, 2), (16, 99, 2, 2)):
                with self.subTest(view=view[0], count=count, requested=requested):
                    rows = [f"灵物{i}\n详情{i}" for i in range(count)]
                    bot, event, send, send_page = await self.invoke(view, ["不匹配", *rows], f"灵物 {requested}")
                    next_cmd = f"{view[4]} 灵物 {min(page + 1, total)}"
                    expected = rows[15 * (page - 1):15 * page] + [f"\n第 {page}/{total} 页"]
                    if total > 1:
                        expected.append(f"输入 {next_cmd} 查看下一页")
                    send_page.assert_awaited_once_with(
                        bot, event, view[5], "bot", expected, title=f"【甲的{view[3]}】",
                        page=["翻页", next_cmd, "使用", "使用", "查看", "查看效果", f"{page}/{total}"],
                    )
                    send.assert_not_awaited()

    async def test_empty_and_registration_notices_stay_in_all_handlers(self):
        for view in VIEWS:
            for markdown in ((False, True) if view[2] else (False,)):
                for argument in ("", "不存在"):
                    with self.subTest(view=view[0], markdown=markdown, argument=argument):
                        bot, event, send, send_page = await self.invoke(view, [], argument, markdown)
                        expected = f"道友的{view[6]}空空如也！" if not argument else f"{view[6]}里没有包含「不存在」的内容，换个关键词试试。"
                        send.assert_awaited_once_with(bot, event, expected)
                        send_page.assert_not_awaited()
            bot, event, send, send_page = await self.invoke(view, [], "", registered=False)
            send.assert_awaited_once_with(bot, event, "未注册", md_type="我要修仙")
            send_page.assert_not_awaited()

    async def test_all_three_markdown_views_keep_paired_output_and_one_read(self):
        rows = [{"name": f"灵物{i}", "count": i, "bind": 1, "goods_type": "特殊道具", "is_equipped": True} for i in range(16)]
        sections = [("法器", rows[:14]), ("道具", rows[14:]), ("不匹配", [{"name": "排除"}])]
        for view in VIEWS[:3]:
            for requested, page, selected in ((1, 1, [("法器", rows[:14]), ("道具", rows[14:15])]), (2, 2, [("道具", rows[15:])]), (99, 2, [("道具", rows[15:])])):
                with self.subTest(view=view[0], requested=requested):
                    bot, event, send, send_page = await self.invoke(view, sections, f"灵物 {requested}", True)
                    render_args = (f"甲的{view[3]}", selected, page, 2, view[0] != "yaocai_back", f"{view[4]} 灵物 2")
                    send.assert_awaited_once_with(
                        bot, event, _build_backpack_md_with_sections(*render_args),
                        native_markdown=True, fallback_msg=_build_backpack_fallback_with_sections(*render_args),
                    )
                    send_page.assert_not_awaited()

    async def test_markdown_single_page_boundaries(self):
        for view in VIEWS[:3]:
            for count in (1, 15):
                with self.subTest(view=view[0], count=count):
                    sections = [("物品", [{"name": f"物品{i}", "goods_type": "装备"} for i in range(count)])]
                    bot, event, send, send_page = await self.invoke(view, sections, "99", True)
                    render_args = (f"甲的{view[3]}", sections, 1, 1, view[0] != "yaocai_back", f"{view[4]} 1")
                    send.assert_awaited_once_with(
                        bot, event, _build_backpack_md_with_sections(*render_args),
                        native_markdown=True, fallback_msg=_build_backpack_fallback_with_sections(*render_args),
                    )
                    send_page.assert_not_awaited()

    async def test_markdown_failure_delivers_the_complete_paired_plain_text(self):
        from nonebot_plugin_xiuxian_2.adapters.nonebot import message_helpers as utils

        sections = [("道具", [{"name": "灵物", "count": 1, "goods_type": "特殊道具"}])]
        md, fallback = build_backpack_markdown_page(sections, "甲的背包", "我的背包", "", 1)
        event = SimpleNamespace(get_user_id=lambda: "u")
        with (
            patch.object(utils, "_allow_native_markdown", return_value=True),
            patch.object(utils, "get_chat_scene", return_value="private"),
            patch.object(utils, "get_real_id_async", AsyncMock(return_value="u")),
            patch.object(utils, "XiuConfig", return_value=SimpleNamespace(message_optimization=False)),
            patch.object(utils, "_markdown_buttons_enabled", return_value=False),
            patch.object(utils, "_send_markdown_or_keyboard", AsyncMock(side_effect=RuntimeError("send failed"))),
            patch.object(utils, "handle_send2", AsyncMock()) as plain,
        ):
            self.assertFalse(await utils.handle_send_native_markdown(None, event, md, fallback_msg=fallback))
            plain.assert_awaited_once_with(None, event, fallback)


class BackpackMarkdownSnapshotTests(unittest.TestCase):
    def test_single_item_full_layout_special_command_and_equipment_flag(self):
        sections = [("道具", [{"name": "灵物", "count": 2, "bind": 1, "goods_type": "特殊道具", "is_equipped": True}])]
        md, fallback = build_backpack_markdown_page(sections, "甲的背包", "我的背包", "", 99)
        view = quote("查看效果 灵物")
        use = quote("道具使用 灵物")
        self.assertEqual(md, f"【甲的背包】\r\r【道具】\r\r> - [灵物](mqqapi://aio/inlinecmd?command={view}&enter=false&reply=false) 数量:2 绑定:1 ※已装备※ [使用](mqqapi://aio/inlinecmd?command={use}&enter=false&reply=false)\r\r\r\r第 1/1 页")
        self.assertEqual(fallback, "【甲的背包】\n\n【道具】\n- 灵物 数量:2 绑定:1 ※已装备※\n  使用：道具使用 灵物\n\n第 1/1 页")


if __name__ == "__main__":
    unittest.main()
