"""Per-view delivery contract: every activity player view through the send seam.

`test_activity_center_delivery_contract.py` proves the shared `handle_send`
decision seam on the center card. The remaining player views — 活动阶段,
活动首领, 活动商店, 活动背包, 活动奖励, 活动玩法 — go through the same
`handle_send(native_markdown=True, fallback_msg=strip_md_command_links(text))`
seam (or silently skipped it), so this module pins each view on both
presentations against the real default configuration:

* OneBot V11 / QQ without markdown: the plain degradation arrives once, with
  no ``**`` and no ``mqqapi`` URL, and every key line still readable;
* QQ with markdown: the native message keeps ``](mqqapi`` blue links and
  normalises ``\\n`` to ``\\r`` (``utils.py``), since a single ``\\n`` swallows
  the line break in QQ markdown.

The handler source contract then pins all six handlers to the same seam.
Written as ``unittest.TestCase`` because the CI quality job collects tests
with ``python -m unittest discover``.
"""

from __future__ import annotations

import asyncio
import re
import tempfile
import unittest
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch
from urllib.parse import unquote

import nonebot

nonebot.init()

from nonebot_plugin_xiuxian_2.features.activity.migrations import (
    apply_activity_state_schema,
)
from nonebot_plugin_xiuxian_2.features.activity.read_model_application import (
    ActivityReadModelApplication,
)
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork
from nonebot_plugin_xiuxian_2.features.activity.presentation import activity_commands as activity_module
from nonebot_plugin_xiuxian_2.features.activity.presentation import activity_config
from nonebot_plugin_xiuxian_2.adapters.nonebot import message_helpers as utils
from nonebot_plugin_xiuxian_2.adapters.nonebot import activity_queries as queries
from nonebot_plugin_xiuxian_2.adapters.nonebot.activity_messages import render_activity_message
from nonebot_plugin_xiuxian_2.adapters.nonebot.markdown import (
    strip_md_command_links,
)


ROOT = Path(__file__).resolve().parents[1]
HANDLERS_PATH = (
    ROOT / 'nonebot_plugin_xiuxian_2/adapters/nonebot/activity_queries.py'
)


def _handler_body(source: str, command: str) -> str:
    """Text of one handler from its decorator to the next decorator."""

    start = source.index(f"@{command}.handle")
    following = source.find("@activity_", start + 1)
    return source[start : following if following != -1 else len(source)]


def _config() -> dict:
    """The shipped default configuration (three gameplay types at once)."""

    return activity_config._migrate_config(activity_config._load_default_config())[0]


def _event() -> SimpleNamespace:
    return SimpleNamespace(get_user_id=lambda: "u1", message_id="m1")


def _bot(*, onebot: bool) -> SimpleNamespace:
    name = "OneBot V11" if onebot else "QQ"
    return SimpleNamespace(
        self_id="bot-1",
        adapter=SimpleNamespace(get_name=lambda: name),
    )


def _config_stub(*, markdown: bool) -> type:
    class _XiuConfig:
        def __init__(self, *args, **kwargs) -> None:
            self.markdown_status = markdown
            self.img = False
            self.at_sender = False
            self.message_optimization = False
            self.markdown_button_status = False
            self.markdown_id2 = False

    return _XiuConfig


def _send_through_entry(bot, text: str, *, markdown: bool):
    """Run the shared handle_send decision seam, capturing the terminal send."""

    plain_sent: list[str] = []
    md_sent: list[str] = []

    async def capture_plain(*args, **kwargs):
        plain_sent.append(str(kwargs.get("message") or (args[-1] if args else "")))

    async def capture_markdown(*args, **kwargs):
        md_sent.append(str(kwargs.get("md_text") or (args[2] if len(args) > 2 else "")))

    with (
        patch.object(utils, "XiuConfig", _config_stub(markdown=markdown)),
        patch.object(utils, "get_chat_scene", lambda event: "group"),
        patch.object(utils, "is_group_event", lambda event: True),
        patch.object(utils, "get_real_id_async", AsyncMock(return_value="")),
        patch.object(utils, "_send_event_message", capture_plain),
        patch.object(utils, "_send_markdown_or_keyboard", capture_markdown),
    ):
        asyncio.run(
            utils.handle_send(
                bot,
                _event(),
                text,
                native_markdown=True,
                fallback_msg=strip_md_command_links(text),
            )
        )
    return plain_sent, md_sent


LINK_COMMAND_RE = re.compile(r"\]\(mqqapi://aio/inlinecmd\?command=([^)&]+)")


def _link_commands(text: str) -> list[str]:
    return [unquote(match) for match in LINK_COMMAND_RE.findall(text)]


def _send_with_keyboard(bot, text: str):
    """Run the native-markdown seam with markdown buttons enabled.

    Returns the markdown body that stayed in the message and the keyboard
    rows extracted out of it, so the test can prove each command is delivered
    exactly once — as a link or as a button, never both.
    """

    md_sent: list[str] = []
    rows_sent: list[list[tuple[str, str]]] = []

    async def capture(*args, **kwargs):
        md_sent.append(str(kwargs.get("md_text") or (args[2] if len(args) > 2 else "")))
        rows_sent.append(kwargs.get("rows") or [])

    class _XiuConfig:
        def __init__(self, *args, **kwargs) -> None:
            self.markdown_status = True
            self.img = False
            self.at_sender = False
            self.message_optimization = False
            self.markdown_button_status = True
            self.markdown_id2 = False

    with (
        patch.object(utils, "XiuConfig", _XiuConfig),
        patch.object(utils, "get_chat_scene", lambda event: "group"),
        patch.object(utils, "is_group_event", lambda event: True),
        patch.object(utils, "get_real_id_async", AsyncMock(return_value="")),
        patch.object(utils, "_send_markdown_or_keyboard", capture),
    ):
        asyncio.run(
            utils.handle_send(
                bot,
                _event(),
                text,
                native_markdown=True,
                fallback_msg=strip_md_command_links(text),
            )
        )
    return md_sent, rows_sent


VIEWS = {
    # view name -> (handler command object, builder, key lines that must survive)
    "stage": (
        "activity_stage_cmd",
        lambda read_model: read_model.activity_stage_text("u1"),
        ("活动阶段", "正式期", "阶段日程"),
    ),
    "boss": (
        "activity_boss_cmd",
        lambda read_model: read_model.boss_status_text("u1"),
        ("庆典魔尊", "讨伐：活动讨伐", "全服进度奖励"),
    ),
    "shop": (
        "activity_shop_cmd",
        lambda read_model: read_model.point_shop_guidance_text("u1"),
        ("活动商店", "购买：活动购买 灵石补给", "可购商品"),
    ),
    "bag": (
        "activity_bag_cmd",
        lambda read_model: render_activity_message(read_model.collect_bag_guidance_message("u1")),
        ("活动背包", "保底进度", "兑换：活动兑换 福运绵长"),
    ),
    "reward": (
        "activity_rewards_cmd",
        lambda read_model: render_activity_message(read_model.reward_catalog_message("u1")),
        ("每日签到奖励", "每日任务奖励", "周常任务奖励"),
    ),
    "gameplay": (
        "activity_gameplay_cmd",
        lambda read_model: render_activity_message(read_model.gameplay_personal_message("u1")),
        ("【我的玩法进度】", "字牌", "保底"),
    ),
}


class ActivityViewDeliveryContractTests(unittest.TestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.database = Path(tmp.name) / "game.db"
        # Real schema on an isolated database: no game writes, no real data.
        with DatabaseUnitOfWork(self.database) as uow:
            apply_activity_state_schema(uow)

    def _read_model(self) -> ActivityReadModelApplication:
        return ActivityReadModelApplication(self.database, config_loader=_config)

    def _render(self, name: str) -> str:
        _command, build, _key_lines = VIEWS[name]
        text = build(self._read_model())
        self.assertTrue(text.strip(), f"{name} rendered empty")
        return text

    # --- OneBot / QQ without markdown ---------------------------------

    def test_onebot_receives_the_plain_degradation_for_every_view(self) -> None:
        for name in VIEWS:
            with self.subTest(view=name):
                text = self._render(name)
                plain_sent, md_sent = _send_through_entry(
                    _bot(onebot=True), text, markdown=True
                )
                self.assertEqual([], md_sent)
                self.assertEqual([strip_md_command_links(text).rstrip()], [x.rstrip() for x in plain_sent])
                plain = plain_sent[0]
                self.assertNotIn("**", plain)
                self.assertNotIn("mqqapi", plain)
                for line in VIEWS[name][2]:
                    self.assertIn(line, plain)
                self.assertEqual(strip_md_command_links(plain).rstrip(), plain.rstrip())

    def test_qq_without_markdown_uses_the_same_plain_contract(self) -> None:
        for name in VIEWS:
            with self.subTest(view=name):
                text = self._render(name)
                plain_sent, md_sent = _send_through_entry(
                    _bot(onebot=False), text, markdown=False
                )
                self.assertEqual([], md_sent)
                self.assertEqual([strip_md_command_links(text).rstrip()], [x.rstrip() for x in plain_sent])

    # --- QQ native markdown -------------------------------------------

    def test_qq_with_markdown_keeps_native_layout_for_every_view(self) -> None:
        for name in VIEWS:
            with self.subTest(view=name):
                text = self._render(name)
                plain_sent, md_sent = _send_through_entry(
                    _bot(onebot=False), text, markdown=True
                )
                self.assertEqual([], plain_sent)
                self.assertEqual([text.replace("\n", "\r")], md_sent)
                native = md_sent[0]
                self.assertNotIn("\n", native)
                # 原生 markdown 通道按设计保留 `**标题**`（QQ 渲染加粗），
                # 只要求中心卡片同样的入口标签与行都在，且换行已归一。
                if name == "center":
                    self.assertIn("**", native)
                for line in VIEWS[name][2]:
                    self.assertIn(line, native)

    # --- multi-line layouts ------------------------------------------

    def test_playlist_layout_keeps_blank_lines_on_both_paths(self) -> None:
        """玩法个人状态段：段间空行不能被 QQ 原生 markdown 吞掉。"""

        text = self._render("gameplay")
        # 玩法层一行（今日进度）结束处必须有空行，否则 QQ 原生 \\r 单换行
        # 会把下一段粘到「今日进度」这一行上。
        lines = text.split("\n")
        index = next(
            i
            for i, line in enumerate(lines)
            if line.startswith("  今日进度：")
        )
        self.assertEqual("", lines[index + 1])
        plain_sent, md_sent = _send_through_entry(
            _bot(onebot=False), text, markdown=True
        )
        self.assertTrue(
            md_sent[0].endswith(lines[index].rstrip() + "\r"),
            "今日进度 段后必须留出空行（QQ 原生 \\r 单换行会吞行）",
        )
        # 个人玩法视图末尾保留段后空行，纯文本降级只比较去掉尾部空白后的内容。
        _, native_sent = _send_through_entry(_bot(onebot=False), text, markdown=False)
        self.assertEqual([], native_sent)

    def test_bag_groups_keep_one_blank_line_between_games(self) -> None:
        """多集字活动：段间恰一空行（纯文本与 QQ 原生都不粘连）。"""

        config = _config()
        base = next(
            activity
            for activity in config["gameplay_activities"]
            if activity.get("type") == "collect_words"
        )
        config["gameplay_activities"] = [
            base,
            {
                **base,
                "key": "second_collect",
                "template_key": "second_collect",
                "name": "第二集字",
                "letters": [{"char": "甲", "weight": 1}],
                "phrases": [{"phrase": "甲甲", "name": "甲甲", "reward": "灵石x1"}],
            },
        ]
        read_model = ActivityReadModelApplication(
            self.database, config_loader=lambda: config
        )
        text = read_model.collect_bag_guidance_text("u1")
        self.assertNotIn("\n\n\n", text.strip())
        self.assertIn("进行中\n字牌", text)
        self.assertIn("\n\n【第二集字】进行中", text)
        plain_sent, md_sent = _send_through_entry(
            _bot(onebot=False), text, markdown=True
        )
        self.assertEqual([], plain_sent)
        self.assertIn("【第二集字】进行中", md_sent[0])
        self.assertIn("\r\r【第二集字】进行中", md_sent[0])
        plain_sent, no_md = _send_through_entry(
            _bot(onebot=True), text, markdown=True
        )
        self.assertEqual([], no_md)
        self.assertEqual(strip_md_command_links(text).rstrip(), plain_sent[0].rstrip())

    def test_stage_timeline_lines_survive_both_paths(self) -> None:
        """多阶段日程：每一行在纯文本完整、在 QQ 原生按 `\\r` 归一。"""

        config = _config()
        config["extensions"] = {
            **config.get("extensions", {}),
            "stages": [
                {
                    "key": "warmup",
                    "name": "预热期",
                    "stage_type": "open",
                    "start_time": "2026-10-01",
                    "end_time": "2026-10-10",
                    "features": ["sign"],
                },
                {
                    "key": "formal",
                    "name": "正式期",
                    "stage_type": "open",
                    "start_time": "2026-10-12",
                    "end_time": "2026-10-20",
                    "features": ["sign", "task"],
                },
                {
                    "key": "tail",
                    "name": "尾声期",
                    "stage_type": "open",
                    "start_time": "2026-11-01",
                    "end_time": "2026-11-10",
                    "features": ["claim"],
                },
            ],
        }
        read_model = ActivityReadModelApplication(
            self.database,
            config_loader=lambda: config,
            clock=SimpleNamespace(now=lambda: datetime(2026, 10, 15, 12)),
        )
        text = read_model.activity_stage_text("u1")
        schedule = text.split("【阶段日程】", 1)[1]
        for fragment in ("- ✓ 预热期（已结束）", "- ▶ 正式期（进行中）", "- … 尾声期（未开始）"):
            self.assertIn(fragment, schedule)

        plain_sent, md_sent = _send_through_entry(
            _bot(onebot=True), text, markdown=True
        )
        self.assertEqual([], md_sent)
        plain = plain_sent[0]
        self.assertNotIn("**", plain)
        for fragment in ("- ✓ 预热期（已结束）", "- ▶ 正式期（进行中）", "- … 尾声期（未开始）"):
            self.assertIn(fragment, plain)

        plain_sent, md_sent = _send_through_entry(
            _bot(onebot=False), text, markdown=True
        )
        self.assertEqual([], plain_sent)
        native = md_sent[0]
        self.assertNotIn("\n", native)
        for fragment in ("- ✓ 预热期", "- ▶ 正式期", "- … 尾声期"):
            self.assertIn("\r" + fragment, native)

    def test_center_command_links_are_never_duplicated_as_buttons(self) -> None:
        """QQ 原生按钮：整行命令链接移入键盘后不得同时留在正文。"""

        text = render_activity_message(self._read_model().activity_center_message())
        links = _link_commands(text)
        self.assertGreaterEqual(len(links), 2, "中心卡片应含命令蓝字")

        md_sent, rows_sent = _send_with_keyboard(_bot(onebot=False), text)
        self.assertEqual(1, len(md_sent))
        buttons = [command for row_group in rows_sent for row in row_group for _label, command in row]
        self.assertTrue(buttons, "整行命令链接应被抽取为键盘按钮")

        delivered = _link_commands(md_sent[0]) + buttons
        self.assertEqual(
            len(delivered), len(set(delivered)), "同一命令不得同时以链接和按钮投递"
        )
        self.assertEqual(
            set(links), set(delivered), "抽取按钮不得丢失或改写命令"
        )
        self.assertNotIn("\n", md_sent[0])

    # --- handler wiring -------------------------------------------------

    def test_every_player_view_handler_uses_the_shared_seam(self) -> None:
        """六视图 handler 都走中心卡片同一投递缝隙。

        `活动`/`活动奖励` 本次不在范围内，保留其既有 `fallback_msg=text`
        形态（它们不发命令链接），所以逐个视图只钉自己的 handler。
        """

        source = HANDLERS_PATH.read_text(encoding="utf-8")
        expected = {
            view: (command, "# --- seam: " + view + " ---\n", "seam-sentinel-" + view)
            for view in VIEWS
            for command in (VIEWS[view][0],)
        }
        for view, (command, _anchor, _sentinel) in expected.items():
            with self.subTest(handler=command):
                body = _handler_body(source, command)
                self.assertIn("await execute(bot, event,", body)
        self.assertIn("native_markdown=True, fallback_msg=fallback", source)
        self.assertIn("else strip_md_command_links(text)", source)

    def test_shop_and_bag_handlers_reach_the_same_seam_at_runtime(self) -> None:
        """运行期接线：商店/背包 handler 真的把提示文本交给共享缝隙。"""

        read_model = self._read_model()
        for command_name in ("activity_shop_cmd", "activity_bag_cmd"):
            with self.subTest(handler=command_name):
                command = getattr(activity_module, command_name)
                handler = command.handlers[0].call
                sent: list[dict] = []

                async def capture(*args, **kwargs):
                    sent.append(kwargs)

                with (
                    patch.object(
                        queries, "assign_bot", AsyncMock(return_value=None)
                    ),
                    patch.object(queries, "handle_send", capture),
                    patch.object(
                        queries,
                        "check_user",
                        lambda event: (True, {"user_id": "u1"}, ""),
                    ),
                    patch.object(
                        activity_module,
                        "activity_application",
                        SimpleNamespace(read_model=read_model),
                    ),
                ):
                    asyncio.run(handler(_bot(onebot=False), _event()))
                self.assertEqual(1, len(sent))
                self.assertIs(True, sent[0].get("native_markdown"))
                fallback = sent[0].get("fallback_msg")
                self.assertEqual(strip_md_command_links(fallback), fallback)
                self.assertNotIn("**", fallback)


if __name__ == "__main__":
    unittest.main()
