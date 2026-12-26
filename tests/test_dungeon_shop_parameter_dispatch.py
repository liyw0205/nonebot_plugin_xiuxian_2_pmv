from __future__ import annotations

import asyncio
import json
import subprocess
import sys
import tempfile
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest
from tests.parameter_assertions import parameter_suite_passed


def test_real_shop_catalogue_is_readonly():
    with tempfile.TemporaryDirectory() as directory:
        report = Path(directory) / "parameters.json"
        result = subprocess.run(
            [sys.executable, "-m", "tests.parameter_probe", "--case", "dungeon-shop-catalogue-readonly", "--report", str(report),
             "--base-sha", "a79428053b9325ecc650445bf5cf5d26d53d62f6"],
            cwd=Path(__file__).resolve().parents[1], text=True, capture_output=True, timeout=120,
        )
        evidence = json.loads(report.read_text(encoding="utf-8"))
        details = json.dumps(evidence["results"], ensure_ascii=False, indent=2)
        assert result.returncode == 0, result.stdout + result.stderr + details
        assert parameter_suite_passed(evidence), evidence["results"]


def test_shop_handler_catalogue_and_buttons_survive_adapter_routes():
    import nonebot

    nonebot.init()
    from nonebot.exception import FinishedException
    from nonebot_plugin_xiuxian_2.features.dungeon.presentation import dungeon_commands as module
    from nonebot_plugin_xiuxian_2.adapters.nonebot import message_helpers as utils
    from nonebot_plugin_xiuxian_2.adapters.nonebot import dungeon_queries as adapter

    event = SimpleNamespace(message_id=997099, get_user_id=lambda: "900001")
    onebot = SimpleNamespace(adapter=SimpleNamespace(get_name=lambda: "OneBot V11"))
    qq = SimpleNamespace(adapter=SimpleNamespace(get_name=lambda: "QQ"))
    sent = AsyncMock()
    with (patch.object(adapter, "assign_bot", AsyncMock(return_value=(qq, "900100"))),
          patch.object(adapter, "handle_send", sent)):
        with pytest.raises(FinishedException):
            asyncio.run(module.handle_dungeon_shop(qq, event))
    sent.assert_awaited_once()
    reply, options = sent.await_args.args[2], sent.await_args.kwargs
    expected = [f"{item_id} | {module.items.get_data_by_item_id(item_id)['name']} | {module.number_to(item['cost'])}灵石"
                for item_id, item in module.DUNGEON_SHOP.items()]
    from urllib.parse import unquote
    for item_id, item in module.DUNGEON_SHOP.items():
        assert f"[{item['name']}](mqqapi://aio/inlinecmd?command=副本兑换 {item_id} 1&" in unquote(reply)
    original = options["fallback_msg"]
    assert original.splitlines() == ["【副本商店】", *expected, "使用：副本兑换 物品ID 数量"]
    assert options["native_markdown"] and options["keyboard_rows"] == [[
        ("兑换", "副本兑换"), ("探索", "探索副本"), ("状态", "我的副本状态")]]
    config = SimpleNamespace(markdown_status=True, markdown_id="", markdown_id2="", markdown_button_status=False,
                             message_optimization=False, img=False, at_sender=False)
    for bot in (onebot, qq):
        plain = AsyncMock()
        with (patch.object(utils, "XiuConfig", return_value=config),
              patch.object(utils, "is_group_event", return_value=True),
              patch.object(utils, "_allow_native_markdown", return_value=False),
              patch.object(utils, "_send_event_message", plain)):
            asyncio.run(utils.handle_send(bot, event, reply, **options))
        plain.assert_awaited_once()
        assert original in str(plain.await_args.kwargs["message"])
    markdown = AsyncMock()
    with (patch.object(utils, "XiuConfig", return_value=config),
          patch.object(utils, "_allow_native_markdown", return_value=True),
          patch.object(utils, "get_real_id_async", AsyncMock(return_value="900001")),
          patch.object(utils, "_send_markdown_or_keyboard", markdown)):
        asyncio.run(utils.handle_send(qq, event, reply, **options))
    markdown.assert_awaited_once()
    assert "mqqapi" in markdown.await_args.args[2]
    fallback = AsyncMock()
    with (patch.object(utils, "XiuConfig", return_value=config),
          patch.object(utils, "_allow_native_markdown", return_value=True),
          patch.object(utils, "get_real_id_async", AsyncMock(return_value="900001")),
          patch.object(utils, "_send_markdown_or_keyboard", AsyncMock(side_effect=RuntimeError("isolated shop markdown failure"))),
          patch.object(utils, "handle_send2", fallback)):
        asyncio.run(utils.handle_send(qq, event, reply, **options))
    fallback.assert_awaited_once_with(qq, event, original)
