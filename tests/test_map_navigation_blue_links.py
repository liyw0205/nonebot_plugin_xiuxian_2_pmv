import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from urllib.parse import unquote

import nonebot
import pytest

nonebot.init()


@pytest.fixture
def navigate(monkeypatch):
    from nonebot_plugin_xiuxian_2.features.map.presentation import map_commands as module

    data = {"灵界": {"heavens": {"青天": [
        {"name": "古城", "type": "遗迹", "id": "city"},
        {"name": "东港", "type": "渡口", "id": "port"},
    ], "云天": [{"name": "西岭", "type": "仙山", "id": "hill"}]}},
        "仙界": {"heavens": {"上天": []}}}
    app = Mock()
    app.map_status.return_value = {"realm": "灵界", "heaven": "青天", "node_id": "city"}
    app.daily_limit.return_value = {}
    app.cooldown_until.return_value = None
    app.mission.return_value = {}
    app.save_mission.side_effect = lambda uid, mission: mission
    app.save_explore_status.side_effect = lambda uid, status: status
    bot, event, sent = object(), SimpleNamespace(get_user_id=lambda: "actor"), AsyncMock()
    monkeypatch.setattr(module, "assign_bot", AsyncMock(return_value=(bot, "group")))
    monkeypatch.setattr(module, "check_user", lambda event: (True, {"user_id": "actor"}, ""))
    monkeypatch.setattr(module, "map_application", app)
    monkeypatch.setattr(module, "_load_map_data", lambda: data)
    monkeypatch.setattr(module, "handle_send", sent)

    def run(name, target=None, *, running=False):
        app.explore_status.return_value = {"running": int(running)}
        handler = getattr(module, name).handlers[0].call
        args = {} if target is None else {"args": SimpleNamespace(extract_plain_text=lambda: target)}
        asyncio.run(handler(bot=bot, event=event, **args))
        sent.assert_awaited_once()
        message = unquote(sent.await_args.args[2])
        options = sent.await_args.kwargs
        assert options.get("native_markdown"), message
        assert "mqqapi" not in options["fallback_msg"]
        return message, options["fallback_msg"]

    return run


@pytest.mark.parametrize("name,target,label,command,plain", [
    ("my_pos", None, "灵界", "地图 灵界", "当前位置：灵界·青天·古城（遗迹）"),
    ("map_info", "", "青天", "地图 青天", "当前位置：灵界·青天·古城（遗迹）"),
    ("map_info", "青天", "灵界", "地图 灵界", "【地图 - 灵界·青天】"),
    ("map_info", "灵界", "灵界", "前往 灵界", "【地图 - 灵界】"),
    ("map_go", "云天", "东港", "前往 东港", "跨天需通过【交通/渡口/驿站】节点。\n请先前往：东港"),
    ("map_go", "仙界", "东港", "前往 东港", "跨界需通过【交通/渡口/驿站】节点。\n请先前往：东港"),
    ("map_go", "上天", "仙界", "前往 仙界", "请先前往【仙界】。"),
    ("map_go", "西岭", "云天", "前往 云天", "该节点位于【云天】，请先前往该天。"),
])
def test_map_navigation(navigate, name, target, label, command, plain):
    message, fallback = navigate(name, target)
    assert f"[{label}](mqqapi://aio/inlinecmd?command={command}&" in message
    assert plain in fallback


@pytest.mark.parametrize("name,target,command,plain", [
    ("start_explore_cmd", "", "探索结算", "你已有进行中的探索，请先【探索结算】。"),
    ("settle_explore_cmd", None, "开始探索", "当前没有进行中的探索。"),
    ("map_mission_cmd", None, "接取委托", "发送【接取委托】获取今日任务。"),
    ("map_mission_claim_cmd", None, "接取委托", "你今日尚未接取地图委托，请先发送【接取委托】。"),
    ("map_mission_accept_cmd", None, "委托完成", "完成后发送【委托完成】领取奖励。"),
])
def test_exploration_and_mission_next_step(navigate, name, target, command, plain):
    message, fallback = navigate(name, target, running=name == "start_explore_cmd")
    assert f"[{command}](mqqapi://aio/inlinecmd?command={command}&" in message
    assert plain in fallback
