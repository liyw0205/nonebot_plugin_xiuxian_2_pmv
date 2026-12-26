"""秘境按入口节点类型进入，位置不足时按当前天/最近天给出可前往节点。"""

import nonebot
from unittest.mock import patch

nonebot.init()

from nonebot_plugin_xiuxian_2.features.rift.presentation import rift_commands as rc


MAP = {
    "meta": {"heaven_order": {"仙域": ["第一天", "第二天", "第三天"]}},
    "仙域": {
        "heavens": {
            "第一天": [
                {"id": "a1", "name": "第一站·试炼台", "type": "试炼"},
                {"id": "a2", "name": "第一站·仙坊", "type": "坊市"},
            ],
            "第二天": [
                {"id": "b1", "name": "第二站·坊市", "type": "坊市"},
                {"id": "b2", "name": "第二站·试炼场", "type": "试炼"},
            ],
            "第三天": [
                {"id": "c1", "name": "终点站·试炼古台", "type": "试炼"},
                {"id": "c2", "name": "终点站·矿脉", "type": "矿脉"},
            ],
        }
    },
}


def _rift():
    return type("R", (), {"target_nodes": [{"realm": "仙域", "heaven": "第二天", "node_id": "b2", "node_name": "第二站·试炼场", "node_type": "试炼"}]})()


def test_player_on_matching_type_in_another_heaven_can_enter():
    cur = {"realm": "仙域", "heaven": "第三天", "node_id": "c1", "node_name": "终点站·试炼古台", "node_type": "试炼"}
    with patch.object(rc, "get_player_current_position", return_value=cur):
        ok, msg = rc.check_rift_target_position("u1", _rift())
    assert ok and msg == ""


def test_hint_lists_current_heaven_nodes_when_present():
    # current heaven is 第三天 (has 试炼), but test with 坊市-type rift to verify current-heaven branch too
    rift = type("R", (), {"target_nodes": [{"realm": "仙域", "heaven": "第一天", "node_id": "x", "node_name": "某坊市", "node_type": "坊市"}]})()
    cur = {"realm": "仙域", "heaven": "第二天", "node_id": "b2", "node_name": "第二站·试炼场", "node_type": "试炼"}
    with patch.object(rc, "get_player_current_position", return_value=cur), patch.object(rc, "_load_map_data", return_value=MAP):
        ok, msg = rc.check_rift_target_position("u1", rift)
    assert not ok
    assert "【仙域·第二天·" in msg and "【第二天】本天" in msg and "第二站·坊市" in msg
    assert "%E5%89%8D%E5%BE%80" in msg  # 蓝字前往链接已内嵌
    assert "第二站·试炼场" not in msg.split("不过【第二天】本天")[1]


def test_native_markdown_type_preserves_rift_inline_command_links():
    from nonebot_plugin_xiuxian_2.adapters.nonebot import message_helpers as helpers
    from types import SimpleNamespace
    from unittest.mock import patch
    import asyncio

    sent = []

    async def capture(*args, **kwargs):
        sent.append(args[2] if len(args) > 2 else kwargs.get("markdown", ""))

    event = SimpleNamespace(get_user_id=lambda: "u", message_id="m")
    config = SimpleNamespace(
        markdown_status=True, message_optimization=True, at_sender=False,
        markdown_button_status=False,
    )
    with patch.object(helpers, "XiuConfig", return_value=config), \
         patch.object(helpers, "_allow_native_markdown", return_value=True), \
         patch.object(helpers, "_send_markdown_or_keyboard", new=capture), \
         patch.object(helpers, "get_chat_scene", return_value="private"), \
         patch.object(helpers, "get_real_id_async", return_value="u"):
        asyncio.run(helpers.handle_send_markdown_type(
            None, event,
            "请选择 [飞鹤试武台](mqqapi://aio/inlinecmd?command=%E5%89%8D%E5%BE%80%20%E9%A3%9E%E9%B9%A4%E8%AF%95%E6%AD%A6%E5%8F%B0&enter=false&reply=false)",
            "秘境", "帮助", "秘境帮助", "返回", "秘境帮助", None, None, None, None,
        ))
    assert len(sent) == 1
    assert "[飞鹤试武台](mqqapi://aio/inlinecmd?" in sent[0]
    assert "[%E5%89%8D%E5%BE%80" not in sent[0]


def test_native_markdown_body_preserves_rift_inline_command_links():
    from nonebot_plugin_xiuxian_2.adapters.nonebot import message_helpers as helpers
    from types import SimpleNamespace
    from unittest.mock import patch
    import asyncio

    sent = []

    async def capture(*args, **kwargs):
        sent.append(args[2] if len(args) > 2 else kwargs.get("markdown", ""))

    event = SimpleNamespace(get_user_id=lambda: "u", message_id="m")
    config = SimpleNamespace(markdown_status=True, message_optimization=True, at_sender=False, markdown_button_status=False)
    body = "道友当前在秘境入口：\n[飞鹤试武台](mqqapi://aio/inlinecmd?command=%E5%89%8D%E5%BE%80%20%E9%A3%9E%E9%B9%A4%E8%AF%95%E6%AD%A6%E5%8F%B0&enter=false&reply=false)"
    with patch.object(helpers, "XiuConfig", return_value=config), \
         patch.object(helpers, "_allow_native_markdown", return_value=True), \
         patch.object(helpers, "_send_markdown_or_keyboard", new=capture), \
         patch.object(helpers, "get_chat_scene", return_value="private"), \
         patch.object(helpers, "get_real_id_async", return_value="u"):
        asyncio.run(helpers.handle_send_markdown(None, event, body))
    assert len(sent) == 1
    assert "[飞鹤试武台](mqqapi://aio/inlinecmd?" in sent[0]


def test_hint_first_heaven_suggests_second_and_last_suggests_previous():
    # Make rift target 仙山 (only absent everywhere except simulate custom map): custom map with type "遗迹" only in day2 & day3
    custom = {
        "meta": {"heaven_order": {"仙域": ["第一天", "第二天", "第三天"]}},
        "仙域": {
            "heavens": {
                "第一天": [{"id": "a1", "name": "普通坊市", "type": "坊市"}],
                "第二天": [{"id": "b1", "name": "二层试炼塔", "type": "试炼"}],
                "第三天": [{"id": "c1", "name": "三层试炼台", "type": "试炼"}],
            }
        },
    }
    # Day1 has no 试炼 -> next heaven Day2
    cur_first = {"realm": "仙域", "heaven": "第一天", "node_id": "a1", "node_name": "普通坊市", "node_type": "坊市"}
    with patch.object(rc, "get_player_current_position", return_value=cur_first), patch.object(rc, "_load_map_data", return_value=custom):
        _, msg_first = rc.check_rift_target_position("u1", _rift())
    assert "【第二天】" in msg_first and "二层试炼塔" in msg_first

    # Last day 第三天 has 试炼 in above map, use type not on day3 but on day2: target type 矿脉 absent -> test boundary with node_type 试炼 on day1 only
    custom_last = {
        "meta": {"heaven_order": {"仙域": ["第一天", "第二天", "第三天"]}},
        "仙域": {
            "heavens": {
                "第一天": [{"id": "a0", "name": "一层试炼台", "type": "试炼"}],
                "第二天": [{"id": "b0", "name": "二层坊市", "type": "坊市"}],
                "第三天": [{"id": "c0", "name": "三层坊市", "type": "坊市"}],
            }
        },
    }
    rift_first_day = type("R", (), {"target_nodes": [{"realm": "仙域", "heaven": "第一天", "node_id": "a0", "node_name": "一层试炼台", "node_type": "试炼"}]})()
    cur_last = {"realm": "仙域", "heaven": "第三天", "node_id": "c0", "node_name": "三层坊市", "node_type": "坊市"}
    with patch.object(rc, "get_player_current_position", return_value=cur_last), patch.object(rc, "_load_map_data", return_value=custom_last):
        _, msg_last = rc.check_rift_target_position("u1", rift_first_day)
    # nearest with target type is 第一天 (第二天 has none) -> must not crash and give actionable link
    assert "一层试炼台" in msg_last and "探索秘境" in msg_last

    custom_last2 = {
        "meta": {"heaven_order": {"仙域": ["第一天", "第二天", "第三天"]}},
        "仙域": {
            "heavens": {
                "第一天": [{"id": "a0", "name": "一层试炼台", "type": "试炼"}],
                "第二天": [{"id": "b0", "name": "二层试炼台", "type": "试炼"}],
                "第三天": [{"id": "c0", "name": "三层坊市", "type": "坊市"}],
            }
        },
    }
    with patch.object(rc, "get_player_current_position", return_value=cur_last), patch.object(rc, "_load_map_data", return_value=custom_last2):
        _, msg_last2 = rc.check_rift_target_position("u1", rift_first_day)
    assert "【第二天】" in msg_last2 and "二层试炼台" in msg_last2
