# -*- coding: utf-8 -*-
"""Settlement and skill-item message layout regressions (no run-on punctuation piles)."""
from unittest.mock import MagicMock, patch

from nonebot_plugin_xiuxian_2.features.back.item_info_messages import (
    get_armor_info_msg,
    get_main_info_msg,
    get_sub_info_msg,
    get_weapon_info_msg,
)
from nonebot_plugin_xiuxian_2.features.impart_pk.closing_status import closing_settlement_lines


def _fake_item(**kw):
    base = {
        "name": "测试剑", "level": "人阶", "desc": "寒铁所铸",
        "atk_buff": 0.15, "crit_buff": 0.1, "critatk": 0.2, "def_buff": -0.05,
        "speed": 12, "speed_buff": 0.05, "zw": 1, "mp_buff": 0.1, "crit_damage_reduction": 0.03,
        "hpbuff": 0, "mpbuff": 0.1, "atkbuff": 0.2, "ratebuff": 0.1,
        "dan_buff": 0, "dan_exp": 0, "reap_buff": 0, "exp_buff": 0,
        "two_buff": 0, "number": 0, "clo_exp": 0, "clo_rs": 0, "random_buff": 0, "ew": 0,
        "buff_type": "9", "buff": 5, "buff2": 6, "stone": 0.03, "integral": 10,
        "jin": 1, "drop": 1, "fan": 0, "break": 0.1, "exp": 1,
    }
    base.update(kw)
    return base


def test_weapon_and_armor_effects_are_separated_cleanly():
    fake_items = MagicMock()
    fake_items.get_data_by_item_id.return_value = _fake_item()
    with patch("nonebot_plugin_xiuxian_2.features.back.item_info_messages.items", fake_items):
        w = get_weapon_info_msg(1)
        a = get_armor_info_msg(2)
    for text in (w, a):
        assert "效果：" in text
        assert "！！" not in text
        # Each buff separated by 、 rather than adjacent exclamations or bare commas
        effect = text.split("效果：", 1)[1]
        assert "、提升" in effect
        assert "，提升" not in effect or effect.startswith("寒铁所铸")


def test_main_and_sub_skill_info_never_glue_sentences_or_start_with_comma():
    fake_items = MagicMock()
    fake_items.get_data_by_item_id.return_value = _fake_item(hpbuff=0)
    with patch("nonebot_plugin_xiuxian_2.features.back.item_info_messages.items", fake_items):
        _, m = get_main_info_msg("1")
        _, s = get_sub_info_msg("2")
    assert not m.startswith(("，", ",")) and not m.endswith("！！")
    assert "！！" not in m
    # sub skill had stone + jin + drop + break: ensure separators exist between all clauses
    assert "提升3%boss战灵石获取禁止对手吸取" not in s
    assert "，禁止对手吸取" in s
    assert "气血吸取，提升6%真元吸取" in s or "气血吸取" in s


def test_closing_settlement_lines_stays_clean_when_minutes_omitted():
    # New 虚神界出关 passes minutes=0 to avoid repeating total closing minutes in footer
    lines = closing_settlement_lines(blessing_cost=0, exp_day_remaining=0, minutes=0)
    assert lines == ("本次未消耗虚神界祝福，剩余 0 分钟",)
    assert all("（本次闭关" not in line for line in lines)
