from unittest.mock import Mock, patch

from nonebot_plugin_xiuxian_2.features.combat_settlement import engine as battle
from nonebot_plugin_xiuxian_2.infrastructure.database import game_storage as handle


def test_get_players_attributes_memoizes_item_provider(monkeypatch):
    calls = []

    def provider(item_id):
        calls.append(item_id)
        return {"item_id": item_id, "mp_buff": 1}

    profile = {
        "user_id": "u1", "user_name": "甲", "hp": 1000, "mp": 500, "exp": 10000,
        "level": "练气境初期", "root_level": 0,
    }
    monkeypatch.setattr(handle, "get_base_attributes", lambda uid: {
        **profile, "atkpractice": 0, "hppractice": 0, "mppractice": 0, "base_hp": 1000, "base_mp": 500,
        "base_atk": 100, "crit": 0.1, "critatk": 1.5, "exp": 10000,
    }, raising=False)

    fake_attr = {
        "user_id": "u1", "nickname": "甲", "max_hp": 5000, "current_hp": 1000, "max_mp": 1000, "current_mp": 500,
        "final_atk": 100, "exp": 10000, "crit_rate": 0.1, "crit_damage": 1.5, "crit_resist": 0,
        "crit_damage_reduction": 0, "boss_damage_bonus": 0, "damage_reduction": 0, "armor_penetration": 0, "speed": 10,
    }
    monkeypatch.setattr(battle, "get_player_attributes", lambda uid, **kw: fake_attr)
    monkeypatch.setattr(battle, "UserBuffDate", lambda uid: type("B", (), {"BuffInfo": {"main_buff": 101, "faqi_buff": 101}})())

    result = battle.get_players_attributes(
        "u1", item_provider=provider, buff_info_provider=lambda uid: {"main_buff": 101, "faqi_buff": 101},
        natal_provider=lambda uid: None, pet_provider=lambda uid: None,
    )
    assert calls == [101]  # 同一 item_id 在一次属性构建里只查一次
    assert result["主功法"]["item_id"] == 101
    assert result["法器"]["item_id"] == 101
