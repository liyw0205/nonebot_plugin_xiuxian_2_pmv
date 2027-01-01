from __future__ import annotations

import asyncio
import copy
import random
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from nonebot_plugin_xiuxian_2.features.combat_settlement import engine
from nonebot_plugin_xiuxian_2.features.buff import pvp_battle
from nonebot_plugin_xiuxian_2.features.arena.presentation import arena_commands


def _snapshot(seed_label="甲", skill=None):
    attrs = {
        "user_id": f"u-{seed_label}",
        "nickname": f"道友{seed_label}",
        "max_hp": 50000,
        "current_hp": 50000,
        "max_mp": 20000,
        "current_mp": 20000,
        "attack": 3000,
        "exp": 100000,
        "critical_rate": 0.2,
        "critical_damage": 1.5,
        "crit_resist": 0,
        "crit_damage_reduction": 0,
        "boss_damage_bonus": 0,
        "damage_reduction": 0.1,
        "armor_penetration": 0,
        "accuracy": 100,
        "dodge": 0,
        "speed": 120,
        "start_skills": [],
        "set_bonus_effects": [],
        "pet": None,
    }
    data = {"属性": attrs, "其他": {}, "本命法宝": None}
    if skill:
        data["身法"] = skill
    return data


RANDOM_SKILL = {"name": "流云步", "buff": 5, "buff2": 40, "buff_type": "3", "speed_buff": 1, "speed_buff2": 50}


def _global_state_token():
    random.seed(20270101)
    return random.getstate()


def test_pvp_calculate_battle_keeps_global_rng_untouched():
    before = _global_state_token()
    snap = {"a": _snapshot("甲", RANDOM_SKILL), "b": _snapshot("乙")}
    asyncio.run(pvp_battle.calculate_battle("a", "b", 0, random.Random(42), player_data_by_id=snap))
    assert random.getstate() == before


def test_pvp_same_seed_reproducible_and_parallel_seeds_do_not_interfere():
    snap = {"a": _snapshot("甲", RANDOM_SKILL), "b": _snapshot("乙", {**RANDOM_SKILL, "name": "踏雪"})}
    r1 = asyncio.run(pvp_battle.calculate_battle("a", "b", 0, random.Random(777), player_data_by_id=copy.deepcopy(snap)))
    r2 = asyncio.run(pvp_battle.calculate_battle("a", "b", 0, random.Random(777), player_data_by_id=copy.deepcopy(snap)))
    assert r1 == r2

    async def gather():
        return await asyncio.gather(
            pvp_battle.calculate_battle("a", "b", 0, random.Random(101), player_data_by_id=copy.deepcopy(snap)),
            pvp_battle.calculate_battle("a", "b", 0, random.Random(202), player_data_by_id=copy.deepcopy(snap)),
        )

    pair = asyncio.run(gather())
    solo1 = asyncio.run(pvp_battle.calculate_battle("a", "b", 0, random.Random(101), player_data_by_id=copy.deepcopy(snap)))
    solo2 = asyncio.run(pvp_battle.calculate_battle("a", "b", 0, random.Random(202), player_data_by_id=copy.deepcopy(snap)))
    assert pair[0] == solo1 and pair[1] == solo2


def test_pvp_restores_contextvar_and_global_rng_on_exception():
    before = _global_state_token()
    snap = {"a": _snapshot("甲", RANDOM_SKILL), "b": _snapshot("乙")}

    class Boom(Exception):
        pass

    with patch.object(pvp_battle.BattleSystem, "run_battle", side_effect=Boom("fail")):
        with pytest.raises(Boom):
            asyncio.run(pvp_battle.calculate_battle("a", "b", 0, random.Random(9), player_data_by_id=snap))
    assert engine._battle_random_source.get() is None
    assert random.getstate() == before


def test_boss_fight_random_source_covers_player_buffs():
    snap_template = _snapshot("甲", RANDOM_SKILL)
    boss = {"name": "测试魔头", "jj": "金丹境", "总血量": 100000, "气血": 100000, "真元": 20000, "攻击": 1000}

    async def run_once():
        before = _global_state_token()
        out = await engine.Boss_fight(
            "u-甲", dict(boss), type_in=0, bot_id=888888,
            player_data=copy.deepcopy(snap_template), random_source=random.Random(555),
            boss_status_updater=lambda b, s: None,
        )
        assert random.getstate() == before
        return out

    first = asyncio.run(run_once())
    second = asyncio.run(run_once())
    assert first == second
    assert engine._battle_random_source.get() is None


def test_boss_buff_random_source_priority_kept():
    snap = _snapshot("甲")
    boss = {"name": "测试魔头", "jj": "金丹境", "总血量": 100000, "气血": 100000, "真元": 20000, "攻击": 1000}
    seen = []

    def buff_provider(b, *, random_source=None):
        seen.append(random_source)
        return []

    battle_rng, boss_rng = random.Random(1), random.Random(2)
    asyncio.run(engine.Boss_fight(
        "u-甲", boss, type_in=0, bot_id=888888, player_data=snap,
        boss_buff_provider=buff_provider, boss_buff_random_source=boss_rng,
        random_source=battle_rng, boss_status_updater=lambda b, s: None,
    ))
    assert seen == [boss_rng]


def test_arena_fight_keeps_global_rng_untouched(monkeypatch):
    data_a, data_b = _snapshot("甲", RANDOM_SKILL), _snapshot("乙", RANDOM_SKILL)
    import copy
    monkeypatch.setattr(arena_commands, "get_players_attributes",
                       lambda uid: copy.deepcopy(data_a if str(uid) == "a" else data_b))
    before = _global_state_token()
    first = arena_commands._arena_fight("a", "b", 888888, "op-1")
    assert random.getstate() == before
    second = arena_commands._arena_fight("a", "b", 888888, "op-1")
    assert first[0] == second[0] and first[1:] == second[1:]
