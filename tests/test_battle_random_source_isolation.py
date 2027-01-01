from __future__ import annotations

import asyncio
import copy
import random
from unittest.mock import patch

import pytest

from nonebot_plugin_xiuxian_2.features.combat_settlement import engine
from nonebot_plugin_xiuxian_2.features.buff import pvp_battle
from nonebot_plugin_xiuxian_2.features.arena.presentation import arena_commands
from nonebot_plugin_xiuxian_2.features.pet import storage as pet_storage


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


def _equipped_player():
    player = _snapshot()
    player["主功法"] = engine.load_json_file("主功法.json")["15357"]
    player["身法"] = engine.load_json_file("身法.json")["14001"]
    player["瞳术"] = engine.load_json_file("瞳术.json")["14101"]
    player["本命法宝"] = {
        "name": "双生镜", "level": 1,
        "effect1_type": engine.NatalEffectType.TWIN_STRIKE.value,
        "effect1_level": 1, "effect1_base_value": 0.65,
    }
    pet = {
        "uid": "pet-a", "name": "灵狐", "rarity": "普通", "type": "攻击",
        "skills": [pet_storage.get_pet_skill_by_id("basic_attack_002")],
    }
    player["宠物"] = pet_storage.get_user_pet_for_battle("u-甲", pet_provider=lambda _: pet)
    player["属性"]["pet"] = player["宠物"]
    player["属性"]["skills"] = []
    return player


def test_pvp_calculate_battle_keeps_global_rng_untouched():
    before = random.getstate()
    snap = {"a": _snapshot("甲", RANDOM_SKILL), "b": _snapshot("乙")}
    asyncio.run(pvp_battle.calculate_battle("a", "b", 0, random.Random(42), player_data_by_id=snap))
    assert random.getstate() == before


@pytest.mark.parametrize("mode", ["pve", "boss", "pvp"])
def test_real_effects_replay_and_parallel_seeds_reuse_frozen_inputs(mode):
    players = {"u-甲": _equipped_player(), "u-乙": _snapshot("乙", RANDOM_SKILL)}
    boss = {"name": "测试魔头", "jj": "金丹境", "总血量": 100000, "气血": 100000,
            "真元": 20000, "攻击": 1000, "skills": [14501]}
    monster = engine.get_boss_attributes(boss, 888888)
    monster["属性"]["skills"] = []
    monster["增益"] = engine.generate_boss_buff(boss, random_source=random.Random(7))
    monster["技能"] = engine.get_skill_data()
    frozen = copy.deepcopy((players, monster))
    before = random.getstate()

    async def fight(seed):
        rng = random.Random(seed)
        if mode == "pve":
            return await engine.pve_fight(
                ["u-甲"], [boss], type_in=0, bot_id=888888, random_source=rng,
                attack_buffs={"u-甲": 1.25}, player_data_by_id=players,
                monster_data_by_index={0: monster},
            )
        if mode == "boss":
            # Boss_fight 回填本场 Boss 的血蓝；玩家和预解析的属性快照跨场复用。
            current = dict(boss)
            result = await engine.Boss_fight(
                "u-甲", current, type_in=0, bot_id=888888, return_status=True,
                player_data=players["u-甲"], random_source=rng,
                boss_attribute_provider=lambda *_: monster,
            )
            assert result[2] is current
            assert current["气血"] == result[3][1][boss["name"]]["hp"]
            return result
        return await pvp_battle.calculate_battle(
            "u-甲", "u-乙", random_source=rng, player_data_by_id=players,
        )

    async def replay():
        solo = [await fight(101), await fight(202)]
        assert solo[0][0] != solo[1][0]
        assert await asyncio.gather(fight(101), fight(202)) == solo
        return solo

    results = asyncio.run(replay())
    assert (players, monster) == frozen
    assert random.getstate() == before
    log = "\n".join(node["data"]["content"] for result in results for node in result[0])
    for effect in ("无上战意", "八步赶蝉·疾行", "使用异瞳", "双生发动", "破风击发动"):
        assert effect in log


def test_pvp_does_not_tick_preloaded_skill_cooldowns_or_append_to_snapshot():
    player = _snapshot("甲")
    skill = engine.Skill({"name": "蓄力", "remain_cd": 50})
    player["属性"]["skills"] = [skill]
    player["神通技能"] = {"name": "剑诀", "desc": "使出剑诀", "atkvalue": [1], "rate": 100}
    messages, *_ = asyncio.run(pvp_battle.calculate_battle(
        "u-甲", "u-乙", random_source=random.Random(7),
        player_data_by_id={"u-甲": player, "u-乙": _snapshot("乙")},
    ))
    assert any("剑诀" in node["data"]["content"] for node in messages)
    assert player["属性"]["skills"] == [skill]
    assert skill.remain_cd == 50


def test_pvp_restores_contextvar_and_global_rng_on_exception():
    before = random.getstate()
    snap = {"a": _snapshot("甲", RANDOM_SKILL), "b": _snapshot("乙")}

    class Boom(Exception):
        pass

    async def run():
        outer = random.Random(42)
        with engine.scoped_battle_random(outer):
            with pytest.raises(Boom):
                await pvp_battle.calculate_battle("a", "b", 0, random.Random(9), player_data_by_id=snap)
            assert engine._battle_random_source.get() is outer

    with patch.object(pvp_battle.BattleSystem, "run_battle", side_effect=Boom("fail")):
        asyncio.run(run())
    assert random.getstate() == before


def test_boss_fight_random_source_covers_player_buffs():
    snap_template = _snapshot("甲", RANDOM_SKILL)
    boss = {"name": "测试魔头", "jj": "金丹境", "总血量": 100000, "气血": 100000, "真元": 20000, "攻击": 1000}

    async def run_once():
        before = random.getstate()
        out = await engine.Boss_fight(
            "u-甲", dict(boss), type_in=0, bot_id=888888,
            player_data=snap_template, random_source=random.Random(555),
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
        seen.append((random_source, engine._battle_random_source.get()))
        return engine.generate_boss_buff(b, random_source=random_source)

    battle_rng, boss_rng = random.Random(1), random.Random(2)
    expected_rng = random.Random(2)
    engine.generate_boss_buff(boss, random_source=expected_rng)
    asyncio.run(engine.Boss_fight(
        "u-甲", boss, type_in=0, bot_id=888888, player_data=snap,
        boss_buff_provider=buff_provider, boss_buff_random_source=boss_rng,
        random_source=battle_rng, boss_status_updater=lambda b, s: None,
    ))
    assert seen == [(boss_rng, boss_rng)]
    assert boss_rng.getstate() == expected_rng.getstate()


def test_boss_buff_failure_restores_both_random_scopes_without_retry():
    boss = {"name": "测试魔头", "jj": "金丹境", "总血量": 100000, "气血": 100000, "真元": 20000, "攻击": 1000}
    outer, battle_rng, boss_rng = random.Random(1), random.Random(2), random.Random(3)
    draws = []

    def broken_provider(boss, *, random_source=None):
        draws.append(engine.random.random())
        raise TypeError("buff failure")

    async def run():
        with engine.scoped_battle_random(outer):
            with pytest.raises(TypeError, match="buff failure"):
                await engine.Boss_fight(
                    "u-甲", boss, type_in=0, player_data=_snapshot("甲", RANDOM_SKILL),
                    random_source=battle_rng, boss_buff_random_source=boss_rng,
                    boss_buff_provider=broken_provider,
                )
            assert engine._battle_random_source.get() is outer

    before = random.getstate()
    asyncio.run(run())
    assert random.getstate() == before
    assert draws == [random.Random(3).random()]


def test_arena_fight_keeps_global_rng_untouched(monkeypatch):
    data_a, data_b = _snapshot("甲", RANDOM_SKILL), _snapshot("乙", RANDOM_SKILL)
    monkeypatch.setattr(arena_commands, "get_players_attributes",
                       lambda uid: copy.deepcopy(data_a if str(uid) == "a" else data_b))
    before = random.getstate()
    first = asyncio.run(arena_commands._arena_fight("a", "b", 888888, "op-1"))
    assert random.getstate() == before
    second = asyncio.run(arena_commands._arena_fight("a", "b", 888888, "op-1"))
    assert first == second
