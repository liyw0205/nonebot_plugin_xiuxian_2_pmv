from __future__ import annotations

import asyncio
import random
import threading

import pytest

from nonebot_plugin_xiuxian_2.core.domain.combat.fight_models import Entity
from nonebot_plugin_xiuxian_2.core.number_format import number_to, _number_to_impl
from nonebot_plugin_xiuxian_2.features.arena.presentation import arena_commands as arena_mod
from nonebot_plugin_xiuxian_2.features.buff import pvp_battle
from nonebot_plugin_xiuxian_2.features.combat_settlement import engine as eng


def _unit(uid, name, team, is_boss=False):
    attr = {
        "user_id": uid, "nickname": name, "max_hp": 200000, "current_hp": 180000,
        "max_mp": 50000, "current_mp": 50000, "attack": 12000, "exp": 20000,
        "critical_rate": 0.2, "critical_damage": 1.5, "speed": 30, "start_skills": [],
    }
    return Entity(attr, team_id=team, is_boss=is_boss)


def test_boss_fight_runs_off_event_loop_and_honours_random_source(monkeypatch):
    main_thread = threading.get_ident()
    seen_threads = set()
    orig_run_battle = eng.BattleSystem.run_battle

    def recording_run_battle(self):
        seen_threads.add(threading.get_ident())
        return orig_run_battle(self)

    monkeypatch.setattr(eng.BattleSystem, "run_battle", recording_run_battle)
    pdata = {"属性": {
        "user_id": "u1", "nickname": "勇者", "max_hp": 200000, "current_hp": 180000,
        "max_mp": 50000, "current_mp": 50000, "attack": 12000, "exp": 20000,
        "critical_rate": 0.2, "critical_damage": 1.5, "speed": 30, "start_skills": [],
    }, "本命法宝": None}
    bdata = {"属性": {
        "user_id": 1001, "nickname": "测试Boss", "max_hp": 200000, "current_hp": 200000,
        "max_mp": 50000, "current_mp": 50000, "attack": 12000, "exp": 20000,
        "critical_rate": 0.15, "critical_damage": 1.5, "speed": 25, "start_skills": [],
    }}

    async def run_one(seed):
        return await eng.Boss_fight(
            "u1", {"name": "测试Boss", "气血": 200000, "总血量": 200000},
            type_in=0, bot_id=1001, return_status=True,
            player_data=pdata, boss_attribute_provider=lambda b, bid: bdata,
            boss_buff_provider=lambda b: [], boss_skill_provider=lambda e, ids: None,
            random_source=random.Random(seed),
        )

    async def main():
        a1, b1 = await asyncio.gather(run_one(7), run_one(99))
        b2, a2 = await asyncio.gather(run_one(99), run_one(7))
        return a1, b1, a2, b2

    a1, b1, a2, b2 = asyncio.run(main())
    assert a1[0] == a2[0] and b1[0] == b2[0]
    assert a1[3] == a2[3] and b1[3] == b2[3]
    assert seen_threads and main_thread not in seen_threads


def test_arena_fight_uses_local_rng_without_global_seed(monkeypatch):
    seeds = []
    orig_seed = random.seed

    def spy_seed(*args, **kwargs):
        seeds.append(args)
        return orig_seed(*args, **kwargs)

    monkeypatch.setattr(random, "seed", spy_seed)
    pdata = {"属性": {
        "user_id": "u1", "nickname": "甲", "max_hp": 200000, "current_hp": 180000,
        "max_mp": 50000, "current_mp": 50000, "attack": 12000, "exp": 20000,
        "critical_rate": 0.2, "critical_damage": 1.5, "speed": 30, "start_skills": [],
    }, "本命法宝": None}
    monkeypatch.setattr(arena_mod, "get_players_attributes", lambda uid: {**pdata, "属性": {**pdata["属性"], "user_id": str(uid), "nickname": str(uid)}})
    monkeypatch.setattr(arena_mod, "apply_player_buffs", lambda ent, d: None)

    global_before = random.getstate()
    r1 = asyncio.run(arena_mod._arena_fight("u1", "u2", 1001, "op-1"))
    r2 = asyncio.run(arena_mod._arena_fight("u1", "u2", 1001, "op-1"))
    r3 = asyncio.run(arena_mod._arena_fight("u1", "u2", 1001, "op-2"))
    global_after = random.getstate()
    assert seeds == []
    assert global_before == global_after
    assert r1 == r2
    assert isinstance(r3, tuple)


def test_calculate_battle_is_async_and_deterministic(monkeypatch):
    pdata = {"属性": {
        "user_id": "u1", "nickname": "甲", "max_hp": 200000, "current_hp": 180000,
        "max_mp": 50000, "current_mp": 50000, "attack": 12000, "exp": 20000,
        "critical_rate": 0.2, "critical_damage": 1.5, "speed": 30, "start_skills": [],
    }, "本命法宝": None}
    monkeypatch.setattr(pvp_battle, "get_players_attributes", lambda uid: {**pdata, "属性": {**pdata["属性"], "user_id": str(uid), "nickname": str(uid)}})

    async def run():
        a = await pvp_battle.calculate_battle("u1", "u2", 1001, random_source=random.Random(5))
        b = await pvp_battle.calculate_battle("u1", "u2", 1001, random_source=random.Random(5))
        return a, b

    a, b = asyncio.run(run())
    assert a == b


def test_number_to_cache_matches_uncached_values():
    for value in [0, 1, -1, 9999, 10000, 123456789, -987654321, 2**63, 2**100, 1.25, None, "bad"]:
        assert number_to(value) == _number_to_impl(value)
    # 触发缓存命中后仍一致
    assert number_to(123456789) == _number_to_impl(123456789)
