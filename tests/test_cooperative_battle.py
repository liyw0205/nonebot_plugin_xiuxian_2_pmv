import json
import os
import resource
import time
from copy import deepcopy
from pathlib import Path
from unittest.mock import Mock, patch

import pytest

from nonebot_plugin_xiuxian_2.core.errors import DomainError
from nonebot_plugin_xiuxian_2.features.dungeon.cooperative_battle import CooperativeBattle, fight
from nonebot_plugin_xiuxian_2.features.dungeon.cooperative_domain import stage_plan, validate_result
from nonebot_plugin_xiuxian_2.features.dungeon.cooperative_source import CooperativeSource
from tests.test_cooperative_trial import player, monster


def scenario(power=1000, count=3, roles=None):
    players = {str(i+1): player(str(i+1), power) for i in range(count)}
    members = [{"user_id": uid, "role": role, "status": "joined", "state": {"hp": power, "mp": power, "max_hp": power, "max_mp": power}} for uid, role in zip(players, roles or ("破阵", "护持", "辅灵", "破阵"))]
    trial = {"trial_id": "fixture", "rule_version": 1, "seed": "seed", "stage": 1,
             "snapshot": {"players": players, "enemies": [monster(power) for _ in range(3)]}}
    return trial, members


def test_real_engine_same_names_determinism_no_database_state_update_or_input_mutation():
    trial, members = scenario()
    plan = stage_plan(trial, members, "猛攻")
    original = deepcopy(plan)
    with patch("nonebot_plugin_xiuxian_2.features.combat_settlement.engine.update_all_user_status", side_effect=AssertionError("no live state writes")):
        first = fight(plan)
        assert first == fight(plan)
    assert first["winner"] == 0
    assert set(first["states"]) == {"1", "2", "3"}
    assert plan == original
    assert len(first["report"]) <= 100


def test_real_isolated_worker_joins_and_returns_same_engine_result():
    trial, members = scenario()
    plan = stage_plan(trial, members, "稳守")
    assert CooperativeBattle()(plan) == fight(plan)


@pytest.mark.parametrize("limit", ("memory", "time"))
def test_worker_over_budget_is_terminated_joined_and_closed_without_real_load(limit):
    trial, members = scenario()
    plan = stage_plan(trial, members, "稳守")
    reader, writer, process = Mock(), Mock(), Mock()
    reader.poll.return_value = False
    process.pid = 123
    process.is_alive.side_effect = (True, False)
    context = Mock()
    context.Pipe.return_value = reader, writer
    context.Process.return_value = process
    with patch("multiprocessing.get_context", return_value=context), patch("time.monotonic", side_effect=(0, 1 if limit == "memory" else 7)), \
         patch.object(Path, "read_text", return_value="0 999999999"):
        with pytest.raises(MemoryError if limit == "memory" else TimeoutError):
            CooperativeBattle()(plan)
    process.terminate.assert_called_once()
    process.join.assert_called_once_with(0.5)
    process.close.assert_called_once()
    reader.close.assert_called_once()


def test_legacy_engine_without_frozen_monsters_still_reads_catalog_and_buffs():
    from nonebot_plugin_xiuxian_2.features.combat_settlement import engine

    trial, members = scenario()
    plan = stage_plan(trial, members, "稳守")
    with patch.object(engine, "get_boss_attributes", wraps=engine.get_boss_attributes) as attributes, \
         patch.object(engine, "generate_boss_buff", return_value=[]) as buffs:
        import asyncio
        import random
        result = asyncio.run(engine.pve_fight(list(plan["players"]), [deepcopy(plan["enemy"])], type_in=1,
                                              player_data_by_id=deepcopy(plan["players"]), random_source=random.Random(plan["seed"])))
    assert result[1] == 0
    attributes.assert_called_once()
    buffs.assert_called_once()


@pytest.mark.parametrize("states,winner", (({}, 0), ({"1": {"hp": -1, "mp": 1}}, 0), ({}, True), ({}, 3)))
def test_invalid_battle_output_is_not_completed_or_filled(states, winner):
    trial, members = scenario(count=2)
    plan = stage_plan(trial, members, "稳守")
    with pytest.raises(DomainError):
        validate_result(plan, {"plan_hash": plan["plan_hash"], "winner": winner, "states": states})


def test_stage_two_conditions_and_stage_three_heal_before_battle():
    trial, members = scenario()
    trial["stage"] = 2
    assert stage_plan(trial, members, "击破")["enemy"]["总血量"] == 661
    members[1]["role"] = "破阵"
    assert stage_plan(trial, members, "击破")["enemy"]["总血量"] == 488
    members[1]["role"] = "护持"
    trial["stage"] = 3
    members[0]["state"]["hp"] = 800
    members[1]["state"]["hp"] = 0
    plan = stage_plan(trial, members, "持久")
    assert set(plan["players"]) == {"1", "3"}
    assert plan["players"]["1"]["属性"]["current_hp"] == 900
    assert plan["enemy"]["总血量"] == 793  # Original three-person entry multiplier remains.


def test_fixed_catalog_calibration_270_samples_three_legal_strategies(capsys):
    from nonebot_plugin_xiuxian_2.infrastructure.config.game_catalog import jsondata

    started = time.monotonic()
    data_dir = Path(os.environ["XIUXIAN_DATA_DIR"])
    source = CooperativeSource(data_dir / "xiuxian.db", data_dir / "player.db", data_dir)
    realms = ("感气境初期", "金丹境初期", "大乘境初期")
    report = []
    total = 0
    for level in realms:
        power = int(jsondata.level_data()[level]["exp"])
        for count in (2, 3, 4):
            for strategy in ("均衡保守", "全破阵保守", "均衡猛攻"):
                wins, deaths, remaining, turns = 0, [0, 0, 0], 0, 0
                for seed in range(30):
                    roles = ("破阵", "辅灵", "护持", "破阵")[:count] if strategy != "全破阵保守" else ("破阵",) * count
                    trial, members = scenario(power, count, roles)
                    trial["seed"] = str(seed)
                    profiles = {m["user_id"]: {"realm": level.removesuffix("初期"), "realm_index": 0, "realm_exp": power} for m in members}
                    trial["snapshot"]["enemies"] = source.enemies(profiles, str(seed))
                    for attributes in trial["snapshot"]["players"].values():
                        attributes["属性"].update(max_hp=power // 2, current_hp=power // 2, attack=power // 10, speed=100)
                    for member in members:
                        member["state"].update(hp=power // 2, max_hp=power // 2)
                    choices = ("稳守", "绕行", "持久") if strategy != "均衡猛攻" else ("猛攻", "击破", "速决")
                    completed = True
                    for stage, choice in enumerate(choices, 1):
                        trial["stage"] = stage
                        result = fight(stage_plan(trial, members, choice))
                        for member in members:
                            if member["user_id"] in result["states"]:
                                member["state"].update(result["states"][member["user_id"]])
                        living = [m for m in members if m["state"]["hp"] > 0]
                        deaths[stage - 1] += count - len(living)
                        turns += result["rounds"]
                        if result["winner"] != 0 or not living:
                            completed = False
                            break
                        healing = min(2, sum(m["role"] == "辅灵" for m in living)) * 500
                        for member in living:
                            state = member["state"]
                            state["hp"] = min(state["max_hp"], state["hp"] + state["max_hp"] * healing // 10000)
                    wins += completed
                    remaining += sum(m["state"]["hp"] for m in members) / max(1, count * power // 2)
                    total += 1
                report.append({"level": level, "members": count, "strategy": strategy, "wins": wins, "samples": 30,
                               "deaths": deaths, "remaining_hp_ratio": round(remaining / 30, 3), "rounds": turns})
    assert total == 810
    summary = {"runs": total, "elapsed_seconds": round(time.monotonic() - started, 2),
               "peak_rss_kib": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss, "groups": report}
    with capsys.disabled():
        print("COOPERATIVE_CALIBRATION " + json.dumps(summary, ensure_ascii=False))
    balanced = [group for group in report if group["strategy"] == "均衡保守"]
    assert all(15 <= group["wins"] <= 24 for group in balanced), balanced
    assert any(group["wins"] != report[index - 1]["wins"] for index, group in enumerate(report) if group["strategy"] == "均衡猛攻")
