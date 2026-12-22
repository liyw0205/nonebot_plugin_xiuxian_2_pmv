"""Direct contract tests for the shared sect task reward planner."""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

from nonebot_plugin_xiuxian_2.features.sect.task_completion_plan import (
    plan_sect_task_completion,
)


LEVELS = ("low", "mid", "top")
LEVEL_DATA = {
    "low": {"power": 0},
    "mid": {"power": 1000},
    "top": {"power": 2000},
}
POSITIONS = {str(index): {"speeds": 1} for index in range(5)}


def plan(*, task_type=1, exp=100, hp=1000, stone=500, give=0.5, sect=7,
         scale=10**12, position=1, closing_limit=1.5, level="mid",
         levels=LEVELS, level_data=LEVEL_DATA, positions=POSITIONS, task_cost=None):
    return plan_sect_task_completion(
        profile={"level": level, "exp": exp, "hp": hp, "stone": stone,
                 "sect_position": position},
        frozen_task={"任务名称": "test", "任务内容": {
            "type": task_type, "cost": task_cost if task_cost is not None else (2 if task_type == 1 else 100),
            "give": give, "sect": sect,
        }},
        sect={"sect_scale": scale}, position_catalog=positions,
        level_data=level_data, levels=levels,
        closing_exp_upper_limit=closing_limit,
    )


def test_type_one_keeps_cost_gap_rank_and_realm_cap_rules():
    ready = plan()
    assert (ready.status, ready.cost_type, ready.cost) == ("ready", "hp", 100)
    # mid has rank 1; gap rewards divide rank by three, with a minimum 0.1 factor.
    assert (ready.exp_reward, ready.sect_reward, ready.exp_cap_note) == (50, 7, "")

    capped = plan(exp=2999, hp=10000, give=1)
    assert capped.exp_reward == 1
    assert capped.exp_cap_note.startswith("⚠️")
    exact = plan(exp=2950, hp=10000)
    assert (exact.exp_reward, exact.exp_cap_note) == (50, "")


def test_rank_uses_descending_realm_number_divided_by_three():
    levels = tuple(f"realm-{index}" for index in range(13))
    result = plan(
        level=levels[0], levels=levels,
        level_data={name: {"power": index * 1000} for index, name in enumerate(levels)},
        give=1,
    )
    assert result.exp_reward == 400


def test_gap_soft_limit_and_last_realm_keep_the_existing_one_point_cap():
    data = {"low": {"power": 0}, "mid": {"power": 1000}, "top": {"power": 10**30}}
    assert plan(level_data=data, give=1).exp_reward == 800
    final = plan(level="top", level_data=data, give=1)
    assert final.exp_reward == 1 and final.exp_cap_note


def test_construction_ceiling_is_applied_before_position_speed():
    data = {"low": {"power": 0}, "mid": {"power": 10**16}, "top": {"power": 2 * 10**16}}
    positions = {"2": {"speeds": 2}, "4": {"speeds": 3}}
    result = plan(task_type=2, give=1, exp=10, scale=10**15, position=2,
                  level="low", level_data=data, positions=positions)
    assert result.status == "ready"
    # The legacy 1e14 construction ceiling is multiplied by the position speed.
    assert result.exp_reward == 2 * 10**14
    default_position = plan(task_type=2, give=1, exp=10, scale=10**15, position=None,
                            level="low", level_data=data, positions=positions)
    assert default_position.exp_reward == 3 * 10**14


def test_cost_rejections_keep_actionable_reason_and_subject():
    hp = plan(task_type=1, exp=100, hp=9, task_cost=0.01)
    assert (hp.status, hp.reason, hp.subject) == (
        "rejected", "hp_insufficient", "actor",
    )
    # Enough HP to pass the ten-percent gate still cannot be fully consumed.
    assert plan(task_type=1, exp=100, hp=100).reason == "hp_insufficient"
    stone = plan(task_type=2, stone=99)
    assert (stone.status, stone.reason, stone.subject) == (
        "rejected", "stone_insufficient", "actor",
    )


def test_unavailable_position_and_realm_rules_reject_with_specific_subject():
    position = plan(positions={})
    assert (position.status, position.reason, position.subject) == (
        "rejected", "sect_task_config_invalid", "sect_position:1",
    )
    realm = plan(level_data={})
    assert (realm.status, realm.reason, realm.subject) == (
        "rejected", "sect_task_config_invalid", "realm",
    )


def test_planner_imports_without_nonebot_or_runtime_adapters():
    script = """
import sys, types
from pathlib import Path
package = types.ModuleType('nonebot_plugin_xiuxian_2')
package.__path__ = [str(Path.cwd() / 'nonebot_plugin_xiuxian_2')]
sys.modules[package.__name__] = package
# The target loads shared submodules under its neutral package bootstrap.
sect_package = types.ModuleType(package.__name__ + '.features.sect')
sect_package.__path__ = [str(Path.cwd() / 'nonebot_plugin_xiuxian_2/features/sect')]
sys.modules[sect_package.__name__] = sect_package
class BlockRuntimeImports:
    def find_spec(self, fullname, path=None, target=None):
        if fullname.split('.')[0] in {'nonebot', 'astrbot'} or any(
            fullname.startswith('nonebot_plugin_xiuxian_2.' + part)
            for part in ('infrastructure', 'compatibility', 'adapters', 'paths')
        ):
            raise AssertionError(fullname)
sys.meta_path.insert(0, BlockRuntimeImports())
from nonebot_plugin_xiuxian_2.features.sect.task_completion_plan import plan_sect_task_completion
plan = plan_sect_task_completion(
    profile={'level': 'mid', 'exp': 100, 'hp': 1000, 'stone': 500, 'sect_position': 1},
    frozen_task={'任务内容': {'type': 1, 'cost': 2, 'give': 0.5, 'sect': 7}},
    sect={'sect_scale': 10**12},
    position_catalog={'1': {'speeds': 1}},
    level_data={'low': {'power': 0}, 'mid': {'power': 1000}, 'top': {'power': 2000}},
    levels=('low', 'mid', 'top'), closing_exp_upper_limit=1.5,
)
assert (plan.status, plan.cost, plan.exp_reward) == ('ready', 100, 50)
"""
    result = subprocess.run(
        [sys.executable, "-S", "-c", script],
        cwd=Path(__file__).resolve().parents[1],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stdout + result.stderr
