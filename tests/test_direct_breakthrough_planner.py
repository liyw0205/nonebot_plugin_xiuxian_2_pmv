from math import nan
import subprocess
import sys
from pathlib import Path

from nonebot_plugin_xiuxian_2.features.base.direct_breakthrough_planner import (
    plan_direct_breakthrough,
)


class FixedRandom:
    def __init__(self, *values):
        self.values = iter(values)
        self.calls = []

    def randint(self, low, high):
        self.calls.append((low, high))
        return next(self.values)


def snapshot(**overrides):
    value = {
        "level": "before", "exp": 1000, "hp": 500, "mp": 900,
        "level_up_rate": 5, "root_type": "root",
    }
    value.update(overrides)
    return value


def rules():
    return dict(
        levels=("before", "after"),
        level_data={"after": {"power": 900, "spend": 2}},
        level_rates={"before": 20},
    )


def test_success_plan_keeps_threshold_and_core_snapshot():
    random = FixedRandom(24)
    plan = plan_direct_breakthrough(
        snapshot=snapshot(), random_source=random, root_rate=1.5, **rules(),
    )
    assert plan.status == "ready"
    assert plan.core["outcome"] == "success"
    assert plan.core["target_level"] == "after"
    assert plan.core["expected_exp"] == 1000
    assert plan.core["root_rate"] == 1.5
    assert random.calls == [(0, 100)]


def test_failure_plan_preserves_loss_and_bonus_formula():
    random = FixedRandom(100, 10)
    plan = plan_direct_breakthrough(
        snapshot=snapshot(), random_source=random, root_rate=1.5,
        exp_buff=0.2, punishment_floor=10, punishment_limit=20, **rules(),
    )
    assert plan.core["outcome"] == "failure"
    assert plan.core["exp_loss"] == 80
    assert plan.core["new_hp"] == 460
    assert plan.core["new_mp"] == 820
    assert plan.core["new_rate"] == 9
    assert random.calls == [(0, 100), (10, 20)]


def test_rejection_does_not_consume_randomness_and_has_reason_subject():
    random = FixedRandom(24)
    plan = plan_direct_breakthrough(
        snapshot=snapshot(exp=10), random_source=random, root_rate=1.5, **rules(),
    )
    assert (plan.status, plan.reason, plan.subject) == ("rejected", "insufficient_exp", "cultivation")
    assert random.calls == []


def test_non_finite_configuration_fails_closed():
    plan = plan_direct_breakthrough(
        snapshot=snapshot(), random_source=FixedRandom(24), root_rate=1.5,
        main_rate=nan, **rules(),
    )
    assert (plan.status, plan.reason, plan.subject) == (
        "rejected", "breakthrough_config_invalid", "breakthrough_rule",
    )


def test_fate_root_requires_an_injected_calculator():
    roots = {
        "命运道果": {"type_speeds": 0.5},
        "永恒道果": {"type_speeds": 1.0},
    }
    random = FixedRandom(24)
    plan = plan_direct_breakthrough(
        snapshot=snapshot(root_type="命运道果", root_level=10),
        random_source=random, root_data=roots, **rules(),
    )
    assert (plan.status, plan.reason, plan.subject) == (
        "rejected", "breakthrough_config_invalid", "breakthrough_rule",
    )
    assert random.calls == [(0, 100)]

    calculated = plan_direct_breakthrough(
        snapshot=snapshot(root_type="命运道果", root_level=10),
        random_source=FixedRandom(24), root_data=roots,
        root_rate_calculator=lambda row: row["root_level"] / 10,
        **rules(),
    )
    assert calculated.core["root_rate"] == 1.0


def test_missing_snapshot_vitals_and_malformed_power_fail_before_randomness():
    random = FixedRandom(24)
    missing = dict(snapshot())
    missing.pop("hp")
    plan = plan_direct_breakthrough(
        snapshot=missing, random_source=random, root_rate=1.5, **rules(),
    )
    assert plan.reason == "breakthrough_config_invalid"
    assert random.calls == []

    random = FixedRandom(24)
    broken = dict(rules())
    broken["level_data"] = {"after": {"power": "not-a-number", "spend": 2}}
    plan = plan_direct_breakthrough(
        snapshot=snapshot(), random_source=random, root_rate=1.5, **broken,
    )
    assert plan.reason == "level_data_unavailable"
    assert random.calls == []


def test_planner_imports_without_host_or_database():
    script = """
import sys, types
from pathlib import Path
package = types.ModuleType('nonebot_plugin_xiuxian_2')
package.__path__ = [str(Path.cwd() / 'nonebot_plugin_xiuxian_2')]
sys.modules[package.__name__] = package
class BlockDatabaseImports:
    def find_spec(self, fullname, path=None, target=None):
        if fullname.split('.')[0] in {'nonebot', 'astrbot', 'flask', 'loguru'} or any(
            fullname.startswith('nonebot_plugin_xiuxian_2.' + part)
            for part in ('infrastructure', 'compatibility', 'adapters', 'paths')
        ):
            raise AssertionError(fullname)
sys.meta_path.insert(0, BlockDatabaseImports())
from nonebot_plugin_xiuxian_2.features.base.direct_breakthrough_planner import plan_direct_breakthrough
from nonebot_plugin_xiuxian_2.features.base.direct_breakthrough_inputs import (
    DirectBreakthroughInputsReader, check_direct_breakthrough_preconditions,
    direct_breakthrough_root_rate,
)
assert check_direct_breakthrough_preconditions(
    level='before', elapsed_seconds=None, cooldown_minutes=60,
    tribulation_levels=['before', 'after'], tribulation_min_level='after',
).ok
assert direct_breakthrough_root_rate(
    {'root_type': '命运道果', 'root_level': 40},
    {'永恒道果': {'type_speeds': 7}, '命运道果': {'type_speeds': 2}},
) == 49.5
DirectBreakthroughInputsReader('unused.db', lambda _: None)
plan = plan_direct_breakthrough(
    snapshot={'level': 'before', 'exp': 1000, 'hp': 10, 'mp': 10,
              'level_up_rate': 5, 'root_type': '命运道果', 'root_level': 10},
    levels=('before', 'after'),
    level_data={'after': {'power': 900, 'spend': 2}},
    level_rates={'before': 20},
    random_source=type('FixedRandom', (), {'randint': lambda self, low, high: 24})(),
    root_data={'命运道果': {'type_speeds': 0.5}, '永恒道果': {'type_speeds': 1.0}},
)
assert plan.reason == 'breakthrough_config_invalid'
"""
    result = subprocess.run(
        [sys.executable, "-S", "-c", script],
        cwd=Path(__file__).resolve().parents[1],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stdout + result.stderr
