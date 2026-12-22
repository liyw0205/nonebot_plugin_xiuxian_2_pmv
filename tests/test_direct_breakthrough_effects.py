"""Production effects accept explicit dependencies and retain durable replay."""

import json
from pathlib import Path
import subprocess
import sys
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from nonebot_plugin_xiuxian_2.core.errors import DomainError
from nonebot_plugin_xiuxian_2.features.base.direct_breakthrough_effects import DirectBreakthroughEffects
from nonebot_plugin_xiuxian_2.features.base.direct_breakthrough_rewards import mentor_breakthrough_reward_rate
from nonebot_plugin_xiuxian_2.features.title.application import TitleApplication
from nonebot_plugin_xiuxian_2.features.title.auto_unlock import TitleAutoUnlockApplication, format_new_title_message
from nonebot_plugin_xiuxian_2.features.title.eligibility import TitleEligibilityApplication
from nonebot_plugin_xiuxian_2.features.title.migrations import apply_title_schema
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork, OperationLedger
from tests import test_base_breakthrough_recovery as recovery


@pytest.fixture
def state():
    fixture = recovery.DirectBreakthroughRecoveryTests(methodName="runTest")
    fixture.setUp()
    try:
        yield fixture
    finally:
        fixture.doCleanups()


def _dependencies(state):
    return {
        "players_dir": state.root / "players", "power_for": lambda row, exp: exp * 2,
        "cap_for": lambda row: 20000, "percent_exp_reward": Mock(return_value=100),
        "relation_rules": {
            "reward_limit": 27, "history_limit": 50, "reward_rate": lambda _: 0.01,
            "runtime_random": SimpleNamespace(randint=Mock(return_value=1)),
        },
        "format_number": str, "refresh_titles": Mock(),
    }


def test_explicit_production_effects_finish_real_rewards_and_retry_a_failed_title_projection(state):
    with DatabaseUnitOfWork(state.player, immediate=True) as uow:
        apply_title_schema(uow)
        OperationLedger().ensure_schema(uow)
        uow.execute("CREATE TRIGGER refuse_unlock BEFORE INSERT ON title BEGIN SELECT RAISE(IGNORE); END")
    titles = TitleApplication(state.player)
    auto_unlock = TitleAutoUnlockApplication(
        title_catalog={"breakthrough": {"name": "突破", "condition": "突破成功>=1"}},
        levels=("before", "after"),
        eligibility_application=TitleEligibilityApplication(state.game, state.player),
        title_application=titles, formatter=format_new_title_message,
    )

    dependencies = _dependencies(state)
    dependencies["refresh_titles"] = Mock(wraps=auto_unlock.refresh)
    effects = DirectBreakthroughEffects(state.game, state.player, **dependencies)
    state.app.direct_breakthrough_effects = effects

    def plan(game, snapshot, occurred_at):
        result = state.plan(game, snapshot, occurred_at)
        result["effects"]["relations"] = effects.plan_relations(game, snapshot, "after", occurred_at)
        return result

    state.factory = Mock(side_effect=plan)
    first = state.resolve()
    assert first.status == "applied" and first.reason == "title_batch_unlock_state_write_rejected"
    assert first.subject == "breakthrough" and first.diagnostic_id
    assert state.row(state.game, "domain_outbox")["status"] == "pending"
    assert titles.get_state("a") is None
    assert state.row(state.player, "statistics", "user_id='a'")["突破次数"] == 1
    assert state.row(state.game, "user_xiuxian", "user_id='m'")["exp"] == 10201
    with DatabaseUnitOfWork(state.player, immediate=True) as uow:
        uow.execute("DROP TRIGGER refuse_unlock")
    replay = state.app.direct_breakthrough_replay("root", "a")
    assert replay.status == "duplicate" and not replay.diagnostic_id
    assert "获得100修为" in replay.message and "获得101修为" in replay.message
    assert state.row(state.game, "domain_outbox")["status"] == "sent"
    assert state.row(state.game, "user_xiuxian", "user_id='m'")["exp"] == 10201
    assert state.row(state.player, "mentor", "user_id='a'")["breakthrough_reward_count"] == 27
    assert state.row(state.player, "statistics", "user_id='a'")["突破次数"] == 1
    assert state.row(state.player, "statistics", "user_id='a'")["徒弟突破回馈"] == 101
    assert json.loads(titles.get_state("a")["unlocked"]) == ["breakthrough"]
    state.factory.assert_called_once()
    dependencies["relation_rules"]["runtime_random"].randint.assert_called_once_with(1, 100)
    dependencies["percent_exp_reward"].assert_called_once_with(
        10000, 0.01, "after", apply_rank_suppress=False, anchor="gap",
    )
    state.app.direct_breakthrough_replay("root", "a")
    assert dependencies["refresh_titles"].call_count == 2
    for user_id, count in (("a", 3), ("m", 2)):
        records = [
            record
            for log_file in (state.root / "players" / user_id / "logs").glob("*.log")
            for record in json.loads(log_file.read_text(encoding="utf-8"))
        ]
        assert len(records) == count
        assert len({record["event_id"] for record in records}) == count


def test_missing_explicit_effect_rules_or_callbacks_are_rejected_before_projection(state):
    for key in ("reward_limit", "history_limit", "reward_rate", "runtime_random"):
        dependencies = _dependencies(state)
        del dependencies["relation_rules"][key]
        with pytest.raises(DomainError) as error:
            DirectBreakthroughEffects(state.game, state.player, **dependencies)
        assert error.value.details == {"reason": "breakthrough_effects_config_invalid", "subject": key}
    for key in ("percent_exp_reward", "refresh_titles"):
        dependencies = _dependencies(state)
        dependencies[key] = None
        with pytest.raises(DomainError) as error:
            DirectBreakthroughEffects(state.game, state.player, **dependencies)
        assert error.value.details["subject"] == key
    for rank_map, subject in (({}, "mentor_rank_map"), ({"江湖好手": 76}, "realm")):
        with pytest.raises(DomainError) as error:
            mentor_breakthrough_reward_rate("after", rank_map=rank_map)
        assert error.value.details == {
            "reason": "breakthrough_effects_config_invalid", "subject": subject,
        }
    rank_map = {"江湖好手": 76, "after": 47}
    invalid_rules = (
        ({"rank_map": {**rank_map, "after": float("nan")}}, "mentor_rank_map"),
        ({"rank_map": {**rank_map, "江湖好手": float("inf")}}, "mentor_rank_map"),
        ({"rank_map": {**rank_map, "after": 1.5}}, "mentor_rank_map"),
        ({"base_rate": float("nan")}, "base_rate"),
        ({"min_rate": "invalid"}, "min_rate"),
        ({"max_rate": float("inf")}, "max_rate"),
    )
    for rules, subject in invalid_rules:
        with pytest.raises(DomainError) as error:
            mentor_breakthrough_reward_rate("after", **({"rank_map": rank_map} | rules))
        assert error.value.details == {
            "reason": "breakthrough_effects_config_invalid", "subject": subject,
        }
    effects = DirectBreakthroughEffects(
        state.game, state.root / "missing-player.db", **_dependencies(state),
    )
    for project in (
        lambda: effects.plan_relations(None, state.expected, "after", "2026-10-02 12:00:00"),
        lambda: effects.on_settled(
            payload={"user_id": "a", "occurred_at": "2026-10-02 12:00:00"}, event_id="missing",
        ),
    ):
        with pytest.raises(DomainError) as error:
            project()
        assert error.value.details == {
            "reason": "breakthrough_relation_database_unavailable", "subject": "player",
        }
    assert not effects.player_database.exists()
    assert state.row(state.player, "statistics") is None
    assert not (state.root / "players").exists()


def test_effects_import_and_explicit_construction_do_not_load_a_host_or_open_databases():
    script = r'''
import importlib.abc
import sqlite3
import sys
import types
from pathlib import Path

package = types.ModuleType("nonebot_plugin_xiuxian_2")
package.__path__ = [str(Path.cwd() / "nonebot_plugin_xiuxian_2")]
sys.modules[package.__name__] = package

class NoHostImports(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname.split(".", 1)[0] in {"nonebot", "astrbot", "flask", "loguru"} or any(
            fullname.startswith("nonebot_plugin_xiuxian_2." + part)
            for part in ("adapters", "compatibility", "paths", "bootstrap")
        ) or ".presentation" in fullname:
            raise AssertionError("unexpected host import: " + fullname)

def no_database(*args, **kwargs):
    raise AssertionError("unexpected database connection")

sys.meta_path.insert(0, NoHostImports())
sqlite3.connect = no_database
from nonebot_plugin_xiuxian_2.features.base.direct_breakthrough_effects import DirectBreakthroughEffects
from nonebot_plugin_xiuxian_2.features.base.direct_breakthrough_rewards import (
    cap_for, mentor_breakthrough_reward_rate, percent_exp_reward, power_for,
)

levels = {"low": {"power": 1000, "spend": 2}, "high": {"power": 2000, "spend": 3},
          "top": {"power": 10**20, "spend": 4}}
rank_map = {"江湖好手": 76, "low": 75, "high": 47, "top": 0}
reward = percent_exp_reward(10**30, 0.01, "top", level_data=levels,
                            rank_resolver=rank_map.get, anchor="gap", apply_rank_suppress=False)
assert reward == 80
assert percent_exp_reward(10**30, 0.01, "missing", level_data=levels,
                          rank_resolver=rank_map.get, anchor="next_power") == 0
assert mentor_breakthrough_reward_rate("low", rank_map=rank_map) == 0.001
assert mentor_breakthrough_reward_rate("high", rank_map=rank_map) == 0.01
assert power_for({"root_type": "normal", "level": "low"}, 100,
                 level_data=levels, root_data={"normal": {"type_speeds": 1.5}}) == 300
assert power_for({"root_type": "命运道果", "root_level": 1, "level": "low"}, 100,
                 level_data=levels, root_data={"永恒道果": {"type_speeds": 7},
                                               "命运道果": {"type_speeds": 2}}) == 1800
assert cap_for({"level": "low"}, level_data=levels,
               levels=tuple(levels), closing_exp_upper_limit=2) == 4000
assert cap_for({"level": "top"}, level_data=levels,
               levels=tuple(levels), closing_exp_upper_limit=2) == 0

effects = DirectBreakthroughEffects(
    "unused-game.db", "unused-player.db", players_dir="unused-players",
    power_for=lambda row, exp: exp, cap_for=lambda row: 20000,
    percent_exp_reward=lambda *args, **kwargs: 0, format_number=str,
    relation_rules={"reward_limit": 27, "history_limit": 50,
                    "reward_rate": lambda level: 0.01,
                    "runtime_random": types.SimpleNamespace(randint=lambda *args: 1)},
    refresh_titles=lambda user_id: None,
)
assert effects.relations.game_database == Path("unused-game.db")
'''
    result = subprocess.run(
        [sys.executable, "-S", "-c", script], cwd=Path(__file__).resolve().parents[1],
        capture_output=True, text=True, timeout=30,
    )
    assert result.returncode == 0, result.stdout + result.stderr
