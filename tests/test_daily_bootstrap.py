import asyncio
import json
from copy import deepcopy
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from nonebot_plugin_xiuxian_2.bootstrap import build_runtime_context
from nonebot_plugin_xiuxian_2.features.activity.activity_views import STAGE_FEATURES
from nonebot_plugin_xiuxian_2.features.daily.bootstrap import build_daily_claim_application
from nonebot_plugin_xiuxian_2.features.daily.domain import CLAIM_SOURCES, DailyActor
from nonebot_plugin_xiuxian_2.features.daily.task_source import TaskClaimSource
from nonebot_plugin_xiuxian_2.features.tasks.claim_plan import build_task_claim_snapshots
from nonebot_plugin_xiuxian_2.features.tasks.definitions import TASKS
from nonebot_plugin_xiuxian_2.features.sect.definitions import SECT_WEEKLY_GOALS
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork
from nonebot_plugin_xiuxian_2.paths import configure_paths, get_paths
from nonebot_plugin_xiuxian_2.plugin import build_lifecycle
from tests.bootstrap import copy_static_data


@pytest.fixture
def runtime(tmp_path):
    previous = get_paths().data
    data = tmp_path / "data"
    copy_static_data(Path(__file__).resolve().parents[1] / "data" / "xiuxian", data)
    context = build_runtime_context(data_dir=data, legacy_startup=False)
    context.clock = SimpleNamespace(now=lambda: datetime(2026, 12, 9, 4, tzinfo=timezone.utc))
    lifecycle, _, context = build_lifecycle(context)
    context.lifecycle = lifecycle
    try:
        with patch("nonebot.get_driver", side_effect=ValueError("no test driver")), patch.object(
            TaskClaimSource, "prepare", side_effect=AssertionError("startup must not prepare rewards"),
        ):
            state = asyncio.run(lifecycle.start())
        assert state.phase.value == "ready", state.error
        yield context
    finally:
        asyncio.run(lifecycle.shutdown())
        configure_paths(previous)


def seed_runtime(context):
    game, player = context.database.path("game_db"), context.database.path("player_db")
    with DatabaseUnitOfWork(game, immediate=True) as uow:
        uow.execute("INSERT INTO user_xiuxian(user_id,sect_id,stone,exp,level) "
                    "VALUES('u',1,10,20,'感气境初期')")
        columns = {row["name"] for row in uow.query_all("PRAGMA table_info(user_xiuxian)")}
        if "sect_contribution" not in columns:
            uow.execute("ALTER TABLE user_xiuxian ADD COLUMN sect_contribution INTEGER DEFAULT 0")
        uow.execute("CREATE TABLE IF NOT EXISTS sects(sect_id INTEGER PRIMARY KEY,sect_scale INTEGER,sect_materials INTEGER)")
        uow.execute("INSERT INTO sects(sect_id,sect_scale,sect_materials) VALUES(1,100,200)")
        uow.execute("CREATE TABLE IF NOT EXISTS back(user_id TEXT,goods_id INTEGER,goods_name TEXT,goods_type TEXT,"
                    "goods_num INTEGER,bind_num INTEGER,create_time TEXT,update_time TEXT,UNIQUE(user_id,goods_id))")
        uow.execute("INSERT INTO sect_weekly_goal(sect_id,week_key,goal_key,progress,target) "
                    "VALUES(1,'2026-W50','sect_elixir',20,20)")
        uow.execute("INSERT INTO activity_task_progress(activity_key,user_id,scope_type,scope_key,task_key,progress,target) "
                    "VALUES('spring','u','daily','2026-12-09','work',1,1)")
        uow.execute("INSERT INTO activity_pass_balance(activity_key,user_id,exp,total_exp,level) VALUES('spring','u',0,100,1)")
        uow.execute("INSERT INTO activity_boss_milestone(activity_key,milestone_key) VALUES('boss','m1')")
        uow.execute("INSERT INTO activity_boss_damage(activity_key,user_id,total_damage) VALUES('boss','u',100)")
        uow.execute("INSERT INTO activity_sign_log(user_id,sign_date,create_time) VALUES('u','2026-12-09','2026-12-09 12:00:00')")
        uow.execute("INSERT INTO activity_sign_log(user_id,sign_date,create_time) VALUES('u','2026-12-07','2026-12-07 12:00:00')")
        uow.execute("INSERT INTO activity_point_balance(activity_key,user_id,total_points) VALUES('spring','u',100)")
    with DatabaseUnitOfWork(player, immediate=True) as uow:
        uow.execute("INSERT INTO xiuxian_tasks(user_id,daily_period,daily_progress,daily_claimed,"
                    "weekly_period,weekly_progress,weekly_claimed) VALUES('u','2026-12-09','{\"daily_sign\":1}',"
                    "'[]','2026-W50','{}','[]')")
        uow.execute("CREATE TABLE IF NOT EXISTS player_pet(user_id TEXT PRIMARY KEY,travel TEXT)")
        uow.execute("CREATE TABLE IF NOT EXISTS player_pet_item(user_id TEXT,uid TEXT,pet_id TEXT,stars INTEGER,total_exp INTEGER)")
        travel = {"pet_uid": "p", "start_at": 1, "end_at": 2, "duration_hours": 1, "scene": "forage"}
        uow.execute("INSERT INTO player_pet(user_id,travel) VALUES('u',?)", (json.dumps(travel),))
        from nonebot_plugin_xiuxian_2.features.pet.storage import load_pet_pool

        pool = load_pet_pool()
        assert pool
        pet_id = next(iter(pool))
        uow.execute("INSERT INTO player_pet_item(user_id,uid,pet_id,stars,total_exp) VALUES('u','p',?,1,0)", (pet_id,))
        records = {"realm:1:u": {"user_id": "u", "realm": "realm", "wave": 1,
                                 "damage": 100, "reward_base_hp": 100, "reward_ready": 1}}
        uow.execute("INSERT INTO world_event_state(user_id,event_id,status,period,participants,bosses,claimed) "
                    "VALUES('global','event-1','finished','day',?,'{}','{}')", (json.dumps(records),))
    config = {
        "template_key": "spring", "enabled": True, "start_time": "0", "end_time": "无限",
        "daily_tasks": [{"key": "work", "name": "悬赏", "events": ["work"], "target": 1, "reward": "灵石x100"}],
        "extensions": {
            "activity_pass": {"enabled": True, "level_exp": 100, "max_level": 3,
                              "level_rewards": [{"level": 1, "name": "初阶", "reward": "灵石x100"}]},
            "stages": [
                {"key": "ended", "name": "攻坚期", "start_time": "2026-12-01", "end_time": "2026-12-08",
                 "features": ["sign"], "rewards": [{"key": "gift", "name": "阶段礼", "reward": "灵石x100"}]},
                {"key": "live", "name": "领奖期", "start_time": "0", "end_time": "无限", "features": list(STAGE_FEATURES)},
            ],
            "rank": {"boards": [{"key": "points", "label": "积分榜", "source": "points", "limit": 10}],
                     "rewards": [{"board": "points", "rank_min": 1, "rank_max": 1, "key": "champion",
                                  "name": "榜首", "reward": "灵石x100"}]},
        },
        "gameplay_activities": [{"key": "boss", "type": "activity_boss", "enabled": True,
            "server_milestones": [{"key": "m1", "name": "战功", "hp_percent": 50, "reward": "灵石x100"}],
            "rank_rewards": [{"rank_min": 1, "rank_max": 3, "name": "前三", "reward": "灵石x100"}]}],
    }
    from nonebot_plugin_xiuxian_2.features.activity.config_event_service import ActivityConfigEventService

    ActivityConfigEventService(context.paths.data / "activity" / "activity.db").load_or_import(config)
    return DailyActor("test-bot", "u")


def assets(context):
    with DatabaseUnitOfWork(context.database.path("game_db"), read_only=True) as uow:
        return (uow.query_all("SELECT stone,exp,sect_contribution FROM user_xiuxian WHERE user_id='u'"),
                uow.query_all("SELECT goods_id,goods_num,bind_num FROM back WHERE user_id='u' ORDER BY goods_id"))


def test_lifecycle_registers_all_sources_and_routes_daily_tables(runtime):
    app = runtime.services["daily_claim"]
    recovery = runtime.services["daily_recovery"]
    assert recovery.repository.database == str(runtime.database.path("game_db"))
    assert recovery.entitlements.database == str(runtime.database.path("player_db"))
    assert recovery.enabled() is False
    assert recovery.rules().snapshot() == {"version": "recovery_v1", "base_stone_text": "10000", "rate_bp": 6000, "cost_text": "2000"}
    assert tuple(app.sources) == CLAIM_SOURCES
    assert set(app.sources["activity"].applications) == {"task", "pass", "boss_milestone", "boss_rank", "stage", "rank"}
    for name, key in (("tasks", "task_claim"), ("sect_weekly", "sect"),
                      ("pet_travel", "pet"), ("demon_reward", "world_events")):
        assert app.sources[name].application is runtime.services[key]
    assert app.clock() == runtime.clock.now().timestamp()
    for spec in runtime.database.specs():
        with DatabaseUnitOfWork(spec.path, read_only=True) as uow:
            rows = uow.query_all("SELECT name FROM sqlite_master WHERE type='table' "
                                 "AND name IN ('daily_claim_batches','daily_claim_steps','daily_recovery_previews','daily_recovery_operations')")
        assert {row["name"] for row in rows} == ({"daily_claim_batches", "daily_claim_steps", "daily_recovery_previews", "daily_recovery_operations"}
                                                 if spec.key == "game_db" else set())


def test_lifecycle_sign_in_uses_injected_original_history_capture(runtime):
    seed_runtime(runtime)
    sign_in = runtime.services["sign_in"]
    assert sign_in.history_capture.player_database == str(runtime.database.path("player_db"))
    assert sign_in.history_capture.availability_reader.context is runtime
    assert sign_in.claim(user_id="u", operation_id="runtime-sign").ok
    with DatabaseUnitOfWork(runtime.database.path("player_db"), read_only=True) as uow:
        rows = uow.query_all("SELECT task_key,period,progress,claimed FROM daily_task_history WHERE user_id='u'")
        assert {row["task_key"] for row in rows} == {
            "daily_work", "daily_sect_task_complete", "daily_map_mission_complete",
        }
        assert all((row["period"], row["progress"], row["claimed"]) == ("2026-12-09", 0, 0) for row in rows)


def test_lifecycle_shares_source_history_and_effects_dependencies(runtime):
    work = runtime.services["work"].settlement_application
    sect, map_app = runtime.services["sect"], runtime.services["map"]
    capture = runtime.services["sign_in"].history_capture
    assert work.history_capture is sect.history_capture is map_app.history_capture is capture
    assert work.clock is sect.clock is runtime.clock
    assert work.game_event_effects is sect.game_event_effects is map_app.game_event_effects
    assert work.game_event_effects.sect_application is sect
    assert work.game_event_effects.namespace == capture.namespace
    with DatabaseUnitOfWork(runtime.database.path("player_db"), read_only=True) as uow:
        columns = {row["name"] for row in uow.query_all("PRAGMA table_info(statistics)")}
        assert {"悬赏令结算次数", "宗门任务", "宗门任务完成"} <= columns


def test_real_five_source_claim_and_six_activity_kinds_replay_without_double_reward(runtime):
    actor = seed_runtime(runtime)
    app = runtime.services["daily_claim"]
    batch = app.claim(actor, "all-sources")
    assert batch.status == "completed", (batch.prepare_failures, batch.steps)
    assert {step["source_key"] for step in batch.steps} == set(CLAIM_SOURCES)
    kinds = {step["payload"]["plan"]["kind"] for step in batch.steps if step["source_key"] == "activity"}
    assert kinds == {"task", "pass", "boss_milestone", "boss_rank", "stage", "rank"}
    before = assets(runtime)
    assert before[0][0]["stone"] >= 610
    assert app.claim(actor, "all-sources") == batch
    assert assets(runtime) == before
    fresh = app.claim(actor, "new-request")
    assert fresh.status == "completed"
    task_steps = [step for step in fresh.steps if step["source_key"] == "tasks"]
    assert len(task_steps) == 1
    assert [task["key"] for task in task_steps[0]["payload"]["tasks"]] == ["daily_pet_travel_claim"]
    expected = deepcopy(before)
    task_item = next(item for item in expected[1] if item["goods_id"] == 20005)
    task_item["goods_num"] += 1
    task_item["bind_num"] += 1
    assert assets(runtime) == expected
    assert app.claim(actor, "new-request") == fresh
    assert app.claim(actor, "later-request").status == "completed"
    assert assets(runtime) == expected
    with DatabaseUnitOfWork(runtime.database.path("player_db"), read_only=True) as uow:
        assert set(json.loads(uow.query_one("SELECT daily_claimed FROM xiuxian_tasks WHERE user_id='u'")["daily_claimed"])) == {"daily_sign", "daily_pet_travel_claim"}
        assert uow.query_one("SELECT travel FROM player_pet WHERE user_id='u'")["travel"] is None
        assert json.loads(uow.query_one("SELECT claimed FROM world_event_state WHERE user_id='global'")["claimed"])["u"]


@pytest.mark.parametrize("instant,daily,weekly", (
    (datetime(2026, 12, 8, 16, 1, tzinfo=timezone.utc), "2026-12-09", "2026-W50"),
    (datetime(2026, 12, 6, 16, 1, tzinfo=timezone.utc), "2026-12-07", "2026-W50"),
))
def test_period_callbacks_use_business_timezone_and_aware_unix_clock(runtime, instant, daily, weekly):
    runtime.clock.now = lambda: instant
    app = runtime.services["daily_claim"]
    assert app.sources["tasks"].periods() == {"daily": daily, "weekly": weekly}
    assert app.sources["sect_weekly"].week_key() == weekly
    assert app.clock() == instant.timestamp()
    runtime.clock.now = lambda: instant.replace(tzinfo=None)
    with pytest.raises(ValueError, match="timezone-aware"):
        app.clock()


def test_factory_does_not_call_providers_or_touch_databases(runtime):
    paths = runtime.database.specs()
    before = {spec.key: spec.path.read_bytes() for spec in paths}
    def forbidden(*args):
        pytest.fail("factory must not read providers or prepare rewards")
    app = build_daily_claim_application(runtime, task_definitions=forbidden, sect_definitions=forbidden,
                                       item_reader=forbidden, activity_config_loader=forbidden, max_goods_num=forbidden)
    assert set(app.sources) == set(CLAIM_SOURCES)
    assert {spec.key: spec.path.read_bytes() for spec in paths} == before


def test_missing_dependencies_are_an_explicit_assembly_error(runtime):
    context = SimpleNamespace(services={})
    with pytest.raises(ValueError, match="dependencies are missing"):
        build_daily_claim_application(context)


def test_source_failure_does_not_hide_successes_or_repair_corrupt_data(runtime):
    actor = seed_runtime(runtime)
    with DatabaseUnitOfWork(runtime.database.path("player_db"), immediate=True) as uow:
        uow.execute("UPDATE xiuxian_tasks SET daily_progress='broken' WHERE user_id='u'")
    batch = runtime.services["daily_claim"].claim(actor, "one-source-failed")
    assert batch.status == "partial"
    assert [failure.source_key for failure in batch.prepare_failures] == ["tasks"]
    assert all(step["status"] in {"applied", "already_claimed"} for step in batch.steps)
    assert {step["source_key"] for step in batch.steps} == set(CLAIM_SOURCES) - {"tasks"}
    with DatabaseUnitOfWork(runtime.database.path("player_db"), read_only=True) as uow:
        assert uow.query_one("SELECT daily_progress FROM xiuxian_tasks WHERE user_id='u'")["daily_progress"] == "broken"


def test_new_runtime_recovers_frozen_child_after_parent_confirmation_failure(runtime):
    actor = seed_runtime(runtime)
    app = runtime.services["daily_claim"]
    with patch.object(app.repository, "save_step", side_effect=RuntimeError("parent receipt interrupted")):
        with pytest.raises(RuntimeError, match="parent receipt interrupted"):
            app.claim(actor, "interrupted")
    before = assets(runtime)
    assert next(item for item in before[1] if item["goods_id"] == 20005)["goods_num"] == 1
    lifecycle = runtime.lifecycle
    asyncio.run(lifecycle.shutdown())
    replacement = build_runtime_context(data_dir=runtime.paths.data, legacy_startup=False)
    replacement.clock = runtime.clock
    replacement_lifecycle, _, replacement = build_lifecycle(replacement)
    state = asyncio.run(replacement_lifecycle.start())
    try:
        assert state.phase.value == "ready", state.error
        batch = replacement.services["daily_claim"].claim(actor, "interrupted")
        assert batch.status == "completed", (batch.prepare_failures, batch.steps)
        assert batch.steps[0]["source_key"] == "tasks"
        with DatabaseUnitOfWork(replacement.database.path("game_db"), read_only=True) as uow:
            assert uow.query_one("SELECT COUNT(*) AS n FROM task_reward_claim_operations")["n"] == 1
            task_item = uow.query_one("SELECT goods_num,bind_num FROM back WHERE user_id='u' AND goods_id=20005")
            assert task_item == {"goods_num": 1, "bind_num": 1}
        after = assets(replacement)
        assert replacement.services["daily_claim"].claim(actor, "interrupted") == batch
        assert assets(replacement) == after
    finally:
        asyncio.run(replacement_lifecycle.shutdown())


def test_task_builder_keeps_catalog_immutable_and_legacy_definitions_importable(runtime):
    from nonebot_plugin_xiuxian_2.features.tasks.task_data import TASKS as legacy_tasks
    from nonebot_plugin_xiuxian_2.features.sect.sect_weekly import SECT_WEEKLY_GOALS as legacy_goals

    assert legacy_tasks is TASKS
    assert legacy_goals is SECT_WEEKLY_GOALS
    before = deepcopy([task.rewards for task in TASKS])
    snapshots = runtime.services["daily_claim"].sources["tasks"].definitions()
    snapshots[0]["rewards"]["items"][0]["amount"] = 999
    assert [task.rewards for task in TASKS] == before
    with pytest.raises(ValueError, match="物品不存在"):
        build_task_claim_snapshots(TASKS, ("daily",), lambda item: None)
