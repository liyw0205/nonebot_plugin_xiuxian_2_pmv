import json
from copy import deepcopy
from datetime import timedelta
from types import SimpleNamespace
from unittest.mock import Mock, patch

import pytest

from nonebot_plugin_xiuxian_2.features.daily.arguments import (
    DailyArgumentError, cancellation_arguments, claim_arguments, confirmation_arguments,
    history_arguments, overview_arguments, recovery_arguments,
)
from nonebot_plugin_xiuxian_2.features.daily.bootstrap import build_daily_overview_application
from nonebot_plugin_xiuxian_2.features.daily.domain import DailyActor
from nonebot_plugin_xiuxian_2.features.daily.messages import overview_message
from nonebot_plugin_xiuxian_2.features.daily.overview_domain import CATEGORIES, ENTRY_STATES, OVERVIEW_SOURCES
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork
from nonebot_plugin_xiuxian_2.paths import configure_paths, get_paths
from tests.test_daily_bootstrap import runtime, seed_runtime


@pytest.fixture
def overview_context(runtime):
    previous_paths = get_paths().data
    configure_paths(runtime.paths.data)
    actor = seed_runtime(runtime)
    with DatabaseUnitOfWork(runtime.database.path("game_db"), immediate=True) as unit:
        unit.execute("CREATE TABLE IF NOT EXISTS buffinfo(user_id TEXT)")
        unit.execute("CREATE TABLE IF NOT EXISTS user_cd(user_id TEXT PRIMARY KEY,type INTEGER,create_time TEXT,scheduled_time TEXT)")
        unit.execute("INSERT INTO user_cd(user_id,type,create_time,scheduled_time) VALUES('u',2,'2026-12-09 03:00:00','寻药')")
        unit.execute("INSERT INTO work_active_snapshots(user_id,snapshot,updated_at) VALUES('u',?,0)", (json.dumps({"tasks": {"寻药": {"time": 30}}}),))
    with DatabaseUnitOfWork(runtime.database.path("player_db"), immediate=True) as unit:
        unit.execute("CREATE TABLE IF NOT EXISTS dongfu_status(user_id TEXT PRIMARY KEY,built INTEGER,plant_slots TEXT,planting INTEGER,plant_seed_id INTEGER,plant_finish TEXT)")
        fields = {row["name"] for row in unit.query_all("PRAGMA table_info(dongfu_status)")}
        for name, kind in (("built", "INTEGER"), ("plant_slots", "TEXT"), ("planting", "INTEGER"), ("plant_seed_id", "INTEGER"), ("plant_finish", "TEXT")):
            if name not in fields:
                unit.execute(f"ALTER TABLE dongfu_status ADD COLUMN {name} {kind}")
        unit.execute("INSERT INTO dongfu_status(user_id,built,plant_slots,planting,plant_seed_id,plant_finish) VALUES('u',1,?,0,0,'')",
                     (json.dumps([{"seed_id": 21001, "plant_finish": "2026-12-09 11:00:00"}]),))
    app = build_daily_overview_application(runtime, item_reader=lambda item_id: {"name": "青灵草种"})
    try:
        yield SimpleNamespace(runtime=runtime, actor=actor, app=app)
    finally:
        configure_paths(previous_paths)


def test_eight_sources_read_only_and_global_pagination(overview_context):
    context = overview_context
    statements = []
    original = DatabaseUnitOfWork.execute

    def read_only(unit, statement, *args, **kwargs):
        statements.append(statement)
        assert not statement.lstrip().upper().startswith(("INSERT", "UPDATE", "DELETE", "CREATE", "ALTER", "REPLACE")), statement
        return original(unit, statement, *args, **kwargs)

    with patch.object(DatabaseUnitOfWork, "execute", read_only), patch("random.Random", side_effect=AssertionError("overview must not freeze rewards")):
        first = context.app.read(context.actor)
        second = context.app.read(context.actor, page=2)
    assert len(first.entries) == len(second.entries) == 8
    assert first.total > 16 and first.has_more
    assert dict(first.source_counts).keys() == set(OVERVIEW_SOURCES)
    identities = [(item.source_key, item.instance_key) for item in (*first.entries, *second.entries)]
    assert len(set(identities)) == 16
    order = [(ENTRY_STATES.index(item.state), OVERVIEW_SOURCES.index(item.source_key), item.instance_key) for item in (*first.entries, *second.entries)]
    assert order == sorted(order)
    assert first.claimable_count >= 9
    assert not [item for item in first.entries if item.state == "unavailable"], first
    assert all("SELECT * FROM activity_task_progress" not in statement for statement in statements)


def test_overview_reuses_two_business_readers_and_one_activity_config_reader(overview_context):
    entered = []
    original = DatabaseUnitOfWork.__enter__
    def tracked(unit):
        entered.append(unit)
        return original(unit)
    with patch.object(DatabaseUnitOfWork, "__enter__", tracked):
        view = overview_context.app.read(overview_context.actor, profile={"user_id": "u", "sect_id": 1, "level": "感气境初期"})
    business = {overview_context.runtime.database.path(key) for key in ("game_db", "player_db")}
    assert view.total and len([unit for unit in entered if unit.database in business]) == 2
    assert len(entered) == 3 and all(unit.read_only for unit in entered)


@pytest.mark.parametrize("category,source", (("任务", "tasks"), ("宗门", "sect_weekly"), ("宠物", "pet_travel"),
                                            ("活动", "activity"), ("世界事件", "demon_reward"), ("悬赏", "work"), ("地图", "map"), ("洞府", "dongfu")))
def test_each_category_has_real_instances_and_no_writes(overview_context, category, source):
    context = overview_context
    view = context.app.read(context.actor, category)
    assert view.entries and all(item.source_key == source for item in view.entries)
    assert all(item.state != "unavailable" for item in view.entries), view
    assert len(view.entries) <= 8


def test_large_activity_current_period_sql_pagination(overview_context):
    context = overview_context
    config = deepcopy(context.app.activity_config_loader())
    config["extensions"] = {"activity_pass": {"enabled": False}, "stages": [], "rank": {"rewards": []}}
    config["weekly_tasks"] = []
    config["gameplay_activities"] = []
    config["daily_tasks"] = [{"key": f"task-{index:04d}", "name": f"任务{index}", "events": ["work"], "target": 1, "reward": "灵石x1"} for index in range(80)]
    context.app.activity_config_loader = lambda: config
    from nonebot_plugin_xiuxian_2.features.activity.presentation.activity_config import _activity_config_key
    key = _activity_config_key(config)
    with DatabaseUnitOfWork(context.runtime.database.path("game_db"), immediate=True) as unit:
        for index in range(80):
            unit.execute("INSERT INTO activity_task_progress(activity_key,user_id,scope_type,scope_key,task_key,progress,target) VALUES(?,?,'daily',?,?,1,1)",
                         (key, 'u', '2026-12-09', f"task-{index:04d}"))
            unit.execute("INSERT INTO activity_task_progress(activity_key,user_id,scope_type,scope_key,task_key,progress,target) VALUES(?,?,'daily',?,?,1,1)",
                         (key, 'other', '2026-12-08', f"task-{index:04d}"))
    first, second = context.app.read(context.actor, "活动"), context.app.read(context.actor, "活动", 2)
    assert first.total == second.total == 80
    assert first.claimable_count == 80
    assert [row.instance_key for row in second.entries] == [f"task:daily:task-{index:04d}" for index in range(8, 16)]
    assert not context.app.read(context.actor, "活动", 11).entries


@pytest.mark.parametrize("database,sql,source", (
    ("player_db", "UPDATE xiuxian_tasks SET daily_progress='broken' WHERE user_id='u'", "tasks"),
    ("game_db", "UPDATE sect_weekly_goal SET claimed_users='{}'", "sect_weekly"),
    ("player_db", "UPDATE player_pet SET travel='broken'", "pet_travel"),
    ("game_db", "UPDATE work_active_snapshots SET snapshot='broken'", "work"),
    ("player_db", "UPDATE world_event_state SET participants='broken'", "demon_reward"),
    ("player_db", "UPDATE dongfu_status SET plant_slots='broken'", "dongfu"),
))
def test_source_failure_is_independent_and_never_repairs(overview_context, database, sql, source):
    context = overview_context
    with DatabaseUnitOfWork(context.runtime.database.path(database), immediate=True) as unit:
        unit.execute(sql)
    view = context.app.read(context.actor, next(key for key, value in CATEGORIES.items() if value == source))
    assert view.total == 1 and view.entries[0].state == "unavailable"
    assert view.entries[0].reference
    all_view = context.app.read(context.actor)
    assert all_view.claimable_count > 0


def test_missing_schema_does_not_create_table(overview_context):
    context = overview_context
    with DatabaseUnitOfWork(context.runtime.database.path("game_db"), immediate=True) as unit:
        unit.execute("DROP TABLE work_offer_snapshots")
    view = context.app.read(context.actor, "悬赏")
    assert view.entries[0].reason == "source_schema_missing"
    with DatabaseUnitOfWork(context.runtime.database.path("game_db"), read_only=True) as unit:
        assert unit.query_one("SELECT 1 FROM sqlite_master WHERE name='work_offer_snapshots'") is None


def test_late_source_read_failure_recomputes_global_page_without_losing_other_sources(overview_context):
    context = overview_context
    from nonebot_plugin_xiuxian_2.features.daily.overview import EntryCollection
    from nonebot_plugin_xiuxian_2.features.daily.overview_domain import DailyEntry

    broken = SimpleNamespace(counts=lambda: {"claimable": 20}, page=Mock(side_effect=ValueError("invalid progress")))
    providers = {key: (lambda request, key=key: EntryCollection((DailyEntry(key, "one", key, "claimable"),)))
                 for key in OVERVIEW_SOURCES}
    providers["activity"] = lambda request: broken
    context.app.providers = providers
    view = context.app.read(context.actor)
    assert view.total == 8 and view.claimable_count == 7
    assert len(view.entries) == 8 and len({row.source_key for row in view.entries}) == 8
    assert view.entries[-1].source_key == "activity" and view.entries[-1].reason == "source_data_invalid"
    broken.page.assert_called_once()


def test_messages_preserve_facts_and_do_not_duplicate_controls(overview_context):
    context = overview_context
    view = context.app.read(context.actor, "活动", 2)
    reply = overview_message(view)
    from nonebot_plugin_xiuxian_2.adapters.nonebot.text_replies import render_text_reply

    markdown = render_text_reply(reply)
    assert len(reply.buttons) == 3
    assert "第2页" in reply.plain and "第2页" in markdown
    assert markdown.count("活动详情](") <= 1
    assert "command=" in markdown
    assert not any(word in reply.plain for word in ("mqqapi", "lease", "seed", "instance_key", "scope_key"))
    for item in view.entries:
        assert item.title in reply.plain
    assert "修行领取" not in markdown


@pytest.mark.parametrize("text,expected", (("", (None, 1)), ("2", (None, 2)), ("活动", ("活动", 1)),
                                        ("活动 10000", ("活动", 10000)), ("  宗门  2  ", ("宗门", 2))))
def test_overview_arguments(text, expected):
    assert overview_arguments(text) == expected


@pytest.mark.parametrize("text", ("0", "-1", "+1", "1.5", "1e3", "10001", "100000", "１", "０２", "活动 0", "活动 1 2", "其他", "其他 2", "NaN"))
def test_invalid_arguments_are_rejected_without_any_storage(text):
    with patch.object(DatabaseUnitOfWork, "__enter__", side_effect=AssertionError("parsers must not open storage")):
        with pytest.raises(DailyArgumentError):
            overview_arguments(text)


def test_claim_and_recovery_whitelists():
    assert claim_arguments("") == "all" and claim_arguments("活动") == "activity"
    assert recovery_arguments("宗门") == "sect_task" and recovery_arguments("委托") == "map_mission"
    assert confirmation_arguments("") is None
    assert confirmation_arguments("a" * 32) == "a" * 32
    assert history_arguments("10000") == 10000
    for parser, text in ((claim_arguments, "地图"), (claim_arguments, "活动 2"), (recovery_arguments, "2000"),
                         (confirmation_arguments, "a" * 33), (history_arguments, "2 3"), (cancellation_arguments, "日期")):
        with pytest.raises(DailyArgumentError):
            parser(text)
