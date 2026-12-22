from __future__ import annotations

import ast
import asyncio
from datetime import timedelta
import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from nonebot_plugin_xiuxian_2.compatibility.game_event_effects import LegacyGameEventEffects
from nonebot_plugin_xiuxian_2.core.errors import DomainError
from nonebot_plugin_xiuxian_2.core.numeric import as_int_like, bind_sqlite_param
from nonebot_plugin_xiuxian_2.features.daily.source_events import SOURCE_EVENTS, validate_source_event
from nonebot_plugin_xiuxian_2.features.game_events.migrations import (
    apply_daily_source_statistics_player, apply_game_event_statistics_player,
)
from nonebot_plugin_xiuxian_2.features.map.application import MapApplication
from nonebot_plugin_xiuxian_2.features.sect.application import SectApplication
from nonebot_plugin_xiuxian_2.features.sect.eligibility import sect_task_eligibility
from nonebot_plugin_xiuxian_2.features.sect.task_completion_plan import plan_sect_task_completion
from nonebot_plugin_xiuxian_2.features.sect.migrations import (
    apply_sect_task_settlement_operations, apply_sect_task_state,
    apply_sect_task_weekly_event_status, apply_sect_weekly,
)
from nonebot_plugin_xiuxian_2.features.work.application import WorkSettlementApplication
from nonebot_plugin_xiuxian_2.features.work.migrations import (
    apply_work_abort_cleanup, apply_work_offer_snapshots, apply_work_settlement_operations,
)
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork, OperationLedger, OutboxStore
from tests.test_daily_history_evidence import DAY, MOMENT, history_context, rows as history_rows

KINDS = ("work", "sect_hp", "sect_stone", "map_mission")
SOURCE = {"work": "work", "sect_hp": "sect_task", "sect_stone": "sect_task", "map_mission": "map_mission"}
TASK = {"work": "daily_work", "sect_task": "daily_sect_task_complete", "map_mission": "daily_map_mission_complete"}


@pytest.fixture
def game_context(history_context, monkeypatch):
    context = history_context
    with DatabaseUnitOfWork(context.game, immediate=True) as uow:
        for column, default in (("stone", 1000), ("hp", 500), ("exp", 90),
                                ("sect_task", 0), ("sect_contribution", 20)):
            uow.execute(f"ALTER TABLE user_xiuxian ADD COLUMN {column} INTEGER DEFAULT {default}")
        for column, default in (("sect_used_stone", 50), ("sect_scale", 100), ("sect_materials", 200)):
            uow.execute(f"ALTER TABLE sects ADD COLUMN {column} INTEGER DEFAULT {default}")
        OperationLedger().ensure_schema(uow)
        OutboxStore().ensure_schema(uow)
        for migration in (apply_work_offer_snapshots, apply_work_abort_cleanup, apply_work_settlement_operations,
                          apply_sect_task_state, apply_sect_task_settlement_operations,
                          apply_sect_task_weekly_event_status, apply_sect_weekly):
            migration(uow)
        uow.execute("CREATE TABLE user_cd(user_id TEXT PRIMARY KEY,type INTEGER,create_time TEXT,scheduled_time TEXT)")
        uow.execute("INSERT INTO user_cd VALUES('u',2,'start','trial')")
        for table in ("work_active_snapshots", "work_offer_snapshots"):
            uow.execute(f"INSERT INTO {table}(user_id,snapshot,updated_at) VALUES('u','{{}}','now')")
        uow.execute("INSERT INTO sect_task_state(user_id,sect_id,task_key,task_data,period,status,accepted_at,updated_at) "
                    "VALUES('u',1,'trial','{}',?,'accepted','now','now')", (DAY,))
        uow.execute("CREATE TABLE back(user_id TEXT,goods_id INTEGER,goods_name TEXT,goods_type TEXT,goods_num INTEGER,"
                    "bind_num INTEGER,create_time TEXT,update_time TEXT,UNIQUE(user_id,goods_id))")
        uow.execute("CREATE TABLE map_mission_claim_operations(operation_id TEXT PRIMARY KEY,payload TEXT,stone INTEGER,rewards TEXT)")
    with DatabaseUnitOfWork(context.player, immediate=True) as uow:
        apply_game_event_statistics_player(uow)
        apply_daily_source_statistics_player(uow)
        uow.execute("CREATE TABLE map_mission(user_id TEXT PRIMARY KEY,date TEXT,mission_type TEXT,target INTEGER,claimed INTEGER,settlement TEXT)")
        uow.execute("INSERT INTO map_mission VALUES('u',?,'gather',5,0,'snap')", (DAY,))
        uow.execute("CREATE TABLE map_daily_limit(user_id TEXT PRIMARY KEY,date TEXT,gather_count INTEGER)")
        uow.execute("INSERT INTO map_daily_limit VALUES('u',?,5)", (DAY,))
    context.clock = SimpleNamespace(now=lambda: MOMENT)
    context.capture.availability_reader = lambda uow, namespace: dict(work=True, sect=True, map=True)
    context.effects = LegacyGameEventEffects(context.game, context.player, clock=context.clock)
    context.effects.sect_application = SectApplication(context.game, clock=context.clock)
    from nonebot_plugin_xiuxian_2.features.world_events import game_events
    from nonebot_plugin_xiuxian_2.features.activity import service as activity_service
    from nonebot_plugin_xiuxian_2.infrastructure.observability import economy_log

    monkeypatch.setattr(activity_service, "record_activity_event", lambda *args, **kwargs: [])
    monkeypatch.setattr(game_events, "_check_titles", lambda *args: [])
    monkeypatch.setattr(game_events, "_record_season_rank_progress", lambda *args: [])
    monkeypatch.setattr(economy_log, "safe_log_economy_change", lambda **kwargs: 1)
    return context


def application(context, kind, *, history=True):
    dependencies = dict(history_capture=context.capture if history else None, game_event_effects=context.effects)
    if kind == "work":
        return WorkSettlementApplication(context.game, clock=context.clock, **dependencies)
    if kind.startswith("sect_"):
        return SectApplication(context.game, clock=context.clock, **dependencies)
    return MapApplication(context.game, context.player, **dependencies)


def settle(context, kind, app=None):
    app = app or application(context, kind)
    if kind == "work":
        return app.settle(operation_id="source", user_id="u", expected_work=dict(create_time="start", scheduled_time="trial"),
                          exp_gain=10, item=None, max_exp=100, max_goods_num=99)
    if kind.startswith("sect_"):
        return app.settle_task("source", "u", 1, DAY, kind.removeprefix("sect_"), 100, 10, 5)
    return app.mission_claim(operation_id="source", user_id="u", clock=context.clock,
                             expected_mission=dict(date=DAY, mission_type="gather", target=5, claimed=0, settlement="snap"),
                             expected_daily=dict(date=DAY, gather_count=5), progress_key="gather_count", stone=7,
                             items=[], max_goods_num=99, event_meta=dict(source="forged", action="forged"))


def result_data(result):
    return result if isinstance(result, dict) else result.data


def source_event(context, kind):
    event_id = SOURCE_EVENTS[SOURCE[kind]][0].format(op="source")
    with DatabaseUnitOfWork(context.game, read_only=True) as uow:
        row = OutboxStore().get(uow, event_id)
    return {**row, "payload": json.loads(row["payload_json"])}


def assets(context):
    with DatabaseUnitOfWork(context.game, read_only=True) as uow:
        game = {table: uow.query_all(f"SELECT * FROM {table}") for table in (
            "user_xiuxian", "sects", "user_cd", "back", "work_active_snapshots", "work_offer_snapshots",
            "work_settlement_operations", "sect_task_state", "sect_task_settlement_operations",
            "map_mission_claim_operations",
        )}
    with DatabaseUnitOfWork(context.player, read_only=True) as uow:
        return game, uow.query_all("SELECT * FROM map_mission")


@pytest.mark.parametrize("kind", KINDS)
def test_success_and_replay_project_original_history_once(game_context, kind):
    context = game_context
    result = settle(context, kind)
    assert result_data(result).get("effects_event_id")
    event = source_event(context, kind)
    if event["status"] != "sent":
        context.effects.on_outbox_event(event)
    assert event["status"] == "sent"
    evidence = validate_source_event(event)
    assert evidence["source_key"] == SOURCE[kind]
    assert evidence["occurred_at"] == MOMENT.isoformat()
    history = history_rows(context)
    assert len(history) == 3
    assert history[TASK[SOURCE[kind]]]["progress"] == 1
    assert all(row["claimed"] == 0 for row in history.values())
    before = assets(context)
    assert settle(context, kind)
    assert assets(context) == before
    assert history_rows(context) == history
    with DatabaseUnitOfWork(context.player, read_only=True) as uow:
        assert uow.query_one("SELECT COUNT(*) AS n FROM daily_history_projection_receipts")["n"] == 1
        counts = uow.query_all("SELECT increment FROM game_event_statistics_events")
        assert len(counts) == (2 if kind.startswith("sect_") else 1)
        assert all(int(row["increment"]) == 1 for row in counts)
    if kind.startswith("sect_"):
        with DatabaseUnitOfWork(context.game, read_only=True) as uow:
            weekly = uow.query_all("SELECT progress FROM sect_weekly_goal")
            assert weekly and all(row["progress"] == 1 for row in weekly)
            assert uow.query_one("SELECT weekly_event_status FROM sect_task_settlement_operations")["weekly_event_status"] == "recorded"


@pytest.mark.parametrize("kind", KINDS)
@pytest.mark.parametrize("defect", ("ignored", "conflict"))
def test_outbox_rejection_rolls_back_source_and_can_retry(game_context, kind, defect):
    context = game_context
    with DatabaseUnitOfWork(context.game, immediate=True) as uow:
        if defect == "ignored":
            uow.execute("CREATE TRIGGER reject_source BEFORE INSERT ON domain_outbox BEGIN SELECT RAISE(IGNORE); END")
        else:
            OutboxStore().append(uow, event_id=SOURCE_EVENTS[SOURCE[kind]][0].format(op="source"),
                                 aggregate_type="player", aggregate_id="u", event_type="game_event.projection", payload={})
    before = assets(context)
    with pytest.raises(DomainError) as failure:
        settle(context, kind)
    assert failure.value.code == ("source_outbox_write_rejected" if defect == "ignored" else "source_evidence_conflict")
    assert assets(context) == before
    assert not history_rows(context)
    with DatabaseUnitOfWork(context.game, immediate=True) as uow:
        assert not uow.query_all("SELECT * FROM operation_ledger WHERE status='started'")
        if defect == "ignored":
            uow.execute("DROP TRIGGER reject_source")
        else:
            uow.execute("DELETE FROM domain_outbox")
    assert result_data(settle(context, kind)).get("effects_event_id")
    assert source_event(context, kind)["status"] == "sent"


@pytest.mark.parametrize("kind", KINDS)
@pytest.mark.parametrize("stage", ("history", "mark_sent"))
def test_restart_recovers_original_day_and_week_without_double_projection(game_context, kind, stage):
    context = game_context
    database = context.player if stage == "history" else context.game
    with DatabaseUnitOfWork(database, immediate=True) as uow:
        trigger = ("BEFORE INSERT ON daily_task_history WHEN NEW.task_key='daily_sect_task_complete'"
                   if stage == "history" else "BEFORE UPDATE ON domain_outbox WHEN NEW.status='sent'")
        uow.execute(f"CREATE TRIGGER reject_projection {trigger} BEGIN SELECT RAISE(IGNORE); END")
    first = settle(context, kind)
    assert result_data(first).get("effects_event_id")
    assert result_data(first).get("effects_pending") or "进度正在补偿" in first.message
    assert source_event(context, kind)["status"] == "pending"
    if stage == "history":
        assert not history_rows(context)
    before = assets(context)
    with DatabaseUnitOfWork(database, immediate=True) as uow:
        uow.execute("DROP TRIGGER reject_projection")
    context.clock.now = lambda: MOMENT + timedelta(days=7)
    with DatabaseUnitOfWork(context.player, immediate=True) as uow:
        uow.execute("UPDATE xiuxian_tasks SET daily_period='2026-12-15',daily_progress='{}',daily_claimed='[]'")
    context.effects = LegacyGameEventEffects(context.game, context.player, clock=context.clock)
    context.effects.sect_application = SectApplication(context.game, clock=context.clock)
    recovered = settle(context, kind, application(context, kind))
    assert result_data(recovered).get("effects_event_id")
    assert source_event(context, kind)["status"] == "sent"
    assert history_rows(context)[TASK[SOURCE[kind]]]["progress"] == 1
    if not kind.startswith("sect_"):
        assert assets(context) == before
    else:
        current = assets(context)
        previous_receipts = before[0].pop("sect_task_settlement_operations")
        current_receipts = current[0].pop("sect_task_settlement_operations")
        assert current == before
        assert {**previous_receipts[0], "weekly_event_status": "recorded"} == current_receipts[0]
        with DatabaseUnitOfWork(context.game, read_only=True) as uow:
            weekly = uow.query_all("SELECT week_key,progress,updated_at FROM sect_weekly_goal")
            assert weekly and all(row["week_key"] == "2026-W50" and row["progress"] == 1 for row in weekly)
            assert all(row["updated_at"] == "2026-12-08 20:00:00" for row in weekly)
    with DatabaseUnitOfWork(context.player, read_only=True) as uow:
        assert uow.query_one("SELECT daily_period,daily_progress FROM xiuxian_tasks") == {
            "daily_period": "2026-12-15", "daily_progress": "{}",
        }


@pytest.mark.parametrize("kind", KINDS)
def test_old_receipt_does_not_invent_evidence(game_context, kind):
    context = game_context
    settle(context, kind, application(context, kind, history=False))
    assert not history_rows(context)
    before = assets(context)
    replay = settle(context, kind)
    assert replay
    assert assets(context) == before
    assert not history_rows(context)


@pytest.mark.parametrize("gain", (0, 10))
def test_work_preserves_large_exp_and_postcommit_cleanup_failure(game_context, gain):
    context = game_context
    with DatabaseUnitOfWork(context.game, immediate=True) as uow:
        uow.execute("UPDATE user_xiuxian SET exp=xiuxian_int_store(?)", (bind_sqlite_param(10**30, exact=True),))
    app = application(context, "work")
    app.legacy_projection_deleter = Mock(side_effect=OSError("isolated cleanup failure"))
    request = dict(operation_id="source", user_id="u", expected_work=dict(create_time="start", scheduled_time="trial"),
                   exp_gain=10, item=None, max_exp=10**31 if gain else 100, max_goods_num=99)
    first = app.settle(**request)
    assert first.ok and "旧悬赏列表" in first.message
    with DatabaseUnitOfWork(context.game, read_only=True) as uow:
        assert as_int_like(uow.query_one("SELECT exp FROM user_xiuxian")["exp"]) == 10**30 + gain
        assert as_int_like(uow.query_one("SELECT exp FROM work_settlement_operations")["exp"]) == gain
        assert uow.query_one("SELECT status FROM operation_ledger")["status"] == "applied"
    app.legacy_projection_deleter = Mock()
    assert app.settle(**request).replayed
    app.legacy_projection_deleter.assert_called_once_with("u")


def presentation_functions(feature, names, namespace):
    path = Path(__file__).resolve().parents[1] / "nonebot_plugin_xiuxian_2/features" / feature / "presentation" / f"{feature}_commands.py"
    nodes = [node for node in ast.parse(path.read_text()).body
             if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name in names]
    assert {node.name for node in nodes} == set(names)
    for node in nodes:
        node.decorator_list = []
    exec(compile(ast.Module(body=nodes, type_ignores=[]), str(path), "exec"), namespace)
    return namespace


def test_presentation_configuration_keeps_sect_bindings_and_shared_work_facade():
    original = SimpleNamespace(repository=object(), history_capture=None, game_event_effects=None, clock=None)
    namespace = presentation_functions("sect", {"configure_sect_task_effects"}, {"sect_application": original})
    configured = SimpleNamespace(history_capture=object(), game_event_effects=object(), clock=object())
    repository = original.repository
    namespace["configure_sect_task_effects"](configured)
    assert namespace["sect_application"] is original and original.repository is repository
    assert original.history_capture is configured.history_capture
    facade = SimpleNamespace(settlement_application=None)
    namespace = presentation_functions("work", {"configure_work_settlement_application"}, {"work_claim_application": facade})
    namespace["configure_work_settlement_application"](configured)
    assert namespace["work_settlement_application"] is facade.settlement_application is configured


def test_sect_new_replay_uses_outbox_instead_of_legacy_weekly():
    app = SimpleNamespace(dispatch_task_effects=Mock(return_value=False))
    send = AsyncMock()
    namespace = presentation_functions("sect", {"_task_settlement_replay"}, {
        "sect_application": app, "handle_send": send, "number_to": str,
        "sect_task_complete": SimpleNamespace(finish=AsyncMock()),
    })
    asyncio.run(namespace["_task_settlement_replay"](None, None, dict(
        effects_event_id="event", weekly_event_status="pending", exp_reward=10, sect_reward=5,
    ), "source"))
    app.dispatch_task_effects.assert_called_once()
    assert "进度正在恢复" in send.call_args.args[2]


@pytest.mark.parametrize("cost_type", (1, 2))
@pytest.mark.parametrize("pending", (False, True))
def test_sect_success_presentation_does_not_repeat_statistics_or_events(cost_type, pending):
    class Finished(Exception):
        pass

    user = dict(user_id="u", sect_id=1, exp=1000, hp=1000, stone=1000, level="mid", sect_position=None)
    app = SimpleNamespace(task_settlement_receipt=Mock(return_value=None), get_sect_info=lambda sect: dict(sect_scale=100),
                          settle_task=Mock(return_value=SimpleNamespace()))
    from nonebot_plugin_xiuxian_2.features.sect.application import SectMutationResult

    app.settle_task.return_value = SectMutationResult(status="settled", effects_event_id="event", effects_pending=pending)
    send, statistics, events = AsyncMock(), Mock(), Mock()
    namespace = presentation_functions("sect", {"_complete_sect_task"}, dict(
        assign_bot=AsyncMock(return_value=(None, None)), check_user=lambda event: (True, user, ""),
        sect_application=app, _sect_operation_id=lambda *args: "source", ADMIN_IDS={"u"},
        _daily_sect_task=lambda uid: {"任务名称": "trial", "period": DAY,
            "任务内容": dict(type=cost_type, cost=0.1 if cost_type == 1 else 100, give=0.1, sect=5)},
        sect_task_eligibility=sect_task_eligibility, percent_exp_reward=lambda *args, **kwargs: 10,
        plan_sect_task_completion=plan_sect_task_completion,
        jsondata=SimpleNamespace(sect_config_data=lambda: {"4": {"speeds": 1}},
                                 level_data=lambda: {"low": {"power": 0}, "mid": {"power": 1000}, "top": {"power": 2000}}),
        OtherSet=lambda: SimpleNamespace(set_closing_type=lambda level: 10000),
        XiuConfig=lambda: SimpleNamespace(closing_exp_upper_limit=1.5, level=("low", "mid", "top")), number_to=str,
        update_statistics_value=statistics, safe_record_game_event=events, handle_send=send,
        sect_task_complete=SimpleNamespace(finish=AsyncMock(side_effect=Finished)),
    ))
    with pytest.raises(Finished):
        asyncio.run(namespace["_complete_sect_task"](None, SimpleNamespace(get_user_id=lambda: "u")))
    app.settle_task.assert_called_once()
    statistics.assert_not_called()
    events.assert_not_called()
    text = send.call_args.args[2]
    assert "任务完成" in text
    assert ("进度正在恢复" in text) is pending


def test_work_source_event_skips_legacy_effects(game_context):
    context = game_context
    app = application(context, "work")
    app.effects = SimpleNamespace(apply=Mock())
    outcome = settle(context, "work", app)
    app.apply_effects(outcome, user_id="u", message="completed")
    app.effects.apply.assert_not_called()
