import json
from contextlib import contextmanager
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

from nonebot_plugin_xiuxian_2.core.errors import DomainError
from nonebot_plugin_xiuxian_2.features.daily.domain import DailyActor
from nonebot_plugin_xiuxian_2.features.growth.application import GrowthGuideApplication
from nonebot_plugin_xiuxian_2.features.growth.migrations import apply_growth_game, apply_growth_player
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork
from tests.test_daily_history_evidence import history_context
from tests.test_daily_source_events import sign_context
from tests.test_daily_game_sources import game_context, application, settle


def install_growth(game, player, user_id="u"):
    with DatabaseUnitOfWork(game, immediate=True) as unit:
        apply_growth_game(unit)
    with DatabaseUnitOfWork(player, immediate=True) as unit:
        apply_growth_player(unit)
    app = GrowthGuideApplication(player, game, clock=SimpleNamespace(now=lambda: datetime(2026, 12, 9, 4, tzinfo=timezone.utc)))
    app.initialize(DailyActor("fixture", user_id), "growth-open")
    return app


@contextmanager
def case_fixture(case_type):
    case = case_type()
    case.setUp()
    try:
        yield case
    finally:
        case.tearDown()


def test_actual_sign_in_projects_growth_without_replaying_daily_rewards(sign_context):
    context = sign_context
    growth = install_growth(context.game, context.player)
    context.sign.growth_projector = growth.dispatch
    assert context.sign.claim(user_id="u", operation_id="sign").ok
    assert growth.repository.player_status("u")[1]["sign_once"] == 1
    assert context.sign.claim(user_id="u", operation_id="sign").replayed
    with DatabaseUnitOfWork(context.game, read_only=True) as unit:
        assert unit.query_one("SELECT stone FROM user_xiuxian")["stone"] == 110
        assert unit.query_one("SELECT COUNT(*) AS n FROM sign_in_daily")["n"] == 1


@pytest.mark.parametrize("kind,goal", (("work", "work_once"), ("sect_hp", "sect_once"),
                                      ("sect_stone", "sect_once"), ("map_mission", "map_once")))
def test_real_work_sect_map_source_projects_once_and_uses_original_operation(game_context, kind, goal):
    context = game_context
    growth = install_growth(context.game, context.player)
    context.effects.growth_projector = growth.dispatch
    app = application(context, kind)
    settle(context, kind, app)
    assert growth.repository.player_status("u")[1][goal] == 1
    settle(context, kind, app)
    with DatabaseUnitOfWork(context.player, read_only=True) as unit:
        rows = unit.query_all("SELECT source_operation_id FROM growth_events WHERE goal_key=?", (goal,))
        assert rows == [{"source_operation_id": "source"}]


@pytest.mark.parametrize("mode", ("current", "old_seven_fields", "source_ignore"))
def test_actual_normal_training_transaction_and_old_payload_compatibility(mode):
    from tests.test_buff_training_lifecycle_application import NormalTrainingLifecycleApplicationTests
    from nonebot_plugin_xiuxian_2.features.buff.training_complete_repository import NormalTrainingCompleteSqlRepository
    with case_fixture(NormalTrainingLifecycleApplicationTests) as case:
        growth = install_growth(case.game, case.player, "cultivator")
        case.application.training_start(operation_id="training", user_id="cultivator", kind="cultivation",
                                        expected_exp=100, expected_stone=50, reward=30, exp_cap=120,
                                        power_multiplier=2, duration_seconds=900)
        if mode == "old_seven_fields":
            with DatabaseUnitOfWork(case.game, immediate=True) as unit:
                payload = json.loads(unit.query_one("SELECT payload FROM normal_training_operations")["payload"])
                unit.execute("UPDATE normal_training_operations SET payload=?", (json.dumps(payload[:7]),))
        if mode == "source_ignore":
            with DatabaseUnitOfWork(case.game, immediate=True) as unit:
                unit.execute("CREATE TRIGGER source_ignore BEFORE INSERT ON growth_source_events BEGIN SELECT RAISE(IGNORE); END")
            with pytest.raises(DomainError):
                NormalTrainingCompleteSqlRepository(case.game, case.player).complete("training", "2026-W01", "cultivator")
            with DatabaseUnitOfWork(case.game, immediate=True) as unit:
                assert unit.query_one("SELECT exp FROM user_xiuxian WHERE user_id='cultivator'")["exp"] == 100
                assert unit.query_one("SELECT status FROM normal_training_operations")["status"] == "pending"
                unit.execute("DROP TRIGGER source_ignore")
        result = NormalTrainingCompleteSqlRepository(case.game, case.player).complete("training", "2026-W01", "cultivator")
        assert result.status == "applied"
        assert growth.recover() == (0 if mode == "old_seven_fields" else 1)
        progress = growth.repository.player_status("cultivator")[1]
        assert progress["cultivate_30"] == (0 if mode == "old_seven_fields" else 15)
        assert "closing_once" not in progress


def test_actual_closing_application_projects_only_after_commit_and_keeps_replay_safe(tmp_path):
    from tests.test_buff_closing_effects_reconcile_contract import _prepare_game, _request, RecordingEffects
    from nonebot_plugin_xiuxian_2.features.buff.application import BuffApplication
    game, player = _prepare_game(tmp_path)
    growth = install_growth(game, player)
    app = BuffApplication(game, player, clock=growth.clock, closing_effects=RecordingEffects())
    projected = []
    def committed_projection(event_id):
        with DatabaseUnitOfWork(game, read_only=True) as unit:
            assert unit.query_one("SELECT exp,stone FROM user_xiuxian WHERE user_id='u'") == {"exp": 120, "stone": 40}
            assert unit.query_one("SELECT COUNT(*) AS n FROM closing_settlement_operations")["n"] == 1
        projected.append(event_id)
        return growth.dispatch(event_id)
    app.growth_projector = committed_projection
    request = _request("growth-closing")
    assert app.closing_settle(**request).ok
    assert growth.repository.player_status("u")[1]["cultivate_30"] == 30
    assert growth.repository.player_status("u")[1]["closing_once"] == 1
    assert app.closing_settle(**request).replayed
    assert projected == ["buff.closing.effects:growth-closing"]
    assert growth.recover() == 0


@pytest.mark.parametrize("reject", (False, True))
def test_active_impart_closing_repository_saves_minutes_and_success_in_original_transaction(reject):
    from tests.test_impart_closing_settlement import ImpartClosingSettlementTests
    from nonebot_plugin_xiuxian_2.features.impart_pk.closing_settlement_repository import ImpartClosingSettlementSqlRepository
    from nonebot_plugin_xiuxian_2.features.impart_pk.migrations import apply_impart_pk_operations, apply_impart_pk_closing_statistics
    with case_fixture(ImpartClosingSettlementTests) as case:
        with DatabaseUnitOfWork(case.game, immediate=True) as unit:
            apply_impart_pk_operations(unit)
        with DatabaseUnitOfWork(case.player, immediate=True) as unit:
            apply_impart_pk_closing_statistics(unit)
            unit.execute("INSERT INTO statistics(user_id) VALUES('u')")
        growth = install_growth(case.game, case.player)
        repository = ImpartClosingSettlementSqlRepository(case.game, case.impart, case.player)
        args = ("closing", "u", "start", 100, 30, 20, 10, 15, 40, 50, 6, 999)
        if reject:
            before = case.state()
            with DatabaseUnitOfWork(case.game, immediate=True) as unit:
                unit.execute("CREATE TRIGGER source_ignore BEFORE INSERT ON growth_source_events BEGIN SELECT RAISE(IGNORE); END")
            with pytest.raises(DomainError):
                repository.settle(*args)
            assert case.state() == before
            with DatabaseUnitOfWork(case.game, immediate=True) as unit:
                unit.execute("DROP TRIGGER source_ignore")
        assert repository.settle(*args).status == "applied"
        assert repository.settle(*args).status == "duplicate"
        assert growth.recover() == 1
        progress = growth.repository.player_status("u")[1]
        assert progress["cultivate_30"] == 15 and progress["closing_once"] == 1


@pytest.mark.parametrize("reject", (False, True))
def test_active_world_boss_repository_records_participation_without_kill(tmp_path, reject):
    from tests.test_world_boss_battle_settlement import create_databases, settle as boss_settle
    from nonebot_plugin_xiuxian_2.features.boss.battle_repository import WorldBossBattleSettlementSqlRepository
    from nonebot_plugin_xiuxian_2.features.boss.migrations import apply_boss_player_schema, apply_boss_settlement
    game, player, activity = create_databases(tmp_path)
    with DatabaseUnitOfWork(game, immediate=True) as unit:
        apply_boss_settlement(unit)
    with DatabaseUnitOfWork(player, immediate=True) as unit:
        apply_boss_player_schema(unit)
    growth = install_growth(game, player, "10001")
    repository = WorldBossBattleSettlementSqlRepository(game, player, activity)
    if reject:
        with DatabaseUnitOfWork(game, immediate=True) as unit:
            unit.execute("CREATE TRIGGER source_ignore BEFORE INSERT ON growth_source_events BEGIN SELECT RAISE(IGNORE); END")
        with pytest.raises(DomainError):
            boss_settle(repository)
        with DatabaseUnitOfWork(game, immediate=True) as unit:
            assert unit.query_one("SELECT stone FROM user_xiuxian")["stone"] == 2000
            unit.execute("DROP TRIGGER source_ignore")
    assert boss_settle(repository).status == "applied"
    assert boss_settle(repository).status == "duplicate"
    assert growth.recover() == 1
    assert growth.repository.player_status("10001")[1]["boss_once"] == 1


@pytest.mark.parametrize("complete", (False, True))
def test_dungeon_only_final_completion_records_every_rewarded_member(complete):
    from tests.test_dungeon_explore_settlement_behavior import DungeonExploreSettlementBehaviorTests
    with case_fixture(DungeonExploreSettlementBehaviorTests) as case:
        growth = install_growth(case.game, case.player)
        with DatabaseUnitOfWork(case.game, immediate=True) as unit:
            unit.execute("INSERT INTO user_xiuxian VALUES('member',80,30,100,1000)")
            unit.execute("INSERT INTO user_cd VALUES('member',0)")
        with DatabaseUnitOfWork(case.player, immediate=True) as unit:
            unit.execute("INSERT INTO teams VALUES('team','u','[\"u\",\"member\"]',1)")
        growth.initialize(DailyActor("fixture", "member"), "member-open")
        plan = case.plan(complete=complete)
        plan["team"] = dict(team_id="team", leader="u", members=["u", "member"], version=1)
        plan["members"].append({**plan["members"][0], "user_id": "member"})
        case.repo.prepare("explore", "u", plan)
        assert case.repo.settle("explore", "u", 99)["result_status"] == "applied"
        assert case.repo.settle("explore", "u", 99)["status"] == "duplicate"
        assert growth.recover() == (2 if complete else 0)
        for user in ("u", "member"):
            assert (growth.repository.player_status(user)[1].get("dungeon_once", 0) == 1) is complete
