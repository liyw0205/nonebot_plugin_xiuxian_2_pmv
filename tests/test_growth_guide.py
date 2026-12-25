import json
import math
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from threading import Event
from types import SimpleNamespace
from unittest.mock import Mock, patch

import pytest

from nonebot_plugin_xiuxian_2.core.errors import DomainError
from nonebot_plugin_xiuxian_2.core.numeric import require_exact_integer
from nonebot_plugin_xiuxian_2.features.daily.domain import DailyActor
from nonebot_plugin_xiuxian_2.features.growth.application import GrowthGuideApplication
from nonebot_plugin_xiuxian_2.features.growth.domain import BASIC, CATALOG, OPTIONAL, GrowthEvent
from nonebot_plugin_xiuxian_2.features.growth.migrations import apply_growth_game, apply_growth_player
from nonebot_plugin_xiuxian_2.features.growth.sources import append_backend_source, append_source, source_event
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork, OutboxStore


@pytest.fixture
def growth(tmp_path):
    game, player = tmp_path / "game.db", tmp_path / "player.db"
    clock = SimpleNamespace(now=lambda: datetime(2026, 12, 9, 4, tzinfo=timezone.utc))
    with DatabaseUnitOfWork(game, immediate=True) as unit:
        unit.execute("CREATE TABLE user_xiuxian(user_id TEXT PRIMARY KEY,stone INTEGER)")
        unit.execute("INSERT INTO user_xiuxian VALUES('u',10)")
        unit.execute("CREATE TABLE economy_log(user_id TEXT,source TEXT,action TEXT,stone_delta INTEGER,detail TEXT,"
                     "trace_id TEXT,event_id TEXT UNIQUE,created_at TEXT)")
        apply_growth_game(unit)
    with DatabaseUnitOfWork(game) as unit:
        unit.execute("PRAGMA journal_mode=WAL")
    with DatabaseUnitOfWork(player, immediate=True) as unit:
        unit.execute('CREATE TABLE statistics(user_id TEXT PRIMARY KEY,"修仙签到" INTEGER,"悬赏令结算次数" INTEGER,'
                     '"讨伐世界BOSS" INTEGER,"地图委托完成" INTEGER,"宗门任务完成" INTEGER,"副本通关" INTEGER)')
        apply_growth_player(unit)
    app = GrowthGuideApplication(player, game, clock=clock)
    return SimpleNamespace(game=game, player=player, clock=clock, actor=DailyActor("test-bot", "u"), app=app)


def balance(context):
    with DatabaseUnitOfWork(context.game, read_only=True) as unit:
        value = unit.query_one("SELECT stone FROM user_xiuxian WHERE user_id='u'")["stone"]
    return require_exact_integer(value, field="stone", subject="actor")


def counts(context):
    result = {}
    for database, tables in ((context.game, ("growth_claims", "economy_log", "operation_ledger")),
                             (context.player, ("growth_profiles", "growth_progress", "growth_events", "operation_ledger"))):
        with DatabaseUnitOfWork(database, read_only=True) as unit:
            result.update({(str(database), table): unit.query_one(f"SELECT COUNT(*) AS n FROM {table}")["n"] for table in tables})
    return result


def event(context, source, operation, amount=1, closing=False, user="u"):
    return GrowthEvent(source, operation, f"fixture:{source}:{operation}", user, context.clock.now().isoformat(), amount, closing)


def publish(context, source, operation, amount=1, closing=False):
    with DatabaseUnitOfWork(context.game, immediate=True) as unit:
        append_source(unit, operation_id=operation, user_id="u", event_key=source, amount=amount,
                      closing_success=closing, occurred_at=context.clock.now())
        row = unit.query_one("SELECT s.sequence,o.* FROM growth_source_events AS s JOIN domain_outbox AS o ON o.event_id=s.event_id "
                             "WHERE o.event_id=?", (f"growth-source:{source}:u:{operation}",))
    return source_event(row)


def complete_basics(context):
    context.app.initialize(context.actor, "open")
    for source, amount, closing in (("sign_in", 1, False), ("cultivation_minute", 30, False),
                                    ("out_closing_minute", 0, True), ("work_complete", 1, False)):
        context.app.project(event(context, source, source, amount, closing))
    for key in BASIC:
        assert context.app.claim(context.actor, f"claim:{key}", key).state == "applied"


def test_g2_01_complete_lifetime_reward_and_third_optional_rejected(growth):
    complete_basics(growth)
    for source in ("boss_attack", "map_mission_complete", "sect_task_complete", "dungeon_clear"):
        growth.app.project(event(growth, source, source))
    for key in OPTIONAL[:2]:
        assert growth.app.claim(growth.actor, f"claim:{key}", key).reward_text == "5000000"
    rejected = growth.app.claim(growth.actor, "third", OPTIONAL[2])
    assert (rejected.state, rejected.reason) == ("rejected", "growth_optional_limit")
    assert growth.app.claim(growth.actor, "graduation", "结业").reward_text == "10000000"
    assert balance(growth) == 40000010
    assert len(growth.app.repository.claims("u")) == 7
    status = growth.app.status(growth.actor)
    assert status.optional_used == 2 and status.graduation_state == "applied"
    previous = counts(growth)
    assert growth.app.project(event(growth, "dungeon_clear", "after-graduation")) == 0
    assert counts(growth) == previous


def test_g2_02_physical_minute_mirrors_and_closing_fact_are_separate(growth):
    growth.app.initialize(growth.actor, "open")
    first = event(growth, "out_closing_minute", "physical", 15, True)
    assert growth.app.project(first) == 2
    assert growth.app.project(first) == 0
    assert growth.app.project(event(growth, "xu_out_closing_minute", "physical", 15, True)) == 0
    _, progress = growth.app.repository.player_status("u")
    assert progress == {"cultivate_30": 15, "closing_once": 1}
    growth.app.project(event(growth, "cultivation_minute", "new", 15))
    assert growth.app.repository.player_status("u")[1]["cultivate_30"] == 30
    before = counts(growth)
    growth.app.project(event(growth, "cultivation_minute", "capped", 9999))
    assert counts(growth) == before


def test_plain_minutes_never_claim_a_successful_close(growth):
    growth.app.initialize(growth.actor, "open")
    growth.app.project(event(growth, "out_closing_minute", "minutes", 30))
    assert "closing_once" not in growth.app.repository.player_status("u")[1]


def test_g2_03_read_only_status_and_explicit_idempotent_initialization(growth):
    initial = counts(growth)
    statements = []
    execute = DatabaseUnitOfWork.execute
    def readonly(unit, sql, *args, **kwargs):
        statements.append(sql)
        assert not sql.lstrip().upper().startswith(("INSERT", "UPDATE", "DELETE", "CREATE", "ALTER"))
        return execute(unit, sql, *args, **kwargs)
    with patch.object(DatabaseUnitOfWork, "execute", readonly):
        assert not growth.app.status(growth.actor).initialized
        assert not growth.app.repository.claims("u")
    assert counts(growth) == initial
    growth.app.project(event(growth, "cultivation_minute", "before-open", 30))
    assert counts(growth) == initial
    growth.app.initialize(growth.actor, "open")
    opened = counts(growth)
    assert growth.app.initialize(growth.actor, "another-open") == "open"
    assert counts(growth) == opened and balance(growth) == 10
    assert "closing_once" not in growth.app.repository.player_status("u")[1]


def test_history_commit_watermark_and_late_mirror_never_double_minutes(growth):
    first = publish(growth, "cultivation_minute", "before-open", 15)
    growth.app.initialize(growth.actor, "open")
    assert growth.app.repository.player_status("u")[1]["cultivate_30"] == 15
    assert growth.app.project(first) == 0
    mirror = publish(growth, "out_closing_minute", "before-open", 15, True)
    assert growth.app.project(mirror) == 1
    assert growth.app.repository.player_status("u")[1]["cultivate_30"] == 15
    growth.app.project(publish(growth, "cultivation_minute", "after-open", 15))
    assert growth.app.repository.player_status("u")[1]["cultivate_30"] == 30


def test_corrupt_old_closing_does_not_prove_success_and_legacy_valid_receipt_does(growth):
    with DatabaseUnitOfWork(growth.game, immediate=True) as unit:
        OutboxStore().append(unit, event_id="buff.closing.effects:bad", aggregate_type="player", aggregate_id="u",
                             event_type="buff.closing.effects", payload={"user_id": "other", "operation_id": "bad"})
    growth.app.initialize(growth.actor, "open")
    profile, progress = growth.app.repository.player_status("u")
    assert "closing_once" not in progress
    assert json.loads(profile["history_state_json"])["cultivate_30"] == "source_unavailable"


def test_old_success_outbox_without_source_queue_is_reconstructed(growth):
    with DatabaseUnitOfWork(growth.game, immediate=True) as unit:
        unit.execute("DROP TRIGGER growth_original_sources")
        OutboxStore().append(unit, event_id="buff.closing.effects:old", aggregate_type="player", aggregate_id="u",
                             event_type="buff.closing.effects", payload=dict(user_id="u", operation_id="old", exp_time=30,
                             exp_gain=2, stone_cost=0, occurred_at=growth.clock.now().isoformat()))
    growth.app.initialize(growth.actor, "open")
    _, progress = growth.app.repository.player_status("u")
    assert progress["cultivate_30"] == 30 and progress["closing_once"] == 1


def test_history_counter_bad_values_are_unknown_or_unavailable_not_guessed(growth):
    with DatabaseUnitOfWork(growth.player, immediate=True) as unit:
        unit.execute('INSERT INTO statistics(user_id,"修仙签到","悬赏令结算次数","地图委托完成") VALUES(\'u\',1,\'broken\',2)')
    growth.app.initialize(growth.actor, "open")
    profile, progress = growth.app.repository.player_status("u")
    history = json.loads(profile["history_state_json"])
    assert progress["sign_once"] == progress["map_once"] == 1
    assert history["work_once"] == "source_unavailable" and history["sect_once"] == "history_unknown"


def test_g2_04_two_real_connections_initialize_and_project_without_lost_commit(growth):
    captured, release = Event(), Event()
    original = DatabaseUnitOfWork.query_one
    def pause_snapshot(unit, sql, *args, **kwargs):
        row = original(unit, sql, *args, **kwargs)
        if "COALESCE(MAX(sequence),0)" in sql:
            captured.set()
            assert release.wait(5)
        return row
    with patch.object(DatabaseUnitOfWork, "query_one", pause_snapshot), ThreadPoolExecutor(max_workers=2) as pool:
        opening = pool.submit(growth.app.initialize, growth.actor, "open")
        assert captured.wait(5)
        fresh = publish(growth, "cultivation_minute", "during-open", 5)
        projecting = pool.submit(growth.app.project, fresh)
        release.set()
        assert opening.result(timeout=5) == "open"
        assert projecting.result(timeout=5) == 1
    assert growth.app.repository.player_status("u")[1]["cultivate_30"] == 5
    assert growth.app.recover() == 1
    assert growth.app.repository.player_status("u")[1]["cultivate_30"] == 5


def test_g2_05_two_real_claim_connections_share_two_optional_limit(growth):
    complete_basics(growth)
    for source in ("boss_attack", "map_mission_complete", "sect_task_complete"):
        growth.app.project(event(growth, source, source))
    growth.app.claim(growth.actor, "first-optional", "boss_once")
    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(growth.app.claim, growth.actor, key, key) for key in ("map_once", "sect_once")]
        results = [future.result(timeout=5) for future in futures]
    assert sorted(row.state for row in results) == ["applied", "rejected"]
    assert next(row for row in results if row.state == "rejected").reason == "growth_optional_limit"
    assert growth.app.status(growth.actor).optional_used == 2 and balance(growth) == 30000010


def test_g2_06_basic_goals_claimable_in_any_order_but_optionals_wait_for_basics(growth):
    growth.app.initialize(growth.actor, "open")
    growth.app.project(event(growth, "out_closing_minute", "close", 30, True))
    early = growth.app.claim(growth.actor, "early-close", "closing_once")
    assert early.state == "applied", early
    growth.app.project(event(growth, "boss_attack", "boss"))
    blocked_opt = growth.app.claim(growth.actor, "too-early-opt", "boss_once")
    assert blocked_opt.reason == "growth_prerequisite_missing"
    growth.app.project(event(growth, "sign_in", "sign"))
    growth.app.claim(growth.actor, "sign-basic", "sign_once")
    assert growth.app.claim(growth.actor, "minutes-basic", "cultivate_30").state in ("applied", "rejected")


@pytest.mark.parametrize("target,kind", (("growth_claims", "INSERT"), ("operation_ledger", "UPDATE"), ("economy_log", "INSERT")))
def test_g2_07_large_stone_and_ignored_financial_write_roll_back_together(growth, target, kind):
    growth.app.initialize(growth.actor, "open")
    growth.app.project(event(growth, "sign_in", "sign"))
    with DatabaseUnitOfWork(growth.game, immediate=True) as unit:
        unit.execute("UPDATE user_xiuxian SET stone=xiuxian_int_store(?)", (str(10**30),))
        unit.execute(f"CREATE TRIGGER reject_write BEFORE {kind} ON {target} BEGIN SELECT RAISE(IGNORE); END")
    initial = counts(growth)
    with pytest.raises((DomainError, RuntimeError)):
        growth.app.claim(growth.actor, "claim", "sign_once")
    assert balance(growth) == 10**30 and counts(growth) == initial
    with DatabaseUnitOfWork(growth.game, immediate=True) as unit:
        unit.execute("DROP TRIGGER reject_write")
    assert growth.app.claim(growth.actor, "claim", "sign_once").after_text == str(10**30 + 5000000)
    assert growth.app.claim(growth.actor, "claim", "sign_once").replayed
    assert growth.app.claim(growth.actor, "different-message", "sign_once").replayed
    assert balance(growth) == 10**30 + 5000000


def test_alias_replay_binds_message_before_another_goal_is_requested(growth):
    complete_basics(growth)
    assert growth.app.claim(growth.actor, "alias", "sign_once").replayed
    with pytest.raises(DomainError) as error:
        growth.app.claim(growth.actor, "alias", "cultivate_30")
    assert error.value.code == "operation_conflict"
    assert balance(growth) == 20000010


def test_g2_08_disabled_feature_keeps_receipts_and_separates_avatar(growth):
    complete_basics(growth)
    growth.app.enabled = lambda: False
    assert growth.app.claim(growth.actor, "offline-replay", "sign_once").replayed
    assert growth.app.status(growth.actor).initialized
    result = growth.app.claim(growth.actor, "offline-new", "boss_once")
    assert result.reason == "growth_disabled"
    assert growth.app.project(event(growth, "boss_attack", "offline")) == 0
    with pytest.raises(DomainError) as error:
        growth.app.initialize(DailyActor("test-bot", "avatar"), "avatar-open")
    assert error.value.code == "growth_disabled"
    growth.app.enabled = lambda: True
    growth.app.initialize(DailyActor("test-bot", "avatar"), "avatar-open")
    assert not any(growth.app.repository.player_status("avatar")[1].values())
    assert not growth.app.repository.claims("avatar")


def test_source_failure_stays_queued_and_recovery_is_bounded(growth):
    growth.app.initialize(growth.actor, "open")
    first = publish(growth, "sign_in", "sign")
    with patch.object(growth.app, "project", side_effect=RuntimeError("temporary interruption")):
        assert not growth.app.dispatch(first.event_id)
        assert growth.app.recover() == 1
    with DatabaseUnitOfWork(growth.game, immediate=True) as unit:
        row = unit.query_one("SELECT status FROM growth_source_events")
        assert row["status"] == "pending"
        unit.execute("UPDATE growth_source_events SET retry_at=0")
    growth.app.enabled = lambda: False
    assert growth.app.recover() == 0
    growth.app.enabled = lambda: True
    assert growth.app.recover() == 1
    assert growth.app.repository.player_status("u")[1]["sign_once"] == 1
    for index in range(60):
        publish(growth, "boss_attack", f"boss-{index}")
    assert growth.app.recover() == 50
    assert growth.app.recover() == 10
    with pytest.raises(ValueError):
        growth.app.recover(limit=51)
    publish(growth, "work_complete", "deadline")
    assert growth.app.recover(monotonic=Mock(side_effect=[0, 11])) == 0


def test_source_write_ignore_rolls_back_original_transaction(growth):
    with DatabaseUnitOfWork(growth.game, immediate=True) as unit:
        unit.execute("CREATE TRIGGER source_ignore BEFORE INSERT ON growth_source_events BEGIN SELECT RAISE(IGNORE); END")
    with pytest.raises(DomainError):
        with DatabaseUnitOfWork(growth.game, immediate=True) as unit:
            unit.execute("UPDATE user_xiuxian SET stone=100")
            append_source(unit, operation_id="fail", user_id="u", event_key="boss_attack", amount=1, occurred_at=growth.clock.now())
    assert balance(growth) == 10
    with DatabaseUnitOfWork(growth.game, read_only=True) as unit:
        assert not unit.query_all("SELECT * FROM domain_outbox")


def test_configuration_changes_do_not_change_frozen_failure_plan_or_paid_receipt(growth):
    from nonebot_plugin_xiuxian_2.features.growth.messages import status_message
    growth.app.initialize(growth.actor, "open")
    growth.app.project(event(growth, "sign_in", "sign"))
    with DatabaseUnitOfWork(growth.game, immediate=True) as unit:
        unit.execute("CREATE TRIGGER reject_write BEFORE INSERT ON growth_claims BEGIN SELECT RAISE(IGNORE); END")
    with pytest.raises(DomainError):
        growth.app.claim(growth.actor, "frozen", "sign_once")
    growth.app.step_reward = lambda: 7000
    with DatabaseUnitOfWork(growth.game, immediate=True) as unit:
        unit.execute("DROP TRIGGER reject_write")
    result = growth.app.claim(growth.actor, "frozen", "sign_once")
    assert result.reward_text == "5000000" and balance(growth) == 5000010
    assert growth.app.claim(growth.actor, "replay", "sign_once").reward_text == "5000000"
    reply = status_message(growth.app.status(growth.actor), step_reward=7000, graduation_reward=10000)
    assert "已到账5000" in reply.plain and "未领取预计45000" in reply.plain


def test_backend_source_uses_same_numeric_transaction_and_safe_old_schema(growth):
    from tests.test_db_backend import db_backend
    with db_backend.transaction(growth.game) as connection:
        append_backend_source(connection, operation_id="backend", user_id="u", event_key="xu_out_closing_minute",
                              amount=5, closing_success=True, occurred_at=growth.clock.now())
    growth.app.initialize(growth.actor, "open")
    assert growth.app.repository.player_status("u")[1]["closing_once"] == 1
    with DatabaseUnitOfWork(growth.game, immediate=True) as unit:
        unit.execute("DROP TABLE growth_source_events")
        append_source(unit, operation_id="legacy", user_id="u", event_key="boss_attack", amount=1, occurred_at=growth.clock.now())
    with db_backend.transaction(growth.game) as connection:
        append_backend_source(connection, operation_id="legacy", user_id="u", event_key="boss_attack", amount=1, occurred_at=growth.clock.now())


@pytest.mark.parametrize("source,amount,closing", (("unknown", 1, False), ("sign_in", True, False),
                                                ("cultivation_minute", -1, False), ("out_closing_minute", 1, "yes")))
def test_invalid_source_cannot_create_progress(growth, source, amount, closing):
    with pytest.raises(DomainError):
        event(growth, source, "invalid", amount, closing)


def test_growth_migration_routes_and_reapplying_schema_preserves_receipts(growth):
    from nonebot_plugin_xiuxian_2.plugin import build_migrations, migrations_for_database
    migrations = build_migrations()
    assert "growth.001" in {m.version for m in migrations_for_database(migrations, "player_db")}
    assert "growth.001" not in {m.version for m in migrations_for_database(migrations, "game_db")}
    assert "growth.002" in {m.version for m in migrations_for_database(migrations, "game_db")}
    assert "growth.002" not in {m.version for m in migrations_for_database(migrations, "player_db")}
    complete_basics(growth)
    previous = counts(growth)
    with DatabaseUnitOfWork(growth.game, immediate=True) as unit:
        apply_growth_game(unit)
    with DatabaseUnitOfWork(growth.player, immediate=True) as unit:
        apply_growth_player(unit)
    assert counts(growth) == previous
    assert growth.app.claim(growth.actor, "claim:sign_once", "sign_once").replayed


def test_duplicate_statistics_are_unavailable_not_arbitrarily_selected(growth):
    with DatabaseUnitOfWork(growth.player, immediate=True) as unit:
        unit.execute("DROP TABLE statistics")
        unit.execute('CREATE TABLE statistics(user_id TEXT,"修仙签到" INTEGER,"悬赏令结算次数" INTEGER)')
        unit.execute("INSERT INTO statistics VALUES('u',1,1),('u',0,0)")
    growth.app.initialize(growth.actor, "open")
    profile, progress = growth.app.repository.player_status("u")
    history = json.loads(profile["history_state_json"])
    assert history["sign_once"] == history["work_once"] == "source_unavailable"
    assert "sign_once" not in progress and "work_once" not in progress


@pytest.mark.parametrize("table,kind", (("growth_profiles", "INSERT"), ("growth_progress", "INSERT"),
                                      ("operation_ledger", "INSERT"), ("operation_ledger", "UPDATE")))
def test_initialization_write_rejection_rolls_back_profile_and_receipt(growth, table, kind):
    with DatabaseUnitOfWork(growth.player, immediate=True) as unit:
        unit.execute('INSERT INTO statistics(user_id,"修仙签到") VALUES(\'u\',1)')
        unit.execute(f"CREATE TRIGGER reject_write BEFORE {kind} ON {table} BEGIN SELECT RAISE(IGNORE); END")
    previous = counts(growth)
    with pytest.raises((DomainError, RuntimeError)):
        growth.app.initialize(growth.actor, "open")
    assert counts(growth) == previous and balance(growth) == 10
    with DatabaseUnitOfWork(growth.player, immediate=True) as unit:
        unit.execute("DROP TRIGGER reject_write")
    assert growth.app.initialize(growth.actor, "open") == "open"


@pytest.mark.parametrize("raw,expected", ((2**63 - 1, 2**63 - 1), (2**63, 2**63),
                                         (b"1e30", 10**30), (b"123.0", 123), (123.0, 123)))
def test_exact_legacy_integer_and_scientific_balances_survive_claim(growth, raw, expected):
    growth.app.initialize(growth.actor, "open")
    growth.app.project(event(growth, "sign_in", "sign"))
    with DatabaseUnitOfWork(growth.game, immediate=True) as unit:
        unit.execute("UPDATE user_xiuxian SET stone=xiuxian_int_store(?)" if type(raw) is int else
                     "UPDATE user_xiuxian SET stone=?", (str(raw) if type(raw) is int else raw,))
    result = growth.app.claim(growth.actor, "claim", "sign_once")
    assert result.before_text == str(expected) and result.after_text == str(expected + 5000000)
    assert balance(growth) == expected + 5000000


@pytest.mark.parametrize("raw,reason", ((float(2**53), "stone_precision_lost_real"),
                                       (1.5, "stone_invalid_numeric_value"),
                                       (b"NaN", "stone_invalid_numeric_value"),
                                       (b"Infinity", "stone_invalid_numeric_value"),
                                       (float("inf"), "stone_invalid_numeric_value"),
                                       ("9" * 5000 + "invalid", "stone_invalid_numeric_value")),
                         ids=("unsafe-real", "fractional-real", "nan", "infinity", "infinite-real", "invalid-long-input"))
def test_ambiguous_or_invalid_balances_never_grant_growth_rewards(growth, raw, reason):
    growth.app.initialize(growth.actor, "open")
    growth.app.project(event(growth, "sign_in", "sign"))
    with DatabaseUnitOfWork(growth.game, immediate=True) as unit:
        # No affinity: a historical REAL must remain REAL, not become INTEGER.
        unit.execute("DROP TABLE user_xiuxian")
        unit.execute("CREATE TABLE user_xiuxian(user_id TEXT PRIMARY KEY,stone)")
        unit.execute("INSERT INTO user_xiuxian VALUES('u',?)", (raw,))
    previous = counts(growth)
    with pytest.raises(DomainError) as error:
        growth.app.claim(growth.actor, "claim", "sign_once")
    assert error.value.details["reason"] == reason and counts(growth) == previous
    from nonebot_plugin_xiuxian_2.features.growth.messages import failure
    reply = failure(reason, "actor")
    assert "灵石余额" in reply.plain and reason not in reply.plain


def test_corrupt_claim_cannot_authorize_next_reward_or_fake_successful_replay(growth):
    growth.app.initialize(growth.actor, "open")
    growth.app.project(event(growth, "sign_in", "sign"))
    growth.app.project(event(growth, "cultivation_minute", "training", 30))
    growth.app.claim(growth.actor, "sign-claim", "sign_once")
    with DatabaseUnitOfWork(growth.game, immediate=True) as unit:
        unit.execute("UPDATE growth_claims SET reward_json='{}' WHERE goal_key='sign_once'")
    previous = counts(growth)
    for operation, key in (("replay", "sign_once"), ("next", "cultivate_30")):
        with pytest.raises(DomainError) as error:
            growth.app.claim(growth.actor, operation, key)
        assert error.value.code == "growth_receipt_invalid"
    assert counts(growth) == previous and balance(growth) == 5000010


@pytest.mark.parametrize("damage", ("invalid-json", "missing-result", "wrong-state"))
def test_corrupt_financial_ledger_has_a_specific_failure_not_a_success(growth, damage):
    growth.app.initialize(growth.actor, "open")
    growth.app.project(event(growth, "sign_in", "sign"))
    growth.app.claim(growth.actor, "sign-claim", "sign_once")
    with DatabaseUnitOfWork(growth.game, immediate=True) as unit:
        raw = json.loads(unit.query_one("SELECT result_json FROM operation_ledger WHERE operation_id='sign-claim'")["result_json"])
        if damage == "missing-result":
            raw["data"] = {}
        elif damage == "wrong-state":
            raw["data"]["state"] = "rejected"
        unit.execute("UPDATE operation_ledger SET result_json=? WHERE operation_id='sign-claim'",
                     ("{" if damage == "invalid-json" else json.dumps(raw),))
    previous = counts(growth)
    with pytest.raises(DomainError) as error:
        growth.app.claim(growth.actor, "sign-claim", "sign_once")
    assert error.value.code == "growth_receipt_invalid"
    assert counts(growth) == previous and balance(growth) == 5000010


def test_growth_status_latency_and_indexed_per_user_queries(growth):
    complete_basics(growth)
    measurements = []
    for _ in range(40):
        started = time.perf_counter()
        assert growth.app.status(growth.actor).initialized
        measurements.append((time.perf_counter() - started) * 1000)
    p95 = sorted(measurements)[math.ceil(len(measurements) * .95) - 1]
    assert p95 < 300, f"isolated growth status p95={p95:.2f}ms"
    print(f"growth status: isolated fixture, samples=40, p95={p95:.2f}ms")
    for database, sql in ((growth.player, "SELECT * FROM growth_profiles WHERE user_id=?"),
                          (growth.player, "SELECT goal_key,amount FROM growth_progress WHERE user_id=?"),
                          (growth.game, "SELECT * FROM growth_claims WHERE user_id=? ORDER BY claimed_at,goal_key LIMIT 9")):
        with DatabaseUnitOfWork(database, read_only=True) as unit:
            plan = unit.query_all("EXPLAIN QUERY PLAN " + sql, ("u",))
        assert any("SEARCH" in row["detail"] and "INDEX" in row["detail"] for row in plan)
