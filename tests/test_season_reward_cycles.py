import json
import hashlib
import threading
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

from nonebot_plugin_xiuxian_2.core.errors import DomainError
from nonebot_plugin_xiuxian_2.features.base import season_rank_service as scores
from nonebot_plugin_xiuxian_2.features.base.season_reward_application import SeasonRewardApplication
from nonebot_plugin_xiuxian_2.features.base.season_reward_binding import configure_season_reward_application
from nonebot_plugin_xiuxian_2.features.base.season_reward_domain import RANK_TYPES, local_time, reward
from nonebot_plugin_xiuxian_2.features.base.season_reward_migrations import apply_season_rewards_game, apply_season_rewards_player
from nonebot_plugin_xiuxian_2.features.daily.domain import DailyActor
from nonebot_plugin_xiuxian_2.features.title.migrations import apply_title_schema
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork, OperationLedger, OutboxStore
from nonebot_plugin_xiuxian_2.infrastructure.database.message_store import apply_season_rank_schema
from tests.test_db_backend import db_backend


@pytest.fixture
def season(tmp_path, monkeypatch):
    game, player = tmp_path / "game.db", tmp_path / "player.db"
    with DatabaseUnitOfWork(game, immediate=True) as uow:
        apply_season_rank_schema(uow)
        OperationLedger().ensure_schema(uow)
        OutboxStore().ensure_schema(uow)
        uow.execute("CREATE TABLE season_rank_event_receipts(event_id TEXT PRIMARY KEY,payload_hash TEXT,created_at TEXT)")
        apply_season_rewards_game(uow)
    with DatabaseUnitOfWork(player, immediate=True) as uow:
        apply_title_schema(uow)
        apply_season_rewards_player(uow)
    state = SimpleNamespace(game=game, player=player, actor=DailyActor("test", "u"),
                            now=local_time("2026-11-20T12:00:00"), enabled=True)
    state.app = SeasonRewardApplication(game, player, clock=SimpleNamespace(now=lambda: state.now), enabled=lambda: state.enabled)
    connection = db_backend.connect(game)
    manager = SimpleNamespace(database_path=game, conn=connection, lock=threading.RLock())
    monkeypatch.setattr(scores, "_sql_message", lambda: manager)
    configure_season_reward_application(state.app)
    try:
        yield state
    finally:
        connection.close()
        configure_season_reward_application(None)


def rows(season, table, *, player=False):
    with DatabaseUnitOfWork(season.player if player else season.game, read_only=True) as uow:
        return uow.query_all(f"SELECT * FROM {table}")


def score(season, event, when, *, user="u", name="讨伐", value=1, meta=None):
    kind = {"讨伐": "boss_attack", "试炼": "dungeon_clear", "宗门贡献": "sect_donate"}[name]
    return scores.record_event_season_scores(user, kind, value,
        {"season_scores": {name: {"score": value, "modes": ["monthly"]}}, **(meta or {})},
        idempotency_key=event, now=local_time(when))[0]


def five_days(season, *, user="u", name="讨伐", value=1):
    for day in range(1, 6):
        score(season, f"{user}:{name}:{day}", f"2026-11-{day:02d}", user=user, name=name, value=value)


def seal(season, key="2026-11"):
    season.now = local_time("2026-12-01T00:16:00")
    for _ in range(20):
        cycle = season.app.advance_cycle(key)
        if cycle["state"] == "sealed":
            return cycle
    raise AssertionError(cycle)


@pytest.mark.parametrize("event_id", (None, "stable"))
@pytest.mark.parametrize("initial", (2**53 + 1, 10**30))
def test_both_real_write_paths_keep_exact_large_integers(season, event_id, initial):
    scores.add_season_rank_score(rank_type="讨伐", score=initial, user_id="u", now=season.now,
                                event_id="first" if event_id else None)
    scores.add_season_rank_score(rank_type="讨伐", score=1, user_id="u", now=season.now, event_id=event_id)
    result = rows(season, "season_rank")[0]["score"]
    assert int(result) == initial + 1
    if initial > 2**63 - 1:
        assert isinstance(result, bytes)
    # The old SQL branch demonstrably loses precision on this same fixture.
    with DatabaseUnitOfWork(season.game) as uow:
        old = uow.query_one("SELECT CAST(? AS REAL)+CAST(1 AS REAL) AS value", (str(initial),))
    assert int(old["value"]) != initial + 1


def test_per_board_dates_cap_replays_and_unreliable_sources(season):
    five_days(season)
    score(season, "u:讨伐:1", "2026-11-01")
    for day in range(6, 12):
        score(season, f"extra-{day}", f"2026-11-{day:02d}")
    score(season, "trial-1", "2026-11-01", name="试炼")
    score(season, "trial-2", "2026-11-02", name="试炼")
    score(season, "admin", "2026-11-03", name="试炼", meta={"source": "admin"})
    scores.add_season_rank_score(rank_type="试炼", score=100, user_id="u", event_id="manual", now=season.now)
    proof = rows(season, "season_participation_days")
    assert len([day for day in proof if day["rank_type"] == "讨伐"]) == 5
    assert len([day for day in proof if day["rank_type"] == "试炼"]) == 2
    with pytest.raises(ValueError, match="payload conflict"):
        score(season, "trial-1", "2026-11-04", name="试炼")
    cycle = seal(season)
    snapshots = rows(season, "season_rank_snapshots")
    assert {row["rank_type"]: row["eligible"] for row in snapshots} == {"讨伐": 1, "试炼": 0}
    assert cycle["expire_at"] == cycle["sealed_at"] + 30 * 86400


def test_shanghai_source_month_not_retry_time_and_unkeyed_scores_do_not_prove_days(season):
    result = score(season, "offset", "2026-11-30T20:00:00+00:00")
    assert result["period_key"] == "2026-12"
    assert rows(season, "season_participation_days")[0]["day_key"] == "2026-12-01"
    scores.add_season_rank_score(rank_type="讨伐", score=2, user_id="u", now=local_time("2026-11-04"))
    assert len(rows(season, "season_participation_days")) == 1


def test_pending_outbox_backoff_freeze_late_history_and_new_month(season):
    five_days(season)
    with DatabaseUnitOfWork(season.game) as uow:
        OutboxStore().append(uow, event_id="pending", aggregate_type="user", aggregate_id="u",
                             event_type="game_event.projection", payload={"occurred_at": "2026-11-30T23:59:00+08:00", "event_key": "boss_attack"})
    season.now = local_time("2026-12-01T00:10:00")
    assert season.app.advance_cycle("2026-11")["state"] == "closing"
    season.now = local_time("2026-12-01T00:16:00")
    cycle = season.app.advance_cycle("2026-11")
    assert cycle["failure_reason"] == "season_pending_projections:1"
    assert cycle["next_attempt_at"] == season.now.timestamp() + 60
    score(season, "new-month", "2026-12-01")
    assert any(row["period_key"] == "2026-12" for row in rows(season, "season_participation_days"))
    with DatabaseUnitOfWork(season.game) as uow:
        OutboxStore().mark_sent(uow, "pending")
    assert season.app.advance_cycle("2026-11")["state"] == "closing"
    season.now = local_time("2026-12-01T00:17:00")
    cycle = season.app.advance_cycle("2026-11")
    assert cycle["state"] == "freezing"
    old = [row for row in rows(season, "season_rank") if row["period_key"] == "2026-11"]
    result = score(season, "late", "2026-11-30", value=100)
    assert result["status"] == "recorded_late"
    assert [row for row in rows(season, "season_rank") if row["period_key"] == "2026-11"] == old
    assert score(season, "late", "2026-11-30", value=100)["replayed"]
    for _ in range(4):
        cycle = season.app.advance_cycle("2026-11")
    assert cycle["state"] == "sealed"
    assert rows(season, "season_rank_snapshots")[0]["score_text"] == "5"
    proof = rows(season, "season_participation_days")
    season.app.recover()
    season.app.recover()
    assert rows(season, "season_late_events")[0]["applied_to_history"] == 1
    assert [row["score"] for row in rows(season, "season_rank") if row["period_key"] == "2026-11"] == [105]
    assert rows(season, "season_participation_days") == proof
    assert rows(season, "season_rank_snapshots")[0]["score_text"] == "5"


def test_missing_or_invalid_source_time_is_not_silently_closed(season):
    five_days(season)
    with DatabaseUnitOfWork(season.game) as uow:
        OutboxStore().append(uow, event_id="unknown", aggregate_type="user", aggregate_id="u",
                             event_type="game_event.projection", payload={"event_key": "boss_attack"})
    season.now = local_time("2026-12-01T02:00:00")
    cycle = season.app.advance_cycle("2026-11")
    assert cycle["state"] == "closing" and cycle["failure_reason"] == "season_pending_projections:1"


def test_401_rows_cross_batch_tie_and_interrupted_cursor_resume(season):
    five_days(season)
    with DatabaseUnitOfWork(season.game) as uow:
        uow.execute("DELETE FROM season_rank")
        values = []
        for index in range(1, 402):
            value = 1000 - (200 if index == 201 else index)
            values.append(("season_rank:monthly:2026-11:讨伐", "monthly", "2026-11", "讨伐", f"{index:04}", 0, value, "{}", "now"))
        uow.executemany("INSERT INTO season_rank VALUES(?,?,?,?,?,?,?,?,?)", values)
    season.now = local_time("2026-12-01T00:16:00")
    frozen = season.app.advance_cycle("2026-11")
    first = season.app.advance_cycle("2026-11", 9999)
    assert len(rows(season, "season_rank_snapshots")) == 200
    with DatabaseUnitOfWork(season.game) as uow:
        uow.execute("CREATE TRIGGER reject_second BEFORE INSERT ON season_rank_snapshots WHEN NEW.user_id='0201' "
                    "BEGIN SELECT RAISE(ABORT,'isolated page failure'); END")
    with pytest.raises(Exception, match="isolated page failure"):
        season.app.advance_cycle("2026-11")
    assert len(rows(season, "season_rank_snapshots")) == 200
    assert rows(season, "season_reward_cycles")[0]["cursor_json"] == first["cursor_json"]
    with DatabaseUnitOfWork(season.game) as uow:
        uow.execute("DROP TRIGGER reject_second")
    cycle = seal(season)
    assert cycle["snapshot_id"] == frozen["snapshot_id"]
    ranks = {row["user_id"]: row["rank"] for row in rows(season, "season_rank_snapshots")}
    assert (ranks["0200"], ranks["0201"], ranks["0202"]) == (200, 200, 202)
    assert len(ranks) == 401


def test_top_one_ten_ties_unqualified_rank_and_empty_boards(season):
    for index in range(1, 14):
        user = str(index)
        if index not in {3, 4}:
            five_days(season, user=user, value=100 if index in {1, 2} else 90 if index in {10, 11, 12} else 101 - index)
        else:
            score(season, f"unqualified-{index}", "2026-11-01", user=user, value=5 * (101 - index))
    seal(season)
    snapshots = {row["user_id"]: row for row in rows(season, "season_rank_snapshots")}
    assert snapshots["1"]["rank"] == snapshots["2"]["rank"] == 1
    assert snapshots["1"]["reward_key"] == snapshots["2"]["reward_key"] == reward("讨伐", 1)
    assert snapshots["10"]["rank"] == snapshots["11"]["rank"] == snapshots["12"]["rank"] == 10
    assert snapshots["10"]["reward_key"] == snapshots["12"]["reward_key"] == reward("讨伐", 10)
    assert snapshots["5"]["rank"] == 5 and snapshots["3"]["eligible"] == 0
    assert season.app.snapshot(season.actor, "2026-11", "试炼")["entries"] == []


def test_unsafe_real_does_not_get_guessed_or_awarded(season):
    five_days(season)
    with DatabaseUnitOfWork(season.game) as uow:
        uow.execute("UPDATE season_rank SET score=?", (float(10**30),))
    with pytest.raises(DomainError) as failure:
        score(season, "new", "2026-11-06")
    assert failure.value.details["reason"] == "season_score_precision_lost_real"
    assert len(rows(season, "season_rank_event_receipts")) == 5
    season.now = local_time("2026-12-01T00:16:00")
    frozen = season.app.advance_cycle("2026-11")
    with pytest.raises(DomainError):
        season.app.advance_cycle("2026-11")
    assert rows(season, "season_reward_cycles")[0]["state"] == "freezing"
    assert rows(season, "season_reward_cycles")[0]["snapshot_id"] == frozen["snapshot_id"]
    assert not rows(season, "season_rank_snapshots")


def test_original_boards_sect_subjects_and_legacy_receipts_are_not_reinterpreted(season):
    for name in ("交易活跃", "战力", "讨伐"):
        for mode in ("weekly", "quarterly"):
            scores.add_season_rank_score(rank_type=name, score=10**30, user_id="u", mode=mode, now=season.now)
    assert not rows(season, "season_reward_cycles")
    five_days(season)
    seal(season)
    result = scores.add_season_rank_score(rank_type="宗门贡献", score=1, sect_id=1, now=local_time("2026-11-01"))
    assert result["status"] == "recorded" and not rows(season, "season_late_events")
    assert not [row for row in rows(season, "season_rank_snapshots") if row["rank_type"] == "宗门贡献"]


def test_disabled_and_changed_settings_preserve_open_and_frozen_rules(season):
    five_days(season)
    season.app.rule_settings = lambda: {"version": "monthly_titles_v1", "min_days": 1, "grace_seconds": 0, "claim_seconds": 86400}
    season.enabled = False
    cycle = seal(season)
    assert json.loads(cycle["rules_json"])["min_days"] == 5
    assert cycle["expire_at"] - cycle["sealed_at"] == 30 * 86400
    assert season.app.advance_cycle("2026-12")["state"] == "disabled"
    assert season.app.status(season.actor)["entries"][0]["claim_state"] == "claimable"


def test_qualification_write_failure_rolls_back_score_and_source_receipt(season):
    with DatabaseUnitOfWork(season.game) as uow:
        uow.execute("CREATE TRIGGER ignore_proof BEFORE INSERT ON season_participation_days BEGIN SELECT RAISE(IGNORE); END")
    with pytest.raises(RuntimeError, match="proof was not saved"):
        score(season, "proof-write", "2026-11-01")
    assert not rows(season, "season_rank")
    assert not rows(season, "season_rank_event_receipts")
    assert not rows(season, "season_reward_cycles")


def test_historical_receipt_replay_does_not_invent_participation(season):
    five_days(season, user="other")
    entry = {"rank_key": "season_rank:monthly:2026-11:讨伐", "rank_type": "讨伐", "score": 1, "user_id": "u", "sect_id": 0}
    digest = hashlib.sha256(json.dumps(entry, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    with DatabaseUnitOfWork(season.game) as uow:
        uow.execute("INSERT INTO season_rank_event_receipts VALUES(?,?,?)", ("historical:" + entry["rank_key"], digest, "legacy"))
    assert score(season, "historical", "2026-11-01")["replayed"]
    assert not [row for row in rows(season, "season_participation_days") if row["user_id"] == "u"]


def test_real_outbox_projection_uses_all_original_reward_event_types(season, monkeypatch):
    from nonebot_plugin_xiuxian_2.compatibility.game_event_effects import LegacyGameEventEffects
    from nonebot_plugin_xiuxian_2.infrastructure.observability import economy_log
    from nonebot_plugin_xiuxian_2.features.world_events import game_events

    effects = LegacyGameEventEffects(season.game, season.player)
    monkeypatch.setattr(game_events, "_record_task_progress", lambda *args: [])
    monkeypatch.setattr(game_events, "_record_sect_weekly_progress", lambda *args: [])
    monkeypatch.setattr(economy_log, "safe_log_economy_change", lambda **kwargs: 1)
    for kind in ("boss_attack", "world_event_attack", "dungeon_clear", "sect_task_complete", "sect_donate"):
        for day in range(1, 6):
            record = {"event_id": f"{kind}:{day}", "event_type": "game_event.projection",
                      "payload": {"user_id": "u", "event_key": kind, "amount": 1,
                                  "occurred_at": f"2026-11-{day:02d}T12:00:00+08:00",
                                  "meta": {"skip_statistics": True, "check_titles": False}}}
            effects.on_outbox_event(record)
            effects.on_outbox_event(record)
    assert len(rows(season, "season_participation_days")) == 15
    assert len(rows(season, "season_rank_event_receipts")) == 75
    values = {(row["mode"], row["rank_type"]): int(row["score"]) for row in rows(season, "season_rank")}
    assert {name: values["monthly", name] for name in RANK_TYPES} == {"讨伐": 10, "试炼": 5, "宗门贡献": 10}
    for name in RANK_TYPES:
        for mode in ("weekly", "quarterly"):
            assert sum(int(row["score"]) for row in rows(season, "season_rank")
                       if row["mode"] == mode and row["rank_type"] == name) == values["monthly", name]


@pytest.mark.parametrize("source_time", ("2026-11-30T20:00:00Z", "2026-12-01T04:00:00+08:00"))
def test_new_month_pending_projection_does_not_block_old_month(season, source_time):
    five_days(season)
    with DatabaseUnitOfWork(season.game) as uow:
        OutboxStore().append(uow, event_id="new-pending", aggregate_type="user", aggregate_id="u",
                             event_type="game_event.projection", payload={"occurred_at": source_time, "event_key": "boss_attack"})
    cycle = seal(season)
    assert cycle["state"] == "sealed"


def test_naive_fractional_month_end_and_malformed_outbox_are_not_misclassified(season):
    five_days(season)
    with DatabaseUnitOfWork(season.game) as uow:
        OutboxStore().append(uow, event_id="fractional", aggregate_type="user", aggregate_id="u",
                             event_type="game_event.projection", payload={"occurred_at": "2026-11-30T23:59:59.123456", "event_key": "boss_attack"})
    season.now = local_time("2026-12-01T00:16:00")
    assert season.app.advance_cycle("2026-11")["failure_reason"] == "season_pending_projections:1"
    with DatabaseUnitOfWork(season.game) as uow:
        uow.execute("UPDATE domain_outbox SET payload_json='{invalid'")
    season.now = local_time("2026-12-01T00:17:00")
    assert season.app.advance_cycle("2026-11")["failure_reason"] == "season_pending_projections:1"


def test_batch_query_uses_bounded_score_index_range(season):
    five_days(season)
    score(season, "other", "2026-11-01", user="other")
    season.now = local_time("2026-12-01T00:16:00")
    cycle = season.app.advance_cycle("2026-11")
    with DatabaseUnitOfWork(season.game) as uow:
        queries = []
        uow.connection.set_trace_callback(queries.append)
        season.app.repository.copy_batch(uow, cycle, 1)
        cycle = season.app.repository.cycle(uow, "2026-11")
        season.app.repository.copy_batch(uow, cycle, 1)
        uow.connection.set_trace_callback(None)
        sql = next(sql for sql in reversed(queries) if sql.startswith("SELECT r.user_id,r.score"))
        plan = uow.query_all("EXPLAIN QUERY PLAN " + sql)
    assert any("season_reward_source_order" in row["detail"] and "<expr><?" in row["detail"] for row in plan), plan
    assert not any("TEMP B-TREE" in row["detail"] for row in plan), plan
