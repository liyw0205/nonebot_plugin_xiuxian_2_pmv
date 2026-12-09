import json
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from nonebot_plugin_xiuxian_2.features.void_realm.challenge_domain import (
    BUSINESS_ZONE, build_definition, day_window, namespace_for,
)
from nonebot_plugin_xiuxian_2.features.void_realm.challenge_migration import apply_challenge_schema
from nonebot_plugin_xiuxian_2.features.void_realm.challenge_repository import ChallengeRepository
from nonebot_plugin_xiuxian_2.features.void_realm.challenge_application import DailyChallengeApplication
from nonebot_plugin_xiuxian_2.features.void_realm.application import VoidRealmApplication
from nonebot_plugin_xiuxian_2.features.void_realm.commands import VoidRealmCommands
from nonebot_plugin_xiuxian_2.features.void_realm.pvp import VoidRealmPvpApplication
from nonebot_plugin_xiuxian_2.features.void_realm.content import CONTENT_VERSION
from nonebot_plugin_xiuxian_2.features.void_realm.interaction_migration import apply_interaction_schema
from nonebot_plugin_xiuxian_2.features.void_realm.migrations import apply_schema
from nonebot_plugin_xiuxian_2.features.void_realm.randomness import RandomStreams
from nonebot_plugin_xiuxian_2.features.void_realm.repository import VoidRealmRepository
from nonebot_plugin_xiuxian_2.features.void_realm.run import Run, new_run, transition
from nonebot_plugin_xiuxian_2.features.void_realm.schemas import Rejection
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork
from tests.void_realm_play import choose, play


NOW = int(datetime(2026, 12, 9, 12, tzinfo=BUSINESS_ZONE).timestamp())


@pytest.fixture
def challenge_store(tmp_path):
    database = tmp_path / "game.db"
    with DatabaseUnitOfWork(database, immediate=True) as unit:
        apply_schema(unit)
        apply_interaction_schema(unit)
        apply_challenge_schema(unit)
    return ChallengeRepository(VoidRealmRepository(database))


def test_g3_01_two_real_connections_publish_one_definition_across_content_upgrade(challenge_store):
    candidates = [build_definition("onebot:bot:", NOW, "seed-old", content_version="vr_3"),
                  build_definition("onebot:bot:", NOW, "seed-new", content_version=CONTENT_VERSION)]
    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(challenge_store.publish, candidates))
    assert results[0] == results[1] and results[0] in candidates
    assert challenge_store.get("onebot:bot:", "2026-12-09") == results[0]
    with challenge_store.runs._uow() as unit:
        assert unit.query_one("SELECT COUNT(*) AS n FROM void_realm_challenges")["n"] == 1
        assert unit.query_one("SELECT COUNT(*) AS n FROM void_realm_runs")["n"] == 0


def test_definition_write_ignore_never_reports_published_or_consumes_entry(challenge_store):
    candidate = build_definition("onebot:bot:", NOW, "seed")
    with challenge_store.runs._uow(True) as unit:
        unit.execute("CREATE TRIGGER reject_definition BEFORE INSERT ON void_realm_challenges BEGIN SELECT RAISE(IGNORE); END")
    with pytest.raises(Rejection) as error:
        challenge_store.publish(candidate)
    assert error.value.reason == "challenge_definition_write_rejected"
    assert challenge_store.get(candidate.namespace, candidate.day_key) is None
    with challenge_store.runs._uow() as unit:
        assert not unit.query_all("SELECT * FROM void_realm_challenge_entries")


def frozen_run(definition, run_id="left", owner="onebot:bot:1", name="甲"):
    return new_run(run_id, owner, definition.seed, name, content_version=definition.content_version,
                   challenge_id=definition.challenge_id, challenge_day=definition.day_key,
                   frozen_initial=definition.initial())[0]


def semantic(run, name):
    def normalize(value):
        if isinstance(value, list):
            return [normalize(item) for item in value]
        if not isinstance(value, dict):
            return value.replace(name, "旅人") if isinstance(value, str) else value
        result = {}
        for key, item in value.items():
            if key == "owner":
                result[key] = "owner"
            elif key in ("id", "run_id") and isinstance(item, str) and (item == run.id or item.startswith(run.id + "/")):
                result[key] = "run" + item[len(run.id):]
            else:
                result[key] = normalize(item)
        return result
    return normalize(run.to_dict())


@pytest.mark.parametrize("route", ("A", "B", "C"))
def test_g3_02_actual_transitions_have_same_damage_and_rewards_with_unique_instances(route):
    definition = build_definition("onebot:bot:", NOW, "daily-fair-seed")
    left = frozen_run(definition)
    right = frozen_run(definition, "right", "onebot:bot:2", "乙")
    assert left.actor.equipment[0]["id"] != right.actor.equipment[0]["id"]
    assert left.map == right.map and left.rng.to_dict() == right.rng.to_dict()
    combats = rewards = 0
    for _ in range(900):
        assert semantic(left, "甲") == semantic(right, "乙")
        if left.phase == "terminal":
            break
        combats += left.phase == "battle"
        rewards += left.phase == "reward"
        command, args = choose(left, route)
        right_command, right_args = choose(right, route)
        assert command == right_command
        left, _ = transition(left, command, args)
        right, _ = transition(right, right_command, right_args)
        # Round trip every action models a new process loading persisted cursors.
        right = Run.from_dict(json.loads(json.dumps(right.to_dict())))
    else:
        pytest.fail("deterministic journey exceeded bounded action budget")
    assert combats and rewards
    assert left.summary["score"] == right.summary["score"]


def test_frozen_initial_uses_persisted_maps_and_never_calls_new_random_draws():
    definition = build_definition("onebot:bot:", NOW, "seed")
    with patch.object(RandomStreams, "below", side_effect=AssertionError("frozen initial must not reroll")):
        run = frozen_run(definition)
    assert run.map == json.loads(definition.initial_json)["map"]
    assert run.rng.scope == definition.challenge_id


def test_definition_tampering_is_rejected_and_old_content_remains_loadable(challenge_store):
    definition = challenge_store.publish(build_definition("onebot:bot:", NOW, "seed", content_version="vr_3"))
    assert frozen_run(definition).content_version == "vr_3"
    with challenge_store.runs._uow(True) as unit:
        unit.execute("UPDATE void_realm_challenges SET seed='changed'")
    with pytest.raises(Rejection) as error:
        challenge_store.get(definition.namespace, definition.day_key)
    assert error.value.reason == "challenge_definition_corrupt"


def test_legacy_roam_uses_original_rng_bytes_and_missing_mode_defaults():
    from hashlib import sha256
    rng = RandomStreams("legacy")
    actual = rng.below("old-key", 100)
    expected = int.from_bytes(sha256(b"legacy|7:old-key|0|0").digest(), "big") % 100
    assert actual == expected and "scope" not in rng.to_dict()
    run, _ = new_run("legacy-run", "owner", "seed", content_version="vr_2")
    raw = run.to_dict()
    for field in ("mode", "challenge_id", "challenge_day", "challenge_version"):
        raw.pop(field)
    restored = Run.from_dict(raw)
    assert restored.mode == "roam" and not restored.challenge_id and not restored.rng.scope
    assert transition(restored, "route", {"route": "A"})[0].mode == "roam"


def test_daily_window_and_namespace_have_exact_shanghai_boundaries():
    day, start, close, deadline = day_window(NOW)
    assert day == "2026-12-09" and close - start == 86400 and deadline - close == 7200
    assert datetime.fromtimestamp(deadline, BUSINESS_ZONE).hour == 2
    assert namespace_for("qq:bot:player") == "qq:bot:"
    assert namespace_for("qq:bot:other") == "qq:bot:"
    assert build_definition("qq:other:", NOW, "seed").challenge_id != build_definition("qq:bot:", NOW, "seed").challenge_id
    with pytest.raises(Rejection):
        namespace_for("unscoped")


def test_challenge_migration_only_routes_to_game_database():
    from nonebot_plugin_xiuxian_2.plugin import build_migrations, migrations_for_database
    from nonebot_plugin_xiuxian_2.features.void_realm.challenge_migration import MIGRATION
    assert MIGRATION in migrations_for_database(build_migrations(), "game_db")
    for key in ("player_db", "trade_db", "impart_db", "message_db"):
        assert MIGRATION not in migrations_for_database(build_migrations(), key)


@pytest.fixture
def daily(challenge_store):
    now, enabled, grace = [NOW], [True], [120]
    pve = VoidRealmApplication(challenge_store.runs, clock=lambda: now[0], seed_factory=lambda: "daily-0")
    app = DailyChallengeApplication(pve, enabled=lambda: enabled[0], grace_minutes=lambda: grace[0])
    commands = VoidRealmCommands(pve, VoidRealmPvpApplication(pve.repository, clock=pve.clock), daily=app)
    return SimpleNamespace(store=challenge_store, pve=pve, app=app, commands=commands,
                           now=now, enabled=enabled, grace=grace, owner="onebot:bot:1")


def act(context, operation, command, args=None):
    run, version = context.pve.current(context.owner)
    return context.pve.execute(context.owner, operation, command, args, run_id=run.id, version=version,
                               content_version=run.content_version)


def finish_context(context):
    run, _ = context.pve.current(context.owner)
    counter = [0]
    def execute(current, command, args):
        counter[0] += 1
        act(context, "move-" + current.id + "-" + str(counter[0]), command, args)
        return context.pve.repository.get_run(context.owner, current.id)[0]
    return play(run.rng.seed, "A", execute=execute, initial=run)[0]


def terminal_boundary(context):
    # Keep the genuine pre-terminal engine state; only persistence is fast-forwarded.
    run, version = context.pve.current(context.owner)
    for _ in range(900):
        command, args = choose(run, "A")
        updated, _ = transition(run, command, args)
        if updated.phase == "terminal":
            with context.pve.repository._uow(True) as unit:
                context.pve.repository._save(unit, run, version, context.now[0])
            return command, args, updated
        run = updated
    pytest.fail("journey exceeded bounded action budget")


def test_g3_03_every_read_view_and_ten_maps_are_read_only(daily):
    daily.app.start(daily.owner, "start", "normal")
    with daily.pve.repository._uow() as unit:
        before = list(unit.connection.iterdump())
    for text in ["路线图"] * 10 + ["每日", "每日榜", "每日榜 困难", "每日记录", "周挑战", "帮助 每日"]:
        assert daily.commands.handle(daily.owner, "read", text).lines
    with daily.pve.repository._uow() as unit:
        assert list(unit.connection.iterdump()) == before
    state = daily.app.status("onebot:bot:2")
    assert state["entry"] is None and state["result"] is None


def test_status_does_not_publish_or_create_entry_and_default_disabled(daily):
    daily.enabled[0] = False
    state = daily.app.status(daily.owner)
    assert not state["enabled"] and state["identity"] is None and state["entry"] is None
    with daily.pve.repository._uow() as unit:
        assert not unit.query_all("SELECT * FROM void_realm_challenges")
    with pytest.raises(Rejection) as error:
        daily.app.start(daily.owner, "closed", "normal")
    assert error.value.reason == "challenge_disabled"


def test_g3_04_two_real_connections_start_once_and_replay_original_message(daily):
    def start(operation):
        try:
            return daily.app.start(daily.owner, operation, "normal")
        except Rejection as exc:
            return exc.reason
    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(start, ("left", "right")))
    success = next(value for value in results if isinstance(value, dict))
    assert results.count("challenge_daily_chance_used") == 1
    replay = daily.app.start(daily.owner, "left" if isinstance(results[0], dict) else "right", "normal")
    assert replay["replayed"] and replay["run_id"] == success["run_id"]
    with daily.pve.repository._uow() as unit:
        assert unit.query_one("SELECT COUNT(*) AS n FROM void_realm_runs")["n"] == 1
        assert unit.query_one("SELECT COUNT(*) AS n FROM void_realm_challenge_entries")["n"] == 1


@pytest.mark.parametrize("table,reason", (("void_realm_challenge_entries", "challenge_entry_write_rejected"),
                                        ("void_realm_runs", "run_save_rejected"),
                                        ("void_realm_operations", "operation_receipt_rejected")))
def test_start_write_ignore_rolls_back_run_entry_catalog_and_receipt(daily, table, reason):
    with daily.pve.repository._uow(True) as unit:
        unit.execute(f"CREATE TRIGGER reject_start BEFORE INSERT ON {table} BEGIN SELECT RAISE(IGNORE); END")
    with pytest.raises(Rejection) as error:
        daily.app.start(daily.owner, "start", "normal")
    assert error.value.reason == reason
    for name in ("void_realm_runs", "void_realm_challenge_entries", "void_realm_catalog", "void_realm_operations"):
        with daily.pve.repository._uow() as unit:
            assert not unit.query_all("SELECT * FROM " + name)
    with daily.pve.repository._uow(True) as unit:
        unit.execute("DROP TRIGGER reject_start")
    assert daily.app.start(daily.owner, "start", "normal")["mode"] == "daily"


def test_existing_roam_is_preserved_and_hard_lock_does_not_use_chance(daily):
    ordinary = daily.pve.execute(daily.owner, "roam", "start")
    before = daily.pve.current(daily.owner)
    with pytest.raises(Rejection) as error:
        daily.app.start(daily.owner, "daily", "normal")
    assert error.value.reason == "active_run_exists" and daily.pve.current(daily.owner) == before
    act(daily, "end", "end", {"confirmed": True})
    with pytest.raises(Rejection) as error:
        daily.app.start(daily.owner, "locked", "hard")
    assert error.value.reason == "challenge_hard_locked"
    assert daily.app.status(daily.owner)["entry"] is None
    assert daily.pve.repository.get_run(daily.owner, ordinary["run_id"])[0].summary["result"] == "abandoned"


@pytest.mark.parametrize("terminal", ("end", "defeat"))
def test_g3_05_abandon_and_defeat_consume_chance_without_reopening(daily, terminal):
    daily.app.start(daily.owner, "start", "normal")
    if terminal == "end":
        result = act(daily, "end", "end", {"confirmed": True})
    else:
        # A real deterministic defeat, without modifying damage or summary.
        run, version = daily.pve.current(daily.owner)
        definition = build_definition("onebot:bot:", NOW, "daily-3")
        with daily.pve.repository._uow(True) as unit:
            unit.execute("DELETE FROM void_realm_challenges")
        daily.store.publish(definition)
        run = frozen_run(definition, run.id, daily.owner)
        with daily.pve.repository._uow(True) as unit:
            daily.pve.repository._save(unit, run, version, NOW)
        command, args, expected = terminal_boundary(daily)
        assert expected.summary["result"] == "loss"
        result = act(daily, "final", command, args)
    assert result["summary"]["result"] in ("abandoned", "loss")
    with pytest.raises(Rejection) as error:
        daily.app.start(daily.owner, "again", "normal")
    assert error.value.reason == "challenge_daily_chance_used"
    assert daily.app.status(daily.owner)["result"]["result"] == result["summary"]["result"]


def test_genuine_full_journey_persists_daily_summary_board_and_normal_qualification(daily):
    daily.app.start(daily.owner, "start", "normal")
    completed = finish_context(daily)
    assert completed.summary["result"] == "clear" and completed.summary["counts"]["resolved"] == 30
    status = daily.app.status(daily.owner)
    assert status["hard_unlocked"] and status["result"]["full_clear"] == 1
    assert daily.app.ranking(daily.owner)["mine"]["rank"] == 1
    dimensions = {key: completed.summary[key] for key in ("content_version", "rules_version", "map_profile", "difficulty", "identity", "risk_stages")}
    assert daily.pve.repository.leaderboard(dimensions, namespace="onebot:bot:") == []
    assert daily.app.history(daily.owner)["rows"][0]["run_id"] == completed.id
    assert len(daily.app.weekly(daily.owner)["clear_days"]) == 1
    assert not daily.app.ranking(daily.owner, "hard")["top"]


@pytest.mark.parametrize("stage,reason", (("result", "challenge_result_write_rejected"),
                                        ("entry", "challenge_entry_write_rejected"),
                                        ("title", "catalog_unlock_rejected"),
                                        ("receipt", "operation_receipt_rejected"),
                                        ("late", "challenge_projection_changed")))
def test_g3_08_terminal_faults_rollback_all_and_original_message_recovers(daily, stage, reason):
    daily.app.start(daily.owner, "start", "normal")
    command, args, expected = terminal_boundary(daily)
    assert expected.summary["result"] == "clear"
    before = daily.pve.current(daily.owner)
    sql = {
        "result": "BEFORE INSERT ON void_realm_challenge_results BEGIN SELECT RAISE(IGNORE); END",
        "entry": "BEFORE UPDATE ON void_realm_challenge_entries BEGIN SELECT RAISE(IGNORE); END",
        "title": "BEFORE INSERT ON void_realm_catalog WHEN NEW.kind='title' BEGIN SELECT RAISE(IGNORE); END",
        "receipt": "BEFORE INSERT ON void_realm_operations BEGIN SELECT RAISE(IGNORE); END",
        "late": "AFTER INSERT ON void_realm_operations BEGIN UPDATE void_realm_challenge_results SET score=0; END",
    }
    with daily.pve.repository._uow(True) as unit:
        unit.execute("CREATE TRIGGER failure " + sql[stage])
    with pytest.raises(Rejection) as error:
        act(daily, "final", command, args)
    assert error.value.reason == reason
    assert daily.pve.current(daily.owner) == before
    assert daily.app.status(daily.owner)["result"] is None
    assert daily.pve.repository.receipt(daily.owner, "final") is None
    with daily.pve.repository._uow(True) as unit:
        unit.execute("DROP TRIGGER failure")
    result = act(daily, "final", command, args)
    replay = daily.pve.execute(daily.owner, "final", command, args, run_id=before[0].id, version=before[1], content_version=before[0].content_version)
    assert replay["replayed"] and replay["summary"] == result["summary"]
    assert daily.app.status(daily.owner)["result"]["score"] == expected.summary["score"]
    with daily.pve.repository._uow() as unit:
        assert unit.query_one("SELECT COUNT(*) AS n FROM void_realm_challenge_results")["n"] == 1


def test_deadline_is_frozen_and_closing_entrance_does_not_stop_existing_actions(daily):
    daily.app.start(daily.owner, "start", "normal")
    entry = daily.app.status(daily.owner)["entry"]
    daily.grace[0] = 0
    daily.enabled[0] = False
    daily.now[0] = entry["finish_deadline"] - 1
    assert act(daily, "route", "route", {"route": "A"})["status"] == "success"
    before = daily.pve.current(daily.owner)[0]
    daily.now[0] = entry["finish_deadline"]
    result = act(daily, "old-action", "enter")
    assert result["summary"]["result"] == "expired" and result["summary"]["score"] is None
    expired = daily.pve.repository.get_run(daily.owner, before.id)[0]
    assert expired.rng.to_dict() == before.rng.to_dict()
    with daily.pve.repository._uow() as unit:
        assert daily.store.result(unit, daily.owner, before.id)["eligible_score"] == 0
    assert daily.app.expire_due() == []


def test_crossing_deadline_during_save_rolls_back_action_then_expires_once(daily):
    daily.app.start(daily.owner, "start", "normal")
    deadline = daily.app.status(daily.owner)["finish_deadline"]
    daily.now[0] = deadline - 1
    before = daily.pve.current(daily.owner)
    save = daily.pve.repository._save
    def delayed_save(*args, **kwargs):
        result = save(*args, **kwargs)
        daily.now[0] = deadline
        return result
    with patch.object(daily.pve.repository, "_save", side_effect=delayed_save):
        with pytest.raises(Rejection) as error:
            act(daily, "crossing", "route", {"route": "A"})
    assert error.value.reason == "challenge_deadline_reached"
    assert daily.pve.current(daily.owner) == before and daily.pve.repository.receipt(daily.owner, "crossing") is None
    assert len(daily.app.expire_due()) == 1 and daily.app.expire_due() == []


def test_g3_07_rank_ties_beyond_top20_partition_and_seven_day_history(daily):
    values = dict(run_id="r", owner="u", namespace="onebot:bot:", day_key="2026-12-09", challenge_id="c",
                  difficulty="normal", score=100, full_clear=0, eligible_score=1, resolved_nodes=1,
                  result="loss", content_version=CONTENT_VERSION, rules_version="vr_rules_1", map_profile="m",
                  challenge_version="daily_v1", finished_at=NOW)
    with daily.pve.repository._uow(True) as unit:
        for i in range(24):
            owner = f"onebot:bot:{i:03d}"
            daily.store._insert(unit, "void_realm_challenge_results", {**values, "owner": owner, "run_id": owner, "score": 200 if i == 0 else 100}, "challenge_result_write_rejected", owner)
        for mode, namespace, eligible, score in (("hard", "onebot:bot:", 1, 999), ("normal", "qq:bot:", 1, 999), ("normal", "onebot:bot:", 0, 999)):
            owner = namespace + str(score) + mode + str(eligible)
            daily.store._insert(unit, "void_realm_challenge_results", {**values, "owner": owner, "run_id": owner, "difficulty": mode, "namespace": namespace, "eligible_score": eligible, "score": score}, "challenge_result_write_rejected", owner)
        for i in range(8):
            row = {**values, "owner": daily.owner, "run_id": "history-" + str(i), "day_key": f"2026-12-{9 - i:02d}"}
            daily.store._insert(unit, "void_realm_challenge_results", row, "challenge_result_write_rejected", daily.owner)
    board = daily.app.ranking("onebot:bot:023")
    assert len(board["top"]) == 20 and board["top"][0]["rank"] == 1
    assert all(row["rank"] == 2 for row in board["top"][1:])
    assert board["mine"] == {"rank": 2, "score": 100}
    assert len(daily.app.ranking(daily.owner, "hard")["top"]) == 1
    assert daily.app.history(daily.owner)["has_next"]
    assert len(daily.app.history(daily.owner, 2)["rows"]) == 2


def test_daily_buttons_keep_qualification_token_but_normal_menus_stay_natural(daily):
    from nonebot_plugin_xiuxian_2.adapters.nonebot.void_realm import render
    screen = daily.commands.handle(daily.owner, "menu", "每日")
    markdown, plain, rows = render(screen, command_start={""})
    target = rows[0][0][1]
    assert target.startswith("虚空幻境 每日开始 普通 @")
    assert "seed" not in markdown and "daily-0" not in plain
    assert " @" not in plain
    daily.commands.handle(daily.owner, "start", target.removeprefix("虚空幻境 "))
    assert daily.app.status(daily.owner)["entry"]["status"] == "active"
    assert "未重复执行" in daily.commands.handle(daily.owner, "start", target.removeprefix("虚空幻境 ")).lines[0]
    assert "开始 @" not in str(daily.commands.menu(daily.owner).buttons)


@pytest.mark.parametrize("text,reason", (("每日开始", "parameters_invalid"), ("每日开始 困难", "challenge_hard_locked"),
                                        ("每日开始 噩梦", "difficulty_invalid"), ("每日榜 噩梦", "difficulty_invalid"),
                                        ("每日记录 0", "challenge_page_invalid"), ("每日记录 10001", "challenge_page_invalid"),
                                        ("每日记录 -1", "challenge_page_invalid"), ("周挑战 1", "parameters_invalid")))
def test_daily_command_parameters_have_specific_reason_and_no_entry(daily, text, reason):
    with pytest.raises(Rejection) as error:
        daily.commands.handle(daily.owner, "invalid", text)
    assert error.value.reason == reason
    assert daily.app.status(daily.owner)["entry"] is None


def publish_clear_fixture(context, difficulty="normal"):
    # Pick a reproducible fixture before publication; a published day never rerolls.
    for index in range(24):
        candidate = build_definition("onebot:bot:", context.now[0], "daily-" + str(index))
        initial = new_run("probe", context.owner, candidate.seed, difficulty=difficulty,
                          content_version=candidate.content_version, challenge_id=candidate.challenge_id,
                          challenge_day=candidate.day_key, frozen_initial=candidate.initial())[0]
        terminal = play(candidate.seed, "A", initial=initial)[0]
        if terminal.summary["result"] == "clear":
            return context.store.publish(candidate)
    pytest.fail("no clear fixture in bounded deterministic sample")


def test_week_three_five_and_hard_titles_unlock_in_terminal_transaction_once(daily):
    expected = {9: "vr_title_week_three", 11: "vr_title_week_five", 12: "vr_title_daily"}
    for day in (7, 8, 9, 10, 11, 12):
        daily.now[0] = int(datetime(2026, 12, day, 12, tzinfo=BUSINESS_ZONE).timestamp())
        difficulty = "hard" if day == 12 else "normal"
        publish_clear_fixture(daily, difficulty)
        started = daily.app.start(daily.owner, "day-" + str(day), difficulty)
        command, args, terminal = terminal_boundary(daily)
        assert terminal.summary["result"] == "clear"
        result = act(daily, "finish-" + str(day), command, args)
        if day in expected:
            assert expected[day] in result["summary"]["challenge_titles_unlocked"]
        else:
            assert result["summary"]["challenge_titles_unlocked"] == []
        assert daily.app.history(daily.owner)["rows"][0]["run_id"] == started["run_id"]
    week = daily.app.weekly(daily.owner)
    assert len(week["clear_days"]) == 6
    assert week["titles"] == set(expected.values())
    with daily.pve.repository._uow() as unit:
        assert unit.query_one("SELECT COUNT(*) AS n FROM void_realm_catalog WHERE kind='title' AND definition IN ('vr_title_daily','vr_title_week_three','vr_title_week_five')")["n"] == 3
        assert not unit.query_one("SELECT 1 FROM sqlite_master WHERE name='user_xiuxian'")


def test_g3_06_sunday_clear_during_monday_grace_keeps_previous_week(daily):
    daily.now[0] = int(datetime(2026, 12, 13, 23, 59, tzinfo=BUSINESS_ZONE).timestamp())
    definition = publish_clear_fixture(daily)
    daily.app.start(daily.owner, "sunday", "normal")
    command, args, terminal = terminal_boundary(daily)
    assert terminal.summary["result"] == "clear"
    daily.now[0] = definition.finish_deadline - 1
    result = act(daily, "monday-grace", command, args)
    assert result["summary"]["challenge_day"] == "2026-12-13"
    assert daily.app.weekly(daily.owner)["clear_days"] == []
    history = daily.app.history(daily.owner)["rows"][0]
    assert history["day_key"] == "2026-12-13" and history["full_clear"] == 1
    assert daily.app.ranking(daily.owner)["mine"] is None


def test_terminal_action_and_expiry_worker_compete_for_one_result(daily):
    started = daily.app.start(daily.owner, "start", "normal")
    command, args, _ = terminal_boundary(daily)
    run, version = daily.pve.current(daily.owner)
    daily.now[0] = daily.app.status(daily.owner)["finish_deadline"]
    def final():
        try:
            return daily.pve.execute(daily.owner, "final", command, args, run_id=run.id,
                                     version=version, content_version=run.content_version)
        except Rejection as error:
            assert error.reason in ("active_run_missing", "stale_state")
            return error.reason
    with ThreadPoolExecutor(max_workers=2) as pool:
        one, two = pool.submit(final), pool.submit(daily.app.expire_due)
        one.result(), two.result()
    with daily.pve.repository._uow() as unit:
        rows = unit.query_all("SELECT * FROM void_realm_challenge_results")
        assert len(rows) == 1 and rows[0]["result"] == "expired" and rows[0]["eligible_score"] == 0
        assert rows[0]["run_id"] == started["run_id"]
    assert daily.app.expire_due() == []


def test_expiration_batch_never_exceeds50_and_queries_use_daily_indexes(daily):
    for index in range(51):
        daily.app.start(f"onebot:bot:{index}", "start", "normal")
    deadline = daily.app.status(daily.owner)["finish_deadline"]
    daily.now[0], daily.enabled[0] = deadline, False
    assert len(daily.app.expire_due(max_items=1000)) == 50
    assert len(daily.app.expire_due()) == 1 and daily.app.expire_due() == []
    with daily.pve.repository._uow() as unit:
        ranking = unit.query_all("EXPLAIN QUERY PLAN SELECT owner,score FROM void_realm_challenge_results WHERE namespace=? AND day_key=? AND difficulty=? AND eligible_score=1 ORDER BY score DESC,owner LIMIT 20", ("onebot:bot:", "2026-12-09", "normal"))
        expiry = unit.query_all("EXPLAIN QUERY PLAN SELECT run_id FROM void_realm_challenge_entries WHERE status='active' AND finish_deadline<=? ORDER BY finish_deadline,run_id LIMIT 50", (deadline,))
    assert "void_daily_ranking" in str([dict(row) for row in ranking])
    assert "void_daily_expiration" in str([dict(row) for row in expiry])


def test_start_midnight_and_old_daily_button_cannot_spend_next_day_chance(daily):
    state = daily.commands.handle(daily.owner, "menu", "每日")
    button = state.buttons[0][1].removeprefix("虚空幻境 ")
    daily.now[0] = day_window(NOW)[2]
    with pytest.raises(Rejection) as error:
        daily.commands.handle(daily.owner, "old", button)
    assert error.value.reason in ("button_expired", "challenge_menu_expired")
    assert daily.app.status(daily.owner)["entry"] is None
    assert daily.app.start(daily.owner, "new", "normal")["day_key"] == "2026-12-10"


def test_migration_twice_preserves_legacy_save_and_checksums(tmp_path):
    from nonebot_plugin_xiuxian_2.infrastructure.database import MigrationRunner
    from nonebot_plugin_xiuxian_2.features.void_realm.migrations import MIGRATION as BASE
    from nonebot_plugin_xiuxian_2.features.void_realm.challenge_migration import MIGRATION
    database = tmp_path / "legacy.db"
    runner = MigrationRunner((BASE, MIGRATION))
    raw = new_run("old", "onebot:bot:1", "seed", content_version="vr_2")[0].to_dict()
    for key in ("mode", "challenge_id", "challenge_day", "challenge_version"):
        raw.pop(key)
    with DatabaseUnitOfWork(database, immediate=True) as unit:
        assert MigrationRunner((BASE,)).apply(unit) == [BASE.version]
        unit.execute("INSERT INTO void_realm_runs VALUES(?,?,?,?,?,?)", ("old", "onebot:bot:1", 1, json.dumps(raw), NOW, NOW))
    with DatabaseUnitOfWork(database, immediate=True) as unit:
        assert runner.apply(unit) == [MIGRATION.version]
        assert runner.apply(unit) == []
        runner.validate_applied(unit)
        assert json.loads(unit.query_one("SELECT state_json FROM void_realm_runs")["state_json"]) == raw
        assert unit.query_one("SELECT checksum FROM schema_migrations WHERE version=?", (MIGRATION.version,))["checksum"] == MIGRATION.checksum


@pytest.mark.parametrize("value", (-1, 1441, True, 1.5, "1e3", "9" * 100))
def test_grace_configuration_is_exact_and_bounded(value):
    from nonebot_plugin_xiuxian_2.features.void_realm.challenge_domain import finish_grace_minutes
    with pytest.raises(ValueError):
        finish_grace_minutes(value)


def test_grace_configuration_and_panel_persist_through_runtime_store(tmp_path):
    from nonebot_plugin_xiuxian_2.bootstrap import build_runtime_context
    from nonebot_plugin_xiuxian_2.features.plugin_config.application import PluginConfigApplication
    from nonebot_plugin_xiuxian_2.paths import configure_paths, get_paths
    previous = get_paths().data
    try:
        context = build_runtime_context(data_dir=tmp_path / "data", legacy_startup=False)
        panel = PluginConfigApplication(config_factory=SimpleNamespace, runtime_context=context)
        assert "void_daily_enabled" in panel.runtime_fields
        assert panel.save_values({"void_daily_enabled": True, "void_daily_finish_grace_minutes": 90})[0]
        assert context.settings.get("void_daily_enabled") is True and context.settings.get("void_daily_finish_grace_minutes") == 90
        assert not panel.save_values({"void_daily_finish_grace_minutes": 1441})[0]
        assert context.settings.get("void_daily_finish_grace_minutes") == 90
    finally:
        configure_paths(previous)


@pytest.mark.parametrize("transport", ("onebot", "qq_full", "qq_at"))
def test_real_matcher_daily_menus_actions_delivery_failure_and_replay(daily, transport):
    import asyncio
    import nonebot
    from unittest.mock import AsyncMock
    from nonebot_plugin_xiuxian_2.adapters.nonebot.void_realm import register_void_realm_matchers, dispatch
    nonebot.init()
    driver = nonebot.get_driver()
    if transport == "onebot":
        from nonebot.adapters.onebot.v11 import Adapter, Bot, GroupMessageEvent, Message
        bot = Bot(Adapter(driver), "bot")
        daily.owner = "onebot:bot:10001"
        def event(text, ident):
            return GroupMessageEvent(time=1000, self_id=100, post_type="message", message_type="group", sub_type="normal",
                                     group_id=1, user_id=10001, message_id=ident, message=text, raw_message=text,
                                     font=0, sender={"user_id": 10001, "nickname": "玩家"})
    else:
        from nonebot.adapters.qq import Adapter, Bot, GroupMessageCreateEvent, GroupAtMessageCreateEvent, Message
        from nonebot.adapters.qq.config import BotInfo
        from nonebot.adapters.qq.models import User
        adapter = Adapter.__new__(Adapter)
        adapter.driver = driver
        bot = Bot(adapter, "fixture-qq", BotInfo(id="fixture-qq", token="fixture", secret="fixture"))
        bot._self_info = User(id="fixture-qq", bot=True)
        daily.owner = "qq:fixture-qq:user"
        kind = GroupMessageCreateEvent if transport == "qq_full" else GroupAtMessageCreateEvent
        def event(text, ident):
            return kind(id=str(ident), content=text, author={"id": "user", "member_openid": "user"}, group_id="group", group_openid="group")
    holder = {"context": SimpleNamespace(services={"void_realm": daily.commands})}
    matcher = register_void_realm_matchers(SimpleNamespace(), holder)[0]
    delivery = SimpleNamespace(reply_enhanced=AsyncMock(), reply=AsyncMock())
    async def journey():
        async def send(text, ident):
            with patch("nonebot_plugin_xiuxian_2.infrastructure.messaging.delivery.delivery_service", delivery):
                await matcher().run(bot, event(text, ident), {"_prefix": {"command_arg": Message(text)}})
        with patch("nonebot_plugin_xiuxian_2.adapters.nonebot.void_realm.deliver_route_map", AsyncMock(return_value=True)):
            await send("每日", 1)
            payload = delivery.reply_enhanced.await_args.kwargs
            assert "每日挑战" in payload["markdown"] and "每日榜" in payload["fallback_text"]
            start = payload["keyboard_rows"][0][0][1].split("虚空幻境 ", 1)[1]
            delivery.reply_enhanced.side_effect = RuntimeError("network unavailable after commit")
            with pytest.raises(RuntimeError):
                await dispatch(holder, bot, event(start, 2), start, delivery)
            first = daily.pve.current(daily.owner)
            assert first is not None and daily.app.status(daily.owner)["entry"]["run_id"] == first[0].id
            delivery.reply_enhanced.side_effect = None
            await send(start, 2)
            assert daily.pve.current(daily.owner) == first
            assert "未重复执行" in delivery.reply_enhanced.await_args.kwargs["fallback_text"]
            await send("选线 A", 3)
            await send("结束", 4)
            await send("结束 确认", 5)
            assert daily.app.status(daily.owner)["result"]["result"] == "abandoned"
            await send("每日榜", 6)
            assert "暂无入榜成绩" in delivery.reply_enhanced.await_args.kwargs["fallback_text"]
            await send("每日开始 普通", 7)
            assert "机会已使用" in delivery.reply_enhanced.await_args.kwargs["fallback_text"]
    asyncio.run(journey())


def test_same_start_replays_after_closing_and_other_difficulty_conflicts(daily):
    original = daily.app.start(daily.owner, "start", "normal")
    daily.enabled[0] = False
    assert daily.app.start(daily.owner, "start", "normal")["run_id"] == original["run_id"]
    with pytest.raises(Rejection) as error:
        daily.app.start(daily.owner, "start", "hard")
    assert error.value.reason == "operation_conflict"


def test_midnight_during_start_save_rolls_back_chance_and_run(daily):
    close = day_window(NOW)[2]
    daily.now[0] = close - 1
    save = daily.pve.repository._save
    def delayed(*args, **kwargs):
        result = save(*args, **kwargs)
        daily.now[0] = close
        return result
    with patch.object(daily.pve.repository, "_save", side_effect=delayed):
        with pytest.raises(Rejection) as error:
            daily.app.start(daily.owner, "crossing", "normal")
    assert error.value.reason == "challenge_start_closed"
    assert daily.pve.current(daily.owner) is None
    with daily.pve.repository._uow() as unit:
        assert not unit.query_all("SELECT * FROM void_realm_challenge_entries")
        assert not unit.query_all("SELECT * FROM void_realm_operations")


def test_late_entry_trigger_cannot_report_successful_start(daily):
    with daily.pve.repository._uow(True) as unit:
        unit.execute("CREATE TRIGGER corrupt AFTER INSERT ON void_realm_operations BEGIN UPDATE void_realm_challenge_entries SET difficulty='hard'; END")
    with pytest.raises(Rejection) as error:
        daily.app.start(daily.owner, "start", "normal")
    assert error.value.reason == "challenge_projection_changed"
    assert daily.pve.current(daily.owner) is None and daily.app.status(daily.owner)["entry"] is None


def test_frozen_old_content_is_used_after_runtime_restart(daily):
    definition = daily.store.publish(build_definition("onebot:bot:", NOW, "old", content_version="vr_3"))
    started = daily.app.start(daily.owner, "start", "normal")
    run, _ = daily.pve.current(daily.owner)
    assert run.content_version == "vr_3" and run.map == definition.initial()["map"]
    daily.pve = VoidRealmApplication(VoidRealmRepository(daily.pve.repository.database), clock=lambda: daily.now[0])
    act(daily, "route", "route", {"route": "A"})
    ended = act(daily, "end", "end", {"confirmed": True})
    assert ended["summary"]["content_version"] == "vr_3"
    with daily.pve.repository._uow() as unit:
        assert daily.store.result(unit, daily.owner, started["run_id"])["content_version"] == "vr_3"


def test_missing_terminal_result_is_a_corruption_not_a_normal_status(daily):
    daily.app.start(daily.owner, "start", "normal")
    result = act(daily, "end", "end", {"confirmed": True})
    with daily.pve.repository._uow(True) as unit:
        unit.execute("DELETE FROM void_realm_challenge_results")
    with pytest.raises(Rejection) as error:
        daily.app.status(daily.owner)
    assert error.value.reason == "challenge_entry_corrupt" and error.value.subject == result["run_id"]


def test_terminal_mode_conflict_cannot_relabel_a_daily_save_as_roam(daily):
    daily.app.start(daily.owner, "start", "normal")
    result = act(daily, "end", "end", {"confirmed": True})
    raw = daily.pve.repository.get_run(daily.owner, result["run_id"])[0].to_dict()
    raw["mode"] = "roam"
    with pytest.raises(Rejection) as error:
        Run.from_dict(raw)
    assert error.value.reason == "saved_version_conflict" and error.value.subject == "mode"


def test_small_fixture_read_status_latency_and_bounded_peak_memory(daily):
    import resource
    from time import perf_counter
    daily.app.start(daily.owner, "start", "normal")
    samples = []
    for _ in range(20):
        start = perf_counter()
        daily.app.status(daily.owner)
        samples.append((perf_counter() - start) * 1000)
    ordered = sorted(samples)
    peak_mib = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024
    print(f"daily status small-fixture p50={ordered[10]:.2f}ms p95={ordered[18]:.2f}ms process_peak={peak_mib:.2f}MiB")
    assert ordered[18] < 300 and peak_mib < 768


def test_two_real_owners_same_complete_journey_survives_name_speed_and_restart(daily):
    left_owner, right_owner = daily.owner, "onebot:bot:2"
    left_id = daily.app.start(left_owner, "start-left", "normal", display_name="甲")["run_id"]
    right_id = daily.app.start(right_owner, "start-right", "normal", display_name="乙")["run_id"]
    assert left_id != right_id
    for step in range(900):
        left, lv = daily.pve.repository.get_run(left_owner, left_id)
        right, rv = daily.pve.repository.get_run(right_owner, right_id)
        assert semantic(left, "甲") == semantic(right, "乙")
        if left.phase == "terminal":
            break
        left_action, left_args = choose(left, "A")
        right_action, right_args = choose(right, "A")
        assert left_action == right_action
        daily.pve.execute(left_owner, f"move-{step}", left_action, left_args, run_id=left_id, version=lv)
        daily.now[0] += 7
        restarted = VoidRealmApplication(VoidRealmRepository(daily.pve.repository.database), clock=lambda: daily.now[0])
        restarted.execute(right_owner, f"new-message-{step}", right_action, right_args, run_id=right_id, version=rv,
                          display_name="新昵称")
    else:
        pytest.fail("daily journey exceeded bounded action budget")
    assert left.summary["result"] == right.summary["result"] == "clear"
    assert left.summary["counts"]["resolved"] == 30 and left.summary["score"] == right.summary["score"]
    board = daily.app.ranking(left_owner)
    assert [row["rank"] for row in board["top"]] == [1, 1]


def test_daily_entry_and_menu_remain_specific_after_moving_into_roam(daily):
    daily.app.start(daily.owner, "start", "normal")
    act(daily, "end", "end", {"confirmed": True})
    daily.pve.execute(daily.owner, "roam", "start")
    screen = daily.commands.handle(daily.owner, "menu", "每日")
    assert "主动结束" in "\n".join(screen.lines)
    assert screen.buttons == [("继续本局", "虚空幻境 局面")]


def test_daily_terminal_reply_has_no_dead_route_map_action(daily):
    daily.app.start(daily.owner, "start", "normal")
    command, args, _ = terminal_boundary(daily)
    result = act(daily, "final", command, args)
    screen = daily.commands._result_screen(daily.owner, result)
    assert "虚空幻境 路线图" not in dict(screen.buttons).values()
    assert "三轮通关" in "\n".join(screen.lines)
