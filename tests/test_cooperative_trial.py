import asyncio
import json
from concurrent.futures import ThreadPoolExecutor
from contextlib import nullcontext
from copy import deepcopy
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

import pytest

from nonebot_plugin_xiuxian_2.core.errors import DomainError, OperationConflictError
from nonebot_plugin_xiuxian_2.features.daily.domain import DailyActor, encode
from nonebot_plugin_xiuxian_2.features.dungeon.cooperative_application import CooperativeTrialApplication
from nonebot_plugin_xiuxian_2.features.dungeon.cooperative_binding import configure_cooperative_application
from nonebot_plugin_xiuxian_2.features.dungeon.cooperative_domain import decision, stage_plan
from nonebot_plugin_xiuxian_2.features.dungeon.cooperative_messages import status_message
from nonebot_plugin_xiuxian_2.features.dungeon.cooperative_migrations import apply_cooperative_trials
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork
from tests.test_daily_bootstrap import runtime


def player(uid, power=1000):
    return {"属性": {"user_id": uid, "nickname": "同名道友", "max_hp": power, "current_hp": power,
                    "max_mp": power, "current_mp": power, "attack": power // 5, "exp": power,
                    "critical_rate": 0, "critical_damage": 1.5, "crit_resist": 0, "crit_damage_reduction": 0,
                    "boss_damage_bonus": 0, "damage_reduction": 0, "armor_penetration": 0,
                    "accuracy": 100, "dodge": 0, "speed": 10, "start_skills": [], "set_bonus_effects": []},
            "本命法宝": None, "宠物": None, "其他": {}}


def won(plan):
    return {"plan_hash": plan["plan_hash"], "winner": 0,
            "states": {uid: {"hp": row["属性"]["current_hp"] - 20, "mp": row["属性"]["current_mp"] - 10} for uid, row in plan["players"].items()},
            "report": ["双方交战", "本关获胜"]}


def monster(power=1000):
    attributes = deepcopy(player("0", power)["属性"])
    attributes.update(nickname="守关者", attack=power // 20, max_hp=power // 2, current_hp=power // 2, monster_type="minion")
    return {"name": "守关者", "jj": "感气境", "总血量": power // 2, "气血": power // 2, "真元": power,
            "攻击": power // 20, "skills": [], "monster_type": "minion", "battle_data": {"属性": attributes, "技能": {}, "增益": []}}


@pytest.fixture
def trial(tmp_path):
    database = tmp_path / "game.db"
    with DatabaseUnitOfWork(database) as uow:
        apply_cooperative_trials(uow)
        uow.execute("CREATE TABLE user_xiuxian(user_id TEXT PRIMARY KEY,stone INTEGER,hp INTEGER,mp INTEGER,exp INTEGER)")
        for uid in ("a", "b", "c", "d", "e"):
            uow.execute("INSERT INTO user_xiuxian VALUES(?,100000,123,234,1000)", (uid,))
    team = {"user_id": "team", "leader": "a", "members": ["a", "b", "c"], "max_members": 4, "version": 0, "group_id": "group"}
    source = SimpleNamespace(lock=nullcontext, team=lambda uid: team,
                             profiles=lambda uow, group: {uid: {"user_name": uid} for uid in group["members"]},
                             freeze=lambda uow, group, seed: {"players": {uid: player(uid) for uid in group["members"]},
                                                               "enemies": [monster() for _ in range(3)]})
    fixture = SimpleNamespace(database=database, team=team, source=source, now=datetime(2026, 12, 9, 4, tzinfo=timezone.utc),
                              enabled=True, calls=0, settings={})
    fixture.actor = lambda uid="a": DailyActor("test:bot", uid)
    fixture.app = CooperativeTrialApplication(database, source, won, clock=SimpleNamespace(now=lambda: fixture.now),
                                              enabled=lambda: fixture.enabled, settings=lambda: fixture.settings)
    def act(action, uid="a", **options):
        fixture.calls += 1
        return fixture.app.mutate(fixture.actor(uid), "group:group", f"op:{fixture.calls}", action, **options)
    fixture.act = act
    return fixture


def view(fixture):
    return fixture.app.status(fixture.actor(), "group:group")


def rows(fixture, table):
    with DatabaseUnitOfWork(fixture.database, read_only=True) as uow:
        return uow.query_all(f"SELECT * FROM {table}")


def prepared(fixture, roles=None):
    value = fixture.act("prepare")
    for uid, role in zip(fixture.team["members"], roles or ("破阵", "护持", "辅灵", "破阵")):
        fixture.act("role", uid, value=role)
        fixture.act("ready", uid)
    return value["trial_id"]


def entered(fixture, roles=None):
    trial_id = prepared(fixture, roles)
    fixture.act("enter")
    return trial_id


def next_stage(fixture, choice=None):
    current = view(fixture)
    for member in current["members"]:
        if member["status"] != "withdrawn" and member["state"]["hp"] > 0:
            fixture.act("vote", member["user_id"], value=choice or {1: "稳守", 2: "绕行", 3: "持久"}[current["stage"]])
    fixture.app.advance(current["trial_id"])


@pytest.mark.parametrize("count", (2, 3, 4))
def test_complete_three_stage_journey_exact_money_replay_and_main_state_isolation(trial, count):
    from nonebot_plugin_xiuxian_2.features.dungeon.cooperative_battle import fight

    trial.team["members"] = list("abcd")[:count]
    trial.app.battle = fight
    original = rows(trial, "user_xiuxian")
    with DatabaseUnitOfWork(trial.database) as uow:
        uow.execute("UPDATE user_xiuxian SET stone=xiuxian_int_store(?) WHERE user_id='a'", (10**30,))
    trial_id = entered(trial)
    assert len(rows(trial, "cooperative_daily_entries")) == count
    for _ in range(3):
        next_stage(trial)
    assert view(trial)["status"] == "settling"
    calls = Mock(side_effect=won)
    trial.app.battle = calls
    trial.app.advance(trial_id)
    assert not calls.called
    assert view(trial)["status"] == "cleared"
    assert not trial.app.advance(trial_id)
    assets = rows(trial, "user_xiuxian")
    assert int(assets[0]["stone"]) == 10**30 + 2990000
    assert all(row["stone"] == 3090000 for row in assets[1:count])
    assert [{key: row[key] for key in ("hp", "mp", "exp")} for row in assets] == [{key: row[key] for key in ("hp", "mp", "exp")} for row in original]
    assert len(rows(trial, "cooperative_stage_results")) == 3
    assert len(rows(trial, "cooperative_settlements")) == 1
    assert not any(row["active"] for row in rows(trial, "cooperative_members"))
    assert trial.app.report(trial.actor(), "private")["stage"] == 3
    assert "已到账" in status_message(view(trial), "a").plain


@pytest.mark.parametrize("count", (1, 5))
def test_illegal_member_counts_rejected_without_side_effects(trial, count):
    trial.team["members"] = list("abcde")[:count]
    with pytest.raises(DomainError, match="2至4"):
        trial.act("prepare")
    assert not rows(trial, "cooperative_trials")


def test_leader_roles_ready_team_change_and_disabled_are_specific(trial):
    with pytest.raises(DomainError) as error:
        trial.act("prepare", "b")
    assert error.value.code == "not_leader"
    trial.act("prepare")
    for action, code, value in (("ready", "role_required", ""), ("role", "role_invalid", "输出"), ("enter", "not_ready", "")):
        with pytest.raises(DomainError) as error:
            trial.act(action, value=value)
        assert error.value.code == code
    for uid in trial.team["members"]:
        trial.act("role", uid, value="护持")
        trial.act("ready", uid)
    with pytest.raises(DomainError) as error:
        trial.act("enter")
    assert error.value.code == "breaker_required"
    with pytest.raises(DomainError) as error:
        trial.act("role", value="破阵")
    assert error.value.code == "already_ready"
    trial.act("unready")
    trial.act("role", value="破阵")
    trial.act("ready")
    trial.enabled = False
    with pytest.raises(DomainError) as error:
        trial.act("enter")
    assert error.value.code == "disabled"
    trial.enabled = True
    trial.team["version"] = 1
    with pytest.raises(DomainError) as error:
        trial.act("enter")
    assert error.value.code == "team_changed"
    assert not rows(trial, "cooperative_daily_entries")


@pytest.mark.parametrize("failure", ("insufficient", "ignore", "abort"))
def test_second_member_entry_failure_rolls_back_entire_team_and_receipt(trial, failure):
    prepared(trial)
    with DatabaseUnitOfWork(trial.database) as uow:
        if failure == "insufficient":
            uow.execute("UPDATE user_xiuxian SET stone=0 WHERE user_id='b'")
        else:
            rejection = "IGNORE" if failure == "ignore" else "ABORT, 'fixture rejection'"
            uow.execute(
                "CREATE TRIGGER reject_money BEFORE UPDATE OF stone ON user_xiuxian "
                f"WHEN OLD.user_id='b' BEGIN SELECT RAISE({rejection}); END"
            )
    before = rows(trial, "user_xiuxian")
    with pytest.raises(Exception):
        trial.act("enter")
    assert rows(trial, "user_xiuxian") == before
    assert not rows(trial, "cooperative_daily_entries")
    assert view(trial)["status"] == "ready"
    if failure != "insufficient":
        with DatabaseUnitOfWork(trial.database) as uow:
            uow.execute("DROP TRIGGER reject_money")
        trial.act("enter")
        assert len(rows(trial, "cooperative_daily_entries")) == 3


def test_parallel_duplicate_enter_and_identity_checked_before_replay(trial):
    prepared(trial)
    def enter(_):
        return trial.app.mutate(trial.actor(), "group:group", "same-message", "enter")
    with ThreadPoolExecutor(max_workers=2) as pool:
        result = list(pool.map(enter, range(2)))
    assert sorted(value["replayed"] for value in result) == [False, True]
    assert len(rows(trial, "cooperative_daily_entries")) == 3
    with pytest.raises(OperationConflictError):
        trial.app.mutate(trial.actor("b"), "group:group", "same-message", "enter")
    with pytest.raises(OperationConflictError):
        trial.app.mutate(trial.actor(), "group:other", "same-message", "enter")


def test_membership_uniqueness_expiry_day_boundary_and_no_refund(trial):
    trial.now = datetime(2026, 12, 9, 15, 59, tzinfo=timezone.utc)
    trial_id = prepared(trial)
    trial.team["user_id"] = "other"
    with pytest.raises(DomainError) as error:
        trial.act("prepare")
    assert error.value.code == "active_trial"
    trial.team["user_id"] = "team"
    trial.now += timedelta(minutes=2)
    trial.act("enter")
    assert {r["day_key"] for r in rows(trial, "cooperative_daily_entries")} == {"2026-12-10"}
    for uid in list("abc"):
        trial.act("withdraw", uid)
    assert view(trial)["status"] == "aborted"
    assert all(row["stone"] == 90000 for row in rows(trial, "user_xiuxian")[:3])
    prepared(trial)
    with pytest.raises(DomainError) as error:
        trial.act("enter")
    assert error.value.code == "daily_used"
    trial.now += timedelta(minutes=11)
    assert trial.app.recover()["processed"] == 1
    assert view(trial)["status"] == "aborted"
    assert not any(m["active"] for m in rows(trial, "cooperative_members"))


def test_votes_change_tie_host_default_and_dead_member_not_counted(trial):
    entered(trial)
    trial.act("vote", value="猛攻")
    trial.act("vote", value="稳守")
    trial.act("vote", "b", value="猛攻")
    trial.act("vote", "c", value="猛攻")
    assert view(trial)["status"] == "battling"
    assert rows(trial, "cooperative_stage_results")[0]["decision"] == "猛攻"
    with pytest.raises(DomainError):
        trial.act("vote", value="稳守")
    trial.app.advance(view(trial)["trial_id"])
    trial.act("vote", value="击破")
    trial.act("vote", "b", value="绕行")
    trial.now += timedelta(minutes=6)
    trial.app.recover()
    assert rows(trial, "cooperative_stage_results")[1]["decision"] == "击破"
    living = deepcopy(view(trial)["members"])
    living[2]["state"]["hp"] = 0
    assert decision(3, living, {"a": "速决", "b": "持久", "c": "持久"}, "a") == "速决"
    assert decision(3, living, {"a": "速决", "b": "持久"}, "c") == "持久"


def test_partial_death_host_withdrawal_and_frozen_reward_members(trial):
    trial_id = entered(trial)
    def kill_then_withdraw(plan):
        trial.act("withdraw", "a")
        assert view(trial)["members"][0]["pending_withdrawal"] == 1
        result = won(plan)
        result["states"]["c"]["hp"] = 0
        return result
    trial.app.battle = kill_then_withdraw
    next_stage(trial)
    current = view(trial)
    assert current["host_user_id"] == "b"
    assert current["members"][0]["status"] == "withdrawn"
    assert current["members"][2]["state"]["hp"] == 0
    with pytest.raises(DomainError) as error:
        trial.act("vote", "c", value="绕行")
    assert error.value.code == "inactive_member"
    trial.app.battle = won
    for _ in range(2):
        next_stage(trial)
    with pytest.raises(DomainError) as error:
        trial.act("withdraw", "b")
    assert error.value.code == "settling_fixed"
    trial.app.advance(trial_id)
    settlement = json.loads(rows(trial, "cooperative_settlements")[0]["reward_plan_json"])
    assert settlement == {"b": 3000000, "c": 3000000}
    assert rows(trial, "user_xiuxian")[0]["stone"] == 90000
    assert rows(trial, "user_xiuxian")[2]["stone"] == 3090000


def test_second_reward_write_failure_keeps_settling_and_retries_only_money(trial):
    trial_id = entered(trial)
    for _ in range(3):
        next_stage(trial)
    trial.app.battle = Mock(side_effect=AssertionError("must not replay battle"))
    with DatabaseUnitOfWork(trial.database) as uow:
        uow.execute("CREATE TRIGGER reject_reward BEFORE UPDATE OF stone ON user_xiuxian WHEN OLD.user_id='b' BEGIN SELECT RAISE(IGNORE); END")
    before = rows(trial, "user_xiuxian")
    with pytest.raises(DomainError) as error:
        trial.app.advance(trial_id)
    assert error.value.code == "stone_write_rejected" and error.value.details["subject"] == "b"
    assert rows(trial, "user_xiuxian") == before
    assert view(trial)["status"] == "settling"
    assert rows(trial, "cooperative_settlements")[0]["status"] == "prepared"
    with DatabaseUnitOfWork(trial.database) as uow:
        uow.execute("DROP TRIGGER reject_reward")
    trial.enabled = False
    assert trial.app.recover()["processed"] == 1
    assert view(trial)["status"] == "cleared"
    assert not trial.app.battle.called


@pytest.mark.parametrize("reward", (0, 60000, 9000000))
def test_custom_and_legacy_rewards_remain_frozen_for_the_whole_run(trial, reward):
    trial.settings["cooperative_clear_stone"] = reward
    trial_id = prepared(trial)
    trial.settings["cooperative_clear_stone"] = 3000000
    trial.act("enter")
    assert view(trial)["snapshot"]["rules"]["reward"] == reward
    for _ in range(3):
        next_stage(trial)
    trial.app.advance(trial_id)
    assert view(trial)["status"] == "cleared"
    assert all(row["stone"] == 90000 + reward for row in rows(trial, "user_xiuxian")[:3])
    settlement = rows(trial, "cooperative_settlements")[0]
    assert json.loads(settlement["reward_plan_json"]) == {uid: reward for uid in "abc"}


@pytest.mark.parametrize("state", ("preparing", "ready", "voting", "battling", "settling", "cleared", "failed", "aborted"))
def test_cultivation_copy_and_new_commands_cover_every_state(trial, commands, state):
    from nonebot_plugin_xiuxian_2.adapters.nonebot.markdown import build_md_command_link
    from nonebot_plugin_xiuxian_2.adapters.nonebot.text_replies import render_text_reply
    from nonebot_plugin_xiuxian_2.features.dungeon.cooperative_messages import help_message, report_message, withdrawal_message

    entered(trial)
    current = view(trial)
    current["status"] = state
    if state in ("preparing", "ready"):
        current["stage"] = 0
        current["members"][0]["ready"] = 0
    if state == "cleared":
        current["settlement"] = {"result_json": encode({"rewards": {"a": 3000000}})}
    value = status_message(current, "a")
    assert "【仙途共闯" in value.plain and "协作试炼" not in value.plain
    assert "凭证" not in value.plain and len(value.buttons) <= 3
    assert all(command.startswith(("仙途共闯", "退出共闯")) for _, command in value.buttons)
    if state == "voting":
        assert "叩山门" in value.plain and "【破关之法】" in value.plain
        command = f"仙途共闯 选择 猛攻 凭证 {current['trial_id']} {current['version']} 1"
        assert build_md_command_link("猛攻", command) in render_text_reply(value)
        action, options = commands[0].parse(command.removeprefix("仙途共闯 "))
        assert action == "vote" and options["trial_id"] == current["trial_id"]
    elif state == "cleared":
        assert "300万灵石，已到账" in value.plain
    help_value = help_message()
    assert "【三职同心】" in help_value.plain
    assert build_md_command_link("破阵·自身攻击增加15%", "仙途共闯 职责 破阵") in render_text_reply(help_value)
    assert "退出共闯 确认" in withdrawal_message(current).buttons[0][1]
    report = report_message({"stage": 2, "decision": "绕行", "result": {"report": ["道友合力破阵"], "winner": 0}})
    assert "穿灵阵" in report.plain and "此关已破" in report.plain


def test_renaming_preserves_historical_disabled_flags(tmp_path):
    from nonebot_plugin_xiuxian_2.features.admin.command_control_repository import AdminCommandControlRepository

    path = tmp_path / "command_control.json"
    path.write_text(json.dumps({"协作试炼": {"disabled": True, "module": "dungeon"}}))
    repository = AdminCommandControlRepository(path)
    repository.sync_command_registry({"仙途共闯": "dungeon"}, aliases={"协作试炼": "仙途共闯"})
    assert repository.is_command_disabled("仙途共闯")
    assert repository.is_command_disabled("协作试炼")
    assert repository.set_command_disabled("仙途共闯", disabled=False)[0]
    assert not repository.is_command_disabled("协作试炼")


@pytest.mark.parametrize("outcome", ("dead", "lost", "withdrawn"))
def test_terminal_failure_and_all_withdrawals_release_members_without_rewards(trial, outcome):
    entered(trial)
    def conclude(plan):
        result = won(plan)
        if outcome == "dead":
            for state in result["states"].values():
                state["hp"] = 0
        elif outcome == "lost":
            result["winner"] = 1
        else:
            for uid in "abc":
                trial.act("withdraw", uid)
        return result
    trial.app.battle = conclude
    next_stage(trial)
    assert view(trial)["status"] == ("aborted" if outcome == "withdrawn" else "failed")
    assert not rows(trial, "cooperative_settlements")
    assert not any(m["active"] for m in rows(trial, "cooperative_members"))
    assert all(row["stone"] == 90000 for row in rows(trial, "user_xiuxian")[:3])


def test_concurrent_worker_and_corrupted_saved_plan_do_not_commit(trial):
    trial_id = entered(trial)
    for uid in "abc":
        trial.act("vote", uid, value="稳守")
    with DatabaseUnitOfWork(trial.database) as uow:
        row = uow.query_one("SELECT plan_json FROM cooperative_stage_results")
        plan = json.loads(row["plan_json"])
        plan["seed"] = "corrupted"
        uow.execute("UPDATE cooperative_stage_results SET plan_json=?", (encode(plan),))
    trial.app.battle = Mock(side_effect=AssertionError("corrupt plan must not execute"))
    with pytest.raises(DomainError) as error:
        trial.app.advance(trial_id)
    assert error.value.code == "battle_state_invalid"
    assert not trial.app.battle.called
    assert rows(trial, "cooperative_stage_results")[0]["result_json"] is None
    assert view(trial)["status"] == "battling"
    with DatabaseUnitOfWork(trial.database) as uow:
        uow.execute("UPDATE cooperative_stage_results SET plan_json=?", (row["plan_json"],))
    def execute(plan):
        assert not trial.app.advance(trial_id)
        return won(plan)
    trial.app.battle = execute
    trial.now += timedelta(minutes=2)
    trial.app.advance(trial_id)
    assert view(trial)["stage"] == 2


@pytest.mark.parametrize("failure", ("crash", "invalid", "ignore", "lost_lease"))
def test_saved_stage_plan_retry_and_lease_ownership(trial, failure):
    trial_id = entered(trial)
    for uid in "abc":
        trial.act("vote", uid, value="稳守")
    original = rows(trial, "cooperative_stage_results")[0]["plan_json"]
    def battle(plan):
        if failure == "crash":
            raise RuntimeError("worker crashed")
        result = won(plan)
        if failure == "invalid":
            del result["states"]["b"]
        if failure == "lost_lease":
            with DatabaseUnitOfWork(trial.database) as uow:
                uow.execute("UPDATE cooperative_trials SET lease_token='other' WHERE trial_id=?", (trial_id,))
        return result
    trial.app.battle = battle
    if failure == "ignore":
        with DatabaseUnitOfWork(trial.database) as uow:
            uow.execute("CREATE TRIGGER reject_result BEFORE UPDATE OF result_json ON cooperative_stage_results BEGIN SELECT RAISE(IGNORE); END")
    if failure == "lost_lease":
        assert not trial.app.advance(trial_id)
    else:
        with pytest.raises(Exception):
            trial.app.advance(trial_id)
    assert rows(trial, "cooperative_stage_results")[0]["result_json"] is None
    assert rows(trial, "cooperative_stage_results")[0]["plan_json"] == original
    trial.now += timedelta(minutes=2)
    if failure == "ignore":
        with DatabaseUnitOfWork(trial.database) as uow:
            uow.execute("DROP TRIGGER reject_result")
    trial.app.battle = Mock(side_effect=won)
    assert trial.app.recover()["processed"] == 1
    assert trial.app.battle.call_args.args[0] == json.loads(original)
    assert view(trial)["stage"] == 2


def test_scene_actor_old_buttons_and_preparation_cancel_are_bounded(trial):
    trial_id = prepared(trial)
    for actor, scene, code in ((trial.actor("e"), "group:group", "not_member"),
                               (trial.actor(), "group:other", "scene_mismatch"), (DailyActor("other:bot", "a"), "group:group", "scene_mismatch")):
        with pytest.raises(DomainError) as error:
            trial.app.status(actor, scene, trial_id)
        assert error.value.code == code
    with pytest.raises(DomainError) as error:
        trial.act("enter", trial_id=trial_id, version=0, stage=0)
    assert error.value.code == "version_changed"
    trial.act("withdraw")
    assert view(trial)["status"] == "aborted"
    assert not rows(trial, "cooperative_daily_entries")
    assert all(row["stone"] == 100000 for row in rows(trial, "user_xiuxian"))
    prepared(trial)
    assert view(trial)["trial_id"] != trial_id


def test_phase_multipliers_from_original_snapshot_never_compound(trial):
    entered(trial)
    current = view(trial)
    original = deepcopy(current["snapshot"])
    plan = stage_plan(current, current["members"], "猛攻")
    assert plan["players"]["a"]["属性"]["attack"] == 253
    assert plan["enemy"]["总血量"] == 460
    assert plan["enemy"]["攻击"] == 8
    plan["players"]["a"]["属性"]["attack"] = 9999
    assert stage_plan(current, current["members"], "猛攻")["players"]["a"]["属性"]["attack"] == 253
    assert current["snapshot"] == original


def test_recovery_limit_and_clock_budget(trial):
    prepared(trial)
    trial.now += timedelta(minutes=11)
    with patch("nonebot_plugin_xiuxian_2.features.dungeon.cooperative_application.time.monotonic", side_effect=(0, 3)):
        assert trial.app.recover()["processed"] == 0
    assert view(trial)["status"] == "ready"
    assert trial.app.recover()["processed"] == 1


def test_real_profile_freeze_is_read_only_and_does_not_initialize_legacy_rows(runtime):
    from nonebot_plugin_xiuxian_2.features.dungeon.cooperative_source import CooperativeSource

    game, player_db = runtime.database.path("game_db"), runtime.database.path("player_db")
    source = CooperativeSource(game, player_db, runtime.paths.data)
    with DatabaseUnitOfWork(game) as uow:
        columns = {row["name"] for row in uow.query_all("PRAGMA table_info(user_xiuxian)")}
        for field in ("hp", "mp", "atk"):
            if field not in columns:
                uow.execute(f"ALTER TABLE user_xiuxian ADD COLUMN {field} INTEGER DEFAULT 0")
        for uid in "ab":
            uow.execute("INSERT INTO user_xiuxian(user_id,user_name,level,exp,hp,mp,atk,stone) VALUES(?,?,'感气境初期',1000,12,23,100,100000)", (uid, uid))
        uow.execute("CREATE TABLE IF NOT EXISTS BuffInfo(user_id TEXT PRIMARY KEY,faqi_buff INTEGER)")
        uow.execute("INSERT INTO BuffInfo(user_id,faqi_buff) VALUES('a',0)")
    before = {}
    for database in (game, player_db):
        with DatabaseUnitOfWork(database, read_only=True) as uow:
            before[database] = list(uow.connection.iterdump())
    with patch("nonebot_plugin_xiuxian_2.features.combat_settlement.engine.UserBuffDate", side_effect=AssertionError("must not initialize legacy buff records")):
        with DatabaseUnitOfWork(game, immediate=True) as uow, source.lock():
            snapshot = source.freeze(uow, {"members": ["a", "b"]}, "read-only-fixture")
    assert snapshot["players"]["a"]["属性"]["max_hp"] == 500
    assert snapshot["players"]["b"]["属性"]["current_hp"] == 500
    assert snapshot["players"]["a"]["属性"]["attack"] == 100
    assert all(not p["宠物"] and not p["本命法宝"] for p in snapshot["players"].values())
    for database in (game, player_db):
        with DatabaseUnitOfWork(database, read_only=True) as uow:
            assert list(uow.connection.iterdump()) == before[database]
    with DatabaseUnitOfWork(player_db) as uow:
        uow.execute("CREATE TABLE IF NOT EXISTS player_accessory(user_id TEXT PRIMARY KEY,equipped TEXT,bag TEXT)")
        uow.execute("INSERT INTO player_accessory(user_id,equipped) VALUES('a',?)", (json.dumps({"戒指": {"affixes": [{"type": "气血", "value": 0.2}, {"type": "攻击", "value": 0.3}]}}),))
        uow.execute("CREATE TABLE IF NOT EXISTS tianti_info(user_id TEXT PRIMARY KEY,tianti_hp INTEGER)")
        uow.execute("INSERT INTO tianti_info(user_id,tianti_hp) VALUES('a',100)")
        uow.execute("CREATE TABLE IF NOT EXISTS natal_treasure(user_id TEXT PRIMARY KEY,form INTEGER,level INTEGER)")
        uow.execute("INSERT INTO natal_treasure(user_id,form,level) VALUES('a',1,2)")
    impart_db = runtime.paths.data / "xiuxian_impart.db"
    with DatabaseUnitOfWork(impart_db) as uow:
        uow.execute("CREATE TABLE IF NOT EXISTS xiuxian_impart(user_id TEXT,impart_hp_per REAL,impart_atk_per REAL)")
        uow.execute("INSERT INTO xiuxian_impart(user_id,impart_hp_per,impart_atk_per) VALUES('a',0.1,0.2)")
    with DatabaseUnitOfWork(game, immediate=True) as uow, source.lock():
        enriched = source.freeze(uow, {"members": ["a", "b"]}, "enriched-fixture")
    attributes = enriched["players"]["a"]["属性"]
    assert attributes["max_hp"] == 760 and attributes["attack"] == 157
    assert enriched["players"]["a"]["本命法宝"]["level"] == 2
    with DatabaseUnitOfWork(game) as uow:
        uow.execute("UPDATE user_xiuxian SET atk=500 WHERE user_id='a'")
    with DatabaseUnitOfWork(player_db) as uow:
        uow.execute("UPDATE natal_treasure SET level=3 WHERE user_id='a'")
    assert enriched["players"]["a"]["属性"]["attack"] == 157
    assert enriched["players"]["a"]["本命法宝"]["level"] == 2
    with DatabaseUnitOfWork(game, immediate=True) as uow, source.lock():
        fresh = source.freeze(uow, {"members": ["a", "b"]}, "next-fixture")
    assert fresh["players"]["a"]["属性"]["attack"] == 781
    assert fresh["players"]["a"]["本命法宝"]["level"] == 3

    with DatabaseUnitOfWork(game) as uow:
        uow.execute("UPDATE user_xiuxian SET level='金丹境初期' WHERE user_id='b'")
    with DatabaseUnitOfWork(game, immediate=True) as uow, pytest.raises(DomainError) as error:
        source.profiles(uow, {"members": ["a", "b"]})
    assert error.value.code == "realm_gap"


def test_runtime_database_routing_binding_job_config_and_real_team_freeze(runtime, tmp_path):
    from nonebot_plugin_xiuxian_2.features.dungeon.cooperative_binding import cooperative_application
    from nonebot_plugin_xiuxian_2.features.plugin_config.application import PluginConfigApplication
    assert cooperative_application() is runtime.services["cooperative"]
    assert not cooperative_application().enabled()
    app = runtime.services["cooperative"]
    assert app.rules()["entry"] == 10000 and app.rules()["reward"] == 3000000
    panel = PluginConfigApplication(config_factory=lambda: SimpleNamespace(bot_uin=10), config_file=tmp_path / "main.py",
                                    writer=Mock(), runtime_context=runtime)
    for value in (True, -1, "1e2", 601, 0):
        assert not panel.save_values({"cooperative_vote_seconds": value})[0]
    assert panel.save_values({"cooperative_trial_enabled": True, "cooperative_vote_seconds": 60})[0]
    assert app.enabled() and app.rules()["vote_seconds"] == 60
    assert json.loads(runtime.paths.config_file.read_text())["cooperative_trial_enabled"] is True
    with DatabaseUnitOfWork(runtime.database.path("player_db")) as uow:
        uow.execute("INSERT INTO teams(user_id,leader,members,max_members,version,group_id) VALUES('team','a','[\"a\",\"b\"]',4,0,'group')")
        uow.execute("INSERT INTO dungeon_team_members(team_id,member_id,version) VALUES('team','a',0)")
        uow.execute("INSERT INTO dungeon_team_members(team_id,member_id,version) VALUES('team','b',0)")
    with DatabaseUnitOfWork(runtime.database.path("game_db")) as uow:
        columns = {row["name"] for row in uow.query_all("PRAGMA table_info(user_xiuxian)")}
        for field in ("hp", "mp", "atk"):
            if field not in columns:
                uow.execute(f"ALTER TABLE user_xiuxian ADD COLUMN {field} INTEGER DEFAULT 0")
        for uid in "ab":
            uow.execute("INSERT INTO user_xiuxian(user_id,user_name,level,exp,hp,mp,atk,stone) VALUES(?,?,'感气境初期',1000,12,23,200,100000)", (uid, uid))
    actor = DailyActor("test:bot", "a")
    app.mutate(actor, "group:group", "prepare", "prepare")
    for uid, role in zip("ab", ("破阵", "辅灵")):
        app.mutate(DailyActor("test:bot", uid), "group:group", f"role:{uid}", "role", value=role)
        app.mutate(DailyActor("test:bot", uid), "group:group", f"ready:{uid}", "ready")
    app.mutate(actor, "group:group", "enter", "enter")
    current = app.status(actor, "group:group")
    assert len(current["snapshot"]["enemies"]) == 3
    assert all(enemy["name"] and enemy["skills"] for enemy in current["snapshot"]["enemies"])
    assert current["members"][0]["state"]["hp"] == 500
    for key in ("player_db", "game_db"):
        with DatabaseUnitOfWork(runtime.database.path(key), read_only=True) as uow:
            exists = uow.query_one("SELECT name FROM sqlite_master WHERE name='cooperative_trials'")
        assert bool(exists) == (key == "game_db")
    assert "dungeon.cooperative" in {job.id for feature in runtime.registry.features if feature.key == "dungeon" for job in feature.jobs}
    asyncio.run(runtime.lifecycle.shutdown())
    with pytest.raises(RuntimeError):
        cooperative_application()


def test_cooperative_public_document_agrees_with_registered_manifest():
    import ast
    from pathlib import Path
    from scripts.check_architecture import check_manifest_documentation

    assert not [error for error in check_manifest_documentation() if error.startswith("docs/features/dungeon.md ")]
    source = Path(__file__).parents[1] / "nonebot_plugin_xiuxian_2/features/base/presentation/base_commands.py"
    tree = ast.parse(source.read_text(encoding="utf-8"))
    expression = next(node.value for node in tree.body if isinstance(node, ast.Assign)
                      and any(isinstance(target, ast.Name) and target.id == "__base_help__" for target in node.targets))
    help_text = ast.literal_eval(expression.func.value).strip()
    assert "仙途共闯帮助" in help_text and "协作试炼帮助" not in help_text


@pytest.fixture(scope="module")
def commands():
    import nonebot
    try:
        driver = nonebot.get_driver()
    except ValueError:
        nonebot.init(command_start={""})
        driver = nonebot.get_driver()
    with patch.object(driver.config, "command_start", {""}):
        from nonebot_plugin_xiuxian_2.adapters.nonebot import cooperative as cooperative_commands
        from nonebot_plugin_xiuxian_2.adapters.nonebot import matchers
        matchers.rebuild_on_compat_index()
        yield cooperative_commands, driver
    configure_cooperative_application(None)


@pytest.mark.parametrize("transport", ("onebot", "qq_full", "qq_at"))
def test_real_dispatch_full_journey_arguments_buttons_markdown_and_disable(trial, commands, transport):
    from nonebot.message import handle_event
    from nonebot_plugin_xiuxian_2.adapters.nonebot.command_control import apply_disable_targets, known_commands
    from nonebot_plugin_xiuxian_2.adapters.nonebot import matchers as routing, events
    module, driver = commands
    if transport == "onebot":
        from nonebot.adapters.onebot.v11 import Adapter, Bot, GroupMessageEvent
        bot = Bot(Adapter(driver), "100")
        def event(text, sequence):
            return GroupMessageEvent(time=1000, self_id=100, post_type="message", message_type="group", sub_type="normal",
                                     group_id=1, user_id=10001, message_id=sequence, message=text, raw_message=text,
                                     font=0, sender={"user_id": 10001, "nickname": "test"})
        trial.team["group_id"] = "1"
    else:
        from nonebot.adapters.qq import Adapter, Bot, GroupMessageCreateEvent, GroupAtMessageCreateEvent
        from nonebot.adapters.qq.config import BotInfo
        from nonebot.adapters.qq.models import User
        adapter = Adapter.__new__(Adapter)
        adapter.driver = driver
        bot = Bot(adapter, "fixture-qq", BotInfo(id="fixture-qq", token="fixture", secret="fixture"))
        bot._self_info = User(id="fixture-qq", bot=True)
        event_type = GroupMessageCreateEvent if transport == "qq_full" else GroupAtMessageCreateEvent
        def event(text, sequence):
            return event_type(id=f"{transport}-{sequence}", content=text, author={"id": "user", "member_openid": "user"}, group_id="group", group_openid="group")
    namespace = f"{bot.adapter.get_name()}:{bot.self_id}"
    configure_cooperative_application(trial.app)
    sent = AsyncMock()
    async def journey():
        count = 0
        async def dispatch(text, uid="a", sequence=None):
            nonlocal count
            count += 1
            current = event(text, count if sequence is None else sequence)
            with patch.object(module, "assign_bot", AsyncMock(return_value=(bot, current))), patch.object(module, "check_user", return_value=(True, {"user_id": uid}, "")):
                await handle_event(bot, current)
            return sent.call_args.kwargs["fallback_msg"]
        with patch.object(module, "handle_send", sent), patch.object(routing, "prime_user_blackhouse_status", return_value=False), \
             patch.object(events, "put_bot", []), patch.object(events, "_check_command_ingress_rate_limit", AsyncMock()), \
             patch.object(events._qq_event_deduplicator, "is_duplicate", AsyncMock(return_value=False)):
            assert "2至4人" in await dispatch("仙途共闯帮助")
            assert "2至4人" in await dispatch("协作试炼帮助")
            assert "道友集结" in await dispatch("协作试炼 发起")
            for uid, role in zip("abc", ("破阵", "护持", "辅灵")):
                await dispatch(f"仙途共闯 职责 {role}", uid)
                await dispatch("仙途共闯 准备", uid)
            assert "整装待发" in sent.call_args.kwargs["fallback_msg"]
            assert "共议破关" in await dispatch("仙途共闯 入场", sequence=100)
            assert "共议破关" in await dispatch("协作试炼 入场", sequence=100)
            assert "已用于另一项" in await dispatch("协作试炼 选择 猛攻", sequence=100)
            for choice in ("稳守", "绕行", "持久"):
                for uid in "abc":
                    await dispatch(f"仙途共闯 选择 {choice}", uid)
            assert "三关尽破" in sent.call_args.kwargs["fallback_msg"]
            assert "已到账" in sent.call_args.kwargs["fallback_msg"]
            assert "300万灵石" in sent.call_args.kwargs["fallback_msg"]
            assert "此关已破" in await dispatch("协作试炼 战报 3 1")
            assert "参数不正确" in await dispatch("仙途共闯 战报 -1")
            routing.rebuild_on_compat_index()
            assert "仙途共闯" in known_commands()
            for name in ("协作试炼", "仙途共闯"):
                apply_disable_targets(name, disabled=True)
                try:
                    before = sent.await_count
                    await dispatch("协作试炼")
                    await dispatch("仙途共闯")
                    assert sent.await_count == before
                finally:
                    apply_disable_targets(name, disabled=False)
            await dispatch("仙途共闯 发起")
            assert "辞别同行" in await dispatch("退出共闯")
            assert "此行已散" in await dispatch("退出协作 确认")
    asyncio.run(journey())
    assert len(rows(trial, "cooperative_daily_entries")) == 3
    assert len(rows(trial, "cooperative_settlements")) == 1
    assert all(call.kwargs["native_markdown"] for call in sent.call_args_list)
    assert all("协作试炼" not in call.kwargs["fallback_msg"] for call in sent.call_args_list)


def test_parser_unknown_exception_and_send_failure_preserves_commit(trial, commands):
    from nonebot.adapters.onebot.v11 import Message
    from nonebot.exception import FinishedException
    module, _ = commands
    for text in ("选择", "准备 extra", "职责 输出 extra", "发起 凭证 bad 0 0", "战报 1 1 1"):
        with pytest.raises(DomainError):
            module.parse(text)
    sent = AsyncMock()
    with patch.object(module, "assign_bot", side_effect=RuntimeError("internal details")), patch.object(module, "handle_send", sent):
        asyncio.run(module.execute(None, None, Message("")))
    assert "定位号" in sent.call_args.args[2] and "internal details" not in sent.call_args.args[2]
    with patch.object(module, "assign_bot", side_effect=FinishedException()), patch.object(module, "handle_send", sent):
        with pytest.raises(FinishedException):
            asyncio.run(module.execute(None, None, Message("")))
    prepared(trial)
    result = trial.app.mutate(trial.actor(), "group:group", "send-failed-entry", "enter")
    assert trial.app.mutate(trial.actor(), "group:group", "send-failed-entry", "enter")["replayed"]
    assert result["status"] == "voting"
    assert len(rows(trial, "cooperative_daily_entries")) == 3
