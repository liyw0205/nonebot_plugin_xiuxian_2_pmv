from copy import deepcopy
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from threading import Barrier
from types import SimpleNamespace

import nonebot
import pytest

nonebot.init(command_start={"", "/"})

from .activity_claim_fixture import claim_balance, seed_claim_assets
from nonebot_plugin_xiuxian_2.features.activity.migrations import apply_activity_state_schema
from nonebot_plugin_xiuxian_2.features.activity_reward.migrations import (
    apply_activity_task_claim, apply_activity_pass_claim,
    apply_activity_boss_milestone_claim, apply_activity_boss_rank_claim,
)
from nonebot_plugin_xiuxian_2.features.daily.activity_source import ActivityClaimSource
from nonebot_plugin_xiuxian_2.features.daily.domain import DailyActor
from nonebot_plugin_xiuxian_2.features.daily.application import DailyClaimApplication
from nonebot_plugin_xiuxian_2.features.daily.repository import DailyClaimRepository
from nonebot_plugin_xiuxian_2.features.daily.migrations import apply_daily_claims, apply_daily_prepare_failures
from nonebot_plugin_xiuxian_2.core.errors import DomainError
from nonebot_plugin_xiuxian_2.features.activity.claim_candidates import (
    read_claim_candidates, freeze_manual_claim_candidates,
)
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork, OperationLedger


KINDS = ("task", "pass", "boss_milestone", "boss_rank")


@pytest.fixture
def activity(tmp_path):
    database = tmp_path / "game.db"
    seed_claim_assets(database, 10)
    with DatabaseUnitOfWork(database, immediate=True) as uow:
        apply_activity_state_schema(uow)
        OperationLedger().ensure_schema(uow)
        for migrate in (apply_activity_task_claim, apply_activity_pass_claim,
                        apply_activity_boss_milestone_claim, apply_activity_boss_rank_claim):
            migrate(uow)
        uow.execute("INSERT INTO activity_task_progress(activity_key,user_id,scope_type,scope_key,"
                    "task_key,progress,target) VALUES('spring','u1','daily','2026-10-15','work',1,1)")
        uow.execute("INSERT INTO activity_pass_balance(activity_key,user_id,exp,total_exp,level) "
                    "VALUES('spring','u1',0,100,1)")
        uow.execute("INSERT INTO activity_boss_milestone(activity_key,milestone_key) VALUES('boss','m1')")
        uow.execute("INSERT INTO activity_boss_damage(activity_key,user_id,total_damage) VALUES('boss','u1',100)")
    config = {
        "template_key": "spring", "enabled": True, "start_time": "0", "end_time": "无限",
        "daily_tasks": [{"key": "work", "name": "悬赏", "events": ["work"],
                         "target": 1, "reward": "灵石x100"}],
        "extensions": {"activity_pass": {"enabled": True, "level_exp": 100, "max_level": 3,
                        "level_rewards": [{"level": 1, "name": "初阶", "reward": "灵石x100"}]}},
        "gameplay_activities": [{"key": "boss", "type": "activity_boss", "enabled": True,
            "server_milestones": [{"key": "m1", "name": "战功", "hp_percent": 50, "reward": "灵石x100"}],
            "rank_rewards": [{"rank_min": 1, "rank_max": 3, "name": "前三", "reward": "灵石x100"}]}],
    }
    rewards = [{"type": "stone", "quantity": 100}]
    clock = SimpleNamespace(now=lambda: datetime(2026, 10, 15, 4, tzinfo=timezone.utc))
    source = ActivityClaimSource(database, clock=clock, config_loader=lambda: config,
                                 reward_parser=lambda text: deepcopy(rewards), max_goods_num=9)
    return SimpleNamespace(db=database, cfg=config, source=source, actor=DailyActor("bot", "u1"),
                           rewards=rewards)


def candidate(activity, kind):
    return next(row for row in activity.source.prepare(activity.actor) if row.payload["plan"]["kind"] == kind)


def prepare_operation(activity, kind, plan):
    application = activity.source.applications[kind]
    data = plan.payload["plan"]
    request = data["request"]
    with DatabaseUnitOfWork(activity.db, immediate=True) as uow:
        if kind == "task":
            application.repository.prepare_operation(uow, "child", "u1", data["activity_key"], request["tasks"], 9)
        elif kind == "pass":
            application.repository.prepare_operation(uow, "child", "u1", data["activity_key"], request["current_level"], request["rewards"], 9)
        else:
            application.repository.prepare_operation(uow, "child", "u1", data["activity_key"],
                                                     request["milestones"] if kind == "boss_milestone" else request["tiers"], 9)


@pytest.mark.parametrize("kind", ("task", "pass"))
@pytest.mark.parametrize("saved_request", ("{", "[]", "{}"))
def test_corrupt_domain_request_stays_retryable_and_can_resume_original(activity, kind, saved_request):
    from nonebot_plugin_xiuxian_2.features.daily.activity_source import OPERATION_TABLES

    plan = candidate(activity, kind)
    prepare_operation(activity, kind, plan)
    table = OPERATION_TABLES[kind]
    with DatabaseUnitOfWork(activity.db, immediate=True) as uow:
        original = uow.query_one(f"SELECT request_json FROM {table} WHERE operation_id='child'")["request_json"]
        uow.execute(f"UPDATE {table} SET request_json=? WHERE operation_id='child'", (saved_request,))
    result = activity.source.claim(activity.actor, "child", plan.payload)
    assert result.status == "retryable", result
    assert result.reason == "activity_reward_request_unreadable"
    assert claim_balance(activity.db) == 10
    with DatabaseUnitOfWork(activity.db, immediate=True) as uow:
        row = uow.query_one(f"SELECT request_json,status FROM {table} WHERE operation_id='child'")
        assert (row["request_json"], row["status"]) == (saved_request, "started")
        uow.execute(f"UPDATE {table} SET request_json=? WHERE operation_id='child'", (original,))
    assert activity.source.claim(activity.actor, "child", plan.payload).status == "applied"
    assert claim_balance(activity.db) == 110


@pytest.mark.parametrize("kind", KINDS)
@pytest.mark.parametrize("part", ("receipt", "reservation"))
def test_closed_started_claim_write_refusal_keeps_original_reservation(activity, kind, part):
    from nonebot_plugin_xiuxian_2.features.daily.activity_source import OPERATION_TABLES

    plan = candidate(activity, kind)
    prepare_operation(activity, kind, plan)
    table = OPERATION_TABLES[kind]
    reservation = table.replace("operations", "reservations")
    with DatabaseUnitOfWork(activity.db, immediate=True) as uow:
        sql = (f"CREATE TRIGGER ignore_rejection BEFORE UPDATE OF status ON {table} "
               "WHEN NEW.status='rejected' BEGIN SELECT RAISE(IGNORE); END" if part == "receipt" else
               f"CREATE TRIGGER ignore_rejection BEFORE DELETE ON {reservation} BEGIN SELECT RAISE(IGNORE); END")
        uow.execute(sql)
    activity.cfg["enabled"] = False
    with pytest.raises(DomainError) as failure:
        activity.source.claim(activity.actor, "child", plan.payload)
    assert failure.value.code == "activity_reward_write_rejected"
    assert failure.value.details["subject"] == ("operation" if part == "receipt" else "reservation")
    with DatabaseUnitOfWork(activity.db, immediate=True) as uow:
        assert uow.query_one(f"SELECT status FROM {table} WHERE operation_id='child'")["status"] == "started"
        assert uow.query_one(f"SELECT COUNT(*) AS n FROM {reservation} WHERE operation_id='child'")["n"] == 1
        uow.execute("DROP TRIGGER ignore_rejection")
    assert activity.source.claim(activity.actor, "child", plan.payload).status == "rejected"
    assert claim_balance(activity.db) == 10


@pytest.mark.parametrize("kind", ("boss_milestone", "boss_rank"))
@pytest.mark.parametrize("state", (None, "granted", "applied", "rejected"))
def test_boss_rejection_distinguishes_missing_and_non_started_operations(activity, kind, state):
    from nonebot_plugin_xiuxian_2.features.daily.activity_source import OPERATION_TABLES

    plan = candidate(activity, kind)
    prepare_operation(activity, kind, plan)
    table = OPERATION_TABLES[kind]
    reservation = table.replace("operations", "reservations")
    with DatabaseUnitOfWork(activity.db, immediate=True) as uow:
        if state is None:
            uow.execute(f"DELETE FROM {table} WHERE operation_id='child'")
        else:
            uow.execute(f"UPDATE {table} SET status=? WHERE operation_id='child'", (state,))
    with pytest.raises(DomainError) as failure:
        with DatabaseUnitOfWork(activity.db, immediate=True) as uow:
            activity.source.applications[kind].repository._reject(uow, "child", "activity_unavailable")
    expected = "activity_reward_operation_missing" if state is None else "activity_reward_operation_state_conflict"
    assert failure.value.code == expected
    with DatabaseUnitOfWork(activity.db, read_only=True) as uow:
        row = uow.query_one(f"SELECT status FROM {table} WHERE operation_id='child'")
        assert (row["status"] if row is not None else None) == state
        assert uow.query_one(f"SELECT COUNT(*) AS n FROM {reservation} WHERE operation_id='child'")["n"] == 1
    assert claim_balance(activity.db) == 10


@pytest.mark.parametrize("kind", KINDS)
def test_two_connections_cannot_grant_the_same_activity_instance(activity, kind):
    plan = candidate(activity, kind)
    barrier = Barrier(2)

    def claim(index):
        barrier.wait(timeout=5)
        return activity.source.claim(activity.actor, f"concurrent-{index}", plan.payload)

    with ThreadPoolExecutor(max_workers=2) as workers:
        results = list(workers.map(claim, (1, 2)))
    assert sum(result.status == "applied" for result in results) == 1
    assert all(result.status in {"applied", "already_claimed", "rejected"} for result in results)
    assert claim_balance(activity.db) == 110


@pytest.mark.parametrize("kind", KINDS)
def test_parent_acknowledgement_failure_recovers_real_child_after_gate_closes(activity, kind, monkeypatch):
    plan = candidate(activity, kind)
    with DatabaseUnitOfWork(activity.db, immediate=True) as uow:
        apply_daily_claims(uow)
        apply_daily_prepare_failures(uow)
    repository = DailyClaimRepository(activity.db)
    source = SimpleNamespace(prepare=lambda actor: (plan,), claim=activity.source.claim)
    application = DailyClaimApplication(repository, {"activity": source})
    save = repository.save_step
    monkeypatch.setattr(repository, "save_step", lambda *args: False)
    pending = application.claim(activity.actor, "parent", "activity")
    assert pending.status == "retryable"
    assert claim_balance(activity.db) == 110
    monkeypatch.setattr(repository, "save_step", save)
    activity.cfg["enabled"] = False
    activity.rewards[0]["quantity"] = 999
    replay = application.claim(activity.actor, "parent", "activity")
    assert replay.status == "completed"
    assert replay.steps[0]["child_operation_id"] == pending.steps[0]["child_operation_id"]
    assert replay.steps[0]["status"] == "applied"
    assert claim_balance(activity.db) == 110


@pytest.mark.parametrize("kind", KINDS)
def test_source_uses_real_domain_and_replays_after_activity_changes(activity, kind):
    plan = candidate(activity, kind)
    assert claim_balance(activity.db) == 10
    result = activity.source.claim(activity.actor, "child", plan.payload)
    assert result.status == "applied", result
    assert claim_balance(activity.db) == 110

    activity.cfg.update(enabled=False, template_key="summer")
    activity.rewards[0]["quantity"] = 999
    replay = activity.source.claim(activity.actor, "child", plan.payload)
    assert replay.status == "applied", replay
    assert claim_balance(activity.db) == 110
    assert activity.source.claim(activity.actor, "another", plan.payload).status == "already_claimed"


@pytest.mark.parametrize("kind", KINDS)
def test_new_parent_keeps_first_reward_plan(activity, kind):
    first = candidate(activity, kind)
    activity.rewards[0]["quantity"] = 999
    new = candidate(activity, kind)
    assert new.payload == first.payload
    assert activity.source.claim(activity.actor, "new-child", new.payload).status == "applied"
    assert claim_balance(activity.db) == 110


@pytest.mark.parametrize("kind", KINDS)
@pytest.mark.parametrize("entry", ("source", "manual"))
def test_real_preparation_reuses_saved_plan_before_parsing_new_broken_reward(activity, kind, entry):
    original = candidate(activity, kind)
    calls = []

    def broken_parser(text):
        calls.append(text)
        raise ValueError("new reward cannot be parsed")

    activity.source.reward_parser = broken_parser
    if entry == "source":
        replay = candidate(activity, kind)
        payload = replay.payload
    else:
        plan = original.payload["plan"]
        plans = freeze_manual_claim_candidates(
            activity.db, "u1", kind, activity.cfg, activity.source.clock.now(),
            activity.source._parse_rewards, 9, [(plan["activity_key"], plan["keys"])],
        )
        payload = {"plan": plans[0], "parent_activity_key": original.payload["parent_activity_key"]}
    assert calls == []
    assert payload["plan"] == original.payload["plan"]
    assert activity.source.claim(activity.actor, "old-plan", payload).status == "applied"
    assert claim_balance(activity.db) == 110


def test_saved_plan_does_not_hide_a_new_instances_invalid_reward(activity):
    candidate(activity, "pass")
    activity.cfg["extensions"]["activity_pass"]["level_rewards"].append(
        {"level": 2, "name": "新等级", "reward": "broken"},
    )
    with DatabaseUnitOfWork(activity.db, immediate=True) as uow:
        uow.execute("UPDATE activity_pass_balance SET total_exp=200,level=2")

    def parser(text):
        if text == "broken":
            raise ValueError("broken new instance")
        return deepcopy(activity.rewards)

    activity.source.reward_parser = parser
    with pytest.raises(DomainError) as failure:
        activity.source.prepare(activity.actor)
    assert failure.value.code == "activity_reward_config_invalid"
    assert claim_balance(activity.db) == 10


def test_saved_and_new_instances_keep_their_own_rewards(activity):
    old = candidate(activity, "pass")
    activity.cfg["extensions"]["activity_pass"]["level_rewards"].append(
        {"level": 2, "name": "新等级", "reward": "灵石x200"},
    )
    with DatabaseUnitOfWork(activity.db, immediate=True) as uow:
        uow.execute("UPDATE activity_pass_balance SET total_exp=200,level=2")
    activity.source.reward_parser = lambda text: [{"type": "stone", "quantity": 200}]
    plans = [row for row in activity.source.prepare(activity.actor) if row.payload["plan"]["kind"] == "pass"]
    assert len(plans) == 2
    assert plans[0].payload["plan"] == old.payload["plan"]
    for index, plan in enumerate(plans):
        assert activity.source.claim(activity.actor, f"level-{index}", plan.payload).status == "applied"
    assert claim_balance(activity.db) == 310


@pytest.mark.parametrize("kind", KINDS)
def test_closed_unsettled_activity_does_not_grant(activity, kind):
    plan = candidate(activity, kind)
    activity.cfg["enabled"] = False
    result = activity.source.claim(activity.actor, "child", plan.payload)
    assert result.status == "rejected"
    assert result.reason == "activity_unavailable"
    assert claim_balance(activity.db) == 10


@pytest.mark.parametrize("kind", KINDS)
def test_closed_started_claim_rejects_and_releases_its_reservations(activity, kind):
    plan = candidate(activity, kind)
    application = activity.source.applications[kind]
    request = plan.payload["plan"]["request"]
    data = plan.payload["plan"]
    with DatabaseUnitOfWork(activity.db, immediate=True) as uow:
        if kind == "task":
            application.repository.prepare_operation(uow, "child", "u1", data["activity_key"], request["tasks"], 9)
        elif kind == "pass":
            application.repository.prepare_operation(uow, "child", "u1", data["activity_key"], request["current_level"], request["rewards"], 9)
        else:
            application.repository.prepare_operation(uow, "child", "u1", data["activity_key"],
                                                     request["milestones"] if kind == "boss_milestone" else request["tiers"], 9)
    activity.cfg["enabled"] = False
    result = activity.source.claim(activity.actor, "child", plan.payload)
    assert result.status == "rejected"
    from nonebot_plugin_xiuxian_2.features.daily.activity_source import OPERATION_TABLES
    table = OPERATION_TABLES[kind]
    reservations = table.replace("operations", "reservations")
    with DatabaseUnitOfWork(activity.db, read_only=True) as uow:
        assert uow.query_one(f"SELECT status FROM {table} WHERE operation_id='child'")["status"] == "rejected"
        assert uow.query_one(f"SELECT COUNT(*) AS n FROM {reservations} WHERE operation_id='child'")["n"] == 0
    assert claim_balance(activity.db) == 10


def test_milestone_does_not_require_personal_damage(activity):
    with DatabaseUnitOfWork(activity.db, immediate=True) as uow:
        uow.execute("DELETE FROM activity_boss_damage")
    plan = candidate(activity, "boss_milestone")
    assert activity.source.claim(activity.actor, "child", plan.payload).status == "applied"
    assert claim_balance(activity.db) == 110


@pytest.mark.parametrize("kind", KINDS)
def test_filtered_candidates_equal_the_full_source_subset(activity, kind):
    args = (activity.db, "u1", activity.cfg, activity.source.clock.now().replace(tzinfo=None),
            activity.source._parse_rewards, 9)
    all_rows = read_claim_candidates(*args)
    assert read_claim_candidates(*args, kinds={kind}) == [r for r in all_rows if r["kind"] == kind]


def test_task_filter_does_not_read_unrelated_boss_tables(activity):
    with DatabaseUnitOfWork(activity.db, immediate=True) as uow:
        uow.execute("DROP TABLE activity_boss_milestone")
    result = read_claim_candidates(activity.db, "u1", activity.cfg,
                                   activity.source.clock.now().replace(tzinfo=None),
                                   activity.source._parse_rewards, 9, kinds={"task"})
    assert len(result) == 1
    assert result[0]["kind"] == "task"


@pytest.mark.parametrize("kind", KINDS)
def test_manual_helper_reuses_frozen_plan_without_granting(activity, kind):
    prepared = candidate(activity, kind).payload["plan"]
    activity.rewards[0]["quantity"] = 999
    result = freeze_manual_claim_candidates(
        activity.db, "u1", kind, activity.cfg, activity.source.clock.now().replace(tzinfo=None),
        activity.source._parse_rewards, 9, [(prepared["activity_key"], prepared["keys"])],
    )
    assert result == (prepared,)
    assert claim_balance(activity.db) == 10


@pytest.mark.parametrize("value", [[], {}, {"kind": "task"}])
def test_saved_plan_corruption_is_specific_and_preserved(activity, value):
    import json

    prepared = candidate(activity, "task").payload["plan"]
    corrupt = json.dumps(value)
    with DatabaseUnitOfWork(activity.db, immediate=True) as uow:
        uow.execute("UPDATE activity_fixed_claim_plans SET plan_json=? WHERE kind='task'", (corrupt,))
    with pytest.raises(DomainError) as error:
        activity.source.plans.saved_plan("u1", prepared["activity_key"], "task", prepared["keys"])
    assert error.value.details["reason"] in {"activity_claim_plan_unreadable", "activity_claim_identity_invalid"}
    with DatabaseUnitOfWork(activity.db, read_only=True) as uow:
        assert uow.query_one("SELECT plan_json FROM activity_fixed_claim_plans WHERE kind='task'")["plan_json"] == corrupt
    assert claim_balance(activity.db) == 10


@pytest.mark.parametrize("kind", KINDS)
def test_legacy_plan_is_read_without_replacing_its_reward(activity, kind):
    import json

    original = candidate(activity, kind).payload["plan"]
    original.pop("plan_version", None)
    original.pop("config_fingerprint", None)
    serialized = json.dumps(original)
    with DatabaseUnitOfWork(activity.db, immediate=True) as uow:
        uow.execute("UPDATE activity_fixed_claim_plans SET plan_json=? WHERE kind=?", (serialized, kind))
    activity.rewards[0]["quantity"] = 999
    prepared = candidate(activity, kind)
    assert prepared.payload["plan"] == original
    assert activity.source.claim(activity.actor, "legacy", prepared.payload).status == "applied"
    assert claim_balance(activity.db) == 110
    with DatabaseUnitOfWork(activity.db, read_only=True) as uow:
        assert uow.query_one("SELECT plan_json FROM activity_fixed_claim_plans WHERE kind=?", (kind,))["plan_json"] == serialized


@pytest.mark.parametrize("kind", KINDS)
def test_valid_first_plan_is_not_blocked_by_invalid_new_reward_fields(activity, kind):
    original = candidate(activity, kind).payload["plan"]
    invalid = deepcopy(original)
    invalid["max_goods_num"] = True
    assert activity.source.plans.freeze_plans("u1", kind, [invalid]) == (original,)
    assert claim_balance(activity.db) == 10


@pytest.mark.parametrize("kind", KINDS)
@pytest.mark.parametrize("field,value", [("max_goods_num", True), ("request", {}), ("plan_version", 99)])
def test_saved_plan_invalid_fields_are_not_overwritten(activity, kind, field, value):
    import json

    original = candidate(activity, kind).payload["plan"]
    corrupted = {**original, field: value}
    serialized = json.dumps(corrupted)
    with DatabaseUnitOfWork(activity.db, immediate=True) as uow:
        uow.execute("UPDATE activity_fixed_claim_plans SET plan_json=? WHERE kind=?", (serialized, kind))
    with pytest.raises(DomainError) as error:
        activity.source.prepare(activity.actor)
    assert error.value.code == "activity_claim_plan_invalid"
    assert error.value.details["subject"]
    assert claim_balance(activity.db) == 10


def manual_entry(activity, kind, monkeypatch):
    from nonebot_plugin_xiuxian_2.features.activity import service, activity_boss

    module = service if kind in {"task", "pass"} else activity_boss
    application = activity.source.applications[kind]
    monkeypatch.setattr(module, "DB_PATH", activity.db)
    monkeypatch.setattr(module, "load_config", lambda: activity.cfg)
    monkeypatch.setattr(module, "parse_reward", activity.source._parse_rewards)
    monkeypatch.setattr(module, "XiuConfig", lambda: SimpleNamespace(max_goods_num=9))
    factory = {"task": "_activity_task_claim_application", "pass": "_activity_pass_claim_application",
               "boss_milestone": "_boss_milestone_claim_application", "boss_rank": "_boss_rank_claim_application"}[kind]
    monkeypatch.setattr(module, factory, lambda: application)
    if kind.startswith("boss"):
        monkeypatch.setattr(module, "_find_boss_activity", lambda query, config=None: {
            **activity.cfg["gameplay_activities"][0], "key": "boss"})
        monkeypatch.setattr(module, "resolve_daohao", lambda _: "修士")
    return {"task": service.claim_activity_tasks, "pass": service.claim_activity_pass_rewards,
            "boss_milestone": activity_boss.claim_boss_milestone_reward,
            "boss_rank": activity_boss.claim_boss_rank_reward}[kind]


@pytest.mark.parametrize("kind", KINDS)
@pytest.mark.parametrize("first", ["manual", "daily"])
def test_real_manual_entry_and_daily_share_first_reward_and_claim(activity, kind, first, monkeypatch):
    entry = manual_entry(activity, kind, monkeypatch)
    plan = candidate(activity, kind)
    activity.rewards[0]["quantity"] = 999
    if first == "manual":
        reply = entry("u1", operation_id="manual")
        assert reply[0], reply
        assert activity.source.claim(activity.actor, "daily", plan.payload).status == "already_claimed"
    else:
        assert activity.source.claim(activity.actor, "daily", plan.payload).status == "applied"
        reply = entry("u1", operation_id="manual")
        assert not reply[0], reply
    assert claim_balance(activity.db) == 110


@pytest.mark.parametrize("kind", KINDS)
@pytest.mark.parametrize("changed_query", ("other", ""))
def test_real_manual_entry_does_not_replay_a_different_selection(activity, kind, changed_query, monkeypatch):
    from nonebot_plugin_xiuxian_2.features.daily.activity_source import OPERATION_TABLES

    entry = manual_entry(activity, kind, monkeypatch)
    query = {"task": "work", "pass": "1", "boss_milestone": "boss", "boss_rank": "boss"}[kind]
    assert entry("u1", query=query, operation_id="manual")[0]
    with DatabaseUnitOfWork(activity.db, read_only=True) as uow:
        before = dict(uow.query_one(f"SELECT * FROM {OPERATION_TABLES[kind]} WHERE operation_id='manual'"))
    reply = entry("u1", query=changed_query, operation_id="manual")
    assert not reply[0], reply
    assert "冲突" in reply[1], reply
    assert claim_balance(activity.db) == 110
    with DatabaseUnitOfWork(activity.db, read_only=True) as uow:
        assert dict(uow.query_one(f"SELECT * FROM {OPERATION_TABLES[kind]} WHERE operation_id='manual'")) == before


def test_task_manual_entry_resumes_granted_after_projection_and_gate_changes(activity, monkeypatch):
    entry = manual_entry(activity, "task", monkeypatch)
    with DatabaseUnitOfWork(activity.db, immediate=True) as uow:
        uow.execute("CREATE TRIGGER lose_final_ack BEFORE UPDATE OF status ON activity_task_reward_claim_operations "
                    "WHEN NEW.status='applied' BEGIN SELECT RAISE(IGNORE); END")
    with pytest.raises(DomainError):
        entry("u1", query="work", operation_id="manual")
    with DatabaseUnitOfWork(activity.db, immediate=True) as uow:
        assert uow.query_one("SELECT status FROM activity_task_reward_claim_operations WHERE operation_id='manual'")["status"] == "granted"
        assert uow.query_one("SELECT claimed FROM activity_task_progress WHERE task_key='work'")["claimed"] == 1
        uow.execute("DROP TRIGGER lose_final_ack")
    activity.cfg["enabled"] = False
    activity.rewards[0]["quantity"] = 999
    reply = entry("u1", query="work", operation_id="manual")
    assert reply[0], reply
    assert claim_balance(activity.db) == 110
    with DatabaseUnitOfWork(activity.db, read_only=True) as uow:
        assert uow.query_one("SELECT status FROM activity_task_reward_claim_operations WHERE operation_id='manual'")["status"] == "applied"
        assert len(uow.query_all("SELECT * FROM activity_task_claim_log")) == 1


@pytest.mark.parametrize("kind", ("boss_milestone", "boss_rank"))
@pytest.mark.parametrize("part", ("grant", "final", "projection", "grant_payload", "final_payload"))
@pytest.mark.parametrize("split", (False, True))
def test_boss_silent_write_refusal_cannot_be_reported_as_applied(activity, kind, part, split):
    from nonebot_plugin_xiuxian_2.features.daily.activity_source import OPERATION_TABLES

    legacy = activity.db
    if split:
        legacy = activity.db.parent / "activity.db"
        with DatabaseUnitOfWork(legacy, immediate=True) as uow:
            apply_activity_state_schema(uow)
            uow.execute("INSERT INTO activity_boss_milestone(activity_key,milestone_key) VALUES('boss','m1')")
            uow.execute("INSERT INTO activity_boss_damage(activity_key,user_id,total_damage) VALUES('boss','u1',100)")
        application = type(activity.source.applications[kind])
        activity.source.applications[kind] = application(activity.db, legacy, clock=activity.source.clock)
    plan = candidate(activity, kind)
    table = OPERATION_TABLES[kind]
    projection = "activity_boss_milestone_claim" if kind == "boss_milestone" else "activity_boss_rank_claim"
    trigger_database = legacy if part == "projection" else activity.db
    with DatabaseUnitOfWork(trigger_database, immediate=True) as uow:
        if part == "projection":
            uow.execute(f"CREATE TRIGGER lose_boss_write BEFORE INSERT ON {projection} BEGIN SELECT RAISE(IGNORE); END")
        else:
            state = "granted" if part.startswith("grant") else "applied"
            if part.endswith("payload"):
                uow.execute(f"CREATE TRIGGER lose_boss_write AFTER UPDATE OF status ON {table} "
                            f"WHEN NEW.status='{state}' BEGIN UPDATE {table} SET result_json='{{}}' "
                            "WHERE operation_id=NEW.operation_id; END")
            else:
                uow.execute(f"CREATE TRIGGER lose_boss_write BEFORE UPDATE OF status ON {table} "
                            f"WHEN NEW.status='{state}' BEGIN SELECT RAISE(IGNORE); END")
    with pytest.raises(DomainError) as failure:
        activity.source.claim(activity.actor, "child", plan.payload)
    assert "write_rejected" in failure.value.code
    financial_committed = not part.startswith("grant") and (kind == "boss_milestone" or split)
    assert claim_balance(activity.db) == (110 if financial_committed else 10)
    with DatabaseUnitOfWork(activity.db, read_only=True) as uow:
        assert uow.query_one(f"SELECT status FROM {table} WHERE operation_id='child'")["status"] == (
            "granted" if financial_committed else "started")
    with DatabaseUnitOfWork(trigger_database, immediate=True) as uow:
        uow.execute("DROP TRIGGER lose_boss_write")
    if financial_committed:
        activity.cfg["enabled"] = False
    assert activity.source.claim(activity.actor, "child", plan.payload).status == "applied"
    assert claim_balance(activity.db) == 110
    with DatabaseUnitOfWork(activity.db, read_only=True) as uow:
        assert uow.query_one(f"SELECT status FROM {table} WHERE operation_id='child'")["status"] == "applied"
    with DatabaseUnitOfWork(legacy, read_only=True) as uow:
        assert len(uow.query_all(f"SELECT * FROM {projection} WHERE activity_key='boss' AND user_id='u1'")) == 1


@pytest.mark.parametrize("kind", ("boss_milestone", "boss_rank"))
def test_boss_rewards_bind_large_values_exactly_and_verify_all_assets(activity, kind):
    activity.rewards[0]["quantity"] = 10**30 + 123
    plan = candidate(activity, kind)
    assert activity.source.claim(activity.actor, "large", plan.payload).status == "applied"
    with DatabaseUnitOfWork(activity.db, read_only=True) as uow:
        from nonebot_plugin_xiuxian_2.core.numeric import require_exact_integer

        assert require_exact_integer(uow.query_one("SELECT stone FROM user_xiuxian WHERE user_id='u1'")["stone"], field="stone", subject="actor") == 10**30 + 133


@pytest.mark.parametrize("kind", ("boss_milestone", "boss_rank"))
@pytest.mark.parametrize("part", ("stone", "item"))
def test_boss_financial_commit_rechecks_the_entire_asset_batch(activity, kind, part):
    from nonebot_plugin_xiuxian_2.features.daily.activity_source import OPERATION_TABLES

    activity.rewards.extend([{"id": item, "type": "item", "name": f"宝物{item}", "quantity": 1}
                             for item in (7, 8)])
    plan = candidate(activity, kind)
    table = OPERATION_TABLES[kind]
    with DatabaseUnitOfWork(activity.db, immediate=True) as uow:
        if part == "stone":
            uow.execute(f"CREATE TRIGGER corrupt_assets AFTER UPDATE OF status ON {table} "
                        "WHEN NEW.status='granted' BEGIN UPDATE user_xiuxian SET stone=0 WHERE user_id='u1'; END")
        else:
            uow.execute("CREATE TRIGGER corrupt_assets AFTER INSERT ON back WHEN NEW.goods_id=8 "
                        "BEGIN UPDATE back SET goods_num=0 WHERE user_id='u1' AND goods_id=7; END")
    with pytest.raises(DomainError) as failure:
        activity.source.claim(activity.actor, "child", plan.payload)
    assert failure.value.code == "activity_reward_write_rejected"
    assert failure.value.details["subject"] == ("stone" if part == "stone" else "item:7")
    assert claim_balance(activity.db) == 10
    with DatabaseUnitOfWork(activity.db, immediate=True) as uow:
        assert not uow.query_all("SELECT * FROM back")
        assert uow.query_one(f"SELECT status FROM {table} WHERE operation_id='child'")["status"] == "started"
        uow.execute("DROP TRIGGER corrupt_assets")
    assert activity.source.claim(activity.actor, "child", plan.payload).status == "applied"
    assert claim_balance(activity.db) == 110
    with DatabaseUnitOfWork(activity.db, read_only=True) as uow:
        assert [row["goods_num"] for row in uow.query_all("SELECT goods_num FROM back ORDER BY goods_id")] == [1, 1]


@pytest.mark.parametrize("kind", KINDS)
@pytest.mark.parametrize("state", ("granted", "applied"))
@pytest.mark.parametrize("payload", ("{}", "[]", '{"names":[],"name":"","rank":0}'))
def test_bad_domain_receipt_is_preserved_and_never_reported_as_success(activity, kind, state, payload):
    from nonebot_plugin_xiuxian_2.features.daily.activity_source import OPERATION_TABLES

    plan = candidate(activity, kind)
    assert activity.source.claim(activity.actor, "child", plan.payload).status == "applied"
    table = OPERATION_TABLES[kind]
    with DatabaseUnitOfWork(activity.db, immediate=True) as uow:
        uow.execute(f"UPDATE {table} SET status=?,result_json=? WHERE operation_id='child'", (state, payload))
    result = activity.source.claim(activity.actor, "child", plan.payload)
    assert (result.status, result.reason, result.subject) == ("retryable", "activity_reward_receipt_unreadable", "receipt")
    assert claim_balance(activity.db) == 110
    with DatabaseUnitOfWork(activity.db, read_only=True) as uow:
        row = uow.query_one(f"SELECT status,result_json FROM {table} WHERE operation_id='child'")
        assert (row["status"], row["result_json"]) == (state, payload)


@pytest.mark.parametrize("kind", ("boss_milestone", "boss_rank"))
def test_boss_successful_replay_does_not_revalidate_the_old_balance(activity, kind):
    plan = candidate(activity, kind)
    assert activity.source.claim(activity.actor, "child", plan.payload).status == "applied"
    with DatabaseUnitOfWork(activity.db, immediate=True) as uow:
        uow.execute("UPDATE user_xiuxian SET stone=37 WHERE user_id='u1'")
    assert activity.source.claim(activity.actor, "child", plan.payload).status == "applied"
    assert claim_balance(activity.db) == 37


def manual_query(kind):
    return {"task": "work", "pass": "1", "boss_milestone": "boss", "boss_rank": "boss"}[kind]


def manual_snapshot(activity, kind):
    from nonebot_plugin_xiuxian_2.features.daily.activity_source import OPERATION_TABLES

    table = OPERATION_TABLES[kind]
    projection = {"task": "activity_task_progress", "pass": "activity_pass_reward_claim",
                  "boss_milestone": "activity_boss_milestone_claim", "boss_rank": "activity_boss_rank_claim"}[kind]
    with DatabaseUnitOfWork(activity.db, read_only=True) as uow:
        rows = [dict(row) for row in uow.query_all(f"SELECT * FROM {table} ORDER BY rowid")]
        requests = [dict(row) for row in uow.query_all("SELECT * FROM activity_fixed_claim_requests ORDER BY rowid")]
        reservations = [dict(row) for row in uow.query_all(
            f"SELECT * FROM {table.replace('operations', 'reservations')} ORDER BY rowid")]
        assets = [dict(row) for row in uow.query_all("SELECT * FROM back ORDER BY rowid")]
    database = activity.source.applications[kind].repository.activity_database
    with DatabaseUnitOfWork(database, read_only=True) as uow:
        projected = [dict(row) for row in uow.query_all(f"SELECT * FROM {projection} ORDER BY rowid")]
    return claim_balance(activity.db), rows, requests, reservations, assets, projected


def start_manual_state(activity, kind, state, monkeypatch):
    from nonebot_plugin_xiuxian_2.features.daily.activity_source import OPERATION_TABLES

    if state == "granted":
        legacy = activity.db.parent / "manual-activity.db"
        with DatabaseUnitOfWork(legacy, immediate=True) as uow:
            apply_activity_state_schema(uow)
            uow.execute("INSERT INTO activity_task_progress(activity_key,user_id,scope_type,scope_key,"
                        "task_key,progress,target) VALUES('spring','u1','daily','2026-10-15','work',1,1)")
            uow.execute("INSERT INTO activity_pass_balance(activity_key,user_id,exp,total_exp,level) "
                        "VALUES('spring','u1',0,100,1)")
            uow.execute("INSERT INTO activity_boss_milestone(activity_key,milestone_key) VALUES('boss','m1')")
            uow.execute("INSERT INTO activity_boss_damage(activity_key,user_id,total_damage) VALUES('boss','u1',100)")
        application = activity.source.applications[kind]
        activity.source.applications[kind] = type(application)(activity.db, legacy, clock=activity.source.clock)
    entry = manual_entry(activity, kind, monkeypatch)
    table = OPERATION_TABLES[kind]
    with DatabaseUnitOfWork(activity.db, immediate=True) as uow:
        if state == "rejected":
            uow.execute("DELETE FROM user_xiuxian WHERE user_id='u1'")
        else:
            blocked = "granted" if state == "started" else "applied"
            uow.execute(f"CREATE TRIGGER hold_manual_state BEFORE UPDATE OF status ON {table} "
                        f"WHEN NEW.status='{blocked}' BEGIN SELECT RAISE(IGNORE); END")
    if state == "rejected":
        assert not entry("u1", query=manual_query(kind), operation_id="manual")[0]
    else:
        with pytest.raises(DomainError):
            entry("u1", query=manual_query(kind), operation_id="manual")
    with DatabaseUnitOfWork(activity.db, immediate=True) as uow:
        assert uow.query_one(f"SELECT status FROM {table} WHERE operation_id='manual'")["status"] == state
        if state == "rejected":
            uow.execute("INSERT INTO user_xiuxian VALUES('u1',10)")
        else:
            uow.execute("DROP TRIGGER hold_manual_state")
    return entry


@pytest.mark.parametrize("kind", KINDS)
@pytest.mark.parametrize("state", ("started", "granted", "rejected"))
@pytest.mark.parametrize("changed_query", ("other", ""))
def test_manual_non_applied_request_cannot_change_selection(activity, kind, state, changed_query, monkeypatch):
    entry = start_manual_state(activity, kind, state, monkeypatch)
    before = manual_snapshot(activity, kind)
    reply = entry("u1", query=changed_query, operation_id="manual")
    assert not reply[0] and "冲突" in reply[1], reply
    assert manual_snapshot(activity, kind) == before


@pytest.mark.parametrize("kind", KINDS)
def test_manual_all_cannot_be_replayed_as_exact_even_with_one_instance(activity, kind, monkeypatch):
    entry = manual_entry(activity, kind, monkeypatch)
    assert entry("u1", operation_id="manual")[0]
    before = manual_snapshot(activity, kind)
    reply = entry("u1", query=manual_query(kind), operation_id="manual")
    assert not reply[0] and "冲突" in reply[1], reply
    assert manual_snapshot(activity, kind) == before


@pytest.mark.parametrize("kind,first,alias", (
    ("task", "work", "悬赏"), ("task", "daily", "每日"),
    ("pass", "1", "Lv.1"), ("pass", "1", "lv.1"), ("pass", "1", "初阶"),
))
def test_manual_saved_selection_accepts_proven_alias_without_new_config(activity, kind, first, alias, monkeypatch):
    entry = manual_entry(activity, kind, monkeypatch)
    assert entry("u1", query=first, operation_id="manual")[0]
    before = manual_snapshot(activity, kind)
    activity.cfg.clear()
    reply = entry("u1", query=alias, operation_id="manual")
    assert reply[0], reply
    assert manual_snapshot(activity, kind) == before


@pytest.mark.parametrize("kind", KINDS)
def test_legacy_manual_empty_selector_is_not_proof_of_all(activity, kind, monkeypatch):
    plan = candidate(activity, kind)
    assert activity.source.claim(activity.actor, "manual", plan.payload).status == "applied"
    entry = manual_entry(activity, kind, monkeypatch)
    before = manual_snapshot(activity, kind)
    reply = entry("u1", operation_id="manual")
    assert not reply[0] and "原" in reply[1] and "核对" in reply[1], reply
    assert manual_snapshot(activity, kind) == before


@pytest.mark.parametrize("kind", KINDS)
@pytest.mark.parametrize("state", ("granted", "applied"))
def test_manual_bad_domain_receipt_is_not_hidden_by_success_ledger(activity, kind, state, monkeypatch):
    from nonebot_plugin_xiuxian_2.features.daily.activity_source import OPERATION_TABLES

    entry = manual_entry(activity, kind, monkeypatch)
    assert entry("u1", query=manual_query(kind), operation_id="manual")[0]
    with DatabaseUnitOfWork(activity.db, immediate=True) as uow:
        uow.execute(f"UPDATE {OPERATION_TABLES[kind]} SET status=?,result_json='{{}}' WHERE operation_id='manual'",
                    (state,))
    before = manual_snapshot(activity, kind)
    reply = entry("u1", query=manual_query(kind), operation_id="manual")
    assert not reply[0] and "记录" in reply[1], reply
    assert manual_snapshot(activity, kind) == before


@pytest.mark.parametrize("kind,alias", (("task", "悬赏"), ("pass", "Lv.1")))
@pytest.mark.parametrize("state", ("started", "granted"))
def test_manual_proven_alias_resumes_original_pending_request(activity, kind, alias, state, monkeypatch):
    entry = start_manual_state(activity, kind, state, monkeypatch)
    if state == "granted":
        activity.cfg.clear()
    reply = entry("u1", query=alias, operation_id="manual")
    assert reply[0], reply
    assert claim_balance(activity.db) == 110


@pytest.mark.parametrize("kind", KINDS)
def test_legacy_manual_proven_exact_selection_replays_without_new_config(activity, kind, monkeypatch):
    plan = candidate(activity, kind)
    assert activity.source.claim(activity.actor, "manual", plan.payload).status == "applied"
    entry = manual_entry(activity, kind, monkeypatch)
    before = manual_snapshot(activity, kind)
    activity.cfg.clear()
    assert entry("u1", query=manual_query(kind), operation_id="manual")[0]
    assert manual_snapshot(activity, kind) == before


@pytest.mark.parametrize("first,changed", (("daily", "work"), ("悬", "悬赏")))
def test_manual_group_or_fuzzy_selection_is_not_rewritten_as_exact(activity, first, changed, monkeypatch):
    entry = manual_entry(activity, "task", monkeypatch)
    assert entry("u1", query=first, operation_id="manual")[0]
    before = manual_snapshot(activity, "task")
    reply = entry("u1", query=changed, operation_id="manual")
    assert not reply[0] and "冲突" in reply[1], reply
    assert manual_snapshot(activity, "task") == before


def test_manual_all_replay_never_adds_later_completed_instances(activity, monkeypatch):
    entry = manual_entry(activity, "task", monkeypatch)
    assert entry("u1", operation_id="manual")[0]
    activity.cfg["daily_tasks"].append({**activity.cfg["daily_tasks"][0], "key": "second", "name": "第二项"})
    with DatabaseUnitOfWork(activity.db, immediate=True) as uow:
        uow.execute("INSERT INTO activity_task_progress(activity_key,user_id,scope_type,scope_key,"
                    "task_key,progress,target) VALUES('spring','u1','daily','2026-10-15','second',1,1)")
    before = manual_snapshot(activity, "task")
    assert entry("u1", operation_id="manual")[0]
    assert manual_snapshot(activity, "task") == before
    assert entry("u1", operation_id="new-manual")[0]
    assert claim_balance(activity.db) == 210


@pytest.mark.parametrize("kind", KINDS)
@pytest.mark.parametrize("part", ("actor", "item"))
def test_domain_asset_duplicates_are_local_and_never_granted(activity, kind, part):
    activity.rewards.append({"type": "item", "id": 7, "name": "宝物", "quantity": 1})
    plan = candidate(activity, kind)
    with DatabaseUnitOfWork(activity.db, immediate=True) as uow:
        if part == "actor":
            uow.execute("ALTER TABLE user_xiuxian RENAME TO original_users")
            uow.execute("CREATE TABLE user_xiuxian(user_id TEXT,stone INTEGER)")
            uow.execute("INSERT INTO user_xiuxian VALUES('u1',10),('u1',10),('u2',10)")
        else:
            uow.execute("ALTER TABLE back RENAME TO original_back")
            uow.execute("CREATE TABLE back(user_id TEXT,goods_id INTEGER,goods_name TEXT,goods_type TEXT,"
                        "goods_num INTEGER,bind_num INTEGER,create_time TEXT,update_time TEXT)")
            uow.execute("INSERT INTO back VALUES('u1',7,'宝物','item',1,1,'',''),"
                        "('u1',7,'宝物','item',1,1,'',''),('u2',7,'宝物','item',1,1,'','')")
    result = activity.source.claim(activity.actor, "duplicate", plan.payload)
    assert result.status == "rejected"
    assert result.reason == ("activity_reward_actor_duplicate" if part == "actor" else "activity_reward_inventory_duplicate")
    assert result.subject == ("actor" if part == "actor" else "item:7")
    assert claim_balance(activity.db) == 10
    with DatabaseUnitOfWork(activity.db, read_only=True) as uow:
        assert all(row["goods_num"] == 1 for row in uow.query_all("SELECT goods_num FROM back"))


@pytest.mark.parametrize("kind", KINDS)
def test_zero_stone_reward_preserves_unsafe_legacy_real_and_other_users_inventory(activity, kind):
    activity.rewards[:] = [{"type": "item", "id": 7, "name": "宝物", "quantity": 1}]
    plan = candidate(activity, kind)
    with DatabaseUnitOfWork(activity.db, immediate=True) as uow:
        uow.execute("UPDATE user_xiuxian SET stone=?", (float(10**30),))
        uow.execute("INSERT INTO back VALUES('u2',7,'宝物','item',1,1,'','')")
        before = dict(uow.query_one("SELECT stone,typeof(stone) AS storage FROM user_xiuxian WHERE user_id='u1'"))
        assert before["storage"] == "real"
    assert activity.source.claim(activity.actor, "item-only", plan.payload).status == "applied"
    with DatabaseUnitOfWork(activity.db, read_only=True) as uow:
        assert dict(uow.query_one("SELECT stone,typeof(stone) AS storage FROM user_xiuxian WHERE user_id='u1'")) == before
        assert uow.query_one("SELECT goods_num FROM back WHERE user_id='u2'")["goods_num"] == 1


@pytest.mark.parametrize("kind", KINDS)
def test_positive_stone_reward_rejects_unsafe_real_without_granting_items(activity, kind):
    activity.rewards.append({"type": "item", "id": 7, "name": "宝物", "quantity": 1})
    plan = candidate(activity, kind)
    with DatabaseUnitOfWork(activity.db, immediate=True) as uow:
        uow.execute("UPDATE user_xiuxian SET stone=?", (float(10**30),))
        before = dict(uow.query_one("SELECT stone,typeof(stone) AS storage FROM user_xiuxian"))
        assert before["storage"] == "real"
    result = activity.source.claim(activity.actor, "unsafe-real", plan.payload)
    assert result.status == "rejected"
    assert result.reason == "stone_precision_lost_real"
    assert result.subject == "actor"
    with DatabaseUnitOfWork(activity.db, read_only=True) as uow:
        assert dict(uow.query_one("SELECT stone,typeof(stone) AS storage FROM user_xiuxian")) == before
        assert not uow.query_all("SELECT * FROM back")


@pytest.mark.parametrize("kind", KINDS)
def test_safe_real_legacy_column_accepts_exact_stone_reward(activity, kind):
    plan = candidate(activity, kind)
    with DatabaseUnitOfWork(activity.db, immediate=True) as uow:
        uow.execute("DROP TABLE user_xiuxian")
        uow.execute("CREATE TABLE user_xiuxian(user_id TEXT PRIMARY KEY,stone REAL)")
        uow.execute("INSERT INTO user_xiuxian VALUES('u1',10.0)")
        assert uow.query_one("SELECT typeof(stone) AS storage FROM user_xiuxian")["storage"] == "real"
    assert activity.source.claim(activity.actor, "safe-real", plan.payload).status == "applied"
    assert claim_balance(activity.db) == 110


@pytest.mark.parametrize("kind", KINDS)
@pytest.mark.parametrize("saved_request", ("{", "[]", "{}"))
def test_legacy_manual_bad_request_cannot_be_hidden_by_success_ledger(activity, kind, saved_request, monkeypatch):
    from nonebot_plugin_xiuxian_2.features.daily.activity_source import OPERATION_TABLES

    plan = candidate(activity, kind)
    assert activity.source.claim(activity.actor, "manual", plan.payload).status == "applied"
    with DatabaseUnitOfWork(activity.db, immediate=True) as uow:
        uow.execute(f"UPDATE {OPERATION_TABLES[kind]} SET request_json=? WHERE operation_id='manual'", (saved_request,))
    before = manual_snapshot(activity, kind)
    reply = manual_entry(activity, kind, monkeypatch)("u1", query=manual_query(kind), operation_id="manual")
    assert not reply[0] and "原" in reply[1] and "核对" in reply[1], reply
    assert manual_snapshot(activity, kind) == before


def test_manual_ambiguous_frozen_name_is_not_reinterpreted_as_one_exact_task(activity, monkeypatch):
    with DatabaseUnitOfWork(activity.db, immediate=True) as uow:
        activity.cfg["daily_tasks"].append({**activity.cfg["daily_tasks"][0], "key": "second"})
        uow.execute("INSERT INTO activity_task_progress(activity_key,user_id,scope_type,scope_key,"
                    "task_key,progress,target) VALUES('spring','u1','daily','2026-10-15','second',1,1)")
    entry = manual_entry(activity, "task", monkeypatch)
    assert entry("u1", query="悬赏", operation_id="ambiguous")[0]
    before = manual_snapshot(activity, "task")
    reply = entry("u1", query="work", operation_id="ambiguous")
    assert not reply[0] and "冲突" in reply[1], reply
    assert entry("u1", query="悬赏", operation_id="ambiguous")[0]
    assert manual_snapshot(activity, "task") == before


@pytest.mark.parametrize("kind", KINDS)
def test_large_item_reward_and_balances_are_exact_across_int64(activity, kind):
    from nonebot_plugin_xiuxian_2.core.numeric import bind_sqlite_param, require_exact_integer

    large = 10**30 + 123
    activity.rewards.append({"type": "item", "id": 7, "name": "宝物", "quantity": large})
    activity.source.max_goods_num = large * 2
    with DatabaseUnitOfWork(activity.db, immediate=True) as uow:
        uow.execute("UPDATE user_xiuxian SET stone=?", (bind_sqlite_param(2**63, exact=True),))
    plan = candidate(activity, kind)
    assert activity.source.claim(activity.actor, "large-item", plan.payload).status == "applied"
    with DatabaseUnitOfWork(activity.db, read_only=True) as uow:
        stone = uow.query_one("SELECT stone FROM user_xiuxian WHERE user_id='u1'")["stone"]
        assert require_exact_integer(stone, field="stone", subject="actor") == 2**63 + 100
        item = uow.query_one("SELECT goods_num,bind_num FROM back WHERE user_id='u1' AND goods_id=7")
        assert require_exact_integer(item["goods_num"], field="goods_num", subject="item:7") == large
        assert require_exact_integer(item["bind_num"], field="bind_num", subject="item:7") == large


@pytest.mark.parametrize("kind", ["task", "pass", "boss_milestone"])
def test_manual_batch_preserves_all_or_nothing(activity, kind, monkeypatch):
    entry = manual_entry(activity, kind, monkeypatch)
    with DatabaseUnitOfWork(activity.db, immediate=True) as uow:
        if kind == "task":
            activity.cfg["daily_tasks"].append({**activity.cfg["daily_tasks"][0], "key": "second", "name": "第二项"})
            uow.execute("INSERT INTO activity_task_progress(activity_key,user_id,scope_type,scope_key,"
                        "task_key,progress,target) VALUES('spring','u1','daily','2026-10-15','second',1,1)")
        elif kind == "pass":
            activity.cfg["extensions"]["activity_pass"]["level_rewards"].append(
                {"level": 2, "name": "第二项", "reward": "灵石x100"})
            uow.execute("UPDATE activity_pass_balance SET total_exp=200,level=2")
        else:
            activity.cfg["gameplay_activities"][0]["server_milestones"].append(
                {"key": "m2", "name": "第二项", "hp_percent": 10, "reward": "灵石x100"})
            uow.execute("INSERT INTO activity_boss_milestone(activity_key,milestone_key) VALUES('boss','m2')")
    activity.source._parse_rewards = lambda text: [{"type": "stone", "quantity": 100},
                                                  {"type": "丹药", "id": 1, "name": "药", "quantity": 5}]
    from nonebot_plugin_xiuxian_2.features.activity import service, activity_boss
    monkeypatch.setattr(service if kind in {"task", "pass"} else activity_boss,
                        "parse_reward", activity.source._parse_rewards)
    reply = entry("u1", operation_id="batch")
    assert not reply[0], reply
    assert claim_balance(activity.db) == 10
    with DatabaseUnitOfWork(activity.db, read_only=True) as uow:
        assert not uow.query_all("SELECT * FROM back")
