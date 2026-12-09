from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
from datetime import datetime, timezone
import os
import json
import time
from types import SimpleNamespace

import nonebot
import pytest

nonebot.init()

from .activity_claim_fixture import seed_claim_assets, claim_balance
from nonebot_plugin_xiuxian_2.core.errors import DomainError
from nonebot_plugin_xiuxian_2.core.numeric import bind_sqlite_param, require_exact_integer
from nonebot_plugin_xiuxian_2.features.activity.application import ActivityApplication
from nonebot_plugin_xiuxian_2.features.activity.migrations import apply_activity_state_schema
from nonebot_plugin_xiuxian_2.features.activity.stage_claim_application import ActivityStageClaimApplication
from nonebot_plugin_xiuxian_2.features.activity.rank_claim_application import ActivityRankClaimApplication
from nonebot_plugin_xiuxian_2.features.activity.presentation import activity_config
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork, OperationLedger


@pytest.fixture(params=["stage", "rank"])
def fixed(request, tmp_path):
    database = tmp_path / "game.db"
    with DatabaseUnitOfWork(database, immediate=True) as uow:
        apply_activity_state_schema(uow)
        OperationLedger().ensure_schema(uow)
        uow.execute("INSERT INTO activity_sign_log(user_id,sign_date,create_time) "
                    "VALUES('u1','2026-09-15','2026-09-15 10:00:00')")
        uow.execute("INSERT INTO activity_point_balance(activity_key,user_id,total_points) VALUES('spring','u1',100)")
    seed_claim_assets(database, 10)
    cfg = {"template_key": "spring", "enabled": True, "name": "春日", "start_time": "0", "end_time": "无限",
           "extensions": {"stages": [
               {"key": "ended", "name": "攻坚期", "start_time": "2026-09-01", "end_time": "2026-10-01",
                "features": ["sign"], "rewards": [{"key": "gift", "name": "阶段礼", "reward": "灵石x100"}]},
               {"key": "live", "name": "领奖期", "start_time": "0", "end_time": "无限", "features": ["claim"]}],
               "rank": {"boards": [{"key": "points", "label": "积分榜", "source": "points", "limit": 10}],
                        "rewards": [{"board": "points", "rank_min": 1, "rank_max": 1, "key": "champion",
                                     "name": "榜首", "reward": "灵石x100"}]}}}
    rewards = [{"type": "stone", "quantity": 100}, {"type": "丹药", "id": 1, "name": "丹药", "quantity": 2}]
    kind = request.param
    factory = ActivityStageClaimApplication if kind == "stage" else ActivityRankClaimApplication
    app = factory(database, clock=SimpleNamespace(now=lambda: datetime(2026, 10, 15, 12)),
                  config_loader=lambda: cfg, reward_parser=lambda text: deepcopy(rewards), max_goods_num=9)
    return SimpleNamespace(db=database, app=app, cfg=cfg, kind=kind, rewards=rewards)


def rows(fixed, sql):
    with DatabaseUnitOfWork(fixed.db, read_only=True) as uow:
        return uow.query_all(sql)


def execute(fixed, sql):
    with DatabaseUnitOfWork(fixed.db, immediate=True) as uow:
        uow.execute(sql)


def test_real_assets_and_replay_survive_config_and_gate_changes(fixed):
    first = fixed.app.claim("u1", operation_id="one")
    assert first[0], first
    assert claim_balance(fixed.db) == 110
    assert rows(fixed, "SELECT goods_num,bind_num FROM back") == [{"goods_num": 2, "bind_num": 2}]
    fixed.cfg["enabled"] = False
    fixed.rewards[0]["quantity"] = 999
    assert fixed.app.claim("u1", operation_id="one") == first
    assert claim_balance(fixed.db) == 110


@pytest.mark.parametrize("table,event,reason", [
    ("claim", "INSERT", "claim"), ("activity_fixed_claim_plans", "UPDATE", "receipt"),
    ("activity_fixed_claim_requests", "UPDATE", "receipt"), ("back", "INSERT", "item"),
    ("user_xiuxian", "UPDATE", "stone"),
])
def test_silent_write_rejection_rolls_back_all_assets_and_can_retry(fixed, table, event, reason):
    table = f"activity_{fixed.kind}_claim" if table == "claim" else table
    execute(fixed, f"CREATE TRIGGER refuse BEFORE {event} ON {table} BEGIN SELECT RAISE(IGNORE); END")
    with pytest.raises(DomainError, match="保存失败") as error:
        fixed.app.claim("u1", operation_id="one")
    assert error.value.details["reason"] == f"activity_fixed_{reason}_write_rejected"
    assert claim_balance(fixed.db) == 10
    assert not rows(fixed, "SELECT * FROM back")
    assert not rows(fixed, f"SELECT * FROM activity_{fixed.kind}_claim")
    assert rows(fixed, "SELECT result_json FROM activity_fixed_claim_requests") == [{"result_json": ""}]
    execute(fixed, "DROP TRIGGER refuse")
    fixed.rewards[0]["quantity"] = 999
    assert fixed.app.claim("u1", operation_id="one")[0]
    assert claim_balance(fixed.db) == 110


def test_inventory_full_and_new_message_use_original_reward(fixed):
    execute(fixed, "INSERT INTO back(user_id,goods_id,goods_name,goods_type,goods_num,bind_num) VALUES('u1',1,'丹药','丹药',9,0)")
    result = fixed.app.claim("u1", operation_id="one", detailed_result=True)
    assert result["reason"] == "inventory_full"
    assert claim_balance(fixed.db) == 10
    fixed.rewards[0]["quantity"] = 999
    execute(fixed, "UPDATE back SET goods_num=0")
    assert fixed.app.claim("u1", operation_id="two")[0]
    assert claim_balance(fixed.db) == 110
    assert fixed.app.claim("u1", operation_id="one")[0]
    assert claim_balance(fixed.db) == 110


@pytest.mark.parametrize("value", [2**53 - 1, 2**63 - 1, 2**63, 10**30])
def test_exact_large_balances(fixed, value):
    with DatabaseUnitOfWork(fixed.db, immediate=True) as uow:
        uow.execute("UPDATE user_xiuxian SET stone=?", (bind_sqlite_param(value, exact=True),))
    assert fixed.app.claim("u1", operation_id="one")[0]
    assert require_exact_integer(claim_balance(fixed.db), field="stone", subject="actor") == value + 100


def test_unsafe_real_refuses_whole_reward(fixed):
    execute(fixed, "UPDATE user_xiuxian SET stone=1e30")
    with pytest.raises(DomainError) as error:
        fixed.app.claim("u1", operation_id="one")
    assert error.value.details["reason"] == "stone_precision_lost_real"
    assert not rows(fixed, "SELECT * FROM back")
    assert not rows(fixed, f"SELECT * FROM activity_{fixed.kind}_claim")


def test_item_only_reward_preserves_unrelated_unsafe_stone(fixed):
    execute(fixed, "UPDATE user_xiuxian SET stone=1e30")
    fixed.rewards.pop(0)
    assert fixed.app.claim("u1", operation_id="one")[0]
    assert claim_balance(fixed.db) == 1e30
    assert isinstance(claim_balance(fixed.db), float)


def test_late_receipt_trigger_restoring_balance_is_detected(fixed):
    execute(fixed, "CREATE TRIGGER tamper AFTER UPDATE ON activity_fixed_claim_requests "
                  "BEGIN UPDATE user_xiuxian SET stone=10; END")
    with pytest.raises(DomainError) as error:
        fixed.app.claim("u1", operation_id="one")
    assert error.value.details["reason"] == "activity_fixed_stone_write_rejected"
    assert not rows(fixed, "SELECT * FROM back")
    assert not rows(fixed, f"SELECT * FROM activity_{fixed.kind}_claim")


def test_concurrent_messages_do_not_duplicate_instance(fixed):
    with ThreadPoolExecutor(max_workers=2) as pool:
        replies = list(pool.map(lambda op: fixed.app.claim("u1", operation_id=op), ["one", "two"]))
    assert any(reply[0] for reply in replies)
    assert claim_balance(fixed.db) == 110
    assert rows(fixed, "SELECT goods_num FROM back") == [{"goods_num": 2}]
    assert len(rows(fixed, f"SELECT * FROM activity_{fixed.kind}_claim")) == 1


def test_legacy_claim_blocks_new_delivery(fixed):
    if fixed.kind == "stage":
        execute(fixed, "INSERT INTO activity_stage_claim(activity_key,user_id,stage_key) VALUES('spring','u1','ended')")
    else:
        execute(fixed, "INSERT INTO activity_rank_claim(activity_key,user_id,board_key,tier_key) VALUES('spring','u1','points','champion')")
    assert not fixed.app.claim("u1", operation_id="one")[0]
    assert claim_balance(fixed.db) == 10


def test_outer_ledger_failure_restores_domain_receipt(fixed, monkeypatch):
    monkeypatch.setattr(activity_config, "load_config", lambda: fixed.cfg)
    outer = ActivityApplication(fixed.db)
    action = f"claim_{fixed.kind}_rewards"
    outer.repository.handlers[action] = lambda **kw: fixed.app.claim(
        kw["user_id"], operation_id=kw["operation_id"], detailed_result=True)
    original = outer.ledger.finish
    monkeypatch.setattr(outer.ledger, "finish", lambda *_: (_ for _ in ()).throw(RuntimeError("lost ledger write")))
    with pytest.raises(RuntimeError, match="lost ledger write"):
        outer.execute(operation_id="one", user_id="u1", payload={"action": action})
    assert claim_balance(fixed.db) == 110
    monkeypatch.setattr(outer.ledger, "finish", original)
    fixed.cfg["enabled"] = False
    assert outer.execute(operation_id="one", user_id="u1", payload={"action": action}).ok
    assert claim_balance(fixed.db) == 110


def test_frozen_rank_rechecks_position_and_stage_rechecks_evidence(fixed, monkeypatch):
    original = fixed.app.fixed.repository.prepare
    def prepare(*args):
        original(*args)
        if fixed.kind == "rank":
            execute(fixed, "INSERT INTO activity_point_balance(activity_key,user_id,total_points) VALUES('spring','u2',200)")
        else:
            execute(fixed, "DELETE FROM activity_sign_log")
    monkeypatch.setattr(fixed.app.fixed.repository, "prepare", prepare)
    result = fixed.app.claim("u1", operation_id="one", detailed_result=True)
    assert result["reason"] == ("rank_tier_no_longer_eligible" if fixed.kind == "rank" else "stage_not_participant")
    assert claim_balance(fixed.db) == 10


def test_pending_old_activity_is_not_retargeted(fixed):
    execute(fixed, "CREATE TRIGGER refuse BEFORE INSERT ON back BEGIN SELECT RAISE(IGNORE); END")
    with pytest.raises(DomainError):
        fixed.app.claim("u1", operation_id="one")
    execute(fixed, "DROP TRIGGER refuse")
    fixed.cfg["template_key"] = "summer"
    result = fixed.app.claim("u1", operation_id="one", detailed_result=True)
    assert result["reason"] == "activity_instance_expired"
    assert claim_balance(fixed.db) == 10


def add_second_instance(fixed):
    if fixed.kind == "stage":
        second = deepcopy(fixed.cfg["extensions"]["stages"][0])
        second.update(key="ended2", name="第二阶段")
        fixed.cfg["extensions"]["stages"].insert(1, second)
    else:
        rank = fixed.cfg["extensions"]["rank"]
        rank["boards"].append({"key": "sign", "label": "签到榜", "source": "sign", "limit": 10})
        rank["rewards"].append({**rank["rewards"][0], "board": "sign"})
        execute(fixed, "INSERT INTO activity_user(user_id,sign_days) VALUES('u1',5)")


def test_same_message_never_claims_later_instance(fixed):
    first = fixed.app.claim("u1", operation_id="one")
    add_second_instance(fixed)
    assert fixed.app.claim("u1", operation_id="one") == first
    assert claim_balance(fixed.db) == 110
    assert fixed.app.claim("u1", operation_id="two")[0]
    assert claim_balance(fixed.db) == 210


def test_failure_in_second_instance_rolls_back_first(fixed):
    add_second_instance(fixed)
    column, value = ("stage_key", "ended2") if fixed.kind == "stage" else ("board_key", "sign")
    execute(fixed, f"CREATE TRIGGER refuse BEFORE INSERT ON activity_{fixed.kind}_claim "
                  f"WHEN NEW.{column}='{value}' BEGIN SELECT RAISE(IGNORE); END")
    with pytest.raises(DomainError, match="领取标记保存失败"):
        fixed.app.claim("u1", operation_id="one")
    assert claim_balance(fixed.db) == 10
    assert not rows(fixed, "SELECT * FROM back")
    assert not rows(fixed, f"SELECT * FROM activity_{fixed.kind}_claim")
    execute(fixed, "DROP TRIGGER refuse")
    assert fixed.app.claim("u1", operation_id="one")[0]
    assert claim_balance(fixed.db) == 210


def test_other_player_cannot_replay_receipt(fixed):
    assert fixed.app.claim("u1", operation_id="one")[0]
    result = fixed.app.claim("u2", operation_id="one", detailed_result=True)
    assert result["status"] == "rejected"
    assert result["reason"] == "conflict"
    assert claim_balance(fixed.db) == 110


@pytest.mark.parametrize("receipt", ["{}", "[]", '{"status":"applied","results":[]}'])
def test_corrupt_request_receipt_never_regrants(fixed, receipt):
    assert fixed.app.claim("u1", operation_id="one")[0]
    with DatabaseUnitOfWork(fixed.db, immediate=True) as uow:
        uow.execute("UPDATE activity_fixed_claim_requests SET result_json=?", (receipt,))
    with pytest.raises(DomainError) as error:
        fixed.app.fixed.repository.settle("one", "u1", fixed.kind, "", fixed.app._validate, "2026-10-15")
    assert error.value.details["reason"] == "activity_claim_receipt_unreadable"
    assert claim_balance(fixed.db) == 110
    assert len(rows(fixed, f"SELECT * FROM activity_{fixed.kind}_claim")) == 1


@pytest.mark.parametrize("damage", ["duplicate", "reward", "operation"])
def test_valid_shaped_aggregate_receipt_is_bound_to_actual_instances(fixed, damage):
    assert fixed.app.claim("u1", operation_id="one")[0]
    receipt = json.loads(rows(fixed, "SELECT result_json FROM activity_fixed_claim_requests")[0]["result_json"])
    if damage == "duplicate":
        receipt["results"].append(deepcopy(receipt["results"][0]))
    elif damage == "reward":
        receipt["results"][0]["rewards"][0]["quantity"] = 999
    else:
        receipt["results"][0]["operation_id"] = "other"
    with DatabaseUnitOfWork(fixed.db, immediate=True) as uow:
        uow.execute("UPDATE activity_fixed_claim_requests SET result_json=?", (json.dumps(receipt),))
    with pytest.raises(DomainError) as error:
        fixed.app.fixed.repository.settle("one", "u1", fixed.kind, "", fixed.app._validate, "2026-10-15")
    assert error.value.details["reason"] == "activity_claim_receipt_unreadable"
    assert claim_balance(fixed.db) == 110


@pytest.mark.parametrize("part", ["plan", "request"])
def test_prepare_write_refusal_never_grants(fixed, part):
    table = "activity_fixed_claim_plans" if part == "plan" else "activity_fixed_claim_requests"
    execute(fixed, f"CREATE TRIGGER refuse BEFORE INSERT ON {table} BEGIN SELECT RAISE(IGNORE); END")
    with pytest.raises(DomainError) as error:
        fixed.app.claim("u1", operation_id="one")
    assert error.value.details["reason"] == f"activity_fixed_{part}_write_rejected"
    assert not rows(fixed, "SELECT * FROM activity_fixed_claim_plans")
    assert claim_balance(fixed.db) == 10


def test_late_prepare_trigger_cannot_change_fixed_plan(fixed):
    execute(fixed, "CREATE TRIGGER tamper AFTER INSERT ON activity_fixed_claim_requests "
                  "BEGIN UPDATE activity_fixed_claim_plans SET plan_json='{}'; END")
    with pytest.raises(DomainError) as error:
        fixed.app.claim("u1", operation_id="one")
    assert error.value.details["reason"] == "activity_fixed_plan_write_rejected"
    assert not rows(fixed, "SELECT * FROM activity_fixed_claim_plans")
    assert claim_balance(fixed.db) == 10


def test_changed_query_cannot_reuse_original_message(fixed):
    assert fixed.app.claim("u1", operation_id="one")[0]
    assert fixed.app.claim("u1", operation_id="one", query="other", detailed_result=True)["reason"] == "conflict"


def test_migration_registered_in_game_database_and_idempotent(fixed):
    from nonebot_plugin_xiuxian_2.plugin import build_migrations, migrations_for_database

    migrations = migrations_for_database(build_migrations(), "game_db")
    migration = next(row for row in migrations if row.version == "activity_reward.013")
    with DatabaseUnitOfWork(fixed.db, immediate=True) as uow:
        migration.apply(uow)
        migration.apply(uow)
    assert fixed.app.claim("u1", operation_id="one")[0]


def test_missing_player_and_invalid_reward_are_specific_refusals(fixed):
    execute(fixed, "DELETE FROM user_xiuxian")
    result = fixed.app.claim("u1", operation_id="one", detailed_result=True)
    assert result["reason"] == "activity_reward_user_missing"
    assert not rows(fixed, f"SELECT * FROM activity_{fixed.kind}_claim")


def test_default_parser_failure_never_creates_partial_plan(fixed):
    fixed.app.fixed.reward_parser = lambda _: []
    result = fixed.app.claim("u1", operation_id="one", detailed_result=True)
    assert result["reason"] == "activity_reward_config_invalid"
    assert not rows(fixed, "SELECT * FROM activity_fixed_claim_plans")


def test_clock_used_consistently_at_stage_and_activity_boundaries(fixed):
    fixed.cfg["start_time"] = "2026-10-10"
    fixed.cfg["end_time"] = "2026-10-20"
    assert fixed.app.claim("u1", operation_id="one")[0]


@pytest.mark.parametrize("host_timezone", ["UTC", "America/Los_Angeles"])
def test_stage_and_rank_revalidate_with_business_timezone(fixed, host_timezone):
    if not hasattr(time, "tzset"):
        pytest.skip("host timezone cannot be changed in this runtime")

    previous_timezone = os.environ.get("TZ")
    try:
        os.environ["TZ"] = host_timezone
        time.tzset()

        moment = datetime(2026, 10, 14, 16, 30, tzinfo=timezone.utc)
        fixed.app.clock = SimpleNamespace(now=lambda: moment)
        frozen_plan = fixed.app.prepare_instances("u1")[0]
        fixed.cfg["end_time"] = "2026-10-14"

        with DatabaseUnitOfWork(fixed.db, read_only=True) as uow:
            with pytest.raises(DomainError) as error:
                fixed.app._validate(uow, frozen_plan)
        assert error.value.code == "activity_unavailable"
        assert error.value.details["reason"] == "activity_unavailable"
    finally:
        if previous_timezone is None:
            os.environ.pop("TZ", None)
        else:
            os.environ["TZ"] = previous_timezone
        time.tzset()


@pytest.mark.parametrize("kind,keys", [
    ("task", ["daily", "2026-10-15", "work"]),
    ("pass", [2]),
    ("boss_milestone", ["damage-1"]),
    ("boss_rank", ["1-3"]),
    ("stage", ["open"]),
    ("rank", ["points", "top-1"]),
])
def test_fixed_plan_store_supports_all_activity_claim_kinds(fixed, kind, keys):
    repository = fixed.app.fixed.repository
    plan = {
        "kind": kind,
        "activity_key": "spring",
        "keys": keys,
        "label": f"{kind} reward",
        "reward_text": "灵石x100",
        "rewards": [{"type": "stone", "quantity": 100}],
        "max_goods_num": 9,
        "evidence": {"user_id": "u1"},
    }
    reward = {"name": "奖励", "reward": "灵石x100", "reward_items": plan["rewards"]}
    if kind == "task":
        plan["request"] = {"tasks": [[keys[2], keys[0], keys[1], 1, "灵石x100", plan["rewards"], "任务"]]}
        plan["evidence"].update(progress=1, target=1)
    elif kind == "pass":
        plan["request"] = {"current_level": 2, "rewards": [{**reward, "level": 2}]}
        plan["evidence"].update(total_exp=200)
    elif kind == "boss_milestone":
        plan["request"] = {"milestones": [{**reward, "key": keys[0]}]}
        plan["evidence"].update(unlocked=True)
    elif kind == "boss_rank":
        plan["request"] = {"tiers": [{**reward, "rank_min": 1, "rank_max": 3}]}
        plan["evidence"].update(rank=1)
    elif kind == "stage":
        plan["evidence"].update(window=[None, None])
    else:
        plan["evidence"].update(position=1, source="points", tiers=[{"key": keys[1], "rank_min": 1, "rank_max": 3}])
    first = repository.freeze_plans("u1", kind, [plan])
    changed = {**plan, "label": "changed", "rewards": [{"type": "stone", "quantity": 999}]}
    replay = repository.freeze_plans("u1", kind, [changed])
    assert replay == first
    assert replay[0]["rewards"] == [{"type": "stone", "quantity": 100}]


def test_fixed_plan_store_rejects_wrong_actor_or_instance_shape(fixed):
    repository = fixed.app.fixed.repository
    wrong_actor = {
        "kind": "task", "activity_key": "spring", "keys": ["daily", "2026-10-15", "work"],
        "evidence": {"user_id": "u2"},
    }
    with pytest.raises(DomainError) as error:
        repository.freeze_plans("u1", "task", [wrong_actor])
    assert error.value.code == "activity_claim_identity_invalid"
    malformed = {**wrong_actor, "evidence": {"user_id": "u1"}, "keys": ["daily"]}
    with pytest.raises(DomainError) as error:
        repository.freeze_plans("u1", "task", [malformed])
    assert error.value.code == "activity_claim_identity_invalid"


def test_activity_business_clock_uses_shanghai_not_host_timezone():
    from datetime import timezone
    from nonebot_plugin_xiuxian_2.features.activity.activity_rules import activity_business_now

    utc = SimpleNamespace(now=lambda: datetime(2026, 10, 14, 16, 30, tzinfo=timezone.utc))
    naive = SimpleNamespace(now=lambda: datetime(2026, 10, 15, 0, 30))
    assert activity_business_now(utc) == datetime(2026, 10, 15, 0, 30)
    assert activity_business_now(naive) == datetime(2026, 10, 15, 0, 30)


def test_daily_activity_source_freezes_stage_and_rank_and_manual_claim_reuses_it(fixed):
    from nonebot_plugin_xiuxian_2.features.daily.activity_source import ActivityClaimSource
    from nonebot_plugin_xiuxian_2.features.daily.domain import DailyActor

    actor = DailyActor("bot", "u1")
    source = ActivityClaimSource(
        fixed.db,
        clock=fixed.app.clock,
        config_loader=lambda: fixed.cfg,
        reward_parser=lambda text: deepcopy(fixed.rewards),
        max_goods_num=9,
    )
    claims = source.prepare(actor)
    assert {claim.payload["plan"]["kind"] for claim in claims} == {"stage", "rank"}
    claim = next(row for row in claims if row.payload["plan"]["kind"] == fixed.kind)
    assert source.claim(actor, "daily-child", claim.payload).status == "applied"
    balance_after_daily = claim_balance(fixed.db)
    assert balance_after_daily == 110

    # The manual entry must honor the same per-instance receipt, not grant again.
    manual = fixed.app.claim("u1", operation_id="manual-after-daily", detailed_result=True)
    assert manual["status"] == "rejected"
    assert claim_balance(fixed.db) == balance_after_daily
