import ast
import asyncio
import json
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import RLock
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest

from .test_demon_claim_repository import prepare_databases, read_state
from nonebot_plugin_xiuxian_2.core.errors import DomainError
from nonebot_plugin_xiuxian_2.features.daily.application import DailyClaimApplication
from nonebot_plugin_xiuxian_2.features.daily.demon_source import DemonRewardClaimSource
from nonebot_plugin_xiuxian_2.features.daily.domain import DailyActor
from nonebot_plugin_xiuxian_2.features.daily.migrations import apply_daily_claims, apply_daily_prepare_failures
from nonebot_plugin_xiuxian_2.features.daily.repository import DailyClaimRepository
from nonebot_plugin_xiuxian_2.features.world_events.application import DemonClaimApplication
from nonebot_plugin_xiuxian_2.features.world_events.migrations import apply_demon_reward_plans
from nonebot_plugin_xiuxian_2.features.world_events.reward_plans import DemonRewardPlans
from nonebot_plugin_xiuxian_2.features.world_events.reward_settlement import build_demon_reward_plan
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork, OperationLedger


@pytest.fixture
def demon(tmp_path):
    game, player = prepare_databases(tmp_path)
    with DatabaseUnitOfWork(game) as uow:
        apply_demon_reward_plans(uow)
        apply_daily_claims(uow)
        apply_daily_prepare_failures(uow)
        uow.execute("ALTER TABLE user_xiuxian ADD COLUMN level TEXT")
        uow.execute("UPDATE user_xiuxian SET level='感气境初期'")
    records = {"realm:1:u": dict(user_id="u", realm="realm", wave=1, damage=100, reward_base_hp=100, reward_ready=1)}
    with DatabaseUnitOfWork(player) as uow:
        uow.execute("UPDATE world_event_state SET status='finished',period='day',participants=?,bosses='{}'",
                    (json.dumps(records),))
    catalog = {20010: dict(name="talisman", type="item", item_type="特殊物品"),
               7: dict(name="reward", type="item", item_type="特殊物品")}
    plans = DemonRewardPlans(game, player, item_catalog=catalog, exp_policy=lambda profile, rate: (200, 10000))
    claim = DemonClaimApplication(game, player)
    source = DemonRewardClaimSource(claim, lambda: 99, plans=plans)
    repo = DailyClaimRepository(game)
    daily = DailyClaimApplication(repo, {"demon_reward": source})
    return SimpleNamespace(game=game, player=player, plans=plans, claim=claim, source=source, repo=repo,
                           daily=daily, actor=DailyActor("bot", "u"), records=records)


def test_prepare_freezes_actual_reward_once_and_does_not_write_event(demon):
    with DatabaseUnitOfWork(demon.player, read_only=True) as uow:
        before = uow.query_all("SELECT * FROM world_event_state")
    with patch("nonebot_plugin_xiuxian_2.features.world_events.reward_plans.build_demon_reward_plan",
               wraps=build_demon_reward_plan) as builder:
        with ThreadPoolExecutor(max_workers=2) as pool:
            plans = list(pool.map(demon.plans.prepare, ["u", "u"]))
        assert plans[0] == plans[1]
        assert builder.call_count == 1
        with DatabaseUnitOfWork(demon.game) as uow:
            uow.execute("UPDATE user_xiuxian SET exp=9000")
        assert demon.plans.prepare("u") == plans[0]
        assert builder.call_count == 1
    assert plans[0]["records"] == demon.records
    assert plans[0]["request"]["expected_claimed"] == {}
    with DatabaseUnitOfWork(demon.player, read_only=True) as uow:
        assert uow.query_all("SELECT * FROM world_event_state") == before
        assert uow.query_all("SELECT * FROM statistics") == []


def test_manual_and_aggregate_share_reward_and_do_not_double_grant(demon):
    frozen = demon.source.prepare(demon.actor)[0]
    demon.repo.create(demon.actor, "parent", "all", [frozen], 1)
    assert demon.claim.claim(operation_id="manual", user_id="u", **frozen.payload).ok
    before = read_state(demon.game, demon.player)
    batch, _ = demon.daily.resume(demon.actor, "parent", "all")
    assert batch.steps[0]["status"] == "already_claimed"
    assert read_state(demon.game, demon.player) == before
    assert demon.source.prepare(demon.actor) == ()


def test_parent_retry_restores_domain_receipt_after_outer_ledger_failure(demon):
    finish = OperationLedger.finish
    interrupted = []

    def fail_once(ledger, uow, outcome):
        if outcome.action == DemonClaimApplication.action and not interrupted:
            interrupted.append(True)
            raise RuntimeError("reply receipt interrupted")
        return finish(ledger, uow, outcome)

    with patch.object(OperationLedger, "finish", fail_once):
        assert demon.daily.claim(demon.actor, "parent").status == "retryable"
    before = read_state(demon.game, demon.player)
    assert demon.daily.claim(demon.actor, "parent").status == "completed"
    assert read_state(demon.game, demon.player) == before


def test_full_inventory_retries_same_reward_after_new_message(demon):
    plan = demon.plans.prepare("u")
    with DatabaseUnitOfWork(demon.game) as uow:
        uow.execute("INSERT INTO back VALUES('u',20010,'talisman','item',99,'','',99)")
    assert demon.daily.claim(demon.actor, "full").status == "partial"
    with DatabaseUnitOfWork(demon.game) as uow:
        uow.execute("DELETE FROM back")
    with patch("nonebot_plugin_xiuxian_2.features.world_events.reward_plans.build_demon_reward_plan",
               side_effect=AssertionError("must not redraw")):
        assert demon.plans.prepare("u") == plan
        assert demon.daily.claim(demon.actor, "room").status == "completed"


@pytest.mark.parametrize("claimed", [{"other": True}, {"realm:1:u": True}])
def test_other_claims_are_preserved_and_legacy_own_claims_block_duplicates(demon, claimed):
    frozen = demon.source.prepare(demon.actor)[0]
    with DatabaseUnitOfWork(demon.player) as uow:
        uow.execute("UPDATE world_event_state SET claimed=?", (json.dumps(claimed),))
    result = demon.source.claim(demon.actor, "frozen", frozen.payload)
    assert result.status == ("already_claimed" if "realm:1:u" in claimed else "applied")
    actual = read_state(demon.game, demon.player)[3]
    assert all(actual[key] == value for key, value in claimed.items())


@pytest.mark.parametrize("change,reason", [
    ("status='idle'", "demon_reward_no_event"),
    ("participants='{}'", "demon_reward_no_contribution"),
    ("status='active',participants='{\"r:u\":{\"user_id\":\"u\",\"realm\":\"r\",\"damage\":100}}'", "demon_reward_pending"),
    ("claimed='{\"u\":true}'", "demon_reward_already_claimed"),
    ("participants='bad-json'", "demon_reward_state_invalid"),
])
def test_eligibility_is_explicit_and_damaged_state_is_not_empty_success(demon, change, reason):
    with DatabaseUnitOfWork(demon.player) as uow:
        uow.execute("UPDATE world_event_state SET " + change)
    with pytest.raises(DomainError) as error:
        demon.plans.prepare("u")
    assert error.value.code == reason
    batch = demon.daily.claim(demon.actor, "unavailable")
    assert batch.status == ("partial" if reason == "demon_reward_state_invalid" else "completed")
    assert not batch.steps


def test_frozen_event_change_is_rejected_without_claiming_next_event(demon):
    frozen = demon.source.prepare(demon.actor)[0]
    with DatabaseUnitOfWork(demon.player) as uow:
        uow.execute("UPDATE world_event_state SET event_id='next'")
    result = demon.source.claim(demon.actor, "old", frozen.payload)
    assert result.status == "rejected" and result.reason == "demon_claim_event_changed"
    assert read_state(demon.game, demon.player)[0] == (10, 20)


def test_instance_receipt_prevents_repeat_after_event_claimed_map_is_reset(demon):
    frozen = demon.source.prepare(demon.actor)[0]
    assert demon.source.claim(demon.actor, "first", frozen.payload).status == "applied"
    before = read_state(demon.game, demon.player)
    with DatabaseUnitOfWork(demon.player) as uow:
        uow.execute("UPDATE world_event_state SET claimed='{}'")
    assert demon.source.claim(demon.actor, "second", frozen.payload).status == "already_claimed"
    after = read_state(demon.game, demon.player)
    assert (after[0], after[1], after[2], after[4]) == (before[0], before[1], before[2], before[4])


def test_instance_write_failure_rolls_back_and_new_request_reuses_plan(demon):
    with DatabaseUnitOfWork(demon.game) as uow:
        uow.execute("CREATE TRIGGER refuse_instance BEFORE INSERT ON demon_reward_claim_instances BEGIN SELECT RAISE(IGNORE); END")
    before = read_state(demon.game, demon.player)
    batch = demon.daily.claim(demon.actor, "refused-instance")
    assert batch.status == "partial"
    assert batch.steps[0]["reason"] == "demon_claim_instance_write_rejected"
    assert read_state(demon.game, demon.player) == before
    with DatabaseUnitOfWork(demon.game) as uow:
        uow.execute("DROP TRIGGER refuse_instance")
    with patch("nonebot_plugin_xiuxian_2.features.world_events.reward_plans.build_demon_reward_plan",
               side_effect=AssertionError("must not redraw")):
        assert demon.daily.claim(demon.actor, "retry-instance").status == "completed"


def test_migration_imports_legacy_successful_claims_once(tmp_path):
    game, player = prepare_databases(tmp_path)
    from .test_demon_claim_repository import claim_kwargs

    app = DemonClaimApplication(game, player)
    assert app.claim(**claim_kwargs("legacy")).ok
    with DatabaseUnitOfWork(game) as uow:
        uow.execute("INSERT INTO demon_claim_operations(operation_id,payload) VALUES('invalid','bad-json')")
        apply_demon_reward_plans(uow)
        apply_demon_reward_plans(uow)
        assert uow.query_one("SELECT COUNT(*) AS n FROM demon_reward_claim_instances")["n"] == 1
    with DatabaseUnitOfWork(player) as uow:
        uow.execute("UPDATE world_event_state SET claimed='{}'")
    outcome = app.claim(**claim_kwargs("legacy-again"))
    assert outcome.data["status"] == "already_claimed"


def test_silent_plan_write_failure_never_starts_claim(demon):
    with DatabaseUnitOfWork(demon.game) as uow:
        uow.execute("CREATE TRIGGER refuse_plan BEFORE INSERT ON demon_reward_plans BEGIN SELECT RAISE(IGNORE); END")
    batch = demon.daily.claim(demon.actor, "plan-failure")
    assert batch.status == "partial"
    assert batch.prepare_failures[0].reason == "demon_reward_plan_write_rejected"
    assert read_state(demon.game, demon.player)[2] == 0


def test_default_catalog_and_exp_policy_can_build_and_claim(demon):
    plans = DemonRewardPlans(demon.game, demon.player)
    plan = plans.prepare("u")
    assert plan["request"]["exp"] > 0
    assert any(item["id"] == 20010 for item in plan["request"]["items"])
    assert demon.claim.claim(operation_id="default", user_id="u", max_goods_num=99999, **plan["request"]).ok


def test_actual_manual_handler_replays_before_reading_next_event(demon):
    source = Path(__file__).resolve().parents[1] / "nonebot_plugin_xiuxian_2/features/world_events/presentation/world_events_commands.py"
    tree = ast.parse(source.read_text(encoding="utf-8"))
    handler, = [node for node in tree.body if isinstance(node, ast.AsyncFunctionDef) and node.name == "claim_demon_reward_"]
    handler.decorator_list = []
    for argument in handler.args.args:
        argument.annotation = None
    class Finished(Exception):
        pass

    async def finish():
        raise Finished

    send = AsyncMock()
    state_reads = []

    def read_event():
        state_reads.append(True)
        return {"event_id": "event-1"}

    namespace = dict(assign_bot=AsyncMock(return_value=(None, "group")),
                     check_user=lambda event: (True, {"user_id": "u"}, ""),
                     _state_lock=RLock(), _ensure_daily_state=read_event,
                     demon_claim_application=demon.claim, handle_send=send, number_to=str,
                     claim_demon_reward=SimpleNamespace(finish=finish),
                     XiuConfig=lambda: SimpleNamespace(max_goods_num=99))
    exec(compile(ast.Module(body=[handler], type_ignores=[]), str(source), "exec"), namespace)
    with patch.object(demon.claim, "prepare_reward", side_effect=demon.plans.prepare):
        with pytest.raises(Finished):
            asyncio.run(namespace["claim_demon_reward_"](None, SimpleNamespace(message_id="manual")))
        before = read_state(demon.game, demon.player)
        with DatabaseUnitOfWork(demon.player) as uow:
            uow.execute("UPDATE world_event_state SET event_id='next',claimed='{}'")
        namespace["_ensure_daily_state"] = lambda: pytest.fail("replay must not advance the event")
        with pytest.raises(Finished):
            asyncio.run(namespace["claim_demon_reward_"](None, SimpleNamespace(message_id="manual")))
    assert "无需重复提交" in send.call_args.args[2]
    after = read_state(demon.game, demon.player)
    assert (after[0], after[1], after[2], after[4]) == (before[0], before[1], before[2], before[4])
    assert len(state_reads) == 1
