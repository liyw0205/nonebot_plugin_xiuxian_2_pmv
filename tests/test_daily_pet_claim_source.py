import ast
import asyncio
import json
import random
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest

from . import test_pet_travel_claim_repository as fixture
from . import test_pet_document_normalization as document_fixture
from nonebot_plugin_xiuxian_2.core.errors import DomainError
from nonebot_plugin_xiuxian_2.core.numeric import bind_sqlite_param, require_exact_integer
from nonebot_plugin_xiuxian_2.features.daily.application import DailyClaimApplication
from nonebot_plugin_xiuxian_2.features.daily.domain import DailyActor
from nonebot_plugin_xiuxian_2.features.daily.migrations import apply_daily_claims, apply_daily_prepare_failures
from nonebot_plugin_xiuxian_2.features.daily.repository import DailyClaimRepository
from nonebot_plugin_xiuxian_2.features.daily.pet_source import PetTravelClaimSource
from nonebot_plugin_xiuxian_2.features.pet.application import PetApplication
from nonebot_plugin_xiuxian_2.features.pet import storage
from nonebot_plugin_xiuxian_2.features.pet.migrations import apply_pet_travel_reward_plans
from nonebot_plugin_xiuxian_2.features.pet.repository import PetTravelClaimSqlRepository
from nonebot_plugin_xiuxian_2.features.pet.travel_rewards import PetTravelRewardPlans
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork, OperationLedger


@pytest.fixture
def pet_claims():
    case = fixture.PetTravelClaimSqlRepositoryTests(methodName="runTest")
    case.setUp()
    with DatabaseUnitOfWork(case.game) as uow:
        apply_daily_claims(uow)
        apply_daily_prepare_failures(uow)
        apply_pet_travel_reward_plans(uow)
    builds = []

    def context(user_id):
        with DatabaseUnitOfWork(case.player, read_only=True) as uow:
            row = uow.query_one("SELECT travel FROM player_pet WHERE user_id=?", (user_id,))
        if row is None or row["travel"] is None:
            return None
        return {"travel": json.loads(row["travel"]), "pet": {"uid": "p", "stars": 1}}

    def builder(travel, pet, *, random_source):
        builds.append(True)
        return {"travel": travel, "pet": pet, "stone": 0, "exp": 0,
                "items": [{"id": 1, "amount": random_source.randint(2, 8)}],
                "story": str(random_source.randint(1, 99999))}

    plans = PetTravelRewardPlans(case.game, case.player, context_reader=context,
                                reward_builder=builder, item_reader=lambda item: {"name": "item", "type": "item"})
    pet = PetApplication(case.game, case.player)
    source = PetTravelClaimSource(pet, lambda: 99, plans=plans)
    repo = DailyClaimRepository(case.game)
    app = DailyClaimApplication(repo, {"pet_travel": source})
    try:
        yield case, pet, plans, builds, source, repo, app, DailyActor("bot", "u")
    finally:
        case.tearDown()


def test_reward_plan_is_stable_across_retries_and_concurrent_preparation(pet_claims):
    case, _, plans, builds, _, _, _, _ = pet_claims
    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(plans.prepare, ["u", "u"]))
    assert results[0] == results[1]
    assert len(builds) == 1
    plans.reward_builder = lambda *args, **kwargs: pytest.fail("must not redraw")
    assert plans.prepare("u") == results[0]
    with DatabaseUnitOfWork(case.player, read_only=True) as uow:
        assert json.loads(uow.query_one("SELECT travel FROM player_pet")["travel"]) == case.travel


def test_manual_and_aggregated_travel_share_instance_and_frozen_reward(pet_claims):
    case, pet, plans, _, source, repo, app, actor = pet_claims
    plan = source.prepare(actor)[0]
    repo.create(actor, "parent", "all", [plan], 1)
    manual = pet.claim_travel(operation_id="manual", user_id="u", **plan.payload)
    assert manual.ok
    result, _ = app.resume(actor, "parent", "all")
    assert result.steps[0]["status"] == "already_claimed"
    with DatabaseUnitOfWork(case.game, read_only=True) as uow:
        assert uow.query_one("SELECT goods_num FROM back")["goods_num"] == plan.payload["items"][0]["amount"]
        assert uow.query_one("SELECT COUNT(*) AS n FROM pet_travel_claim_instances")["n"] == 1
    assert plans.prepare("u") is None
    replay_plan = pet.prepare_travel_reward("u", operation_id="manual")
    assert replay_plan["items"] == plan.payload["items"]


def test_travel_commit_before_outer_ledger_finish_is_recovered_without_redraw(pet_claims):
    case, _, _, builds, _, _, app, actor = pet_claims
    original = OperationLedger.finish
    failed = []

    def finish(ledger, uow, outcome):
        if outcome.action == "pet.travel_claim" and not failed:
            failed.append(True)
            raise RuntimeError("outer receipt failed after reward commit")
        return original(ledger, uow, outcome)

    with patch.object(OperationLedger, "finish", finish):
        assert app.claim(actor, "interrupted").status == "retryable"
    result = app.claim(actor, "interrupted")
    assert result.status == "completed"
    assert len(builds) == 1
    with DatabaseUnitOfWork(case.game, read_only=True) as uow:
        assert uow.query_one("SELECT COUNT(*) AS n FROM pet_travel_claim_instances")["n"] == 1
        assert uow.query_one("SELECT COUNT(*) AS n FROM pet_travel_claim_operations")["n"] == 1


def test_inventory_failure_keeps_original_plan_for_new_message(pet_claims):
    case, _, plans, builds, _, _, app, actor = pet_claims
    plan = plans.prepare("u")
    with DatabaseUnitOfWork(case.game) as uow:
        uow.execute("INSERT INTO back VALUES('u',1,'item','item',99,99)")
    assert app.claim(actor, "full").status == "partial"
    with DatabaseUnitOfWork(case.game) as uow:
        uow.execute("DELETE FROM back")
    assert app.claim(actor, "room").status == "completed"
    assert len(builds) == 1
    with DatabaseUnitOfWork(case.game, read_only=True) as uow:
        assert uow.query_one("SELECT goods_num FROM back")["goods_num"] == plan["items"][0]["amount"]


@pytest.mark.parametrize("reward", [0, 20])
def test_travel_reward_preserves_exact_large_assets(pet_claims, reward):
    case, _, _, _, _, _, _, _ = pet_claims
    before = 10**30 + 1
    with DatabaseUnitOfWork(case.game) as uow:
        uow.execute("UPDATE user_xiuxian SET exp=?", (bind_sqlite_param(before, exact=True),))
    result = PetTravelClaimSqlRepository(case.game, case.player).claim(
        "large", "u", case.travel, 0, reward, [], 99,
    )
    assert result.succeeded
    with DatabaseUnitOfWork(case.game, read_only=True) as uow:
        row = uow.query_one("SELECT stone,exp FROM user_xiuxian")
    assert require_exact_integer(row["exp"], field="exp", subject="actor") == before + reward
    assert row["stone"] == 100


def test_manual_replay_keeps_original_inventory_limit(pet_claims):
    _, pet, _, _, source, _, _, actor = pet_claims
    payload = source.prepare(actor)[0].payload
    assert pet.claim_travel(operation_id="manual-limit", user_id="u", **payload).ok
    plan = pet.prepare_travel_reward("u", operation_id="manual-limit")
    assert plan["max_goods_num"] == 99


def test_ignored_inventory_write_rolls_back_travel_and_receipts(pet_claims):
    case, _, _, _, source, _, _, actor = pet_claims
    payload = source.prepare(actor)[0].payload
    with DatabaseUnitOfWork(case.game) as uow:
        uow.execute("CREATE TRIGGER ignore_item BEFORE INSERT ON back BEGIN SELECT RAISE(IGNORE); END")
    with pytest.raises(DomainError) as error:
        PetTravelClaimSqlRepository(case.game, case.player).claim("ignored-item", "u", **payload)
    assert error.value.code == "pet_travel_inventory_write_rejected"
    with DatabaseUnitOfWork(case.game, read_only=True) as uow:
        assert uow.query_one("SELECT COUNT(*) AS n FROM pet_travel_claim_operations")["n"] == 0
    with DatabaseUnitOfWork(case.player, read_only=True) as uow:
        assert json.loads(uow.query_one("SELECT travel FROM player_pet")["travel"]) == case.travel


@pytest.mark.parametrize("phase", ["asset", "receipt", "instance", "restore_travel"])
def test_silent_write_failures_roll_back_the_whole_claim(pet_claims, phase):
    case, _, _, _, source, _, _, actor = pet_claims
    payload = dict(source.prepare(actor)[0].payload, stone=10, exp=20)
    database, trigger = {
        "asset": (case.game, "BEFORE UPDATE ON user_xiuxian BEGIN SELECT RAISE(IGNORE); END"),
        "receipt": (case.game, "BEFORE INSERT ON pet_travel_claim_operations BEGIN SELECT RAISE(IGNORE); END"),
        "instance": (case.game, "BEFORE INSERT ON pet_travel_claim_instances BEGIN SELECT RAISE(IGNORE); END"),
        "restore_travel": (case.player, "AFTER UPDATE ON player_pet WHEN NEW.travel IS NULL BEGIN UPDATE player_pet SET travel=OLD.travel WHERE user_id=NEW.user_id; END"),
    }[phase]
    with DatabaseUnitOfWork(database) as uow:
        uow.execute("CREATE TRIGGER reject_write " + trigger)
    with pytest.raises(DomainError):
        PetTravelClaimSqlRepository(case.game, case.player).claim("silent-failure", "u", **payload)
    with DatabaseUnitOfWork(case.game, read_only=True) as uow:
        assert dict(uow.query_one("SELECT stone,exp FROM user_xiuxian")) == {"stone": 100, "exp": 200}
        for table in ("back", "pet_travel_claim_operations", "pet_travel_claim_instances", "domain_outbox"):
            assert uow.query_one(f"SELECT COUNT(*) AS n FROM {table}")["n"] == 0
    with DatabaseUnitOfWork(case.player, read_only=True) as uow:
        assert json.loads(uow.query_one("SELECT travel FROM player_pet")["travel"]) == case.travel


def test_started_ledger_with_committed_domain_receipt_recovers_directly(pet_claims):
    case, pet, _, builds, source, _, _, actor = pet_claims
    payload = source.prepare(actor)[0].payload
    with DatabaseUnitOfWork(case.game) as uow:
        OperationLedger().begin(uow, "started", "pet.travel_claim", {"user_id": "u", **payload})
    PetTravelClaimSqlRepository(case.game, case.player).claim("started", "u", **payload)
    result = pet.claim_travel(operation_id="started", user_id="u", **payload)
    assert result.ok
    assert len(builds) == 1
    with DatabaseUnitOfWork(case.game, read_only=True) as uow:
        assert OperationLedger().get(uow, "started", "pet.travel_claim").status == "applied"
        assert uow.query_one("SELECT goods_num FROM back")["goods_num"] == payload["items"][0]["amount"]


@pytest.mark.parametrize("corruption", ["null", "[]", '{"items": []}'])
def test_corrupt_frozen_plan_is_not_redrawn(pet_claims, corruption):
    case, _, plans, builds, _, _, _, _ = pet_claims
    plans.prepare("u")
    with DatabaseUnitOfWork(case.game) as uow:
        uow.execute("UPDATE pet_travel_reward_plans SET plan_json=?", (corruption,))
    with pytest.raises(DomainError) as error:
        plans.prepare("u")
    assert error.value.code == "pet_travel_plan_invalid"
    assert len(builds) == 1


@pytest.fixture
def actual_travel(pet_claims):
    case = document_fixture.PetDocumentNormalizationTests(methodName="runTest")
    try:
        case.setUp()
        case.seed()
        travel = dict(pet_uid="p-0002", start_at=1, end_at=28801, scene="rift", duration_hours=8)
        case.manager.conn.execute("UPDATE player_pet SET travel=%s", (json.dumps(travel),))
        case.manager.conn.commit()
        game = pet_claims[0].game
        with DatabaseUnitOfWork(game) as uow:
            uow.execute("UPDATE user_xiuxian SET user_id='actor'")
        app = PetApplication(game, case.database)
        plans = PetTravelRewardPlans(game, case.database)
        yield case, travel, app, plans
    finally:
        case.doCleanups()


def test_default_plan_uses_real_drops_catalog_and_read_only_context(actual_travel):
    case, travel, app, plans = actual_travel
    before = list(case.manager.conn._raw.iterdump())
    pet = {"uid": "p-0002", "name": case.template.get("name", ""), "rarity": case.template["rarity"], "stars": 1}
    expected = storage.build_pet_travel_reward(travel, pet, random_source=random.Random(b"fixture-seed"))
    with patch.object(storage, "_normalize_pet", side_effect=AssertionError("must not normalize")), \
            patch("nonebot_plugin_xiuxian_2.features.pet.travel_rewards.secrets.token_bytes", return_value=b"fixture-seed"):
        result = plans.prepare("actor")
        assert plans.prepare("actor") == result
    assert result["story"] == expected["story"]
    assert [(item["id"], item["amount"]) for item in result["items"]] == [
        (item["id"], item["amount"]) for item in expected["items"]
    ]
    assert result["items"] and all(item["name"] and item["type"] for item in result["items"])
    assert list(case.manager.conn._raw.iterdump()) == before
    source = PetTravelClaimSource(app, lambda: 99999)
    actor = DailyActor("bot", "actor")
    plan = source.prepare(actor)[0]
    assert source.claim(actor, "real-drops", plan.payload).status == "applied"
    with DatabaseUnitOfWork(app.game_database, read_only=True) as uow:
        assert {row["goods_id"]: row["goods_num"] for row in uow.query_all("SELECT goods_id,goods_num FROM back")} == {
            item["id"]: item["amount"] for item in result["items"]
        }
    with DatabaseUnitOfWork(app.player_database, read_only=True) as uow:
        assert uow.query_one("SELECT travel FROM player_pet WHERE user_id='actor'")["travel"] is None


def test_manual_handler_replay_survives_config_change(actual_travel):
    _, _, app, _ = actual_travel
    source = Path(__file__).resolve().parents[1] / "nonebot_plugin_xiuxian_2/features/pet/presentation/pet_commands.py"
    tree = ast.parse(source.read_text(encoding="utf-8"))
    handler, = [node for node in tree.body if isinstance(node, ast.AsyncFunctionDef)
                and any(ast.unparse(value).startswith("pet_travel_claim.handle(") for value in node.decorator_list)]
    handler.decorator_list = []
    for argument in handler.args.args:
        argument.annotation = None
    config = SimpleNamespace(max_goods_num=99999)
    sender = AsyncMock()
    namespace = dict(check_user=lambda event: (True, {"user_id": "actor"}, ""),
                     pet_application=app, XiuConfig=lambda: config, handle_send=sender, number_to=str)
    exec(compile(ast.Module(body=[handler], type_ignores=[]), str(source), "exec"), namespace)
    event = SimpleNamespace(message_id="real-manual")
    asyncio.run(namespace["_"](None, event))
    first = sender.call_args.args[2]
    config.max_goods_num = 0
    asyncio.run(namespace["_"](None, event))
    assert sender.call_args.args[2] == first
    with DatabaseUnitOfWork(app.game_database, read_only=True) as uow:
        assert uow.query_one("SELECT COUNT(*) AS n FROM pet_travel_claim_operations")["n"] == 1
        assert uow.query_one("SELECT COUNT(*) AS n FROM domain_outbox")["n"] == 1


@pytest.mark.parametrize("stars", [-1, 99, 1.5])
def test_default_plan_rejects_invalid_pet_stars_without_repair(actual_travel, stars):
    case, _, _, plans = actual_travel
    case.manager.conn.execute("UPDATE player_pet_item SET stars=%s WHERE uid='p-0002'", (stars,))
    case.manager.conn.commit()
    before = list(case.manager.conn._raw.iterdump())
    with pytest.raises(DomainError) as error:
        plans.prepare("actor")
    assert error.value.code == "pet_travel_pet_stars_invalid"
    assert list(case.manager.conn._raw.iterdump()) == before


def test_aggregate_keeps_known_write_failure_reason_and_subject(pet_claims):
    case, _, _, _, _, _, app, actor = pet_claims
    with DatabaseUnitOfWork(case.game) as uow:
        uow.execute("CREATE TRIGGER ignore_item BEFORE INSERT ON back BEGIN SELECT RAISE(IGNORE); END")
    result = app.claim(actor, "write-error")
    assert result.status == "retryable"
    assert result.steps[0]["reason"] == "pet_travel_inventory_write_rejected"
    assert result.steps[0]["subject"] == "1"
    with DatabaseUnitOfWork(case.game) as uow:
        uow.execute("DROP TRIGGER ignore_item")
    assert app.claim(actor, "write-error").status == "completed"
