from __future__ import annotations

import sqlite3
from concurrent.futures import ThreadPoolExecutor

import pytest

from nonebot_plugin_xiuxian_2.core.errors import ConflictError, DomainError, OperationConflictError
from nonebot_plugin_xiuxian_2.features.daily.application import DailyClaimApplication
from nonebot_plugin_xiuxian_2.features.daily.domain import ClaimStepResult, DailyActor, PreparedClaim
from nonebot_plugin_xiuxian_2.features.daily.migrations import apply_daily_claims, apply_daily_prepare_failures
from nonebot_plugin_xiuxian_2.features.daily.repository import DailyClaimRepository
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork
from nonebot_plugin_xiuxian_2.plugin import build_migrations, migrations_for_database


class Source:
    def __init__(self, key="tasks"):
        self.key = key
        self.instances = ["old"]
        self.preparations = 0
        self.calls = []
        self.receipts = {}
        self.fail_after_commit = False
        self.rejection = None

    def prepare(self, actor):
        self.preparations += 1
        return [PreparedClaim(self.key, value, {"instance": value}) for value in self.instances]

    def claim(self, actor, operation_id, payload):
        self.calls.append((operation_id, payload["instance"]))
        if operation_id in self.receipts:
            return self.receipts[operation_id]
        if self.rejection:
            return ClaimStepResult("rejected", reason=self.rejection, subject="reward-item")
        result = ClaimStepResult("applied", {"item": payload["instance"]})
        self.receipts[operation_id] = result
        if self.fail_after_commit:
            self.fail_after_commit = False
            raise RuntimeError("delivery failed after committed source award")
        return result


@pytest.fixture
def daily(tmp_path):
    database = tmp_path / "game.db"
    with DatabaseUnitOfWork(database, immediate=True) as uow:
        apply_daily_claims(uow)
        apply_daily_prepare_failures(uow)
    repository = DailyClaimRepository(database)
    actor = DailyActor("qq-bot", "u")
    return database, repository, actor


def test_migration_is_owned_by_game_database():
    migrations = build_migrations()
    assert "daily.001" in {m.version for m in migrations_for_database(migrations, "game_db")}
    assert "daily.001" not in {m.version for m in migrations_for_database(migrations, "player_db")}
    assert "tasks.005" in {m.version for m in migrations_for_database(migrations, "player_db")}
    assert "tasks.005" not in {m.version for m in migrations_for_database(migrations, "game_db")}
    for version in ("daily.002", "pet.007"):
        assert version in {m.version for m in migrations_for_database(migrations, "game_db")}
        assert version not in {m.version for m in migrations_for_database(migrations, "player_db")}


@pytest.mark.parametrize("known", [False, True])
def test_prepare_failure_is_isolated_persisted_and_not_reprepared_on_replay(daily, known):
    _, repo, actor = daily
    tasks, pet = Source(), Source("pet_travel")
    original = tasks.prepare

    def fail(_actor):
        if known:
            raise DomainError("task_history_unreadable", "invalid history", {"subject": "daily"})
        raise RuntimeError("broken source")

    tasks.prepare = fail
    app = DailyClaimApplication(repo, {"tasks": tasks, "pet_travel": pet})
    result = app.claim(actor, "broken")
    assert result.status == "partial"
    assert result.steps[0]["source_key"] == "pet_travel"
    assert result.steps[0]["status"] == "applied"
    failure = result.prepare_failures[0]
    assert failure.reason == ("task_history_unreadable" if known else "daily_source_prepare_failed")
    assert failure.subject == ("daily" if known else "tasks")
    assert bool(failure.reference) is not known
    tasks.prepare = original
    assert app.claim(actor, "broken") == result
    assert tasks.preparations == 0
    assert app.claim(actor, "new-message").status == "completed"
    assert tasks.preparations == 1


def test_all_failed_preparations_are_not_reported_as_empty_success(daily):
    _, repo, actor = daily
    source = Source()
    source.prepare = lambda actor: (_ for _ in ()).throw(ValueError("invalid data"))
    result = DailyClaimApplication(repo, {"tasks": source}).claim(actor, "failed")
    assert result.status == "partial"
    assert not result.steps
    assert len(result.prepare_failures) == 1
    assert repo.pending(99999999999) == ()


def test_additive_preparation_migration_keeps_existing_batches(tmp_path):
    path = tmp_path / "old.db"
    with DatabaseUnitOfWork(path) as uow:
        apply_daily_claims(uow)
        uow.execute("INSERT INTO daily_claim_batches VALUES('old','bot','u','all','{}','[]','completed','',0,1,1)")
        apply_daily_prepare_failures(uow)
        apply_daily_prepare_failures(uow)
        assert uow.query_one("SELECT prepare_failures_json FROM daily_claim_batches")["prepare_failures_json"] == "[]"


def test_replay_recovers_original_plan_after_source_already_committed(daily):
    _, repo, actor = daily
    source = Source()
    source.fail_after_commit = True
    app = DailyClaimApplication(repo, {"tasks": source})
    first = app.claim(actor, "message-1")
    assert first.status == "retryable"
    source.instances.append("completed-later")
    replay = app.claim(actor, "message-1")
    assert replay.status == "completed"
    assert source.preparations == 1
    assert len(source.receipts) == 1
    assert {value for _, value in source.calls} == {"old"}
    assert len(replay.steps) == 1
    assert app.claim(actor, "message-1").status == "completed"
    assert len(source.calls) == 2


def test_single_rejection_keeps_other_sources_and_its_reason(daily):
    _, repo, actor = daily
    tasks, pet = Source(), Source("pet_travel")
    tasks.rejection = "task_claim_inventory_full"
    app = DailyClaimApplication(repo, {"tasks": tasks, "pet_travel": pet})
    result = app.claim(actor, "message")
    assert result.status == "partial"
    assert [s["status"] for s in result.steps] == ["rejected", "applied"]
    assert result.steps[0]["reason"] == "task_claim_inventory_full"
    assert result.steps[0]["subject"] == "reward-item"
    assert len(pet.receipts) == 1
    app.claim(actor, "message")
    assert len(pet.calls) == 1


def test_actor_active_plan_lock_and_request_identity(daily):
    _, repo, actor = daily
    plans = Source().prepare(actor)
    repo.create(actor, "one", "all", plans, 100)
    with pytest.raises(ConflictError):
        repo.create(actor, "two", "all", plans, 101)
    with pytest.raises(OperationConflictError):
        repo.get(DailyActor("other-bot", actor.user_id), "one", "all")
    with pytest.raises(OperationConflictError):
        repo.get(actor, "one", "tasks")
    assert repo.create(actor, "one", "all", [], 200).steps[0]["instance_key"] == "old"


def test_concurrent_plans_are_excluded_by_database(daily):
    _, repo, actor = daily
    plans = Source().prepare(actor)

    def create(operation):
        try:
            return repo.create(actor, operation, "all", plans, 100).operation_id
        except ConflictError:
            return "blocked"

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(create, ["a", "b"]))
    assert results.count("blocked") == 1


def test_lease_expiry_and_stale_worker_cannot_overwrite_receipt(daily):
    _, repo, actor = daily
    plan = repo.create(actor, "one", "all", Source().prepare(actor), 100)
    assert repo.acquire("one", "worker-1", 100, 30)
    assert not repo.acquire("one", "worker-2", 101, 30)
    assert repo.acquire("one", "worker-2", 131, 30)
    child = plan.steps[0]["child_operation_id"]
    result = ClaimStepResult("applied")
    assert not repo.save_step("one", "worker-1", child, result, 132)
    repo.release("one", "worker-1", 132)
    assert repo.get(actor, "one", "all").status == "running"
    assert repo.save_step("one", "worker-2", child, result, 132)
    repo.release("one", "worker-2", 132)
    assert repo.get(actor, "one", "all").status == "completed"


def test_recovery_has_global_fifty_step_limit_and_does_not_scan_completed(daily):
    _, repo, actor = daily
    source = Source()
    source.instances = [str(i) for i in range(70)]
    app = DailyClaimApplication(repo, {"tasks": source})
    repo.create(actor, "long-plan", "all", source.prepare(actor), 100)
    assert app.recover() == 50
    assert len(source.calls) == 50
    assert app.recover() == 20
    assert app.recover() == 0
    assert len(source.receipts) == 70


def test_failed_parent_receipt_write_replays_source_without_double_award(daily):
    database, repo, actor = daily
    source = Source()
    app = DailyClaimApplication(repo, {"tasks": source})
    with sqlite3.connect(database) as conn:
        conn.execute("CREATE TRIGGER fail_step BEFORE UPDATE ON daily_claim_steps "
                     "BEGIN SELECT RAISE(ABORT,'step receipt failed'); END")
    with pytest.raises(sqlite3.IntegrityError):
        app.claim(actor, "one")
    assert len(source.receipts) == 1
    with sqlite3.connect(database) as conn:
        conn.execute("DROP TRIGGER fail_step")
    assert app.claim(actor, "one").status == "completed"
    assert len(source.receipts) == 1


def test_history_is_readonly_paged_and_scoped(daily):
    database, repo, actor = daily
    for i in range(7):
        repo.create(actor, f"m{i}", "all", [], i)
    with sqlite3.connect(database) as conn:
        before = conn.execute("SELECT COUNT(*) FROM daily_claim_batches").fetchone()[0]
    assert len(repo.history(actor)) == 5
    assert len(repo.history(actor, 2)) == 2
    assert repo.history(DailyActor("elsewhere", actor.user_id)) == ()
    with pytest.raises(ValueError):
        repo.history(actor, True)
    with sqlite3.connect(database) as conn:
        assert conn.execute("SELECT COUNT(*) FROM daily_claim_batches").fetchone()[0] == before
