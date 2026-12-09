from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from itertools import count
import json
import sqlite3
from threading import Barrier
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from nonebot_plugin_xiuxian_2.core.errors import DomainError, OperationConflictError
from nonebot_plugin_xiuxian_2.core.numeric import require_exact_integer
from nonebot_plugin_xiuxian_2.features.daily.domain import DailyActor
from nonebot_plugin_xiuxian_2.features.daily.history_evidence import PROJECT_TASKS, RecoveryRule
from nonebot_plugin_xiuxian_2.features.daily.migrations import apply_daily_recovery
from nonebot_plugin_xiuxian_2.features.daily.recovery_application import DailyRecoveryApplication
from nonebot_plugin_xiuxian_2.features.daily.recovery_domain import RECOVERY_ACTION, RecoveryOperation, RecoveryPreview, rule_fingerprint
from nonebot_plugin_xiuxian_2.features.daily.recovery_entitlements import DailyRecoveryEntitlements
from nonebot_plugin_xiuxian_2.features.daily.recovery_repository import DailyRecoveryRepository
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork, OperationLedger
from nonebot_plugin_xiuxian_2.infrastructure.database.economy import apply_economy_log
from tests.test_daily_history_evidence import DAY, MOMENT, capture, history_context, project


@pytest.fixture
def recovery(history_context):
    context = history_context
    project(context, capture(context))
    with DatabaseUnitOfWork(context.game, immediate=True) as uow:
        uow.execute("ALTER TABLE user_xiuxian ADD COLUMN stone INTEGER DEFAULT 10000")
        apply_economy_log(uow)
        OperationLedger().ensure_schema(uow)
        apply_daily_recovery(uow)
        apply_daily_recovery(uow)
    context.epoch = [int((MOMENT + timedelta(days=1)).timestamp())]
    context.clock = SimpleNamespace(now=lambda: MOMENT + timedelta(seconds=context.epoch[0] - int(MOMENT.timestamp())))
    context.enabled = [True]
    context.rule = [RecoveryRule()]
    context.nonce = count(1)
    context.actor = DailyActor("test", "u")
    context.repository = DailyRecoveryRepository(context.game, clock=context.clock)
    context.entitlements = DailyRecoveryEntitlements(context.player)
    context.app = make_app(context)
    return context


def make_app(context):
    return DailyRecoveryApplication(DailyRecoveryRepository(context.game, clock=context.clock),
                                    DailyRecoveryEntitlements(context.player), clock=lambda: context.epoch[0],
                                    enabled=lambda: context.enabled[0], rules=lambda: context.rule[0],
                                    tokens=lambda: f"{next(context.nonce):032x}")


def balance(context):
    with DatabaseUnitOfWork(context.game, read_only=True) as uow:
        row = uow.query_one("SELECT stone FROM user_xiuxian WHERE user_id='u'")
    return require_exact_integer(row["stone"], field="stone", subject="actor")


def rights(context):
    with DatabaseUnitOfWork(context.player, read_only=True) as uow:
        return uow.query_all("SELECT * FROM daily_task_entitlements WHERE user_id='u' ORDER BY task_key")


def logs(context):
    with DatabaseUnitOfWork(context.game, read_only=True) as uow:
        return uow.query_all("SELECT action,stone_delta,event_id,trace_id FROM economy_log WHERE source='daily_recovery' ORDER BY action")


def finance(context, operation_id="message"):
    with DatabaseUnitOfWork(context.game, read_only=True) as uow:
        return OperationLedger().get(uow, operation_id, RECOVERY_ACTION)


def trigger(database, name, sql):
    with DatabaseUnitOfWork(database, immediate=True) as uow:
        uow.execute(f"CREATE TRIGGER {name} {sql} BEGIN SELECT RAISE(IGNORE); END")


def remove_trigger(database, name):
    with DatabaseUnitOfWork(database, immediate=True) as uow:
        uow.execute(f"DROP TRIGGER {name}")


def bind(context, preview, request_id="message"):
    return context.repository.bind(context.actor, request_id, preview.token, now=context.epoch[0], period=DAY,
                                   rules_fingerprint=rule_fingerprint(context.rule[0], 300), enabled=True)


def assert_success(context, result, expected=22000):
    assert result.state == "completed", result
    assert result.data["cost_text"] == "6000"
    assert result.data["reward_text"] == "18000"
    assert int(result.data["after_stone_text"]) == expected
    assert balance(context) == expected
    assert len(rights(context)) == 3
    assert {row["status"] for row in rights(context)} == {"applied"}
    assert {(row["mode"], row["operation_id"]) for row in rights(context)} == {("recovery", result.operation_id)}
    assert {(row["action"], row["stone_delta"]) for row in logs(context)} == {("cost", -6000), ("reward", 18000)}
    assert len(logs(context)) == 2
    assert finance(context, result.operation_id).status == "applied"


def test_three_project_preview_and_financial_commit_without_original_game_effects(recovery):
    context = recovery
    with DatabaseUnitOfWork(context.player, read_only=True) as uow:
        before = uow.query_all("SELECT * FROM xiuxian_tasks")
        history = uow.query_all("SELECT * FROM daily_task_history")
    preview = context.app.preview(context.actor)
    assert isinstance(preview, RecoveryPreview)
    assert preview.period == DAY
    assert len(preview.token) == 32 and preview.expires_at == context.epoch[0] + 300
    assert preview.plan["cost_text"] == "6000" and preview.plan["reward_text"] == "18000"
    assert [item["project_key"] for item in preview.plan["projects"]] == list(PROJECT_TASKS)
    assert balance(context) == 10000 and not rights(context) and not logs(context)
    result = context.app.confirm(context.actor, "message", preview.token)
    assert_success(context, result)
    assert context.repository.current_preview(context.actor).state == "consumed"
    assert context.app.confirm(context.actor, "message", preview.token).data == result.data
    assert context.app.confirm(context.actor, "new-message", preview.token).operation_id == "message"
    assert balance(context) == 22000 and len(logs(context)) == 2
    with DatabaseUnitOfWork(context.player, read_only=True) as uow:
        assert uow.query_all("SELECT * FROM xiuxian_tasks") == before
        assert uow.query_all("SELECT * FROM daily_task_history") == history


def test_insufficient_balance_rejects_all_and_only_then_releases_all_rights(recovery):
    context = recovery
    with DatabaseUnitOfWork(context.game, immediate=True) as uow:
        uow.execute("UPDATE user_xiuxian SET stone=4500")
    preview = context.app.preview(context.actor)
    result = context.app.confirm(context.actor, "message", preview.token)
    assert (result.state, result.reason, result.subject, result.release_pending) == ("rejected", "insufficient_stone", "actor", False)
    assert result.data["before_stone_text"] == "4500" and result.data["missing_stone_text"] == "1500"
    assert balance(context) == 4500 and not logs(context) and not rights(context) and finance(context) is None
    with DatabaseUnitOfWork(context.game, immediate=True) as uow:
        uow.execute("UPDATE user_xiuxian SET stone=10000")
    assert context.app.confirm(context.actor, "retry-message", preview.token).reason == "insufficient_stone"
    assert balance(context) == 10000 and not logs(context)


@pytest.mark.parametrize("late_change,reason", [
    ("completed", "daily_task_already_completed"), ("claimed", "daily_task_already_claimed"),
    ("normal_reserved", "daily_normal_claim_in_progress"), ("old_reservation", "daily_normal_claim_in_progress"),
])
def test_one_late_project_change_rejects_whole_selection(recovery, late_change, reason):
    context = recovery
    preview = context.app.preview(context.actor)
    task_key = PROJECT_TASKS["map_mission"]
    with DatabaseUnitOfWork(context.player, immediate=True) as uow:
        if late_change in {"completed", "claimed"}:
            uow.execute("UPDATE xiuxian_tasks SET daily_progress=?,daily_claimed=? WHERE user_id='u'",
                        (json.dumps({task_key: 1}), json.dumps([task_key]) if late_change == "claimed" else "[]"))
        elif late_change == "normal_reserved":
            uow.execute("INSERT INTO daily_task_entitlements(user_id,period,task_key,mode,status,operation_id) "
                        "VALUES('u',?,?,'normal','reserved','original')", (DAY, task_key))
        else:
            uow.execute("INSERT INTO task_reward_claim_reservations(user_id,cycle,period,task_key,operation_id) "
                        "VALUES('u','daily',?,?,'original')", (DAY, task_key))
    result = context.app.confirm(context.actor, "message", preview.token)
    assert result.state == "rejected" and result.reason == reason and result.subject == task_key
    assert balance(context) == 10000 and not logs(context) and finance(context) is None
    assert not any(row["mode"] == "recovery" for row in rights(context))


def test_finalize_second_row_ignore_keeps_entire_reservation_and_recovers_after_restart(recovery):
    context = recovery
    preview = context.app.preview(context.actor)
    trigger(context.player, "reject_finalize", "BEFORE UPDATE ON daily_task_entitlements WHEN NEW.task_key='daily_sect_task_complete'")
    result = context.app.confirm(context.actor, "message", preview.token)
    assert result.state == "financial_applied" and result.last_error
    assert balance(context) == 22000 and len(logs(context)) == 2
    assert {row["status"] for row in rights(context)} == {"reserved"}
    assert context.repository.pending(context.epoch[0]) == ()
    remove_trigger(context.player, "reject_finalize")
    context.epoch[0] += 60
    assert make_app(context).recover() == 1
    assert_success(context, context.repository.get(context.actor, "message"))


def test_completed_checkpoint_ignore_replays_next_day_without_history_or_current_config(recovery):
    context = recovery
    preview = context.app.preview(context.actor)
    trigger(context.game, "reject_complete", "BEFORE UPDATE ON daily_recovery_operations WHEN NEW.state='completed'")
    result = context.app.confirm(context.actor, "message", preview.token)
    assert result.state == "financial_applied" and {row["status"] for row in rights(context)} == {"applied"}
    remove_trigger(context.game, "reject_complete")
    with DatabaseUnitOfWork(context.player, immediate=True) as uow:
        uow.execute("DELETE FROM daily_task_history")
    context.epoch[0] += 86400
    context.enabled[0] = False
    restarted = make_app(context)
    restarted.rules = Mock(side_effect=AssertionError("a bound plan must not read today's rules"))
    result = restarted.confirm(context.actor, "next-day-message", preview.token)
    assert_success(context, result)
    restarted.rules.assert_not_called()
    assert restarted.confirm(context.actor, "next-day-replay", preview.token).data == result.data


def test_available_replacement_cancel_and_confirming_cancel_never_release_bound_rights(recovery):
    context = recovery
    old = context.app.preview(context.actor)
    new = context.app.preview(context.actor, ("map_mission", "work", "work"))
    assert [item["project_key"] for item in new.plan["projects"]] == ["work", "map_mission"]
    with pytest.raises(DomainError) as exc:
        context.app.confirm(context.actor, "old-message", old.token)
    assert exc.value.code == "daily_recovery_preview_replaced"
    assert context.app.cancel(context.actor).state == "cancelled"
    with pytest.raises(DomainError) as exc:
        context.app.confirm(context.actor, "cancelled-message", new.token)
    assert exc.value.code == "daily_recovery_preview_cancelled"
    preview = context.app.preview(context.actor)
    operation = bind(context, preview)
    assert context.app.cancel(context.actor).operation_id == operation.operation_id
    assert context.repository.get(context.actor, operation.operation_id).state == "prepared"
    assert isinstance(context.app.preview(context.actor), RecoveryOperation)
    assert not rights(context) and not logs(context)
    assert_success(context, context.app.confirm(context.actor, "bound-message", preview.token))


def test_two_simultaneous_confirmations_share_one_financial_operation(recovery):
    context = recovery
    preview = context.app.preview(context.actor)
    barrier = Barrier(2)

    def confirm(request_id):
        barrier.wait(timeout=5)
        return make_app(context).confirm(context.actor, request_id, preview.token)

    with ThreadPoolExecutor(max_workers=2) as executor:
        results = list(executor.map(confirm, ("one", "two")))
    assert len({result.operation_id for result in results}) == 1
    operation_id = results[0].operation_id
    assert_success(context, context.repository.get(context.actor, operation_id))
    assert make_app(context).confirm(context.actor, "one", preview.token).operation_id == operation_id
    assert make_app(context).confirm(context.actor, "two", preview.token).operation_id == operation_id


def test_lease_handover_rejects_stale_financial_and_stale_reservation_worker(recovery):
    context = recovery
    preview = context.app.preview(context.actor)
    operation = bind(context, preview)
    assert context.repository.acquire(operation.operation_id, "worker-a", context.epoch[0])
    context.epoch[0] += 31
    assert context.repository.acquire(operation.operation_id, "worker-b", context.epoch[0])
    reserve = Mock(side_effect=AssertionError("stale worker must not recreate released rights"))
    with pytest.raises(DomainError) as exc:
        context.repository.reserve_entitlements(operation.operation_id, "worker-a", context.epoch[0], reserve)
    assert exc.value.code == "daily_recovery_lease_lost"
    reserve.assert_not_called()
    context.repository.reserve_entitlements(operation.operation_id, "worker-b", context.epoch[0], context.entitlements.reserve)
    with pytest.raises(DomainError) as exc:
        context.repository.apply_financial(operation.operation_id, "worker-a", context.epoch[0])
    assert exc.value.code == "daily_recovery_lease_lost"
    assert balance(context) == 10000 and {row["status"] for row in rights(context)} == {"reserved"}
    context.repository.apply_financial(operation.operation_id, "worker-b", context.epoch[0])
    result = context.repository.financial_result(context.actor, operation.operation_id)
    context.entitlements.finalize(context.actor.user_id, operation.operation_id, operation.plan, result)
    context.repository.complete(operation.operation_id, "worker-b", context.epoch[0])
    assert_success(context, context.repository.get(context.actor, operation.operation_id))


def test_rejected_release_second_row_ignore_is_atomic_and_blocks_new_operations(recovery):
    context = recovery
    with DatabaseUnitOfWork(context.game, immediate=True) as uow:
        uow.execute("UPDATE user_xiuxian SET stone=4500")
    preview = context.app.preview(context.actor)
    trigger(context.player, "reject_release", "BEFORE DELETE ON daily_task_entitlements WHEN OLD.task_key='daily_sect_task_complete'")
    result = context.app.confirm(context.actor, "message", preview.token)
    assert result.state == "rejected" and result.release_pending and result.reason == "insufficient_stone"
    assert len(rights(context)) == 3 and {row["status"] for row in rights(context)} == {"reserved"}
    assert not logs(context) and finance(context) is None and balance(context) == 4500
    assert context.app.preview(context.actor).operation_id == "message"
    assert context.app.cancel(context.actor).release_pending
    with pytest.raises(DomainError):
        context.repository.create_preview(context.actor, "f" * 32, result.plan, (), context.epoch[0], context.epoch[0] + 300)
    assert context.repository.acquire("message", "old-worker", context.epoch[0])
    with pytest.raises(DomainError) as exc:
        context.repository.apply_financial("message", "old-worker", context.epoch[0])
    assert exc.value.code == "daily_recovery_stage_conflict"
    context.repository.release_lease("message", "old-worker", context.epoch[0])
    remove_trigger(context.player, "reject_release")
    result = make_app(context).confirm(context.actor, "release-retry", preview.token)
    assert result.state == "rejected" and not result.release_pending and not rights(context)
    assert not logs(context) and balance(context) == 4500


@pytest.mark.parametrize("checkpoint", ["reserve", "game_reserved"])
def test_reservation_failures_preserve_correct_checkpoint_and_resume_original_set(recovery, checkpoint):
    context = recovery
    preview = context.app.preview(context.actor)
    if checkpoint == "reserve":
        database = context.player
        sql = "BEFORE INSERT ON daily_task_entitlements WHEN NEW.task_key='daily_sect_task_complete'"
    else:
        database = context.game
        sql = "BEFORE UPDATE ON daily_recovery_operations WHEN NEW.state='reserved'"
    trigger(database, "reject_reserve", sql)
    result = context.app.confirm(context.actor, "message", preview.token)
    assert result.state == "prepared" and result.last_error and balance(context) == 10000
    assert len(rights(context)) == (0 if checkpoint == "reserve" else 3)
    assert not logs(context) and finance(context) is None
    remove_trigger(database, "reject_reserve")
    assert_success(context, make_app(context).confirm(context.actor, "retry", preview.token))


@pytest.mark.parametrize("failure_sql", [
    "BEFORE UPDATE ON user_xiuxian",
    "BEFORE INSERT ON economy_log WHEN NEW.source='daily_recovery' AND NEW.action='reward'",
    "BEFORE UPDATE ON operation_ledger WHEN NEW.action='daily.recover'",
    "BEFORE INSERT ON operation_audit WHEN NEW.action='daily.recover'",
    "BEFORE UPDATE ON daily_recovery_operations WHEN NEW.state='financial_applied'",
])
def test_financial_write_failure_rolls_back_balance_both_logs_and_applied_receipt(recovery, failure_sql):
    context = recovery
    preview = context.app.preview(context.actor)
    trigger(context.game, "reject_finance", failure_sql)
    result = context.app.confirm(context.actor, "message", preview.token)
    assert result.state == "reserved" and result.last_error
    assert balance(context) == 10000 and not logs(context) and finance(context) is None
    assert len(rights(context)) == 3 and {row["status"] for row in rights(context)} == {"reserved"}
    remove_trigger(context.game, "reject_finance")
    assert_success(context, make_app(context).confirm(context.actor, "retry", preview.token))


def test_unsafe_real_balance_is_explicitly_rejected_not_rounded_or_called_insufficient(recovery):
    context = recovery
    with DatabaseUnitOfWork(context.game, immediate=True) as uow:
        uow.execute("UPDATE user_xiuxian SET stone=?", (float(2**63),))
        assert uow.query_one("SELECT typeof(stone) AS kind FROM user_xiuxian")["kind"] == "real"
    preview = context.app.preview(context.actor)
    result = context.app.confirm(context.actor, "message", preview.token)
    assert result.state == "rejected" and result.reason == "stone_precision_lost_real"
    assert not logs(context) and not rights(context) and finance(context) is None


def test_huge_exact_stone_balance_and_later_balance_changes_replay_original_result(recovery):
    context = recovery
    before = 10**100
    with DatabaseUnitOfWork(context.game, immediate=True) as uow:
        uow.execute("UPDATE user_xiuxian SET stone=xiuxian_int_store(?)", (str(before),))
    preview = context.app.preview(context.actor)
    result = context.app.confirm(context.actor, "message", preview.token)
    assert_success(context, result, before + 12000)
    with DatabaseUnitOfWork(context.game, immediate=True) as uow:
        uow.execute("UPDATE user_xiuxian SET stone=7")
    assert make_app(context).confirm(context.actor, "later", preview.token).data == result.data
    assert balance(context) == 7 and len(logs(context)) == 2


@pytest.mark.parametrize("change,reason", [
    ("disabled", "daily_recovery_disabled"), ("config", "daily_recovery_config_changed"),
    ("expired", "daily_recovery_preview_expired"), ("date", "daily_recovery_date_expired"),
])
def test_unbound_preview_validates_switch_rules_time_and_date_before_writing(recovery, change, reason):
    context = recovery
    if change == "date":
        context.epoch[0] = int(MOMENT.replace(day=9, hour=23, minute=59, second=59).timestamp())
    preview = context.app.preview(context.actor)
    if change == "disabled":
        context.enabled[0] = False
    elif change == "config":
        context.rule[0] = RecoveryRule(cost=3000)
    else:
        context.epoch[0] += 300 if change == "expired" else 2
    with pytest.raises(DomainError) as exc:
        context.app.confirm(context.actor, "message", preview.token)
    assert exc.value.code == reason
    assert context.repository.get(context.actor, "message") is None
    assert balance(context) == 10000 and not logs(context) and not rights(context)


@pytest.mark.parametrize("actor", [DailyActor("test", "someone"), DailyActor("other-bot", "u")])
def test_foreign_actor_cannot_confirm_or_replay_another_preview(recovery, actor):
    context = recovery
    preview = context.app.preview(context.actor)
    with pytest.raises(OperationConflictError):
        context.app.confirm(actor, "foreign", preview.token)
    assert_success(context, context.app.confirm(context.actor, "message", preview.token))
    with pytest.raises(OperationConflictError):
        context.app.confirm(actor, "foreign-replay", preview.token)
    assert balance(context) == 22000 and len(logs(context)) == 2


def test_omitted_token_uses_only_current_actor_preview_and_invalid_token_is_rejected(recovery):
    context = recovery
    with pytest.raises(DomainError) as exc:
        context.app.confirm(context.actor, "message")
    assert exc.value.code == "daily_recovery_preview_missing"
    preview = context.app.preview(context.actor)
    with pytest.raises(DomainError) as exc:
        context.app.confirm(context.actor, "message", "invalid")
    assert exc.value.code == "daily_recovery_token_invalid"
    assert_success(context, context.app.confirm(context.actor, "message"))
    assert context.app.confirm(context.actor, "replay").preview_token == preview.token


def test_partial_all_preview_preserves_specific_denial_and_explicit_selection_does_not_drop_bad_project(recovery):
    context = recovery
    with DatabaseUnitOfWork(context.player, immediate=True) as uow:
        uow.execute("UPDATE daily_task_history SET eligibility='false',eligibility_reason='sect_missing',eligibility_subject='sect' "
                    "WHERE task_key='daily_sect_task_complete'")
    preview = context.app.preview(context.actor)
    assert preview.plan["cost_text"] == "4000" and preview.plan["reward_text"] == "12000"
    assert (preview.failures[0].project_key, preview.failures[0].reason, preview.failures[0].subject) == ("sect_task", "sect_missing", "sect")
    with pytest.raises(DomainError) as exc:
        context.app.preview(context.actor, ("work", "sect_task"))
    assert exc.value.code == "sect_missing"
    assert balance(context) == 10000 and not logs(context) and not rights(context)
    with DatabaseUnitOfWork(context.player, immediate=True) as uow:
        uow.execute("DELETE FROM daily_task_history")
    unavailable = context.app.preview(context.actor)
    assert unavailable.state == "unavailable" and not unavailable.token
    assert len(unavailable.failures) == 3 and {item.reason for item in unavailable.failures} == {"daily_history_missing"}


def test_old_token_after_current_preview_replacement_and_alias_request_change(recovery):
    context = recovery
    preview = context.app.preview(context.actor, "work")
    result = context.app.confirm(context.actor, "message", preview.token)
    assert result.state == "completed" and balance(context) == 14000
    assert context.app.confirm(context.actor, "alias", preview.token).operation_id == "message"
    fresh = context.app.preview(context.actor, "map_mission")
    with pytest.raises(OperationConflictError):
        context.app.confirm(context.actor, "message", fresh.token)
    with pytest.raises(OperationConflictError):
        context.app.confirm(context.actor, "alias", fresh.token)
    with DatabaseUnitOfWork(context.player, immediate=True) as uow:
        uow.execute("DELETE FROM daily_task_history")
    assert context.app.confirm(context.actor, "old-token", preview.token).data == result.data
    assert context.repository.current_preview(context.actor).token == fresh.token
    assert balance(context) == 14000 and len(logs(context)) == 2


def test_bounded_recovery_respects_retry_schedule_and_shared_deadline(recovery):
    context = recovery
    preview = context.app.preview(context.actor)
    bind(context, preview)
    assert context.app.recover(limit=0) == 0
    assert context.app.recover(deadline=context.app.monotonic() - 1) == 0
    assert context.repository.get(context.actor, "message").state == "prepared"
    with pytest.raises(ValueError):
        context.app.recover(limit=51)
    assert context.app.recover(limit=1) == 1
    assert_success(context, context.repository.get(context.actor, "message"))
    assert context.app.recover() == 0


def test_migration_routes_new_coordinator_to_game_only_and_sql_rejects_bad_money(recovery):
    from nonebot_plugin_xiuxian_2.plugin import build_migrations, migrations_for_database

    migrations = build_migrations()
    assert "daily.003" in {item.version for item in migrations_for_database(migrations, "game_db")}
    assert all("daily.003" not in {item.version for item in migrations_for_database(migrations, database)}
               for database in ("player_db", "trade_db", "impart_db", "message_db"))
    preview = recovery.app.preview(recovery.actor)
    for cost in ("-1", "1.0", "01", "", "1e3"):
        with pytest.raises(sqlite3.IntegrityError), DatabaseUnitOfWork(recovery.game, immediate=True) as uow:
            uow.execute("UPDATE daily_recovery_previews SET cost_text=? WHERE token=?", (cost, preview.token))
    assert balance(recovery) == 10000


@pytest.mark.parametrize("request_id", ["normal-message", "message"])
def test_late_normal_claim_cannot_take_recovery_right_even_when_operation_id_matches(recovery, request_id):
    from nonebot_plugin_xiuxian_2.features.tasks.claim_repository import TaskClaimPlayerRepository

    context = recovery
    preview = context.app.preview(context.actor)
    operation = bind(context, preview)
    assert context.repository.acquire("message", "worker", context.epoch[0])
    context.repository.reserve_entitlements("message", "worker", context.epoch[0], context.entitlements.reserve)
    with DatabaseUnitOfWork(context.player, immediate=True) as uow:
        uow.execute("UPDATE xiuxian_tasks SET daily_progress='{\"daily_work\":1}' WHERE user_id='u'")
        result = TaskClaimPlayerRepository.prepare(
            uow, operation_id=request_id, payload="normal", context=dict(user_id="u", cycles=["daily"], periods={"daily": DAY},
                 tasks=[dict(key="daily_work", cycle="daily", name="work", target=1, items=[])], max_goods_num=100),
        )
        assert result.status == "claim_in_progress" and result.reason == "daily_recovery_in_progress"
        assert uow.query_all("SELECT * FROM task_reward_claim_reservations") == []
    context.repository.release_lease("message", "worker", context.epoch[0])
    assert_success(context, context.app.resume(context.actor, operation.operation_id))


def test_preview_nonce_collision_with_long_lived_old_operation_is_reallocated(recovery):
    context = recovery
    original = context.app.preview(context.actor, "work")
    assert context.app.confirm(context.actor, "message", original.token).state == "completed"
    tokens = iter((original.token, "f" * 32))
    context.app.tokens = lambda: next(tokens)
    fresh = context.app.preview(context.actor, "map_mission")
    assert fresh.token == "f" * 32
    assert context.app.confirm(context.actor, "new-message", fresh.token).state == "completed"
    assert balance(context) == 18000 and len(logs(context)) == 4
    assert context.app.confirm(context.actor, "old-message", original.token).operation_id == "message"


@pytest.mark.parametrize("defect", ["missing", "owner", "period"])
def test_missing_or_corrupt_reserved_right_after_payment_never_recreated_or_repaid(recovery, defect):
    context = recovery
    preview = context.app.preview(context.actor)
    operation = bind(context, preview)
    assert context.repository.acquire("message", "worker", context.epoch[0])
    context.repository.reserve_entitlements("message", "worker", context.epoch[0], context.entitlements.reserve)
    context.repository.apply_financial("message", "worker", context.epoch[0])
    context.repository.release_lease("message", "worker", context.epoch[0])
    with DatabaseUnitOfWork(context.player, immediate=True) as uow:
        if defect == "missing":
            uow.execute("DELETE FROM daily_task_entitlements WHERE task_key='daily_work'")
        else:
            field = "operation_id" if defect == "owner" else "period"
            uow.execute(f"UPDATE daily_task_entitlements SET {field}='other' WHERE task_key='daily_work'")
    before = rights(context)
    result = make_app(context).resume(context.actor, operation.operation_id)
    assert result.state == "financial_applied" and "daily_recovery_entitlement_mismatch" in result.last_error
    assert rights(context) == before and balance(context) == 22000 and len(logs(context)) == 2


def test_current_rule_settings_change_only_future_captured_evidence(recovery):
    context = recovery
    with DatabaseUnitOfWork(context.player, read_only=True) as uow:
        old = uow.query_all("SELECT recovery_rule_json FROM daily_task_history WHERE period=?", (DAY,))
    context.capture.settings = {"daily_recovery_base_stone": 20000, "daily_recovery_cost": 3000, "daily_recovery_rate_bp": 7500}
    evidence = capture(context, operation_id="new-rules", moment=MOMENT + timedelta(days=1))
    assert all(item["recovery_rule"] == {"version": "recovery_v1", "base_stone_text": "20000", "cost_text": "3000", "rate_bp": 7500}
               for item in evidence["projects"])
    project(context, evidence)
    with DatabaseUnitOfWork(context.player, read_only=True) as uow:
        assert uow.query_all("SELECT recovery_rule_json FROM daily_task_history WHERE period=?", (DAY,)) == old
