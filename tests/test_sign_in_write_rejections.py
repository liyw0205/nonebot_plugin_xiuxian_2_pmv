from datetime import datetime
from types import SimpleNamespace

import pytest

from nonebot_plugin_xiuxian_2.core.errors import DomainError
from nonebot_plugin_xiuxian_2.core.player_reasons import reason_text
from nonebot_plugin_xiuxian_2.features.sign_in.application import SignInApplication
from nonebot_plugin_xiuxian_2.features.sign_in.application_effects import SignInApplicationEffects
from nonebot_plugin_xiuxian_2.features.sign_in.lottery_application import LotteryApplication
from nonebot_plugin_xiuxian_2.features.sign_in.migrations import (
    apply_lottery, apply_sign_in, apply_sign_in_daily, apply_sign_in_makeup_source,
    apply_sign_in_statistics, apply_sign_in_tasks,
)
from nonebot_plugin_xiuxian_2.features.sign_in.statistics import SignInStatisticsRepository
from nonebot_plugin_xiuxian_2.features.sign_in.task_effects import ApplicationSignInTaskEffects
from nonebot_plugin_xiuxian_2.features.sign_in.tasks import SignInTaskRepository
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork
from nonebot_plugin_xiuxian_2.plugin import apply_platform_schema


@pytest.fixture
def application(tmp_path):
    database = tmp_path / "sign.db"
    clock = SimpleNamespace(now=lambda: datetime(2026, 11, 12, 8, 30))
    with DatabaseUnitOfWork(database) as uow:
        uow.execute("CREATE TABLE user_xiuxian(user_id TEXT,user_name TEXT,stone INTEGER,is_sign INTEGER)")
        uow.execute("INSERT INTO user_xiuxian VALUES('u1','fixture',1000000,0)")
        for migration in (apply_platform_schema, apply_sign_in, apply_sign_in_daily,
                          apply_sign_in_makeup_source, apply_lottery, apply_sign_in_statistics, apply_sign_in_tasks):
            migration(uow)
    lottery = LotteryApplication(str(database), clock=clock, random_source=SimpleNamespace(randint=lambda *args: 6))
    effects = SignInApplicationEffects(database, lottery=lottery, clock=clock,
        statistics=SignInStatisticsRepository(str(database)),
        tasks=ApplicationSignInTaskEffects(SignInTaskRepository(database), clock))
    return SignInApplication(database, clock=clock, random_source=SimpleNamespace(randint=lambda lower, upper: lower), effects=effects)


def rows(application, table):
    with DatabaseUnitOfWork(application.database) as uow:
        return uow.query_all(f"SELECT * FROM {table}")


@pytest.mark.parametrize("kind,table,event,reason,subject", [
    ("claim", "sign_in_operations", "INSERT", "sign_operation_write_rejected", "receipt"),
    ("claim", "sign_in_daily", "INSERT", "sign_daily_write_rejected", "receipt"),
    ("claim", "user_xiuxian", "UPDATE", "sign_reward_write_rejected", "actor"),
    ("makeup", "sign_in_daily", "INSERT", "sign_daily_write_rejected", "receipt"),
    ("makeup", "user_xiuxian", "UPDATE", "sign_makeup_charge_rejected", "stone_wallet"),
])
def test_main_transaction_rejection_is_specific_atomic_and_retryable(application, kind, table, event, reason, subject):
    original = rows(application, "user_xiuxian")
    with DatabaseUnitOfWork(application.database) as uow:
        uow.execute(f"CREATE TRIGGER refuse BEFORE {event} ON {table} BEGIN SELECT RAISE(IGNORE); END")
    operation = application.claim if kind == "claim" else application.makeup
    arguments = {"user_id": "u1", "operation_id": "sign-1"}
    if kind == "makeup":
        arguments["business_date"] = "2026-11-01"
    with pytest.raises(DomainError) as failure:
        operation(**arguments)
    assert failure.value.code == reason
    assert failure.value.details == {"reason": reason, "subject": subject}
    assert rows(application, "user_xiuxian") == original
    for name in ("sign_in_operations", "sign_in_daily", "operation_ledger", "operation_audit", "domain_outbox"):
        assert rows(application, name) == []
    with DatabaseUnitOfWork(application.database) as uow:
        uow.execute("DROP TRIGGER refuse")
    assert operation(**arguments).ok
    wallet = rows(application, "user_xiuxian")
    assert operation(**arguments).replayed
    assert rows(application, "user_xiuxian") == wallet


@pytest.mark.parametrize("stage,table,event", [
    ("lottery", "lottery_participants", "INSERT"),
    ("lottery", "lottery_pool_state", "UPDATE"),
    ("lottery", "lottery_winner_history", "INSERT"),
    ("lottery", "economy_log", "INSERT"),
    ("lottery", "lottery_settlement_operations", "INSERT"),
    ("statistics", "sign_in_statistics_events", "INSERT"),
    ("statistics", "sign_in_statistics_projection", "INSERT"),
    ("statistics", "sign_in_statistics_projection", "UPDATE"),
    ("tasks", "sign_in_task_events", "INSERT"),
    ("tasks", "sign_in_task_projection", "INSERT"),
    ("tasks", "sign_in_task_projection", "UPDATE"),
])
def test_postcommit_stage_rolls_back_and_remains_recoverable(application, stage, table, event):
    if event == "UPDATE" and stage == "statistics":
        application.effects.statistics.record(user_id="u1", operation_id="prior", event_key="sign", occurred_at=application.clock.now())
        # Exercise the same projection key as the actual effect.
        with DatabaseUnitOfWork(application.database) as uow:
            uow.execute("UPDATE sign_in_statistics_projection SET event_key=?", ("\u4fee\u4ed9\u7b7e\u5230",))
    if event == "UPDATE" and stage == "tasks":
        application.effects.tasks.record(user_id="u1", operation_id="prior")
    original = rows(application, table)
    with DatabaseUnitOfWork(application.database) as uow:
        uow.execute(f"CREATE TRIGGER refuse BEFORE {event} ON {table} BEGIN SELECT RAISE(IGNORE); END")
    first = application.claim(user_id="u1", operation_id="sign-1")
    assert first.ok and reason_text(f"sign_{stage}_write_rejected") in first.message
    assert rows(application, table) == original
    assert rows(application, "domain_outbox")[0]["status"] == "pending"
    assert rows(application, "domain_outbox")[0]["attempts"] == 1
    assert rows(application, "user_xiuxian")[0]["stone"] == 1_100_000 + (0 if stage == "lottery" else 1_000_000)
    with DatabaseUnitOfWork(application.database) as uow:
        uow.execute("DROP TRIGGER refuse")
    assert application.claim(user_id="u1", operation_id="sign-1").replayed
    assert rows(application, "domain_outbox")[0]["status"] == "sent"
    assert len(rows(application, "lottery_settlement_operations")) == 1
    wallet = rows(application, "user_xiuxian")
    assert application.claim(user_id="u1", operation_id="sign-1").replayed
    assert rows(application, "user_xiuxian") == wallet


def test_partially_ignored_duplicate_player_reward_rolls_back_every_row(application):
    with DatabaseUnitOfWork(application.database) as uow:
        uow.execute("INSERT INTO user_xiuxian VALUES('u1','second',1000000,0)")
        uow.execute("CREATE TRIGGER refuse BEFORE UPDATE ON user_xiuxian WHEN OLD.user_name='second' BEGIN SELECT RAISE(IGNORE); END")
    original = rows(application, "user_xiuxian")
    with pytest.raises(DomainError, match="sign reward update rejected"):
        application.claim(user_id="u1", operation_id="partial-1")
    assert rows(application, "user_xiuxian") == original
    assert not rows(application, "operation_ledger")


def test_makeup_statistics_failure_is_visible_and_replay_only_repairs_statistics(application):
    with DatabaseUnitOfWork(application.database) as uow:
        uow.execute("CREATE TRIGGER refuse BEFORE INSERT ON sign_in_statistics_projection BEGIN SELECT RAISE(IGNORE); END")
    arguments = {"user_id": "u1", "operation_id": "makeup-1", "business_date": "2026-11-01"}
    reply = application.reply_makeup(**arguments).content
    assert "\u8865\u7b7e\u6210\u529f" in reply and "\u7a0d\u540e\u8865\u507f" in reply
    assert reason_text("sign_statistics_write_rejected") in reply
    assert rows(application, "user_xiuxian")[0]["stone"] == 900000
    assert not rows(application, "sign_in_statistics_events")
    with DatabaseUnitOfWork(application.database) as uow:
        uow.execute("DROP TRIGGER refuse")
    assert application.makeup(**arguments).replayed
    assert rows(application, "user_xiuxian")[0]["stone"] == 900000
    assert len(rows(application, "sign_in_statistics_events")) == 1
    assert not rows(application, "lottery_settlement_operations")
    assert not rows(application, "sign_in_task_events")
