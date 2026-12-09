from __future__ import annotations

from copy import deepcopy
from datetime import datetime
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import pytest

from nonebot_plugin_xiuxian_2.core.errors import DomainError
from nonebot_plugin_xiuxian_2.features.daily.history_evidence import DailyHistoryCapture, RecoveryRule, task_facts
from nonebot_plugin_xiuxian_2.features.tasks.application import TaskProgressApplication
from nonebot_plugin_xiuxian_2.features.tasks.history import DailyTaskHistoryRepository
from nonebot_plugin_xiuxian_2.features.tasks.migrations import (
    apply_daily_task_evidence, apply_task_claim_player, apply_task_history, apply_task_progress,
)
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork

DAY = "2026-12-08"
MOMENT = datetime(2026, 12, 8, 20, tzinfo=ZoneInfo("Asia/Shanghai"))


@pytest.fixture
def history_context(tmp_path):
    game, player = tmp_path / "game.db", tmp_path / "player.db"
    with DatabaseUnitOfWork(game, immediate=True) as uow:
        uow.execute("CREATE TABLE user_xiuxian(user_id TEXT,level TEXT,sect_id INTEGER)")
        uow.execute("INSERT INTO user_xiuxian VALUES('u','level',1)")
        uow.execute("CREATE TABLE sects(sect_id INTEGER PRIMARY KEY)")
        uow.execute("INSERT INTO sects VALUES(1)")
    with DatabaseUnitOfWork(player, immediate=True) as uow:
        apply_task_progress(uow)
        apply_task_claim_player(uow)
        apply_task_history(uow)
        apply_daily_task_evidence(uow)
        uow.execute("INSERT INTO xiuxian_tasks(user_id,daily_period,daily_progress,daily_claimed) "
                    "VALUES('u',?,'{}','[]')", (DAY,))
    capture = DailyHistoryCapture(player, rank_reader=lambda level: (1, "level"))
    return SimpleNamespace(game=game, player=player, capture=capture, app=TaskProgressApplication(player))


def capture(context, operation_id="source", source_key="work", moment=MOMENT, availability=None):
    with DatabaseUnitOfWork(context.game, read_only=True) as uow:
        return context.capture.capture(
            uow, source_key=source_key, operation_id=operation_id, user_id="u", occurred_at=moment,
            availability=availability if availability is not None else {"work": True, "sect": True, "map": True},
        )


def project(context, evidence):
    with DatabaseUnitOfWork(context.player, immediate=True) as uow:
        return DailyTaskHistoryRepository().project(uow, evidence, user_id="u")


def rows(context):
    with DatabaseUnitOfWork(context.player, read_only=True) as uow:
        return {row["task_key"]: row for row in DailyTaskHistoryRepository.load(uow, "u", DAY)}


def test_source_sample_freezes_three_rules_without_completing_tasks(history_context):
    evidence = capture(history_context, source_key="sign_in")
    assert [item["project_key"] for item in evidence["projects"]] == ["work", "sect_task", "map_mission"]
    assert all((item["progress"], item["claimed"]) == (0, 0) for item in evidence["projects"])
    assert project(history_context, evidence)
    assert all((row["eligibility"], row["progress"], row["claimed"]) == ("true", 0, 0)
               for row in rows(history_context).values())
    with DatabaseUnitOfWork(history_context.player, read_only=True) as uow:
        assert uow.query_one("SELECT daily_progress FROM xiuxian_tasks")["daily_progress"] == "{}"


def test_yesterday_rejection_is_not_changed_by_today_membership(history_context):
    with DatabaseUnitOfWork(history_context.game, immediate=True) as uow:
        uow.execute("UPDATE user_xiuxian SET sect_id=0")
    project(history_context, capture(history_context, "before"))
    with DatabaseUnitOfWork(history_context.game, immediate=True) as uow:
        uow.execute("UPDATE user_xiuxian SET sect_id=1")
    project(history_context, capture(history_context, "today", moment=MOMENT.replace(day=9)))
    assert rows(history_context)["daily_sect_task_complete"]["eligibility"] == "false"


def test_delayed_evidence_and_completion_do_not_reset_today(history_context):
    evidence = capture(history_context)
    tasks = [{"key": "daily_work", "cycle": "daily", "name": "work", "target": 1, "amount": 1}]
    history_context.app.record("today", "u", (("work", 1),), {"daily": "2026-12-09"}, tasks)
    result = history_context.app.record("late", "u", (("work", 1),), {"daily": DAY}, tasks,
                                        daily_evidence=evidence)
    assert result.status == "applied"
    assert rows(history_context)["daily_work"]["progress"] == 1
    assert history_context.app.read_states("u", {"daily": "2026-12-09"})["daily"][0] == {"daily_work": 1}
    assert history_context.app.record("late", "u", (("work", 1),), {"daily": DAY}, tasks,
                                       daily_evidence=evidence).status == "duplicate"
    assert rows(history_context)["daily_work"]["snapshot_revision"] == 1


def test_first_rule_is_frozen_and_true_eligibility_never_downgrades(history_context):
    project(history_context, capture(history_context))
    before = rows(history_context)
    history_context.capture.rule = RecoveryRule(base_stone=20000, cost=4000, version="new")
    project(history_context, capture(history_context, "changed", availability={"work": False, "sect": False, "map": False}))
    after = rows(history_context)
    assert all(after[key]["eligibility"] == "true" for key in after)
    assert all(after[key]["recovery_rule_json"] == before[key]["recovery_rule_json"] for key in after)
    assert all(after[key]["snapshot_revision"] == before[key]["snapshot_revision"] for key in after)


@pytest.mark.parametrize("progress,claimed,expected", [
    ("{}", "[]", (0, 0)), ('{"daily_work":3}', '["daily_work"]', (1, 1)),
    ('{"daily_work":true}', "[]", (None, None)), ('{"daily_work":-1}', "[]", (None, None)),
    ("null", "[]", (None, None)), ("{}", "{}", (None, None)),
    ("{}", "[true]", (None, None)), ("not-json", "[]", (None, None)),
])
def test_task_facts_distinguish_unknown_from_sparse_zero(progress, claimed, expected):
    assert task_facts(progress, claimed, "daily_work", 1) == expected


def test_missing_task_row_does_not_invent_zero(history_context):
    with DatabaseUnitOfWork(history_context.player, immediate=True) as uow:
        uow.execute("DELETE FROM xiuxian_tasks")
    evidence = capture(history_context)
    assert all((item["progress"], item["claimed"]) == (None, None) for item in evidence["projects"])
    project(history_context, evidence)
    assert all((row["progress"], row["claimed"]) == (0, 0) for row in rows(history_context).values())
    # Deletion preserved a trustworthy period archive; truly missing state is different.
    with DatabaseUnitOfWork(history_context.player, immediate=True) as uow:
        uow.execute("DELETE FROM daily_task_history")
        uow.execute("DELETE FROM daily_history_projection_receipts")
        uow.execute("DELETE FROM task_period_history")
    project(history_context, capture(history_context, "unknown"))
    assert all((row["progress"], row["claimed"]) == (None, None) for row in rows(history_context).values())


def test_missing_availability_and_conflicting_profile_are_unknown(history_context):
    evidence = capture(history_context, availability={})
    assert all(item["eligibility"] == "unknown" for item in evidence["projects"])
    with DatabaseUnitOfWork(history_context.game, immediate=True) as uow:
        uow.execute("INSERT INTO user_xiuxian VALUES('u','other',0)")
    evidence = capture(history_context, "conflict")
    assert all((item["eligibility"], item["reason"]) == ("unknown", "actor_profile_conflict")
               for item in evidence["projects"])


@pytest.mark.parametrize("defect", ["bool_amount", "negative_amount", "duplicate_item", "wrong_actor", "wrong_period"])
def test_invalid_evidence_cannot_write_any_history_or_receipt(history_context, defect):
    evidence = deepcopy(capture(history_context))
    reward = evidence["projects"][0]["normal_reward"]["items"]
    if defect == "bool_amount":
        reward[0]["amount"] = True
    elif defect == "negative_amount":
        reward[0]["amount"] = -1
    elif defect == "duplicate_item":
        reward.append(dict(reward[0]))
    elif defect == "wrong_actor":
        evidence["user_id"] = "other"
    else:
        evidence["period"] = "2026-12-09"
    with pytest.raises(DomainError):
        project(history_context, evidence)
    assert rows(history_context) == {}
    with DatabaseUnitOfWork(history_context.player, read_only=True) as uow:
        assert uow.query_one("SELECT COUNT(*) AS n FROM daily_history_projection_receipts")["n"] == 0


def test_same_source_digest_is_noop_and_changed_digest_is_rejected(history_context):
    evidence = capture(history_context)
    assert project(history_context, evidence)
    before = rows(history_context)
    assert not project(history_context, deepcopy(evidence))
    assert rows(history_context) == before
    evidence["projects"][0]["progress"] = 1
    with pytest.raises(DomainError) as error:
        project(history_context, evidence)
    assert error.value.code == "source_evidence_conflict"
    assert rows(history_context) == before


def test_history_and_task_progress_rollback_as_one_projection(history_context):
    evidence = capture(history_context)
    tasks = [{"key": "daily_work", "cycle": "daily", "name": "work", "target": 1, "amount": 1}]
    with DatabaseUnitOfWork(history_context.player, immediate=True) as uow:
        uow.execute("CREATE TRIGGER reject_second BEFORE INSERT ON daily_task_history "
                    "WHEN NEW.task_key='daily_sect_task_complete' BEGIN SELECT RAISE(IGNORE); END")
    with pytest.raises(DomainError) as error:
        history_context.app.record("projection", "u", (("work", 1),), {"daily": DAY}, tasks,
                                   daily_evidence=evidence)
    assert error.value.code == "daily_history_write_rejected"
    assert rows(history_context) == {}
    with DatabaseUnitOfWork(history_context.player, immediate=True) as uow:
        assert uow.query_one("SELECT daily_progress FROM xiuxian_tasks")["daily_progress"] == "{}"
        assert uow.query_one("SELECT COUNT(*) AS n FROM task_progress_event_operations")["n"] == 0
        assert uow.query_one("SELECT COUNT(*) AS n FROM daily_history_projection_receipts")["n"] == 0
        uow.execute("DROP TRIGGER reject_second")
    assert history_context.app.record("projection", "u", (("work", 1),), {"daily": DAY}, tasks,
                                     daily_evidence=evidence).status == "applied"
    assert len(rows(history_context)) == 3


@pytest.mark.parametrize("attached", [False, True])
def test_direct_and_attached_facts_update_without_creating_eligibility(history_context, attached):
    project(history_context, capture(history_context))
    database = history_context.game if attached else history_context.player
    with DatabaseUnitOfWork(database, immediate=True) as uow:
        prefix = ""
        if attached:
            uow.attach_database(history_context.player, "player_data")
            prefix = "player_data."
        uow.execute(f"UPDATE {prefix}xiuxian_tasks SET daily_progress='{{\"daily_work\":1}}',"
                    "daily_claimed='[\"daily_work\"]' WHERE user_id='u'")
    row = rows(history_context)["daily_work"]
    assert (row["progress"], row["claimed"], row["snapshot_revision"]) == (1, 1, 2)


def test_legacy_task_replay_cannot_be_enriched_with_new_evidence(history_context):
    tasks = [{"key": "daily_work", "cycle": "daily", "name": "work", "target": 1, "amount": 1}]
    history_context.app.record("legacy", "u", (("work", 1),), {"daily": DAY}, tasks)
    result = history_context.app.record("legacy", "u", (("work", 1),), {"daily": DAY}, tasks,
                                        daily_evidence=capture(history_context))
    assert result.status == "operation_conflict"
    assert rows(history_context) == {}
