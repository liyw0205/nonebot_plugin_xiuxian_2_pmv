import json
import sqlite3

import pytest

from nonebot_plugin_xiuxian_2.core.errors import DomainError
from nonebot_plugin_xiuxian_2.features.tasks.application import TaskClaimApplication
from nonebot_plugin_xiuxian_2.features.tasks.migrations import apply_task_claim, apply_task_claim_recovery, apply_task_claim_player, apply_task_progress
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork, OperationLedger, OutboxStore


@pytest.fixture
def fixture(tmp_path):
    class ClaimFixture:
        game = tmp_path / "game.db"
        player = tmp_path / "player.db"

        @staticmethod
        def tasks():
            return tuple(dict(key=key, cycle=cycle, name=key, target=target,
                rewards=dict(items=[dict(id=item_id, name=str(item_id), type="item", amount=amount)]))
                for key, cycle, target, item_id, amount in (("d1", "daily", 1, 10, 1), ("d2", "daily", 2, 10, 2), ("w1", "weekly", 3, 11, 1)))

        def claim(self, operation_id="claim", max_goods_num=10):
            return self.app.claim_rewards(operation_id=operation_id, user_id="u", cycle=None,
                periods={"daily": "2026-09-27", "weekly": "2026-W39"}, tasks=self.tasks(), max_goods_num=max_goods_num)

        def quantity(self, item_id):
            with sqlite3.connect(self.game) as conn:
                row = conn.execute("SELECT goods_num FROM back WHERE goods_id=?", (item_id,)).fetchone()
                return row[0] if row else 0

        def claimed(self, cycle):
            with sqlite3.connect(self.player) as conn:
                return json.loads(conn.execute(f"SELECT {cycle}_claimed FROM xiuxian_tasks WHERE user_id='u'").fetchone()[0])

    owner = ClaimFixture()
    with DatabaseUnitOfWork(owner.game) as uow:
        uow.execute("CREATE TABLE user_xiuxian(user_id TEXT PRIMARY KEY)")
        uow.execute("INSERT INTO user_xiuxian VALUES('u')")
        uow.execute("CREATE TABLE back(user_id TEXT,goods_id INTEGER,goods_name TEXT,goods_type TEXT,goods_num INTEGER,bind_num INTEGER,update_time TEXT,UNIQUE(user_id,goods_id))")
        OperationLedger().ensure_schema(uow)
        OutboxStore().ensure_schema(uow)
        apply_task_claim(uow)
        apply_task_claim_recovery(uow)
    with DatabaseUnitOfWork(owner.player) as uow:
        apply_task_progress(uow)
        apply_task_claim_player(uow)
        uow.execute("INSERT INTO xiuxian_tasks VALUES('u','2026-09-27','{\"d1\":1,\"d2\":2}','[]','2026-W39','{\"w1\":3}','[]')")
    owner.app = TaskClaimApplication(owner.game, owner.player)
    return owner


@pytest.mark.parametrize("database,table,event,condition,body,granted,reason", [
    ("game", "task_reward_claim_operations", "INSERT", "", "SELECT RAISE(IGNORE);", False, "receipt"),
    ("game", "task_reward_claim_operations", "UPDATE", "WHEN NEW.prepared_json!='{}'", "SELECT RAISE(IGNORE);", False, "receipt"),
    ("game", "back", "INSERT", "", "SELECT RAISE(IGNORE);", False, "inventory"),
    ("game", "economy_log", "INSERT", "", "SELECT RAISE(IGNORE);", False, "receipt"),
    ("game", "task_reward_claim_operations", "UPDATE", "WHEN NEW.status='granted'", "SELECT RAISE(IGNORE);", False, "receipt"),
    ("game", "task_reward_claim_operations", "UPDATE", "WHEN NEW.status='applied'", "SELECT RAISE(IGNORE);", True, "receipt"),
    ("player", "task_reward_claim_player_operations", "INSERT", "", "SELECT RAISE(IGNORE);", False, "receipt"),
    ("player", "task_reward_claim_reservations", "INSERT", "", "SELECT RAISE(IGNORE);", False, "reservation"),
    ("player", "xiuxian_tasks", "UPDATE OF daily_claimed", "", "SELECT RAISE(IGNORE);", True, "progress"),
    ("player", "task_reward_claim_reservations", "DELETE", "", "SELECT RAISE(IGNORE);", True, "reservation"),
    ("player", "task_reward_claim_player_operations", "UPDATE", "WHEN NEW.status='applied'", "SELECT RAISE(IGNORE);", True, "receipt"),
])
def test_ignored_claim_write_preserves_phase_and_original_request_recovers(fixture, database, table, event, condition, body, granted, reason):
    database = getattr(fixture, database)
    with sqlite3.connect(database) as conn:
        conn.execute(f"CREATE TRIGGER refuse_claim BEFORE {event} ON {table} {condition} BEGIN {body} END")
    with pytest.raises(DomainError) as error:
        fixture.claim()
    assert error.value.details["reason"] == f"task_claim_{reason}_write_rejected"
    assert error.value.details["subject"] == reason
    assert (fixture.quantity(10), fixture.quantity(11)) == ((3, 1) if granted else (0, 0))
    with sqlite3.connect(database) as conn:
        conn.execute("DROP TRIGGER refuse_claim")
    assert fixture.claim().status == "applied"
    assert fixture.claim().status == "duplicate"
    assert (fixture.quantity(10), fixture.quantity(11)) == (3, 1)
    assert fixture.claimed("daily") == ["d1", "d2"]
    assert fixture.claimed("weekly") == ["w1"]


@pytest.mark.parametrize("database,table,event,body,granted", [
    ("game", "back", "INSERT", "UPDATE back SET bind_num=0 WHERE rowid=NEW.rowid;", False),
    ("game", "task_reward_claim_operations", "UPDATE", "UPDATE back SET goods_num=0;", False),
    ("player", "task_reward_claim_player_operations", "UPDATE", "UPDATE xiuxian_tasks SET daily_claimed='[]';", True),
])
def test_late_projection_rewrite_rolls_back_current_phase(fixture, database, table, event, body, granted):
    with sqlite3.connect(getattr(fixture, database)) as conn:
        conn.execute(f"CREATE TRIGGER rewrite_claim AFTER {event} ON {table} BEGIN {body} END")
    with pytest.raises(DomainError):
        fixture.claim()
    assert (fixture.quantity(10), fixture.quantity(11)) == ((3, 1) if granted else (0, 0))
    assert fixture.claimed("daily") == []
    with sqlite3.connect(getattr(fixture, database)) as conn:
        conn.execute("DROP TRIGGER rewrite_claim")
    assert fixture.claim().status == "applied"
    assert (fixture.quantity(10), fixture.quantity(11)) == (3, 1)


def test_mixed_bound_and_unbound_rewards_use_exact_merged_binding(fixture):
    tasks = list(fixture.tasks())[:2]
    tasks[0]["rewards"]["items"][0]["bind_flag"] = 0
    result = fixture.app.claim_rewards(operation_id="mixed", user_id="u", cycle="daily",
        periods={"daily": "2026-09-27"}, tasks=tasks, max_goods_num=100)
    assert result.succeeded
    with sqlite3.connect(fixture.game) as conn:
        assert conn.execute("SELECT goods_num,bind_num FROM back WHERE goods_id=10").fetchone() == (3, 2)


def test_known_and_legacy_rejection_receipts_remain_distinct(fixture):
    first = fixture.claim("full", max_goods_num=2)
    replay = fixture.claim("full", max_goods_num=100)
    assert (first.reason, first.subject) == ("inventory_full", "item:10")
    assert (replay.reason, replay.subject) == (first.reason, first.subject)
    with sqlite3.connect(fixture.game) as conn:
        encoded, = conn.execute("SELECT result_json FROM operation_ledger WHERE operation_id='full'").fetchone()
        raw = json.loads(encoded)
        raw["data"].pop("reason")
        raw["data"].pop("subject")
        conn.execute("UPDATE operation_ledger SET result_json=? WHERE operation_id='full'", (json.dumps(raw),))
    assert fixture.claim("full").reason == "legacy_rejection"
