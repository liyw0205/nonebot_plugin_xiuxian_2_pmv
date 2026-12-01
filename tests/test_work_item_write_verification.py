import json
import sqlite3

import pytest

from nonebot_plugin_xiuxian_2.core.errors import DomainError
from nonebot_plugin_xiuxian_2.features.work import migrations
from nonebot_plugin_xiuxian_2.features.work.work_item_use_repository import WorkItemUseSqlRepository
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork


@pytest.fixture
def items(tmp_path):
    class Items:
        database = tmp_path / "game.db"
        start = "2026-12-02 00:00:00"
        accelerated = "1970-01-01 00:00:00"
        offer = dict(status=2, tasks={"task": dict(time=5)}, scheduled_time="task", create_time=start)

        def rows(self, query):
            with sqlite3.connect(self.database) as conn:
                return conn.execute(query).fetchall()

        def state(self):
            return {table: self.rows(f"SELECT * FROM {table}") for table in (
                "user_cd", "back", "work_active_snapshots", "work_offer_snapshots", "work_item_use_operations")}

        def prepare(self, action):
            with sqlite3.connect(self.database) as conn:
                conn.execute("INSERT INTO user_cd VALUES('u',?,?,?)", (2 if action == "accelerate" else 0, self.start, "task"))
                conn.execute("INSERT INTO back VALUES('u',20014,2,1)")
                conn.execute("INSERT INTO work_active_snapshots VALUES('u',?,'fixture')", (json.dumps(self.offer),))

        def apply(self, action):
            if action == "accelerate":
                return self.repository.accelerate("item", "u", 20014, 2,
                    dict(type=2, create_time=self.start, scheduled_time="task"), self.accelerated)
            return self.repository.capture("item", "u", 20014, 2, 0, dict(self.offer, status=1), 3)

    fixture = Items()
    with DatabaseUnitOfWork(fixture.database) as uow:
        uow.execute("CREATE TABLE user_cd(user_id TEXT PRIMARY KEY,type INTEGER,create_time TEXT,scheduled_time TEXT)")
        uow.execute("CREATE TABLE back(user_id TEXT,goods_id INTEGER,goods_num INTEGER,bind_num INTEGER,UNIQUE(user_id,goods_id))")
        for name in migrations.__all__:
            getattr(migrations, name)(uow)
    fixture.repository = WorkItemUseSqlRepository(fixture.database)
    return fixture


@pytest.mark.parametrize("action,table,event,stage", [
    ("accelerate", "user_cd", "UPDATE", "cooldown"),
    ("accelerate", "work_active_snapshots", "UPDATE", "active_snapshot"),
    ("accelerate", "back", "UPDATE", "inventory"),
    ("accelerate", "work_item_use_operations", "INSERT", "receipt"),
    ("capture", "work_offer_snapshots", "INSERT", "offer_snapshot"),
    ("capture", "back", "UPDATE", "inventory"),
    ("capture", "work_item_use_operations", "INSERT", "receipt"),
])
def test_item_ignore_rolls_back_whole_transition_and_original_request_recovers(items, action, table, event, stage):
    items.prepare(action)
    before = items.state()
    with sqlite3.connect(items.database) as conn:
        conn.execute(f"CREATE TRIGGER refuse_work_item BEFORE {event} ON {table} BEGIN SELECT RAISE(IGNORE); END")
    with pytest.raises(DomainError) as error:
        items.apply(action)
    assert error.value.code == f"work_item_{stage}_write_rejected"
    assert error.value.details == dict(reason=error.value.code, subject=stage)
    assert items.state() == before
    with sqlite3.connect(items.database) as conn:
        conn.execute("DROP TRIGGER refuse_work_item")
    assert items.apply(action).succeeded
    saved = items.state()
    result = items.repository.get_result("item", "u", 20014, action)
    assert result.succeeded and result.status == "duplicate"
    assert items.state() == saved and items.rows("SELECT goods_num,bind_num FROM back") == [(1, 0)]
    assert items.repository.get_result("item", "other", 20014, action).reason == "operation_conflict"


@pytest.mark.parametrize("action,body,stage", [
    ("accelerate", "UPDATE user_cd SET create_time='rewritten';", "cooldown"),
    ("accelerate", "UPDATE work_active_snapshots SET snapshot='{}';", "active_snapshot"),
    ("accelerate", "UPDATE back SET bind_num=1;", "inventory"),
    ("capture", "UPDATE work_offer_snapshots SET snapshot='{}';", "offer_snapshot"),
])
def test_item_receipt_trigger_cannot_rewrite_prior_projections(items, action, body, stage):
    items.prepare(action)
    before = items.state()
    with sqlite3.connect(items.database) as conn:
        conn.execute(f"CREATE TRIGGER rewrite_work_item AFTER INSERT ON work_item_use_operations BEGIN {body} END")
    with pytest.raises(DomainError) as error:
        items.apply(action)
    assert error.value.code == f"work_item_{stage}_write_rejected"
    assert items.state() == before


def test_legacy_acceleration_can_repair_old_snapshot_without_consuming_again(items):
    items.prepare("accelerate")
    items.apply("accelerate")
    with sqlite3.connect(items.database) as conn:
        conn.execute("UPDATE work_active_snapshots SET snapshot=?", (json.dumps(items.offer),))
    assert items.repository.resume_acceleration("item", "u", 20014).succeeded
    assert items.rows("SELECT goods_num,bind_num FROM back") == [(1, 0)]
    assert json.loads(items.rows("SELECT snapshot FROM work_active_snapshots")[0][0])["create_time"] == items.accelerated
    with sqlite3.connect(items.database) as conn:
        conn.execute("UPDATE user_cd SET create_time='new-work'")
    before = items.state()
    refused = items.repository.resume_acceleration("item", "u", 20014)
    assert not refused.succeeded and refused.reason == "work_state_changed" and items.state() == before


@pytest.mark.parametrize("body,stage", [
    ("UPDATE user_cd SET type=0;", "cooldown"),
    ("UPDATE back SET goods_num=2;", "inventory"),
])
def test_recovery_snapshot_trigger_cannot_change_cooldown_or_inventory(items, body, stage):
    items.prepare("accelerate")
    items.apply("accelerate")
    with sqlite3.connect(items.database) as conn:
        conn.execute("UPDATE work_active_snapshots SET snapshot=?", (json.dumps(items.offer),))
        conn.execute(f"CREATE TRIGGER rewrite_recovery AFTER UPDATE ON work_active_snapshots BEGIN {body} END")
    before = items.state()
    with pytest.raises(DomainError) as error:
        items.repository.resume_acceleration("item", "u", 20014)
    assert error.value.code == f"work_item_{stage}_write_rejected" and items.state() == before
