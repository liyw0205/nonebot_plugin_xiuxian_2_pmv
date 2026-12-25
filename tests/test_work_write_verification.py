import json
import sqlite3

import pytest

from nonebot_plugin_xiuxian_2.core.errors import DomainError
from nonebot_plugin_xiuxian_2.features.work.application import WorkClaimApplication
from nonebot_plugin_xiuxian_2.features.work.refresh_application import WorkRefreshApplication
from nonebot_plugin_xiuxian_2.features.work import migrations
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork, OperationLedger


@pytest.fixture
def work(tmp_path):
    class Work:
        database = tmp_path / "game.db"
        offer = dict(tasks={"task": dict(time=5)}, task_order=["task"], status=1,
                     refresh_time="2026-12-01 18:00:00", user_level="fixture")

        def rows(self, sql):
            with sqlite3.connect(self.database) as conn:
                return conn.execute(sql).fetchall()

        def snapshot(self):
            return {table: self.rows(f"SELECT * FROM {table}") for table in (
                "user_xiuxian", "user_cd", "work_offer_snapshots", "work_active_snapshots",
                "work_refresh_operations", "work_claim_operations")}

        def apply(self, action, started_at="2026-12-01 18:01:00"):
            if action == "claim":
                return self.claim.claim(operation_id="claim", user_id="u", expected_count=3,
                    expected_offer=self.offer, task_index=1, started_at=started_at)
            return self.refresh.refresh(operation_id="refresh", user_id="u", expected_count=3,
                expected_cd=dict(type=0, create_time="0", scheduled_time=None), expected_offer=self.offer,
                new_offer=dict(self.offer, refresh_time="2026-12-01 18:02:00"), force=True)

    fixture = Work()
    with DatabaseUnitOfWork(fixture.database) as uow:
        uow.execute("CREATE TABLE user_xiuxian(user_id TEXT PRIMARY KEY,work_num TEXT)")
        uow.execute("INSERT INTO user_xiuxian VALUES('u','3')")
        uow.execute("CREATE TABLE user_cd(user_id TEXT PRIMARY KEY,type INTEGER,create_time TEXT,scheduled_time TEXT)")
        uow.execute("INSERT INTO user_cd VALUES('u',0,'0',NULL)")
        OperationLedger().ensure_schema(uow)
        for name in migrations.__all__:
            getattr(migrations, name)(uow)
        uow.execute("INSERT INTO work_offer_snapshots VALUES('u',?,'fixture')", (json.dumps(fixture.offer),))
    fixture.claim = WorkClaimApplication(fixture.database)
    fixture.refresh = WorkRefreshApplication(fixture.database)
    return fixture


@pytest.mark.parametrize("action,table,event,stage", [
    ("claim", "user_xiuxian", "UPDATE", "count"),
    ("claim", "user_cd", "UPDATE", "cooldown"),
    ("claim", "work_active_snapshots", "INSERT", "active_snapshot"),
    ("claim", "work_offer_snapshots", "INSERT", "offer_snapshot"),
    ("claim", "work_claim_operations", "INSERT", "receipt"),
    ("refresh", "user_xiuxian", "UPDATE", "count"),
    ("refresh", "work_offer_snapshots", "INSERT", "offer_snapshot"),
    ("refresh", "work_refresh_operations", "INSERT", "receipt"),
])
def test_ignored_write_rolls_back_entire_work_transition_and_same_request_recovers(work, action, table, event, stage):
    before = work.snapshot()
    with sqlite3.connect(work.database) as conn:
        conn.execute(f"CREATE TRIGGER refuse_work BEFORE {event} ON {table} BEGIN SELECT RAISE(IGNORE); END")
    with pytest.raises(DomainError) as error:
        work.apply(action)
    assert (error.value.code, error.value.details["subject"]) == (f"work_{action}_{stage}_write_rejected", stage)
    assert work.snapshot() == before
    if action == "claim":
        saved = json.loads(work.rows("SELECT result_json FROM operation_ledger WHERE operation_id='claim'")[0][0])
        assert saved["data"] == error.value.details
    with sqlite3.connect(work.database) as conn:
        conn.execute("DROP TRIGGER refuse_work")
    assert work.apply(action, "2026-12-01 18:03:00").status == "applied"
    final = work.snapshot()
    assert work.apply(action, "2026-12-01 18:04:00").status in {"applied", "duplicate", "replayed"}
    assert work.snapshot() == final


@pytest.mark.parametrize("action,table,body,stage", [
    ("refresh", "work_refresh_operations", "UPDATE user_xiuxian SET work_num='3';", "count"),
    ("refresh", "work_refresh_operations", "UPDATE work_offer_snapshots SET snapshot='{}';", "offer_snapshot"),
])
def test_late_trigger_rewrite_cannot_commit_an_inconsistent_refresh(work, action, table, body, stage):
    before = work.snapshot()
    with sqlite3.connect(work.database) as conn:
        conn.execute(f"CREATE TRIGGER rewrite_work AFTER INSERT ON {table} BEGIN {body} END")
    with pytest.raises(DomainError) as error:
        work.apply(action)
    assert error.value.code == f"work_{action}_{stage}_write_rejected"
    assert work.snapshot() == before


@pytest.mark.parametrize("body", [
    "UPDATE user_cd SET type=0;",
    "UPDATE work_active_snapshots SET snapshot='{}';",
])
def test_claim_late_trigger_rewrite_does_not_roll_back_receipt(work, body):
    with sqlite3.connect(work.database) as conn:
        conn.execute(f"CREATE TRIGGER rewrite_work AFTER INSERT ON work_claim_operations BEGIN {body} END")
    outcome = work.apply("claim")
    assert outcome.ok and outcome.data["status"] == "applied"


def test_claim_business_receipt_recovers_after_ledger_finish_failure(work):
    with sqlite3.connect(work.database) as conn:
        conn.execute("CREATE TRIGGER refuse_ledger BEFORE UPDATE ON operation_ledger WHEN NEW.status='applied' BEGIN SELECT RAISE(IGNORE); END")
    with pytest.raises(RuntimeError):
        work.apply("claim")
    committed = work.snapshot()
    assert len(committed["work_claim_operations"]) == 1
    with sqlite3.connect(work.database) as conn:
        conn.execute("DROP TRIGGER refuse_ledger")
    recovered = work.apply("claim", "2026-12-01 19:00:00")
    assert recovered.ok and recovered.replayed and work.snapshot() == committed
    assert work.claim.replay("claim", "u", 2).code == "operation_conflict"
    assert not work.claim.replay("claim", "other", 1).ok


def test_historical_claim_hash_does_not_block_committed_business_receipt(work):
    assert work.apply("claim").ok
    with sqlite3.connect(work.database) as conn:
        conn.execute("UPDATE operation_ledger SET request_hash='legacy-hash' WHERE operation_id='claim'")
    assert work.apply("claim", "later").replayed


def test_expiration_ignore_does_not_project_an_uncommitted_expired_offer(work):
    before = work.snapshot()
    with sqlite3.connect(work.database) as conn:
        conn.execute("CREATE TRIGGER refuse_expiry BEFORE UPDATE ON work_offer_snapshots BEGIN SELECT RAISE(IGNORE); END")
    with pytest.raises(DomainError) as error:
        work.refresh.mark_offer_expired(user_id="u", expected_offer=work.offer, updated_at="later")
    assert error.value.code == "work_refresh_offer_snapshot_write_rejected"
    assert work.snapshot() == before


def test_claim_refusal_reason_and_subject_survive_ledger_replay(work):
    with sqlite3.connect(work.database) as conn:
        conn.execute("UPDATE user_cd SET type=2")
    first = work.apply("claim")
    replay = work.apply("claim", "later")
    assert not first.ok and not replay.ok
    assert first.data["reason"] == replay.data["reason"] == "work_state_changed"
    assert first.data["subject"] == replay.data["subject"] == "cooldown"
    with sqlite3.connect(work.database) as conn:
        encoded, = conn.execute("SELECT result_json FROM operation_ledger WHERE operation_id='claim'").fetchone()
        old = json.loads(encoded)
        del old["data"]["reason"]
        del old["data"]["subject"]
        conn.execute("UPDATE operation_ledger SET result_json=? WHERE operation_id='claim'", (json.dumps(old),))
    assert work.apply("claim").data["reason"] == "legacy_rejection"
