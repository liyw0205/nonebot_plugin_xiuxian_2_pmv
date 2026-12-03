import pytest

from nonebot_plugin_xiuxian_2.features.economy_ledger.application import EconomyLedgerApplication
from nonebot_plugin_xiuxian_2.features.economy_ledger.migrations import (
    apply_economy_ledger_user_name_index,
    apply_economy_ledger_read_indexes,
    apply_economy_log_schema,
    apply_economy_operations,
)
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork
from nonebot_plugin_xiuxian_2.infrastructure.database.migrations import Migration, MigrationRunner


def test_identity_index_preserves_cast_matches_duplicate_rows_and_exact_assets(tmp_path):
    database = tmp_path / "game.db"
    large = 10**45 + 37
    with DatabaseUnitOfWork(database) as uow:
        apply_economy_log_schema(uow)
        uow.execute("CREATE TABLE user_xiuxian(user_id,user_name TEXT)")
        uow.executemany("INSERT INTO user_xiuxian VALUES(?,?)", [(7, "Integer"), ("7", "Text"), (b"7", "Blob"), ("007", "Leading"), (None, "Null")])
        uow.executemany("INSERT INTO economy_log(user_id,source,action,stone_delta,created_at) VALUES(?,?,?,?,?)", [
            ("7", "fixture", "credit", str(large).encode("ascii"), "2026-12-03"),
            ("7", "fixture", "debit", str(-large).encode("ascii"), "2026-12-02"),
            ("007", "fixture", "credit", 13, "2026-12-01"),
            ("missing", "fixture", "credit", 11, "2026-12-01"),
        ])
        profiles = uow.query_all("SELECT rowid,* FROM user_xiuxian ORDER BY rowid")
        rows = uow.query_all("SELECT * FROM economy_log ORDER BY id")
    application = EconomyLedgerApplication(database)
    before = application.query_page({"source": "fixture"})
    assert before["error"] is None
    stats = {row["user_id"]: row for row in before["user_stats"]}
    assert stats["7"]["records"] == 6 and stats["7"]["stone_in"] == large * 3
    assert stats["7"]["stone_out"] == large * 3 and stats["7"]["user_name"] == "Text"
    assert stats["007"]["records"] == 1 and stats["missing"]["user_name"] is None
    with DatabaseUnitOfWork(database) as uow:
        apply_economy_ledger_user_name_index(uow)
        apply_economy_ledger_user_name_index(uow)
        assert uow.query_all("SELECT rowid,* FROM user_xiuxian ORDER BY rowid") == profiles
        assert uow.query_all("SELECT * FROM economy_log ORDER BY id") == rows
    assert application.query_page({"source": "fixture"}) == before
    with DatabaseUnitOfWork(database) as uow:
        uow.execute("UPDATE user_xiuxian SET user_name='Updated' WHERE rowid=1")
    assert {row["user_id"]: row for row in application.query_page({})["user_stats"]}["7"]["user_name"] == "Updated"


@pytest.mark.parametrize("schema", [None, "CREATE TABLE user_xiuxian(user_id TEXT)", "CREATE TABLE user_xiuxian(user_name TEXT)"])
def test_identity_index_skips_missing_legacy_columns_without_creating_tables(tmp_path, schema):
    with DatabaseUnitOfWork(tmp_path / "game.db") as uow:
        if schema:
            uow.execute(schema)
        before = uow.query_all("SELECT * FROM sqlite_master ORDER BY name")
        apply_economy_ledger_user_name_index(uow)
        assert uow.query_all("SELECT * FROM sqlite_master ORDER BY name") == before


def test_identity_index_rollback_and_historical_migration_checksums(tmp_path):
    database = tmp_path / "game.db"
    old = [Migration("economy_ledger.001", "economy_ledger_read_indexes", apply_economy_ledger_read_indexes),
           Migration("economy_ledger.002", "economy_log_canonical_schema", apply_economy_log_schema),
           Migration("economy_ledger.003", "economy_operations", apply_economy_operations)]
    new = Migration("economy_ledger.004", "economy_ledger_user_name_index", apply_economy_ledger_user_name_index)
    with DatabaseUnitOfWork(database) as uow:
        MigrationRunner(old).apply(uow)
        uow.execute("CREATE TABLE user_xiuxian(user_id TEXT,user_name TEXT)")
        uow.execute("INSERT INTO user_xiuxian VALUES('7','History')")
        recorded = uow.query_all("SELECT * FROM schema_migrations ORDER BY version")
    with pytest.raises(RuntimeError):
        with DatabaseUnitOfWork(database) as uow:
            apply_economy_ledger_user_name_index(uow)
            raise RuntimeError("later transaction rejected")
    with DatabaseUnitOfWork(database) as uow:
        assert uow.query_one("SELECT 1 FROM sqlite_master WHERE name='idx_user_xiuxian_ledger_identity'") is None
        assert MigrationRunner(old + [new]).apply(uow) == ["economy_ledger.004"]
        assert MigrationRunner(old + [new]).apply(uow) == []
        assert uow.query_all("SELECT * FROM schema_migrations WHERE version!='economy_ledger.004' ORDER BY version") == recorded
        assert uow.query_all("SELECT * FROM user_xiuxian") == [{"user_id": "7", "user_name": "History"}]
