import ast
from pathlib import Path

from nonebot_plugin_xiuxian_2.features.base.migrations import apply_base_user_schema
from nonebot_plugin_xiuxian_2.features.beg.migrations import apply_beg_claimed_flag_index
from nonebot_plugin_xiuxian_2.features.sign_in.migrations import (
    apply_sign_in_query_indexes, apply_sign_in_statistics,
)
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork, MigrationRunner
from nonebot_plugin_xiuxian_2.plugin import build_migrations, migrations_for_database


def test_empty_database_creates_full_base_table_before_reward_flag_indexes(tmp_path):
    migrations = migrations_for_database(build_migrations(), "game_db")
    selected = [item for item in migrations if item.version in {"base.013", "beg.002", "sign_in.002", "sign_in.006"}]
    assert len(selected) == 4 and selected[0].version == "base.013"
    assert not any(item.version == "base.013" for item in migrations_for_database(build_migrations(), "player_db"))
    with DatabaseUnitOfWork(tmp_path / "game.db") as uow:
        assert MigrationRunner(selected).apply(uow) == [item.version for item in selected]
        assert MigrationRunner(selected).apply(uow) == []
        columns = {row["name"]: row for row in uow.query_all("PRAGMA table_info(user_xiuxian)")}
        assert {"id", "user_id", "stone", "is_sign", "is_beg", "is_novice", "root", "level", "user_name", "puppet_status"} <= columns.keys()
        assert columns["id"]["pk"] == 1 and columns["user_id"]["notnull"] == 1
        uow.execute("INSERT INTO user_xiuxian(user_id) VALUES('u1'),('u1')")
        assert uow.query_all("SELECT stone,is_sign,is_beg,work_num FROM user_xiuxian") == [
            {"stone": 0, "is_sign": 0, "is_beg": 0, "work_num": 5}] * 2


def test_existing_legacy_player_table_and_rows_are_preserved(tmp_path):
    with DatabaseUnitOfWork(tmp_path / "game.db") as uow:
        uow.execute("CREATE TABLE user_xiuxian(user_id TEXT,stone TEXT,is_beg INTEGER,is_sign INTEGER,custom TEXT)")
        uow.execute("INSERT INTO user_xiuxian VALUES('u1','9999999999999999999999999',NULL,-1,'keep')")
        schema = uow.query_all("PRAGMA table_info(user_xiuxian)")
        rows = uow.query_all("SELECT * FROM user_xiuxian")
        apply_base_user_schema(uow)
        apply_sign_in_statistics(uow)
        apply_beg_claimed_flag_index(uow)
        apply_sign_in_query_indexes(uow)
        assert uow.query_all("PRAGMA table_info(user_xiuxian)") == schema
        assert uow.query_all("SELECT * FROM user_xiuxian") == rows


def test_legacy_storage_uses_same_base_schema_initializer():
    source = Path(__file__).resolve().parents[1] / "nonebot_plugin_xiuxian_2/infrastructure/database/game_storage.py"
    tree = ast.parse(source.read_text())
    manager = next(node for node in tree.body if isinstance(node, ast.ClassDef) and node.name == "XiuxianDateManage")
    method = next(node for node in manager.body if isinstance(node, ast.FunctionDef) and node.name == "_check_data")
    assert any(isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
               and node.func.id == "ensure_user_xiuxian_table" for node in ast.walk(method))


def test_partial_legacy_schema_gets_only_missing_flag_columns(tmp_path):
    with DatabaseUnitOfWork(tmp_path / "partial.db") as uow:
        uow.execute("CREATE TABLE user_xiuxian(user_id TEXT PRIMARY KEY,stone TEXT,custom TEXT)")
        uow.execute("INSERT INTO user_xiuxian VALUES('u1','123456789012345678901234','keep')")
        apply_base_user_schema(uow)
        apply_base_user_schema(uow)
        apply_beg_claimed_flag_index(uow)
        apply_sign_in_statistics(uow)
        apply_sign_in_query_indexes(uow)
        assert uow.query_all("SELECT * FROM user_xiuxian") == [
            {"user_id": "u1", "stone": "123456789012345678901234", "custom": "keep", "is_beg": 0, "is_sign": 0}]
