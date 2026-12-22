"""Explicit breakthrough inputs preserve legacy rules without initialization."""

from contextlib import closing
import sqlite3
from unittest.mock import Mock

import pytest

from nonebot_plugin_xiuxian_2.core.errors import DomainError
from nonebot_plugin_xiuxian_2.features.base.direct_breakthrough_inputs import (
    DirectBreakthroughInputsReader, check_direct_breakthrough_preconditions,
)


def test_reader_is_live_owner_scoped_and_reads_only_breakthrough_skill_fields(tmp_path):
    database = tmp_path / "game.db"
    with closing(sqlite3.connect(database)) as connection, connection:
        connection.execute("CREATE TABLE BuffInfo(user_id TEXT,main_buff INTEGER)")
        connection.executemany("INSERT INTO BuffInfo VALUES(?,?)", [
            ("u", 0), ("other", 77), ("u", 88),
        ])
    catalog = Mock(return_value={"number": 12, "exp_buff": 0.25})
    reader = DirectBreakthroughInputsReader(database, catalog)
    before = database.read_bytes()
    result = reader.read("u")
    assert result.ok and (result.main_rate, result.exp_buff) == (0, 0)
    catalog.assert_not_called()
    assert database.read_bytes() == before
    with closing(sqlite3.connect(database)) as connection, connection:
        connection.execute("UPDATE BuffInfo SET main_buff=11 WHERE rowid=1")
    before = database.read_bytes()
    result = reader.read("u")
    assert (result.status, result.main_buff_id, result.main_rate, result.exp_buff) == ("ready", 11, 12, 0.25)
    catalog.assert_called_once_with(11)
    assert database.read_bytes() == before
    missing = reader.read("absent")
    assert (missing.reason, missing.subject) == ("breakthrough_buff_info_missing", "absent")


def test_reader_rejects_missing_schema_and_catalog_without_initializing(tmp_path):
    database = tmp_path / "missing.db"
    catalog = Mock(return_value=None)
    reader = DirectBreakthroughInputsReader(database, catalog)
    assert reader.read("").reason == "user_missing"
    assert reader.read("u").reason == "game_database_missing"
    assert not database.exists()
    with closing(sqlite3.connect(database)) as connection, connection:
        connection.execute("CREATE TABLE unrelated(value)")
    before = database.read_bytes()
    assert reader.read("u").reason == "breakthrough_buff_schema_missing"
    assert database.read_bytes() == before
    catalog.assert_not_called()
    with closing(sqlite3.connect(database)) as connection, connection:
        connection.execute("CREATE TABLE BuffInfo(user_id TEXT,main_buff)")
        connection.execute("INSERT INTO BuffInfo VALUES('u',12)")
    result = reader.read("u")
    assert (result.reason, result.subject) == ("breakthrough_main_buff_catalog_missing", "12")
    catalog.return_value = {"number": 1, "exp_buff": float("nan")}
    assert reader.read("u").reason == "breakthrough_main_buff_data_invalid"
    catalog.return_value = {"number": 1, "exp_buff": 1.1}
    assert reader.read("u").reason == "breakthrough_main_buff_data_invalid"
    with closing(sqlite3.connect(database)) as connection, connection:
        connection.execute("UPDATE BuffInfo SET main_buff='bad'")
    assert reader.read("u").reason == "breakthrough_main_buff_invalid"


def test_reader_preserves_sqlite_cause_for_corrupt_database(tmp_path):
    database = tmp_path / "corrupt.db"
    database.write_bytes(b"not a sqlite database")
    with pytest.raises(DomainError) as error:
        DirectBreakthroughInputsReader(database, Mock()).read("u")
    assert error.value.details == {"reason": "breakthrough_inputs_read_failed", "subject": "BuffInfo"}
    assert isinstance(error.value.__cause__, sqlite3.Error)


def test_preconditions_keep_cooldown_boundary_priority_and_configured_tribulation_threshold():
    rules = dict(level="甲圆满", cooldown_minutes=60,
                 tribulation_levels=["甲圆满", "乙圆满"], tribulation_min_level="乙圆满")
    assert check_direct_breakthrough_preconditions(elapsed_seconds=None, **rules).ok
    assert check_direct_breakthrough_preconditions(elapsed_seconds=3600, **rules).ok
    for elapsed in (0, 3599):
        result = check_direct_breakthrough_preconditions(elapsed_seconds=elapsed, **rules)
        assert (result.reason, result.subject) == ("breakthrough_cooldown", "level_up_cd")
    rules["level"] = "乙圆满"
    assert check_direct_breakthrough_preconditions(elapsed_seconds=0, **rules).reason == "breakthrough_cooldown"
    assert check_direct_breakthrough_preconditions(elapsed_seconds=3600, **rules).reason == "tribulation_required"
    rules["tribulation_min_level"] = "missing"
    result = check_direct_breakthrough_preconditions(elapsed_seconds=None, **rules)
    assert (result.reason, result.subject) == ("breakthrough_config_invalid", "tribulation_min_level")
    rules["cooldown_minutes"] = float("nan")
    assert check_direct_breakthrough_preconditions(elapsed_seconds=None, **rules).subject == "level_up_cd"
