from nonebot_plugin_xiuxian_2.features.buff.normal_training_inputs import NormalTrainingInputsReader
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork


def _buff_database(path, *, row=None):
    with DatabaseUnitOfWork(path) as uow:
        uow.execute(
            "CREATE TABLE BuffInfo(user_id TEXT PRIMARY KEY,main_buff INTEGER,blessed_spot INTEGER)"
        )
        if row is not None:
            uow.execute("INSERT INTO BuffInfo VALUES(?,?,?)", row)


def test_reader_uses_existing_buff_row_and_injected_catalog_without_writes(tmp_path):
    database = tmp_path / "game.db"
    _buff_database(database, row=("player", 77, 3))
    calls = []

    def item_data(item_id):
        calls.append(item_id)
        return {"ratebuff": 0.25, "clo_exp": 0.4}

    result = NormalTrainingInputsReader(database, item_data).read("player")

    assert result.ok
    assert (result.main_buff_id, result.main_rate, result.closing_rate, result.blessed_rate) == (
        77, 0.25, 0.4, 1.5,
    )
    assert calls == [77]
    with DatabaseUnitOfWork(database, read_only=True) as uow:
        assert uow.query_one("SELECT COUNT(*) AS n FROM BuffInfo")["n"] == 1


def test_missing_buff_row_falls_back_to_zero_bonus_without_initializing(tmp_path):
    database = tmp_path / "game.db"
    _buff_database(database)

    result = NormalTrainingInputsReader(database, lambda _: None).read("player")

    assert result.ok
    assert (result.main_buff_id, result.main_rate, result.closing_rate, result.blessed_rate) == (
        0, 0.0, 0.0, 0.0,
    )
    with DatabaseUnitOfWork(database, read_only=True) as uow:
        assert uow.query_one("SELECT COUNT(*) AS n FROM BuffInfo")["n"] == 0


def test_missing_buff_table_raises_sqlite_error_and_missing_catalog_keeps_zero_rate(tmp_path):
    database = tmp_path / "game.db"
    with DatabaseUnitOfWork(database):
        pass
    import sqlite3

    import pytest

    with pytest.raises(sqlite3.OperationalError):
        NormalTrainingInputsReader(database, lambda _: None).read("player")
    _buff_database(database, row=("player", 88, 0))
    catalog = NormalTrainingInputsReader(database, lambda _: None).read("player")

    assert catalog.ok
    assert (catalog.main_buff_id, catalog.main_rate, catalog.closing_rate) == (88, 0.0, 0.0)


def test_legacy_zero_null_and_string_values_fall_back_to_zero_bonus(tmp_path):
    database = tmp_path / "game.db"
    _buff_database(database, row=("player", 0, None))
    reader = NormalTrainingInputsReader(database, lambda _: None)
    zero = reader.read("player")
    assert zero.ok and (zero.main_buff_id, zero.main_rate, zero.closing_rate, zero.blessed_rate) == (
        0, 0.0, 0.0, 0.0,
    )

    with DatabaseUnitOfWork(database) as uow:
        uow.execute("UPDATE BuffInfo SET main_buff=?,blessed_spot=?", (" 12 ", " 3.0 "))
    text_numbers = NormalTrainingInputsReader(
        database, lambda _: {"ratebuff": "0.2", "clo_exp": "0.1"}
    ).read("player")
    assert text_numbers.ok
    assert (text_numbers.main_buff_id, text_numbers.main_rate, text_numbers.closing_rate, text_numbers.blessed_rate) == (
        12, 0.2, 0.1, 1.5,
    )

    with DatabaseUnitOfWork(database) as uow:
        uow.execute("UPDATE BuffInfo SET main_buff=?,blessed_spot=?", (-1, -5))
    negative = reader.read("player")
    assert negative.ok and (negative.main_buff_id, negative.blessed_rate) == (0, 0.0)
    invalid = NormalTrainingInputsReader(database, lambda _: {"ratebuff": float("nan"), "clo_exp": 0})
    with DatabaseUnitOfWork(database) as uow:
        uow.execute("UPDATE BuffInfo SET main_buff=88,blessed_spot=2")
    nan_item = invalid.read("player")
    assert nan_item.ok and (nan_item.main_rate, nan_item.closing_rate, nan_item.blessed_rate) == (0.0, 0.0, 1.0)

    missing_user = reader.read("  ")
    assert not missing_user.ok and missing_user.reason == "user_missing"
