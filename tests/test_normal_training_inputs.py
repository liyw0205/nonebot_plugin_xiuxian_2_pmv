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


def test_missing_buff_row_fails_closed_without_auto_initializing(tmp_path):
    database = tmp_path / "game.db"
    _buff_database(database)

    result = NormalTrainingInputsReader(database, lambda _: None).read("player")

    assert (result.status, result.reason, result.subject) == (
        "buff_info_missing", "training_buff_info_missing", "player",
    )
    with DatabaseUnitOfWork(database, read_only=True) as uow:
        assert uow.query_one("SELECT COUNT(*) AS n FROM BuffInfo")["n"] == 0


def test_missing_schema_and_catalog_data_are_explicit(tmp_path):
    database = tmp_path / "game.db"
    with DatabaseUnitOfWork(database):
        pass
    schema = NormalTrainingInputsReader(database, lambda _: None).read("player")
    _buff_database(database, row=("player", 88, 0))
    catalog = NormalTrainingInputsReader(database, lambda _: None).read("player")

    assert (schema.status, schema.reason) == ("schema_missing", "training_buff_schema_missing")
    assert (catalog.status, catalog.reason, catalog.subject) == (
        "catalog_missing", "training_main_buff_catalog_missing", "88",
    )
