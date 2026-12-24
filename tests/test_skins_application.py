from __future__ import annotations

import json
import sqlite3

import pytest

from nonebot_plugin_xiuxian_2.core.errors import DomainError
from nonebot_plugin_xiuxian_2.core.numeric import bind_sqlite_param
from nonebot_plugin_xiuxian_2.features.skins.application import SkinApplication
from nonebot_plugin_xiuxian_2.features.skins.migrations import apply_skins, apply_skins_operation_result
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork


@pytest.fixture
def app(tmp_path):
    database = tmp_path / "player.db"
    with DatabaseUnitOfWork(database) as uow:
        apply_skins(uow)
        uow.execute("CREATE TABLE boss_limit(user_id TEXT, integral INTEGER)")
        uow.execute("CREATE TABLE tower(user_id TEXT, score INTEGER)")
        uow.execute("CREATE TABLE title(user_id TEXT, unlocked TEXT)")
    return SkinApplication(database)


def sql(app, statement, params=()):
    with DatabaseUnitOfWork(app.database) as uow:
        return uow.query_all(statement, params)


def test_only_matching_title_reward_is_granted(app):
    sql(app, "INSERT INTO title VALUES('u', ?)", (json.dumps(["30001"]),))
    assert app.sync_title_rewards("u") == (31000,)
    assert app.get_state("u")["owned"] == (31000,)
    assert app.sync_title_rewards("u") == ()


def test_title_reward_only_grants_actually_unlocked_title(app):
    sql(app, "INSERT INTO title VALUES('u', ?)", (json.dumps(["30002"]),))
    assert app.sync_title_rewards("u") == (31005,)
    assert app.inventory("u")["owned"] == (31005,)


def test_grant_operation_rejects_other_source(app):
    app.grant_skin(operation_id="g", user_id="u", skin_ref=31006, source="activity:a")
    with pytest.raises(DomainError) as error:
        app.grant_skin(operation_id="g", user_id="u", skin_ref=31006, source="activity:b")
    assert error.value.details["reason"] == "operation_payload_conflict"


def test_exchange_unlock_ignore_rolls_back_deduction(app):
    sql(app, "INSERT INTO boss_limit VALUES('u', 10000)")
    sql(app, "CREATE TRIGGER refuse_unlock BEFORE INSERT ON skin_unlocks BEGIN SELECT RAISE(IGNORE); END")
    with pytest.raises(DomainError):
        app.exchange_skin(operation_id="e", user_id="u", skin_ref=31001)
    assert app.integral_balances("u")["boss_integral"] == 10000
    assert sql(app, "SELECT * FROM skin_operations") == []


def test_duplicate_currency_rows_are_rejected_without_deduction(app):
    sql(app, "INSERT INTO boss_limit VALUES('u', 1000), ('u', 1000)")
    with pytest.raises(DomainError) as error:
        app.exchange_skin(operation_id="e", user_id="u", skin_ref=31001)
    assert error.value.details["reason"] == "boss_integral_account_ambiguous"
    assert [row["integral"] for row in sql(app, "SELECT integral FROM boss_limit")] == [1000, 1000]


@pytest.mark.parametrize("user_id,skin_id,action", [("v", 31006, "grant"), ("u", 31007, "grant"), ("u", 31006, "exchange")])
def test_same_operation_rejects_different_user_skin_or_action(app, user_id, skin_id, action):
    app.grant_skin(operation_id="op", user_id="u", skin_ref=31006)
    with pytest.raises(DomainError) as error:
        getattr(app, f"{action}_skin")(operation_id="op", user_id=user_id, skin_ref=skin_id)
    assert error.value.details == {"reason": "operation_payload_conflict", "subject": user_id}
    assert app.get_state("v")["owned"] == ()


def test_exchange_replay_restores_original_result_after_new_application_instance(app):
    sql(app, "INSERT INTO boss_limit VALUES('u', 10000)")
    first = app.exchange_skin(operation_id="op", user_id="u", skin_ref=31001)
    sql(app, "UPDATE boss_limit SET integral=9000")
    replay = SkinApplication(app.database).exchange_skin(operation_id="op", user_id="u", skin_ref=31001)
    assert replay.status == first.status == "applied"
    assert replay.data == {"currency": "boss_integral", "cost": 3000, "balance": 7000, "replayed": True}
    assert app.integral_balances("u")["boss_integral"] == 9000


def test_insufficient_receipt_cannot_be_replayed_after_balance_top_up(app):
    sql(app, "INSERT INTO boss_limit VALUES('u', 100)")
    assert app.exchange_skin(operation_id="op", user_id="u", skin_ref=31001).status == "insufficient"
    sql(app, "UPDATE boss_limit SET integral=10000")
    assert app.exchange_skin(operation_id="op", user_id="u", skin_ref=31001).status == "insufficient"
    assert app.get_state("u")["owned"] == ()


def test_theme_single_category_and_default_named_skin_keep_other_categories(app):
    app.grant_skin(operation_id="theme", user_id="u", skin_ref=31000)
    assert app.equip_skin("u", 31000).status == "applied"
    # Four single skins override four categories of the six-category theme.
    for skin_id, category in [(31001, "修炼"), (31002, "存档"), (31003, "秘境"), (31004, "悬赏令")]:
        app.grant_skin(operation_id=f"g{skin_id}", user_id="u", skin_ref=skin_id)
        app.equip_skin("u", skin_id)
        assert app.get_state("u")["equipped"][category] == skin_id
    # 云海问仙 is no longer equipped in every category it covers; two slots remain.
    assert app.use_default_skin("u", "云海问仙").status == "applied"
    assert app.get_state("u")["equipped"] == {
        "修炼": 31001, "存档": 31002, "秘境": 31003, "悬赏令": 31004,
    }
    assert app.use_default_skin("u", "剑心通明").data["categories"] == ("修炼",)
    assert app.use_default_skin("u", "存档皮肤").category == "存档"
    assert app.get_state("u")["equipped"] == {"秘境": 31003, "悬赏令": 31004}
    app.use_default_skin("u")
    assert app.get_state("u")["equipped"] == {}


def test_equip_and_default_replays_never_change_new_equipment(app):
    app.grant_skin(operation_id="grant", user_id="u", skin_ref=31000)
    app.equip_skin("u", 31000, operation_id="equip")
    app.use_default_skin("u", operation_id="reset")
    assert app.equip_skin("u", 31000, operation_id="equip").data["replayed"] is True
    assert app.get_state("u")["equipped"] == {}
    app.equip_skin("u", 31000, operation_id="equip-new")
    assert app.use_default_skin("u", operation_id="reset").data["replayed"] is True
    assert len(app.get_state("u")["equipped"]) == 6
    with pytest.raises(DomainError) as error:
        app.use_default_skin("u", "修炼", operation_id="reset")
    assert error.value.details["reason"] == "operation_payload_conflict"


@pytest.mark.parametrize("table,skin_id,column,cost", [("boss_limit", 31001, "integral", 3000), ("tower", 31003, "score", 5000)])
def test_exchange_uses_exact_huge_integer_balances(app, table, skin_id, column, cost):
    huge = 10**80 + 123
    sql(app, f"INSERT INTO {table} VALUES(?, ?)", ("u", bind_sqlite_param(huge, exact=True)))
    result = app.exchange_skin(operation_id="op", user_id="u", skin_ref=skin_id)
    assert result.data["balance"] == huge - cost
    assert app.integral_balances("u")[result.data["currency"]] == huge - cost
    assert sql(app, f"SELECT typeof({column}) AS storage FROM {table}")[0]["storage"] == "blob"


@pytest.mark.parametrize("value", [1000.5, float(2**53), "unavailable"])
def test_invalid_numeric_currency_does_not_get_truncated(app, value):
    # REAL affinity preserves the rounded historical REAL signal.
    sql(app, "DROP TABLE boss_limit")
    sql(app, "CREATE TABLE boss_limit(user_id TEXT, integral REAL)")
    sql(app, "INSERT INTO boss_limit VALUES('u', ?)", (value,))
    with pytest.raises(DomainError) as error:
        app.exchange_skin(operation_id="op", user_id="u", skin_ref=31001)
    assert error.value.details["subject"] == "u"
    assert app.get_state("u")["owned"] == ()
    assert sql(app, "SELECT * FROM skin_operations") == []


@pytest.mark.parametrize("trigger,reason", [
    ("BEFORE UPDATE ON boss_limit BEGIN SELECT RAISE(IGNORE); END", "boss_integral_write_rejected"),
    ("AFTER UPDATE ON boss_limit BEGIN UPDATE boss_limit SET integral=999 WHERE user_id=NEW.user_id; END", "boss_integral_projection_rejected"),
    ("BEFORE INSERT ON skin_operations BEGIN SELECT RAISE(IGNORE); END", "skin_operation_write_rejected"),
    ("AFTER INSERT ON skin_operations BEGIN UPDATE skin_operations SET result_status='broken' WHERE operation_id=NEW.operation_id; END", "skin_operation_projection_rejected"),
    ("AFTER INSERT ON skin_unlocks BEGIN DELETE FROM skin_unlocks WHERE user_id=NEW.user_id; END", "skin_unlock_projection_rejected"),
])
def test_exchange_write_and_projection_rejections_roll_back_everything(app, trigger, reason):
    sql(app, "INSERT INTO boss_limit VALUES('u', 10000)")
    sql(app, f"CREATE TRIGGER reject_write {trigger}")
    with pytest.raises(DomainError) as error:
        app.exchange_skin(operation_id="op", user_id="u", skin_ref=31001)
    assert error.value.details["reason"] == reason
    assert app.integral_balances("u")["boss_integral"] == 10000
    assert app.get_state("u")["owned"] == ()
    assert sql(app, "SELECT * FROM skin_operations") == []


def test_theme_partial_equip_is_rolled_back_when_later_category_ignored(app):
    app.grant_skin(operation_id="grant", user_id="u", skin_ref=31000)
    sql(app, "CREATE TRIGGER reject_equip BEFORE INSERT ON skin_equipped WHEN NEW.category='存档' BEGIN SELECT RAISE(IGNORE); END")
    with pytest.raises(DomainError) as error:
        app.equip_skin("u", 31000, operation_id="equip")
    assert error.value.details["reason"] == "skin_equipped_write_rejected"
    assert app.get_state("u")["equipped"] == {}


@pytest.mark.parametrize("table", ["skin_unlocks", "skin_equipped", "skin_operations"])
def test_missing_owned_table_reports_schema_missing_without_any_write(app, table):
    sql(app, f"DROP TABLE {table}")
    assert app.get_state("u")["schema_missing"] is True
    assert app.grant_skin(operation_id="grant", user_id="u", skin_ref=31000).status == "schema_missing"
    assert app.exchange_skin(operation_id="exchange", user_id="u", skin_ref=31001).status == "schema_missing"
    assert app.equip_skin("u", 31000).status == "schema_missing"
    assert app.use_default_skin("u").status == "schema_missing"


def test_unknown_database_read_failure_is_not_disguised_as_missing_schema(tmp_path):
    database = tmp_path / "invalid.db"
    database.write_text("not a sqlite database", encoding="utf-8")
    app = SkinApplication(database)
    with pytest.raises(sqlite3.DatabaseError):
        app.get_state("u")
    with pytest.raises(sqlite3.DatabaseError):
        app.integral_balances("u")


def test_catalog_reference_injection_is_never_bound_as_sql(app):
    assert app.grant_skin(operation_id="grant", user_id="u", skin_ref="31000; DROP TABLE skin_unlocks").status == "unknown_skin"
    user = "u'); DROP TABLE skin_unlocks;--"
    app.grant_skin(operation_id="grant", user_id=user, skin_ref=31000)
    assert app.get_state(user)["owned"] == (31000,)
    assert app.get_state("u")["owned"] == ()


def test_operation_result_upgrade_is_idempotent_and_does_not_write_history(tmp_path):
    database = tmp_path / "legacy.db"
    with DatabaseUnitOfWork(database) as uow:
        uow.execute("CREATE TABLE skin_operations(operation_id TEXT PRIMARY KEY, user_id TEXT, action TEXT, skin_id INTEGER, result_status TEXT, created_at TEXT)")
        apply_skins(uow)
        apply_skins_operation_result(uow)
        apply_skins_operation_result(uow)
        columns = {row["name"] for row in uow.query_all("PRAGMA table_info(skin_operations)")}
        assert {"source", "result_json"} <= columns
        assert [row["version"] for row in uow.query_all("SELECT version FROM skin_feature_migrations")] == ["skins.001"]
