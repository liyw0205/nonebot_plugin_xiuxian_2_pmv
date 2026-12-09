from __future__ import annotations

import json
import sqlite3

import pytest

from nonebot_plugin_xiuxian_2.core.errors import DomainError
from nonebot_plugin_xiuxian_2.core.numeric import bind_sqlite_param, require_exact_integer
from nonebot_plugin_xiuxian_2.core.player_reasons import reason_text
from nonebot_plugin_xiuxian_2.features.world_events.application import DemonClaimApplication
from nonebot_plugin_xiuxian_2.features.world_events.repository import WorldEventClaimSqlRepository
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork
from tests.test_demon_claim_repository import claim_kwargs, prepare_databases, read_state


def business_snapshot(game, player):
    snapshots = []
    for database, tables in (
        (game, ("user_xiuxian", "back", "demon_claim_operations")),
        (player, ("world_event_state", "statistics")),
    ):
        with sqlite3.connect(database) as conn:
            snapshots.extend((table, conn.execute(f"SELECT * FROM {table} ORDER BY rowid").fetchall()) for table in tables)
    return snapshots


@pytest.mark.parametrize("database,trigger,existing,stage,subject", [
    ("player", "BEFORE UPDATE ON world_event_state BEGIN SELECT RAISE(IGNORE); END", False, "claimed", "event"),
    ("player", "AFTER UPDATE ON world_event_state BEGIN UPDATE world_event_state SET claimed=OLD.claimed WHERE user_id=NEW.user_id; END", False, "claimed", "event"),
    ("player", "AFTER UPDATE ON world_event_state BEGIN UPDATE world_event_state SET event_id='other' WHERE user_id=NEW.user_id; END", False, "claimed", "event"),
    ("player", "BEFORE INSERT ON statistics BEGIN SELECT RAISE(IGNORE); END", False, "statistics", "statistics"),
    ("player", "BEFORE UPDATE ON statistics BEGIN SELECT RAISE(IGNORE); END", True, "statistics", "statistics"),
    ("player", 'AFTER INSERT ON statistics BEGIN UPDATE statistics SET "魔修入侵领奖"=0 WHERE user_id=NEW.user_id; END', False, "statistics", "statistics"),
    ("player", "AFTER INSERT ON statistics BEGIN UPDATE world_event_state SET claimed='{}'; END", False, "claimed", "event"),
    ("game", "BEFORE UPDATE ON user_xiuxian BEGIN SELECT RAISE(IGNORE); END", False, "assets", "actor"),
    ("game", "AFTER UPDATE ON user_xiuxian BEGIN UPDATE user_xiuxian SET exp=0 WHERE user_id=NEW.user_id; END", False, "assets", "actor"),
    ("game", "BEFORE INSERT ON back BEGIN SELECT RAISE(IGNORE); END", False, "inventory", "item:7"),
    ("game", "BEFORE UPDATE ON back BEGIN SELECT RAISE(IGNORE); END", True, "inventory", "item:7"),
    ("game", "AFTER INSERT ON back BEGIN UPDATE back SET bind_num=0 WHERE rowid=NEW.rowid; END", False, "inventory", "item:7"),
    ("game", "BEFORE INSERT ON demon_claim_operations BEGIN SELECT RAISE(IGNORE); END", False, "receipt", "receipt"),
    ("game", "AFTER INSERT ON demon_claim_operations BEGIN UPDATE demon_claim_operations SET payload='other' WHERE operation_id=NEW.operation_id; END", False, "receipt", "receipt"),
    ("game", "AFTER INSERT ON demon_claim_operations BEGIN UPDATE demon_claim_operations SET exp=0 WHERE operation_id=NEW.operation_id; END", False, "receipt", "receipt"),
    ("game", "AFTER INSERT ON demon_claim_operations BEGIN UPDATE back SET goods_num=0; END", False, "inventory", "item:7"),
    ("game", "AFTER INSERT ON demon_claim_operations BEGIN UPDATE user_xiuxian SET stone=0; END", False, "assets", "actor"),
])
def test_refused_or_late_rewritten_claim_rolls_back_both_databases_and_replays_reason(tmp_path, database, trigger, existing, stage, subject):
    game, player = prepare_databases(tmp_path)
    if existing:
        with DatabaseUnitOfWork(game) as uow:
            uow.execute("INSERT INTO back VALUES('u',7,'old','item',2,'','',1)")
        with DatabaseUnitOfWork(player) as uow:
            uow.execute('INSERT INTO statistics(user_id,"魔修入侵领奖") VALUES(\'u\',3)')
    original = business_snapshot(game, player)
    with DatabaseUnitOfWork(player if database == "player" else game) as uow:
        uow.execute("CREATE TRIGGER refuse_claim " + trigger)
    app = DemonClaimApplication(game, player)

    first = app.claim(**claim_kwargs("refused", max_exp=50))

    reason = f"demon_claim_{stage}_write_rejected"
    assert not first.ok and first.code == reason
    assert (first.data["status"], first.data["reason"], first.data["subject"]) == ("write_rejected", reason, subject)
    assert first.message == reason_text(reason)
    assert first.granted == {} and (first.data["stone"], first.data["exp"]) == (0, 0)
    assert business_snapshot(game, player) == original
    replay = app.get_result("refused")
    assert replay is not None and replay.replayed and not replay.ok
    assert (replay.code, replay.data["reason"], replay.data["subject"]) == (reason, reason, subject)
    assert app.claim(**claim_kwargs("refused", max_exp=50)).replayed
    with DatabaseUnitOfWork(game, read_only=True) as uow:
        assert [row["status"] for row in uow.query_all("SELECT status FROM operation_audit")] == ["rejected"]
    with DatabaseUnitOfWork(player if database == "player" else game) as uow:
        uow.execute("DROP TRIGGER refuse_claim")
    assert not app.claim(**claim_kwargs("refused", max_exp=50)).ok
    assert business_snapshot(game, player) == original
    assert app.claim(**claim_kwargs("new-request", max_exp=50)).ok
    balance, item, operations, claimed, stat = read_state(game, player)
    assert balance == (110, 50) and item == ((4, 3) if existing else (2, 2))
    assert (operations, claimed, stat) == (1, {"u": True}, 4 if existing else 1)


def test_duplicate_reward_items_check_combined_capacity_and_preserve_first_item_metadata(tmp_path):
    game, player = prepare_databases(tmp_path)
    app = DemonClaimApplication(game, player)
    items = (dict(id=7, name="first", type="item", amount=2), dict(id=7, name="second", type="other", amount=2))
    original = business_snapshot(game, player)
    rejected = app.claim(**claim_kwargs("full", items=items, max_goods_num=3))
    assert (rejected.code, rejected.data["reason"], rejected.data["subject"]) == ("inventory_full", "inventory_full", "item:7")
    assert business_snapshot(game, player) == original
    assert app.claim(**claim_kwargs("fits", items=items, max_goods_num=4)).ok
    with sqlite3.connect(game) as conn:
        assert conn.execute("SELECT goods_name,goods_type,goods_num,bind_num FROM back").fetchone() == ("first", "item", 4, 4)


def test_legacy_null_inventory_uses_same_zero_as_capacity_check(tmp_path):
    game, player = prepare_databases(tmp_path)
    with DatabaseUnitOfWork(game) as uow:
        uow.execute("INSERT INTO back VALUES('u',7,'old','item',NULL,'','',NULL)")
    assert DemonClaimApplication(game, player).claim(**claim_kwargs("null-inventory")).ok
    with sqlite3.connect(game) as conn:
        assert conn.execute("SELECT goods_num,bind_num FROM back").fetchone() == (2, 2)


@pytest.mark.parametrize("change,reason", [
    ("UPDATE world_event_state SET event_id='new-event'", "demon_claim_event_changed"),
    ("UPDATE world_event_state SET claimed='[]'", "demon_claim_claimed_invalid"),
    ("UPDATE world_event_state SET claimed='bad-json'", "demon_claim_claimed_invalid"),
    ("UPDATE world_event_state SET claimed='{}'", "demon_claim_claimed_changed"),
])
def test_precondition_reason_is_specific_and_preserved_in_new_and_replayed_outcomes(tmp_path, change, reason):
    game, player = prepare_databases(tmp_path)
    with DatabaseUnitOfWork(player) as uow:
        uow.execute(change)
    original = business_snapshot(game, player)
    app = DemonClaimApplication(game, player)
    request = claim_kwargs("precondition", expected_claimed={"u": True} if reason == "demon_claim_claimed_changed" else {})
    outcome = app.claim(**request)
    assert outcome.code == "state_changed"
    assert (outcome.data["reason"], outcome.data["subject"]) == (reason, "event")
    assert outcome.message == reason_text(reason)
    replay = app.claim(**request)
    assert replay.replayed and replay.data["reason"] == reason
    assert business_snapshot(game, player) == original


def test_only_historical_rejection_without_reason_is_marked_legacy(tmp_path):
    game, player = prepare_databases(tmp_path)
    app = DemonClaimApplication(game, player)
    fresh = app.claim(**claim_kwargs("legacy", max_goods_num=1))
    assert fresh.data["reason"] == "inventory_full"
    with DatabaseUnitOfWork(game) as uow:
        encoded = uow.query_one("SELECT result_json FROM operation_ledger WHERE operation_id='legacy'")["result_json"]
        old = json.loads(encoded)
        del old["data"]["reason"]
        del old["data"]["subject"]
        uow.execute("UPDATE operation_ledger SET result_json=? WHERE operation_id='legacy'", (json.dumps(old),))
    replay = app.get_result("legacy")
    assert (replay.code, replay.data["reason"], replay.data["subject"]) == ("inventory_full", "legacy_rejection", "receipt")
    assert app.claim(**claim_kwargs("legacy", max_goods_num=1)).data["reason"] == "legacy_rejection"


def test_projection_verification_preserves_exact_large_stone_and_exp(tmp_path):
    game, player = prepare_databases(tmp_path)
    original_exp = 56540415006551890001
    with DatabaseUnitOfWork(game) as uow:
        uow.execute("UPDATE user_xiuxian SET stone=?,exp=?", (bind_sqlite_param(10**30, exact=True), bind_sqlite_param(original_exp, exact=True)))
    app = DemonClaimApplication(game, player)
    reward = 10**25
    outcome = app.claim(**claim_kwargs("large-verified", stone=reward, exp=565404150065519040, items=()))
    assert outcome.ok and outcome.data["stone"] == reward
    with sqlite3.connect(game) as conn:
        row = conn.execute("SELECT stone,exp FROM user_xiuxian").fetchone()
        assert int(row[0]) == 10**30 + reward
        assert int(row[1]) == original_exp + 565404150065519040
    assert app.claim(**claim_kwargs("large-verified", stone=reward, exp=565404150065519040, items=())).replayed


@pytest.mark.parametrize("stored,amount", [
    (2**53 - 1, 2), (2**53, 1), (2**63 - 1, 1),
    (bind_sqlite_param(2**63, exact=True), 3),
    (str(10**30 + 1), 7), (str(10**30 + 1).encode(), 11),
    ("1.000000000000000000000000000001e30", 13),
    (float(2**53 - 1), 2), (None, 9), (20, 10**30 + 17),
])
def test_exact_exp_storage_and_domain_receipt_replay(tmp_path, stored, amount):
    game, player = prepare_databases(tmp_path)
    with DatabaseUnitOfWork(game) as uow:
        uow.execute("UPDATE user_xiuxian SET exp=?", (stored,))
    request = claim_kwargs("exact", exp=amount)
    repository = WorldEventClaimSqlRepository(game, player)
    first = repository.claim(**request)
    assert first.status == "applied" and first.exp == amount
    with sqlite3.connect(game) as conn:
        saved, kind = conn.execute("SELECT exp,typeof(exp) FROM user_xiuxian").fetchone()
        receipt, receipt_kind = conn.execute("SELECT exp,typeof(exp) FROM demon_claim_operations").fetchone()
    expected = require_exact_integer(stored, field="exp", subject="actor") + amount
    assert int(saved) == expected and kind in {"integer", "blob"}
    assert int(receipt) == amount and receipt_kind in {"integer", "blob"}
    committed = business_snapshot(game, player)
    assert repository.get_result("exact").exp == amount
    assert repository.claim(**request).exp == amount
    assert DemonClaimApplication(game, player).get_result("exact").data["exp"] == amount
    assert business_snapshot(game, player) == committed


@pytest.mark.parametrize("stored,reason", [
    (float(2**53), "exp_precision_lost_real"),
    (5.654041500655189e19, "exp_precision_lost_real"),
    (1.25, "exp_invalid_numeric_value"),
    (float("inf"), "exp_invalid_numeric_value"),
    ("not-a-number", "exp_invalid_numeric_value"),
    (b"invalid", "exp_invalid_numeric_value"),
])
def test_invalid_exp_never_mutates_or_consumes_reward(tmp_path, stored, reason):
    game, player = prepare_databases(tmp_path)
    with DatabaseUnitOfWork(game) as uow:
        uow.execute("UPDATE user_xiuxian SET exp=?", (stored,))
    original = business_snapshot(game, player)
    app = DemonClaimApplication(game, player)
    for _ in range(2):
        with pytest.raises(DomainError) as error:
            app.claim(**claim_kwargs("invalid-exp"))
        assert error.value.details["reason"] == reason
        assert error.value.details["subject"] == "actor"
        assert business_snapshot(game, player) == original


@pytest.mark.parametrize("field", ["stone", "exp"])
@pytest.mark.parametrize("stored", [None, "000123", str(10**30 + 1), b"1000000000000000000000000000001", 5.654041500655189e19])
def test_zero_reward_does_not_rewrite_unrelated_asset(tmp_path, field, stored):
    game, player = prepare_databases(tmp_path)
    with DatabaseUnitOfWork(game) as uow:
        uow.execute(f"UPDATE user_xiuxian SET {field}=?", (stored,))
        uow.execute(f"CREATE TRIGGER forbid_zero_write BEFORE UPDATE OF {field} ON user_xiuxian BEGIN SELECT RAISE(ABORT,'zero reward rewrote asset'); END")
    result = DemonClaimApplication(game, player).claim(**claim_kwargs("zero", **{field: 0}))
    assert result.ok and result.data[field] == 0
    with sqlite3.connect(game) as conn:
        assert conn.execute(f"SELECT {field} FROM user_xiuxian").fetchone()[0] == stored


@pytest.mark.parametrize("headroom,expected", [(0, 0), (-3, 0), (7, 7), (1000, 200)])
def test_large_exp_cap_is_exact_and_zero_gain_leaves_column_unchanged(tmp_path, headroom, expected):
    game, player = prepare_databases(tmp_path)
    before = 10**30 + 1
    with DatabaseUnitOfWork(game) as uow:
        uow.execute("UPDATE user_xiuxian SET exp=?", (str(before),))
        if expected == 0:
            uow.execute("CREATE TRIGGER forbid_exp_write BEFORE UPDATE OF exp ON user_xiuxian BEGIN SELECT RAISE(ABORT,'capped reward rewrote exp'); END")
    result = DemonClaimApplication(game, player).claim(**claim_kwargs("cap", max_exp=before + headroom))
    assert result.ok and result.data["exp"] == expected
    with sqlite3.connect(game) as conn:
        assert int(conn.execute("SELECT exp FROM user_xiuxian").fetchone()[0]) == before + expected


@pytest.mark.parametrize("before,amount", [(2**63 - 1, 1), (10**30 + 1, 10**25 + 3)])
def test_integer_affinity_cannot_round_asset_or_receipt(tmp_path, before, amount):
    game, player = prepare_databases(tmp_path)
    with DatabaseUnitOfWork(game) as uow:
        uow.execute("DROP TABLE user_xiuxian")
        uow.execute("CREATE TABLE user_xiuxian(user_id TEXT PRIMARY KEY,stone INTEGER,exp INTEGER)")
        uow.execute("INSERT INTO user_xiuxian VALUES('u',10,?)", (bind_sqlite_param(before, exact=True),))
    result = DemonClaimApplication(game, player).claim(**claim_kwargs("affinity", exp=amount))
    assert result.ok and result.data["exp"] == amount
    with sqlite3.connect(game) as conn:
        saved, kind = conn.execute("SELECT exp,typeof(exp) FROM user_xiuxian").fetchone()
        receipt, receipt_kind = conn.execute("SELECT exp,typeof(exp) FROM demon_claim_operations").fetchone()
    assert int(saved) == before + amount and kind == "blob"
    assert int(receipt) == amount and receipt_kind != "real"


@pytest.mark.parametrize("field", ["stone", "exp"])
@pytest.mark.parametrize("value,suffix", [
    (1e30, "precision_lost_real"), (1.5, "invalid_numeric_value"),
    ("broken", "invalid_numeric_value"), (-1, "invalid_numeric_value"),
])
def test_invalid_old_receipt_is_not_zero_or_a_new_grant(tmp_path, field, value, suffix):
    game, player = prepare_databases(tmp_path)
    repository = WorldEventClaimSqlRepository(game, player)
    request = claim_kwargs("old-receipt")
    assert repository.claim(**request).succeeded
    with DatabaseUnitOfWork(game) as uow:
        uow.execute(f"UPDATE demon_claim_operations SET {field}=?", (value,))
    original = business_snapshot(game, player)
    for operation in (lambda: repository.get_result("old-receipt"),
                      lambda: repository.claim(**request),
                      lambda: DemonClaimApplication(game, player).get_result("old-receipt")):
        with pytest.raises(DomainError) as error:
            operation()
        reason = f"demon_claim_receipt_{field}_{suffix}"
        assert error.value.details["reason"] == reason
        assert error.value.details["subject"] == "receipt"
        assert "不要重复发奖" in reason_text(reason)
        assert business_snapshot(game, player) == original


def test_successful_ledger_replay_reads_exact_domain_receipt(tmp_path):
    game, player = prepare_databases(tmp_path)
    app = DemonClaimApplication(game, player)
    reward = 10**30 + 19
    request = claim_kwargs("ledger-exact", exp=reward)
    first = app.claim(**request)
    assert first.ok and first.data["exp"] == reward
    with DatabaseUnitOfWork(game) as uow:
        row = uow.query_one("SELECT result_json FROM operation_ledger WHERE operation_id='ledger-exact'")
        result = json.loads(row["result_json"])
        result["data"]["exp"] = float(reward)
        result["granted"]["exp"] = float(reward)
        uow.execute("UPDATE operation_ledger SET result_json=? WHERE operation_id='ledger-exact'", (json.dumps(result),))
    replay = app.get_result("ledger-exact")
    assert replay is not None and replay.replayed
    assert replay.data["exp"] == reward and replay.granted["exp"] == reward


def test_successful_ledger_replay_refuses_ambiguous_domain_receipt(tmp_path):
    game, player = prepare_databases(tmp_path)
    app = DemonClaimApplication(game, player)
    assert app.claim(**claim_kwargs("ledger-ambiguous")).ok
    with DatabaseUnitOfWork(game) as uow:
        uow.execute("UPDATE demon_claim_operations SET exp=? WHERE operation_id='ledger-ambiguous'", (1e30,))
    with pytest.raises(DomainError) as error:
        app.get_result("ledger-ambiguous")
    assert error.value.details["reason"] == "demon_claim_receipt_exp_precision_lost_real"


@pytest.mark.parametrize("table,stage", [("user_xiuxian", "assets"), ("demon_claim_operations", "receipt")])
@pytest.mark.parametrize("replacement", ["CAST(exp AS REAL)", "'broken'"])
def test_late_numeric_coercion_rolls_back_exact_large_reward(tmp_path, table, stage, replacement):
    game, player = prepare_databases(tmp_path)
    with DatabaseUnitOfWork(game) as uow:
        uow.execute(f"CREATE TRIGGER round_reward AFTER INSERT ON demon_claim_operations BEGIN UPDATE {table} SET exp={replacement}; END")
    original = business_snapshot(game, player)
    app = DemonClaimApplication(game, player)
    request = claim_kwargs("coerced", exp=10**30 + 1)
    result = app.claim(**request)
    assert not result.ok and result.code == f"demon_claim_{stage}_write_rejected"
    assert business_snapshot(game, player) == original
    assert app.claim(**request).replayed
    assert business_snapshot(game, player) == original


def test_zero_assets_still_grant_items_and_receipt_without_updating_player(tmp_path):
    game, player = prepare_databases(tmp_path)
    with DatabaseUnitOfWork(game) as uow:
        uow.execute("CREATE TRIGGER forbid_asset_write BEFORE UPDATE ON user_xiuxian BEGIN SELECT RAISE(ABORT,'no asset rewards'); END")
    result = DemonClaimApplication(game, player).claim(**claim_kwargs("items-only", stone=0, exp=0))
    assert result.ok
    assert read_state(game, player) == ((10, 20), (2, 2), 1, {"u": True}, 1)
