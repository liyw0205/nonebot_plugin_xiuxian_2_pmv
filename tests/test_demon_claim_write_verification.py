from __future__ import annotations

import json
import sqlite3

import pytest

from nonebot_plugin_xiuxian_2.core.numeric import bind_sqlite_param
from nonebot_plugin_xiuxian_2.core.player_reasons import reason_text
from nonebot_plugin_xiuxian_2.features.world_events.application import DemonClaimApplication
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
    ("UPDATE world_event_state SET claimed='{\"other\":true}'", "demon_claim_claimed_changed"),
])
def test_precondition_reason_is_specific_and_preserved_in_new_and_replayed_outcomes(tmp_path, change, reason):
    game, player = prepare_databases(tmp_path)
    with DatabaseUnitOfWork(player) as uow:
        uow.execute(change)
    original = business_snapshot(game, player)
    app = DemonClaimApplication(game, player)
    outcome = app.claim(**claim_kwargs("precondition"))
    assert outcome.code == "state_changed"
    assert (outcome.data["reason"], outcome.data["subject"]) == (reason, "event")
    assert outcome.message == reason_text(reason)
    replay = app.claim(**claim_kwargs("precondition"))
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


def test_projection_verification_preserves_exact_large_stone_and_legacy_real_exp(tmp_path):
    game, player = prepare_databases(tmp_path)
    with DatabaseUnitOfWork(game) as uow:
        uow.execute("UPDATE user_xiuxian SET stone=?,exp=?", (bind_sqlite_param(10**30, exact=True), 5.654041500655189e19))
    app = DemonClaimApplication(game, player)
    reward = 10**25
    outcome = app.claim(**claim_kwargs("large-verified", stone=reward, exp=565404150065519040, items=()))
    assert outcome.ok and outcome.data["stone"] == reward
    with sqlite3.connect(game) as conn:
        row = conn.execute("SELECT stone,exp FROM user_xiuxian").fetchone()
        assert int(row[0]) == 10**30 + reward
        assert row[1] == float(5.654041500655189e19) + float(565404150065519040)
    assert app.claim(**claim_kwargs("large-verified", stone=reward, exp=565404150065519040, items=())).replayed
