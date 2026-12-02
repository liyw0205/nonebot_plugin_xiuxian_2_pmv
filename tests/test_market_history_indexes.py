"""Indexed market readers preserve the complete unindexed receipt projections."""
import json
from unittest.mock import patch

import pytest

from nonebot_plugin_xiuxian_2.features.auction.migrations import (
    apply_auction_bid_operations,
    apply_auction_history_indexes,
    apply_auction_settlement,
)
from nonebot_plugin_xiuxian_2.features.auction.query_application import AuctionQueryApplication
from nonebot_plugin_xiuxian_2.features.trade.migrations import apply_trade_history_indexes, apply_trade_xianshi_purchase
from nonebot_plugin_xiuxian_2.features.trade.xianshi_query_repository import XianshiQuerySqlRepository
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork


@pytest.fixture
def ledger(tmp_path):
    path = tmp_path / "game.db"
    with DatabaseUnitOfWork(path) as db:
        apply_auction_settlement(db)
        apply_auction_bid_operations(db)
        apply_trade_xianshi_purchase(db)
        db.execute("CREATE TABLE user_xiuxian(user_id TEXT,user_name TEXT)")
        db.executemany("INSERT INTO user_xiuxian VALUES(?,?)", (("me", "first-name"), ("me", "later-name"), ("rival", "rival-name")))
        for index in range(60):
            seller, buyer = (("me", "rival") if index % 2 else ("rival", "me")) if index < 15 else ("other", "unknown")
            if index == 5:
                seller = buyer = "me"
            if index == 7:
                seller = "0"
            db.execute(
                "INSERT INTO auction_history(auction_id,item_id,item_name,start_price,final_price,seller_id,seller_name,"
                "winner_id,winner_name,status,fee,seller_earnings,start_time,end_time) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (f"lot-{index % 7}", 1, f"item-{index}", 10, None if index % 4 == 0 else 100,
                 seller, "" if index % 3 else "seller-name", buyer, "", "流拍" if index % 4 == 0 else "成交",
                 5, 95, 100, 200 + index // 3))
            db.execute(
                "INSERT INTO xianshi_operations(operation_id,listing_id,buyer_id,seller_id,goods_id,name,goods_type,quantity,total_cost,created_at) "
                "VALUES(?,?,?,?,?,?,?,?,?,?)",
                (f"op-{index:03}", "listing", buyer, seller, 1, f"item-{index}", "丹药", 2, 100, "2026-12-03"))
            db.execute(
                "INSERT INTO auction_bid_operations(operation_id,payload,auction_id,bidder_id,bid_price) VALUES(?,?,?,?,?)",
                (f"bid-{index:03}", "{}", f"active-{index % 2}", "me" if index < 10 else "other", index + 1))
        for index in range(2):
            db.execute("INSERT INTO auction_current(id,item_id,name,start_price,current_price,seller_id,seller_name,bids,is_system) "
                       "VALUES(?,1,'active',10,100,'me','me',?,0)",
                       (f"active-{index}", json.dumps({"rival": 100})))
    return path


def projection(path, user, limit):
    auction = AuctionQueryApplication(path)
    return (XianshiQuerySqlRepository(path).my_trades(user, limit=limit),
            auction.my_auction_snapshot(user, limit=limit, now_epoch=300),
            auction.get_recent_auction_deals(limit), auction.get_auction_history("lot-1"),
            auction.my_bids(user))


@pytest.mark.parametrize("user", ["me", "rival", "unknown", "missing"])
@pytest.mark.parametrize("limit", [0, 1, 5, 30])
def test_every_indexed_reader_matches_its_unindexed_result(ledger, user, limit):
    before = projection(ledger, user, limit)
    with DatabaseUnitOfWork(ledger) as db:
        state = db.query_all("SELECT * FROM auction_history ORDER BY rowid")
        apply_auction_history_indexes(db)
        apply_trade_history_indexes(db)
        apply_auction_history_indexes(db)
        apply_trade_history_indexes(db)
        assert db.query_all("SELECT * FROM auction_history ORDER BY rowid") == state
    assert projection(ledger, user, limit) == before


def test_queries_use_identity_indexes_and_remain_live_read_only(ledger):
    with DatabaseUnitOfWork(ledger) as db:
        apply_auction_history_indexes(db)
        apply_trade_history_indexes(db)
    original = DatabaseUnitOfWork.query_all
    seen = set()

    def observed(db, sql, params=()):
        if any("FROM " + table in sql for table in ("auction_history", "auction_bid_operations", "xianshi_operations")):
            plan = " ".join(row["detail"] for row in db.execute("EXPLAIN QUERY PLAN " + sql, params))
            assert "SEARCH" in plan and "SCAN auction_history" not in plan and "SCAN o" not in plan, plan
            seen.update(table for table in ("auction_history", "auction_bid_operations", "xianshi_operations")
                        if "FROM " + table in sql)
        return original(db, sql, params)

    before = ledger.read_bytes()
    with patch.object(DatabaseUnitOfWork, "query_all", observed):
        projection(ledger, "me", 5)
    assert seen == {"auction_history", "auction_bid_operations", "xianshi_operations"}
    assert ledger.read_bytes() == before
    with DatabaseUnitOfWork(ledger) as db:
        db.execute("UPDATE auction_history SET end_time=1000 WHERE id=1")
        db.execute("INSERT INTO xianshi_operations(operation_id,listing_id,buyer_id,seller_id,goods_id,name,goods_type,quantity,total_cost) "
                   "VALUES('fresh','l','me','me',1,'fresh','丹药',1,1)")
    result = projection(ledger, "me", 5)
    assert result[0][0]["operation_id"] == "fresh" and result[0][0]["role"] == "seller"
    assert result[1]["records"][0]["end_time"] == 1000


def test_migrations_are_game_only_and_abort_all_schema_changes(tmp_path):
    from nonebot_plugin_xiuxian_2.plugin import build_migrations, migrations_for_database

    versions = {"auction.010", "trade.017"}
    migrations = build_migrations()
    assert versions <= {migration.version for migration in migrations_for_database(migrations, "game_db")}
    for owner in ("player_db", "trade_db"):
        assert not versions.intersection(migration.version for migration in migrations_for_database(migrations, owner))
    path = tmp_path / "abort.db"
    with pytest.raises(RuntimeError):
        with DatabaseUnitOfWork(path) as db:
            apply_auction_history_indexes(db)
            apply_trade_history_indexes(db)
            raise RuntimeError("abort")
    with DatabaseUnitOfWork(path) as db:
        assert db.query_all("SELECT name FROM sqlite_master") == []


@pytest.mark.parametrize("mode", ["ignore", "rewrite"])
def test_indexed_bid_receipt_keeps_rollback_reason_and_replay(tmp_path, mode):
    from tests import test_auction_bid_write_rejection as contract

    database = contract.database.__wrapped__(tmp_path)
    with DatabaseUnitOfWork(database) as db:
        apply_auction_history_indexes(db)
    contract.test_bid_refused_handoff_never_commits_partial_assets(database, "receipt", mode)


@pytest.mark.parametrize("mode", ["ignore", "rewrite"])
def test_indexed_settlement_history_keeps_full_rollback_and_replay(tmp_path, mode):
    from tests import test_auction_settlement_write_rejection as contract

    settlement = contract.settlement.__wrapped__(tmp_path)
    with DatabaseUnitOfWork(settlement.database) as db:
        apply_auction_history_indexes(db)
    contract.test_whole_session_rolls_back_on_rejected_write_and_recovers(
        settlement, "auction_history", "auction_settlement_history_write_rejected", mode)


@pytest.mark.parametrize("mode", ["ignore", "rewrite"])
def test_indexed_purchase_receipt_keeps_assets_and_idempotent_retry(mode):
    from tests.test_xianshi_purchase_write_recovery import XianshiPurchaseWriteRecoveryTests

    contract = XianshiPurchaseWriteRecoveryTests()
    contract.setUp()
    try:
        with DatabaseUnitOfWork(contract.database) as db:
            apply_trade_history_indexes(db)
            action = ("BEFORE", "SELECT RAISE(IGNORE);") if mode == "ignore" else (
                "AFTER", "UPDATE xianshi_operations SET quantity=99 WHERE operation_id=NEW.operation_id;")
            db.execute(f"CREATE TRIGGER reject_receipt {action[0]} INSERT ON xianshi_operations BEGIN {action[1]} END")
        result = contract._purchase()
        assert (result.status, result.reason, result.subject) == (
            "state_changed", "xianshi_purchase_receipt_write_rejected", "purchase-1")
        contract._assert_zero_write()
        contract._execute("DROP TRIGGER reject_receipt")
        assert contract._purchase().status == "purchased"
        assert contract._purchase().status == "duplicate"
        assert contract._rows("PRAGMA integrity_check") == [{"integrity_check": "ok"}]
    finally:
        contract.tearDown()
