from __future__ import annotations

import tempfile
import unittest
from pathlib import Path
import sqlite3
from datetime import date

from nonebot_plugin_xiuxian_2.features.arena.application import ArenaApplication
from nonebot_plugin_xiuxian_2.features.arena.domain import ArenaPurchaseRequest
from nonebot_plugin_xiuxian_2.features.arena.migrations import apply_arena_challenge_purchase, apply_arena_challenge_ticket, apply_arena_purchase, apply_arena_purchase_receipt, apply_arena_state
from nonebot_plugin_xiuxian_2.core.errors import ConflictError
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork, OperationLedger


class _Repository:
    def __init__(self) -> None:
        self.calls: list[str] = []

    def purchase(self, *args, **kwargs):
        self.calls.append("purchase")
        return {"status": "applied", "quantity": 2, "cost": 20, "honor_points": 80, "purchased": 2, "inventory": 2}

    def purchase_challenges(self, *args, **kwargs):
        self.calls.append("challenge_purchase")
        return {"status": "applied", "amount": 1, "cost": 200, "stone": 800, "bought": 1, "extra": 1}

    def settle(self, *args, **kwargs):
        self.calls.append("settle")
        return {"status": "applied", "outcome": "win", "challenger_score": 1020, "challenger_rank": "青铜", "score_delta": 20, "used": 1, "remaining": 9, "stamina": 0, "challenged_at": "2026-09-12"}

    def use_challenge_ticket(self, *args, **kwargs):
        self.calls.append("challenge_ticket")
        return {"status": "applied", "used_tickets": 2, "item_remaining": 3, "challenges_used": 0, "challenges_remaining": 12, "challenge_cap": 12}


class ArenaApplicationTests(unittest.TestCase):
    def make_app(self, directory, repository):
        game_database = Path(directory) / "game.db"
        with DatabaseUnitOfWork(game_database) as uow:
            OperationLedger().ensure_schema(uow)
        return ArenaApplication(game_database, Path(directory) / "player.db", repository=repository)

    def test_purchase_and_challenge_purchase_are_idempotent(self):
        with tempfile.TemporaryDirectory() as directory:
            repository = _Repository()
            app = self.make_app(directory, repository)
            purchase = dict(operation_id="arena-buy-1", user_id="u", item_id=1, item_name="灵草", item_type="药材", quantity=2, unit_cost=10, weekly_limit=5, expected_honor=100, expected_weekly_purchases={"_last_reset": "2026-09-12"}, max_goods_num=99)
            first = app.purchase(**purchase)
            replay = app.purchase(**purchase)
            bought = app.purchase_challenges(operation_id="arena-count-1", user_id="u", amount=1, unit_cost=200, daily_limit=3, expected_stone=1000, expected_bought=0, expected_extra=0, expected_last_buy_date="2026-09-12")
            self.assertTrue(first.ok and replay.replayed and bought.ok)
            self.assertEqual(repository.calls, ["purchase", "challenge_purchase"])

    def test_settlement_and_replay(self):
        with tempfile.TemporaryDirectory() as directory:
            repository = _Repository()
            app = self.make_app(directory, repository)
            request = dict(operation_id="arena-settle-1", challenger_id="u", opponent_id=None, outcome="no_match", challenge_cap=10, stamina_cost=0, challenged_at="2026-09-12", expected_challenger_arena={"score": 1000, "daily_challenges_used": 0}, expected_opponent_arena=None, expected_challenger_player={"hp": 100, "mp": 100, "user_stamina": 0}, expected_opponent_player=None, final_challenger_hp=100, final_challenger_mp=100, final_opponent_hp=None, final_opponent_mp=None, win_points=20, lose_points=0, no_match_points=10)
            result = app.settle(**request)
            replay = app.settle(**request)
            self.assertTrue(result.ok and replay.replayed)
            self.assertEqual(repository.calls, ["settle"])

    def test_challenge_ticket_uses_repository_and_replays(self):
        with tempfile.TemporaryDirectory() as directory:
            repository = _Repository()
            app = self.make_app(directory, repository)
            request = dict(
                operation_id="arena-ticket-1",
                user_id="u",
                item_id=20024,
                requested_count=2,
                expected_item_count=5,
                expected_challenges_used=2,
                expected_extra_challenges=4,
                challenge_cap=12,
            )
            first = app.use_challenge_ticket(**request)
            replay = app.use_challenge_ticket(**request)
            self.assertTrue(first.ok and replay.replayed)
            self.assertEqual(repository.calls, ["challenge_ticket"])

    def test_validation_stops_repository(self):
        with tempfile.TemporaryDirectory() as directory:
            repository = _Repository()
            app = self.make_app(directory, repository)
            with self.assertRaises(Exception):
                app.purchase(operation_id="", user_id="u", item_id=1, item_name="x", item_type="y", quantity=1, unit_cost=1, weekly_limit=1, expected_honor=1, expected_weekly_purchases={}, max_goods_num=1)
            self.assertEqual(repository.calls, [])

    def test_started_custom_repository_does_not_retry_unproven_side_effects(self):
        with tempfile.TemporaryDirectory() as directory:
            repository = _Repository()
            app = self.make_app(directory, repository)
            request = dict(operation_id="started", user_id="u", item_id=1,
                           item_name="item", item_type="type", quantity=1,
                           unit_cost=1, weekly_limit=1, expected_honor=1,
                           expected_weekly_purchases={}, max_goods_num=99)
            with DatabaseUnitOfWork(app.game_database) as uow:
                app.ledger.begin(uow, "started", "arena.purchase", ArenaPurchaseRequest(**request).payload())
            with self.assertRaises(ConflictError):
                app.purchase(**request)
            self.assertEqual(repository.calls, [])

    def test_ticket_write_rejection_is_failed_and_retries_after_receipt_recovery(self):
        with tempfile.TemporaryDirectory() as directory:
            game = Path(directory) / "game.db"
            player = Path(directory) / "player.db"
            with DatabaseUnitOfWork(game) as uow:
                uow.execute("CREATE TABLE back(user_id TEXT,goods_id INTEGER,goods_num INTEGER,bind_num INTEGER,UNIQUE(user_id,goods_id))")
                uow.execute("INSERT INTO back VALUES('u',9,3,3)")
                apply_arena_challenge_ticket(uow)
                OperationLedger().ensure_schema(uow)
                uow.execute("CREATE TRIGGER refuse_receipt BEFORE INSERT ON arena_challenge_ticket_operations BEGIN SELECT RAISE(IGNORE); END")
            with DatabaseUnitOfWork(player) as uow:
                apply_arena_state(uow)
                uow.execute("INSERT INTO arena(user_id,daily_challenges_used,daily_extra_challenges) VALUES('u',2,1)")
            app = ArenaApplication(game, player)
            request = dict(operation_id="ticket-retry", user_id="u", item_id=9, requested_count=1,
                           expected_item_count=3, expected_challenges_used=2,
                           expected_extra_challenges=1, challenge_cap=11)

            failed = app.use_challenge_ticket(**request)
            self.assertEqual(("failed", "arena_ticket_receipt_write_rejected"), (failed.status, failed.code))
            with sqlite3.connect(game) as conn:
                self.assertEqual((3, 0), conn.execute("SELECT goods_num,(SELECT COUNT(*) FROM arena_challenge_ticket_operations) FROM back").fetchone())
            with DatabaseUnitOfWork(game) as uow:
                uow.execute("DROP TRIGGER refuse_receipt")

            applied = app.use_challenge_ticket(**request)
            replay = app.use_challenge_ticket(**request)
            self.assertEqual("applied", applied.status)
            self.assertTrue(replay.replayed)
            with sqlite3.connect(game) as conn:
                self.assertEqual((2, 2), conn.execute("SELECT goods_num,bind_num FROM back").fetchone())
                self.assertEqual(1, conn.execute("SELECT COUNT(*) FROM arena_challenge_ticket_operations").fetchone()[0])
            with sqlite3.connect(player) as conn:
                self.assertEqual((1, 1), conn.execute("SELECT daily_challenges_used,daily_extra_challenges FROM arena").fetchone())

    def test_challenge_purchase_write_rejection_is_retryable(self):
        with tempfile.TemporaryDirectory() as directory:
            game = Path(directory) / "game.db"
            player = Path(directory) / "player.db"
            with DatabaseUnitOfWork(game) as uow:
                uow.execute("CREATE TABLE user_xiuxian(user_id TEXT PRIMARY KEY,stone INTEGER)")
                uow.execute("INSERT INTO user_xiuxian VALUES('u',100)")
                uow.execute("CREATE TABLE arena_challenge_purchase_operations(operation_id TEXT PRIMARY KEY,payload TEXT NOT NULL,amount INTEGER,cost INTEGER,stone INTEGER,bought INTEGER,extra INTEGER)")
                uow.execute("CREATE TRIGGER refuse_receipt BEFORE INSERT ON arena_challenge_purchase_operations BEGIN SELECT RAISE(IGNORE); END")
                apply_arena_challenge_purchase(uow)
                OperationLedger().ensure_schema(uow)
            with DatabaseUnitOfWork(player) as uow:
                apply_arena_state(uow)
                uow.execute("UPDATE arena SET daily_challenge_buys=1,daily_extra_challenges=1,last_buy_date='2026-09-15' WHERE user_id='u'")
                uow.execute("INSERT INTO arena(user_id,daily_challenge_buys,daily_extra_challenges,last_buy_date) VALUES('u',1,1,'2026-09-15')")
            app = ArenaApplication(game, player)
            request = dict(operation_id="purchase-retry", user_id="u", amount=1, unit_cost=10,
                           daily_limit=3, expected_stone=100, expected_bought=1,
                           expected_extra=1, expected_last_buy_date="2026-09-15", today=date(2026, 9, 15))

            failed = app.purchase_challenges(**request)
            self.assertEqual(("failed", "arena_challenge_purchase_receipt_write_rejected"), (failed.status, failed.code))
            with sqlite3.connect(game) as conn:
                self.assertEqual(100, conn.execute("SELECT stone FROM user_xiuxian").fetchone()[0])
            with DatabaseUnitOfWork(game) as uow:
                uow.execute("DROP TRIGGER refuse_receipt")

            applied = app.purchase_challenges(**request)
            replay = app.purchase_challenges(**request)
            self.assertEqual("applied", applied.status)
            self.assertTrue(replay.replayed)
            with sqlite3.connect(game) as conn:
                self.assertEqual(90, conn.execute("SELECT stone FROM user_xiuxian").fetchone()[0])
                self.assertEqual(1, conn.execute("SELECT COUNT(*) FROM arena_challenge_purchase_operations").fetchone()[0])
            with sqlite3.connect(player) as conn:
                self.assertEqual((2, 2), conn.execute("SELECT daily_challenge_buys,daily_extra_challenges FROM arena").fetchone())

    def test_purchase_write_rejection_preserves_reason_and_recovers_same_operation(self):
        with tempfile.TemporaryDirectory() as directory:
            game = Path(directory) / "game.db"
            player = Path(directory) / "player.db"
            with DatabaseUnitOfWork(game) as uow:
                uow.execute("CREATE TABLE user_xiuxian(user_id TEXT PRIMARY KEY)")
                uow.execute("INSERT INTO user_xiuxian VALUES('u')")
                uow.execute("CREATE TABLE back(user_id TEXT,goods_id INTEGER,goods_name TEXT,goods_type TEXT,goods_num INTEGER,create_time TEXT,update_time TEXT,bind_num INTEGER,UNIQUE(user_id,goods_id))")
                apply_arena_purchase(uow)
                apply_arena_purchase_receipt(uow)
                OperationLedger().ensure_schema(uow)
                uow.execute("CREATE TRIGGER refuse_receipt BEFORE INSERT ON arena_purchase_operations BEGIN SELECT RAISE(IGNORE); END")
            with DatabaseUnitOfWork(player) as uow:
                apply_arena_state(uow)
                uow.execute("INSERT INTO arena(user_id,honor_points,weekly_purchases) VALUES('u',100,?)", ('{"_last_reset":"2026-09-15","1":1}',))
            app = ArenaApplication(game, player)
            request = dict(operation_id="purchase-retry", user_id="u", item_id=1, item_name="item", item_type="type", quantity=2, unit_cost=10, weekly_limit=5, expected_honor=100, expected_weekly_purchases={"_last_reset": "2026-09-15", "1": 1}, max_goods_num=99, bind_flag=1, today=date(2026, 9, 15))

            failed = app.purchase(**request)
            self.assertEqual((failed.status, failed.code, failed.data["subject"]), ("failed", "arena_purchase_receipt_write_rejected", "receipt"))
            with sqlite3.connect(game) as conn:
                self.assertEqual(0, conn.execute("SELECT COUNT(*) FROM arena_purchase_operations").fetchone()[0])
                self.assertEqual("failed", conn.execute("SELECT status FROM operation_ledger WHERE operation_id='purchase-retry'").fetchone()[0])
            with sqlite3.connect(player) as conn:
                self.assertEqual(100, conn.execute("SELECT honor_points FROM arena WHERE user_id='u'").fetchone()[0])

            with DatabaseUnitOfWork(game) as uow:
                uow.execute("DROP TRIGGER refuse_receipt")
            applied = app.purchase(**request)
            replay = app.purchase(**request)
            self.assertEqual("applied", applied.status)
            self.assertTrue(replay.replayed)
            with sqlite3.connect(game) as conn:
                self.assertEqual((2, 2, 1), conn.execute("SELECT goods_num,bind_num,(SELECT COUNT(*) FROM arena_purchase_operations) FROM back").fetchone())
                self.assertEqual("ok", conn.execute("PRAGMA integrity_check").fetchone()[0])
            with sqlite3.connect(player) as conn:
                self.assertEqual((80, '{"_last_reset": "2026-09-15", "1": 3}'), conn.execute("SELECT honor_points,weekly_purchases FROM arena WHERE user_id='u'").fetchone())
                self.assertEqual("ok", conn.execute("PRAGMA integrity_check").fetchone()[0])


if __name__ == "__main__":
    unittest.main()
