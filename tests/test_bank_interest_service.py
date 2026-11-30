from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

import nonebot

nonebot.init()

from nonebot_plugin_xiuxian_2.features.bank.transaction_service import BankInterestService
from tests.test_db_backend import db_backend


class BankInterestServiceTests(unittest.TestCase):
    def test_bank_facade_defaults_interest_to_feature_application(self) -> None:
        import inspect
        from nonebot_plugin_xiuxian_2.features.bank.account_interest_application import BankInterestApplication
        from nonebot_plugin_xiuxian_2.features.bank.command_application import BankCommandApplication
        from nonebot_plugin_xiuxian_2.features.bank.presentation import bank_commands as xiuxian_bank

        source = Path(xiuxian_bank.__file__).read_text(encoding="utf-8")
        handler = inspect.getsource(xiuxian_bank.bank_)
        owner = xiuxian_bank.bank_command_application
        self.assertIsInstance(owner, BankCommandApplication)
        self.assertIsInstance(owner.interest, BankInterestApplication)
        self.assertIn("bank_command_application.execute(", handler)
        self.assertIn("self.interest.settle_interest(", inspect.getsource(BankCommandApplication.execute))
        self.assertNotIn("bank_application.settle_interest(", handler)
        self.assertNotIn("get_legacy_info(", handler)
        self.assertNotIn("BankInterestService", source)
        self.assertNotIn("_bank_interest_service", source)

    def setUp(self) -> None:
        self.temp_dir = tempfile.TemporaryDirectory()
        root = Path(self.temp_dir.name)
        self.game_database = root / "game.sqlite3"
        self.player_database = root / "player.sqlite3"
        with db_backend.transaction(self.game_database) as conn:
            conn.execute("CREATE TABLE user_xiuxian (user_id TEXT PRIMARY KEY, stone INTEGER NOT NULL)")
            conn.execute("INSERT INTO user_xiuxian VALUES (%s, %s)", ("user", 1000))
        with db_backend.transaction(self.player_database) as conn:
            conn.execute(
                "CREATE TABLE bankinfo (user_id TEXT PRIMARY KEY, savestone INTEGER, savetime TEXT, banklevel TEXT)"
            )
            conn.execute("INSERT INTO bankinfo VALUES (%s, %s, %s, %s)", ("user", 500, "old", "1"))
        self.service = BankInterestService(self.game_database, self.player_database)

    def tearDown(self) -> None:
        self.temp_dir.cleanup()

    def state(self):
        with db_backend.connection(self.game_database) as conn:
            stone = int(conn.execute("SELECT stone FROM user_xiuxian WHERE user_id=%s", ("user",)).fetchone()[0])
        with db_backend.connection(self.player_database) as conn:
            row = conn.execute("SELECT savestone, savetime, banklevel FROM bankinfo WHERE user_id=%s", ("user",)).fetchone()
        return stone, (int(row[0]), str(row[1]), str(row[2]))

    def settle(self, operation_id="interest", expected_saved=500, interest=20, settled_at="new"):
        return self.service.settle(operation_id, "user", expected_saved, "old", "1", interest, settled_at)

    def test_success_credits_interest_and_advances_time(self) -> None:
        result = self.settle()
        self.assertEqual((result.status, result.interest, result.wallet_stone), ("applied", 20, 1020))
        self.assertEqual(self.state(), (1020, (500, "new", "1")))

    def test_zero_interest_still_advances_time(self) -> None:
        result = self.settle(interest=0)
        self.assertEqual((result.status, result.wallet_stone), ("applied", 1000))
        self.assertEqual(self.state(), (1000, (500, "new", "1")))

    def test_stale_account_state_changes_nothing(self) -> None:
        result = self.settle(expected_saved=400)
        self.assertEqual(result.status, "state_changed")
        self.assertEqual(self.state(), (1000, (500, "old", "1")))

    def test_duplicate_reuses_result_and_conflict_is_rejected(self) -> None:
        first = self.settle("repeat")
        # interest amount is outcome; same op with different interest still duplicate
        duplicate = self.settle("repeat", interest=21)
        self.assertEqual((first.status, duplicate.status), ("applied", "duplicate"))
        self.assertEqual((duplicate.interest, duplicate.wallet_stone, duplicate.saved_at), (20, 1020, "new"))
        self.assertEqual(self.state(), (1020, (500, "new", "1")))
        prior = self.service.get_result("repeat")
        self.assertIsNotNone(prior)
        self.assertEqual(prior.interest, 20)

    def test_operation_failure_rolls_back_wallet_and_time(self) -> None:
        with db_backend.transaction(self.game_database) as conn:
            conn.execute(
                "CREATE TABLE bank_interest_operations (operation_id TEXT PRIMARY KEY, payload TEXT NOT NULL, "
                "interest INTEGER NOT NULL, wallet_stone INTEGER NOT NULL, saved_at TEXT NOT NULL, created_at TIMESTAMP)"
            )
            conn.execute(
                "CREATE TRIGGER fail_interest BEFORE INSERT ON bank_interest_operations "
                "BEGIN SELECT RAISE(ABORT, 'failed'); END"
            )
        with self.assertRaises(db_backend.IntegrityError):
            self.settle("rollback")
        self.assertEqual(self.state(), (1000, (500, "old", "1")))

    def test_missing_bankinfo_row_is_created_and_settled(self) -> None:
        """无 bankinfo 行时信息页用内存默认；结息应建档写 savetime，而非假 state_changed。"""
        with db_backend.transaction(self.player_database) as conn:
            conn.execute("DELETE FROM bankinfo WHERE user_id=%s", ("user",))
        result = self.service.settle("bootstrap", "user", 0, "old", "1", 0, "new")
        self.assertEqual((result.status, result.interest, result.wallet_stone), ("applied", 0, 1000))
        with db_backend.connection(self.player_database) as conn:
            row = conn.execute(
                "SELECT savestone, savetime, banklevel FROM bankinfo WHERE user_id=%s", ("user",)
            ).fetchone()
        self.assertEqual((int(row[0]), str(row[1]), str(row[2])), (0, "new", "1"))


if __name__ == "__main__":
    unittest.main()
