from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

import nonebot

nonebot.init()

from nonebot_plugin_xiuxian_2.features.bank.transaction_service import BankUpgradeService
from tests.test_db_backend import db_backend


class BankUpgradeServiceTests(unittest.TestCase):
    def test_bank_facade_defaults_upgrade_to_feature_application(self) -> None:
        import inspect
        from nonebot_plugin_xiuxian_2.features.bank.account_upgrade_application import BankUpgradeApplication
        from nonebot_plugin_xiuxian_2.features.bank.command_application import BankCommandApplication
        from nonebot_plugin_xiuxian_2.features.bank.presentation import bank_commands as xiuxian_bank

        source = Path(xiuxian_bank.__file__).read_text(encoding="utf-8")
        handler = inspect.getsource(xiuxian_bank.bank_)
        owner = xiuxian_bank.bank_command_application
        self.assertIsInstance(owner, BankCommandApplication)
        self.assertIsInstance(owner.upgrades, BankUpgradeApplication)
        self.assertIn("bank_command_application.execute(", handler)
        self.assertIn("self.upgrades.upgrade(", inspect.getsource(BankCommandApplication.execute))
        self.assertNotIn("bank_application.upgrade(", handler)
        self.assertNotIn("BankUpgradeService", source)
        self.assertNotIn("_bank_upgrade_service", source)

    def setUp(self) -> None:
        self.temp_dir = tempfile.TemporaryDirectory()
        root = Path(self.temp_dir.name)
        self.game_database = root / "game.sqlite3"
        self.player_database = root / "player.sqlite3"
        with db_backend.transaction(self.game_database) as conn:
            conn.execute("CREATE TABLE user_xiuxian (user_id TEXT PRIMARY KEY, stone INTEGER NOT NULL)")
            conn.execute("INSERT INTO user_xiuxian VALUES (%s, %s)", ("user", 1000))
        with db_backend.transaction(self.player_database) as conn:
            conn.execute("CREATE TABLE bankinfo (user_id TEXT PRIMARY KEY, banklevel TEXT)")
            conn.execute("INSERT INTO bankinfo VALUES (%s, %s)", ("user", "1"))
        self.service = BankUpgradeService(self.game_database, self.player_database)

    def tearDown(self) -> None:
        self.temp_dir.cleanup()

    def state(self):
        with db_backend.connection(self.game_database) as conn:
            stone = int(conn.execute("SELECT stone FROM user_xiuxian WHERE user_id=%s", ("user",)).fetchone()[0])
        with db_backend.connection(self.player_database) as conn:
            level = str(conn.execute("SELECT banklevel FROM bankinfo WHERE user_id=%s", ("user",)).fetchone()[0])
        return stone, level

    def upgrade(self, operation_id="upgrade", expected="1", next_level="2", cost=300):
        return self.service.upgrade(operation_id, "user", expected, next_level, cost)

    def test_success_charges_wallet_and_advances_level(self) -> None:
        result = self.upgrade()
        self.assertEqual((result.status, result.wallet_stone, result.bank_level), ("applied", 700, "2"))
        self.assertEqual(self.state(), (700, "2"))

    def test_insufficient_wallet_changes_nothing(self) -> None:
        result = self.upgrade(cost=1100)
        self.assertEqual(result.status, "stone_insufficient")
        self.assertEqual(self.state(), (1000, "1"))

    def test_stale_level_changes_nothing(self) -> None:
        result = self.upgrade(expected="2", next_level="3")
        self.assertEqual(result.status, "state_changed")
        self.assertEqual(self.state(), (1000, "1"))

    def test_duplicate_reuses_result_and_conflict_is_rejected(self) -> None:
        first = self.upgrade("repeat")
        # expected level is concurrency only; same target/cost still duplicate
        duplicate = self.upgrade("repeat", expected="9")
        self.assertEqual((first.status, duplicate.status), ("applied", "duplicate"))
        self.assertEqual((duplicate.cost, duplicate.wallet_stone, duplicate.bank_level), (300, 700, "2"))
        conflict = self.upgrade("repeat", cost=301)
        self.assertEqual(conflict.status, "state_changed")
        self.assertEqual(self.state(), (700, "2"))
        prior = self.service.get_result("repeat")
        self.assertIsNotNone(prior)
        self.assertEqual(prior.bank_level, "2")

    def test_operation_failure_rolls_back_wallet_and_level(self) -> None:
        with db_backend.transaction(self.game_database) as conn:
            conn.execute(
                "CREATE TABLE bank_upgrade_operations (operation_id TEXT PRIMARY KEY, payload TEXT NOT NULL, "
                "cost INTEGER NOT NULL, wallet_stone INTEGER NOT NULL, bank_level TEXT NOT NULL, created_at TIMESTAMP)"
            )
            conn.execute(
                "CREATE TRIGGER fail_upgrade BEFORE INSERT ON bank_upgrade_operations "
                "BEGIN SELECT RAISE(ABORT, 'failed'); END"
            )
        with self.assertRaises(db_backend.IntegrityError):
            self.upgrade("rollback")
        self.assertEqual(self.state(), (1000, "1"))

    def test_missing_bankinfo_row_is_created_and_upgraded(self) -> None:
        """信息页对无档案用户展示默认 L1；升级应建档而非 state_changed。"""
        with db_backend.transaction(self.player_database) as conn:
            conn.execute("DELETE FROM bankinfo WHERE user_id=%s", ("user",))
        result = self.upgrade("bootstrap")
        self.assertEqual((result.status, result.wallet_stone, result.bank_level), ("applied", 700, "2"))
        self.assertEqual(self.state(), (700, "2"))


if __name__ == "__main__":
    unittest.main()
