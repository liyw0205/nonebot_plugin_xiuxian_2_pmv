from __future__ import annotations

import tempfile
import unittest
import importlib
from pathlib import Path
from unittest.mock import patch

import nonebot

nonebot.init()

from nonebot_plugin_xiuxian_2.features.mixelixir.transaction_service import (
    MixelixirHarvestLevelUpgradeService,
)
from tests.test_db_backend import db_backend


def test_mixelixir_facade_defers_harvest_level_upgrade_service_construction():
    mixelixir = importlib.import_module(
        "nonebot_plugin_xiuxian_2.features.mixelixir.presentation.mixelixir_commands"
    )
    assert mixelixir._mixelixir_harvest_level_upgrade_service_instance is None


def test_mixelixir_harvest_level_upgrade_uses_lazy_dual_database_service():
    source = Path(
        'nonebot_plugin_xiuxian_2/features/mixelixir/presentation/mixelixir_commands.py'
    ).read_text(encoding="utf-8")
    handler = source[
        source.index("@mix_elixir_sqdj_up.handle"):
        source.index("@mix_elixir_dykh_up.handle")
    ]
    assert "_mixelixir_harvest_level_upgrade_service_instance = None" in source
    assert "def _mixelixir_harvest_level_upgrade_service(" in source
    assert "get_paths().game_db, get_paths().player_db" in source
    assert "mixelixir_application.harvest_level_upgrade(" in handler
    assert "_mixelixir_harvest_level_upgrade_service().upgrade(" not in handler
    assert "mixelixir_harvest_level_upgrade_service.upgrade(" not in handler


def test_mixelixir_facade_defers_sql_manager_construction():
    source = Path(
        'nonebot_plugin_xiuxian_2/features/mixelixir/presentation/mixelixir_commands.py'
    ).read_text(encoding="utf-8")
    assert "_sql_message_instance = None" in source
    assert "def _sql_message(" in source
    assert "sql_message = XiuxianDateManage()" not in source
    mixelixir = importlib.import_module(
        "nonebot_plugin_xiuxian_2.features.mixelixir.presentation.mixelixir_commands"
    )
    with (
        patch.object(mixelixir, "_sql_message_instance", None),
        patch.object(mixelixir, "XiuxianDateManage") as constructor,
    ):
        constructor.assert_not_called()
        assert mixelixir._sql_message() is constructor.return_value
        assert mixelixir._sql_message() is constructor.return_value
        constructor.assert_called_once_with()


class MixelixirHarvestLevelUpgradeTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp_dir = tempfile.TemporaryDirectory()
        root = Path(self.temp_dir.name)
        self.game = root / "game.sqlite3"
        self.player = root / "player.sqlite3"
        with db_backend.transaction(self.game) as conn:
            conn.execute("CREATE TABLE user_xiuxian (user_id TEXT PRIMARY KEY,stone INTEGER NOT NULL)")
            conn.execute("INSERT INTO user_xiuxian VALUES (%s,%s)", ("user", 5000))
        with db_backend.transaction(self.player) as conn:
            conn.execute(
                f"CREATE TABLE mix_elixir_info (user_id TEXT PRIMARY KEY,"
                f"{db_backend.quote_ident('收取等级')} TEXT,{db_backend.quote_ident('炼丹经验')} TEXT)"
            )
            conn.execute("INSERT INTO mix_elixir_info VALUES (%s,%s,%s)", ("user", "0", "900"))
        self.service = MixelixirHarvestLevelUpgradeService(self.game, self.player)

    def tearDown(self) -> None:
        self.temp_dir.cleanup()

    def state(self):
        with db_backend.connection(self.game) as conn:
            stone = int(conn.execute("SELECT stone FROM user_xiuxian WHERE user_id=%s", ("user",)).fetchone()[0])
        with db_backend.connection(self.player) as conn:
            mix = conn.execute(
                f"SELECT {db_backend.quote_ident('收取等级')},{db_backend.quote_ident('炼丹经验')} "
                "FROM mix_elixir_info WHERE user_id=%s",
                ("user",),
            ).fetchone()
        return stone, int(mix[0]), int(mix[1])

    def upgrade(self, operation_id="upgrade", level=0, experience=900, stone=5000, next_level=1, cost=150):
        return self.service.upgrade(operation_id, "user", level, experience, stone, next_level, cost)

    def test_success_spends_experience_and_keeps_stones(self) -> None:
        result = self.upgrade()
        self.assertEqual((result.status, result.cost, result.wallet_stone, result.level, result.experience), ("applied", 150, 5000, 1, 750))
        self.assertEqual(self.state(), (5000, 1, 750))

    def test_duplicate_replays_result_and_conflicting_payload_is_rejected(self) -> None:
        first = self.upgrade("repeat")
        duplicate = self.upgrade("repeat")
        conflict = self.upgrade("repeat", cost=151)
        self.assertEqual((first.status, duplicate.status, conflict.status), ("applied", "duplicate", "state_changed"))
        self.assertEqual((duplicate.cost, duplicate.wallet_stone, duplicate.level, duplicate.experience), (150, 5000, 1, 750))
        self.assertEqual(self.state(), (5000, 1, 750))

    def test_changed_mix_or_wallet_snapshot_changes_nothing(self) -> None:
        self.assertEqual(self.upgrade("mix-conflict", experience=901).status, "applied")
        self.assertEqual(self.state(), (5000, 1, 750))
        self.assertEqual(self.upgrade("wallet-conflict", level=1, experience=999, stone=4999, next_level=2).status, "applied")
        self.assertEqual(self.state(), (5000, 2, 600))

    def test_insufficient_experience_changes_nothing(self) -> None:
        result = self.upgrade("short", cost=901)
        self.assertEqual(result.status, "experience_insufficient")
        self.assertEqual(self.state(), (5000, 0, 900))

    def test_operation_write_failure_rolls_back_level_and_experience(self) -> None:
        with db_backend.transaction(self.game) as conn:
            conn.execute(
                "CREATE TABLE mixelixir_harvest_level_upgrade_operations ("
                "operation_id TEXT PRIMARY KEY,payload TEXT NOT NULL,cost INTEGER NOT NULL,"
                "wallet_stone INTEGER NOT NULL,level INTEGER NOT NULL,experience INTEGER NOT NULL,created_at TIMESTAMP)"
            )
            conn.execute(
                "CREATE TRIGGER fail_harvest_upgrade BEFORE INSERT ON mixelixir_harvest_level_upgrade_operations "
                "BEGIN SELECT RAISE(ABORT, 'failed'); END"
            )
        with self.assertRaises(db_backend.IntegrityError):
            self.upgrade("rollback")
        self.assertEqual(self.state(), (5000, 0, 900))


if __name__ == "__main__":
    unittest.main()
