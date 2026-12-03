import asyncio
import tempfile
import unittest
from pathlib import Path

import nonebot

from nonebot_plugin_xiuxian_2.bootstrap import build_runtime_context
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork
from nonebot_plugin_xiuxian_2.infrastructure.database import OperationLedger, OutboxStore
from nonebot_plugin_xiuxian_2.plugin import build_lifecycle
from tests.bootstrap import copy_static_data


class PlatformLedgerMigrationTests(unittest.TestCase):
    def test_ledger_read_does_not_create_schema_before_startup(self):
        with tempfile.TemporaryDirectory() as directory:
            database = Path(directory) / "empty.db"
            with DatabaseUnitOfWork(database) as uow:
                with self.assertRaises(Exception):
                    OperationLedger().get(uow, "missing", "test.action")
                table = uow.query_one(
                    "SELECT name FROM sqlite_master WHERE type='table' AND name='operation_ledger'"
                )
            self.assertIsNone(table)

    def test_outbox_read_does_not_create_schema_before_startup(self):
        with tempfile.TemporaryDirectory() as directory:
            database = Path(directory) / "empty.db"
            with DatabaseUnitOfWork(database) as uow:
                with self.assertRaises(Exception):
                    OutboxStore().pending(uow)
                table = uow.query_one(
                    "SELECT name FROM sqlite_master WHERE type='table' AND name='domain_outbox'"
                )
            self.assertIsNone(table)

    def test_startup_creates_shared_schema_for_every_database(self):
        with tempfile.TemporaryDirectory() as directory:
            data_dir = Path(directory) / "data"
            copy_static_data(Path(__file__).resolve().parents[1] / "data" / "xiuxian", data_dir)
            lifecycle, _, context = build_lifecycle(
                build_runtime_context(data_dir=data_dir, legacy_startup=False)
            )
            state = asyncio.run(lifecycle.start())
            try:
                self.assertEqual(state.phase.value, "ready", state.error)
                for spec in context.database.specs():
                    with DatabaseUnitOfWork(spec.path) as uow:
                        rows = uow.query_all(
                            "SELECT name FROM sqlite_master WHERE type='table' "
                            "AND name IN ('operation_ledger', 'operation_audit', 'domain_outbox')"
                        )
                        index = uow.query_one(
                            "SELECT name FROM sqlite_master WHERE type='index' "
                            "AND name='operation_audit_operation_action'"
                        )
                    self.assertEqual({row["name"] for row in rows}, {"operation_ledger", "operation_audit", "domain_outbox"})
                    self.assertIsNotNone(index, spec.key)
            finally:
                asyncio.run(lifecycle.shutdown())

    def test_startup_routes_arena_weekly_rank_schema_to_player_database(self):
        with tempfile.TemporaryDirectory() as directory:
            data_dir = Path(directory) / "data"
            copy_static_data(Path(__file__).resolve().parents[1] / "data" / "xiuxian", data_dir)
            lifecycle, _, context = build_lifecycle(
                build_runtime_context(data_dir=data_dir, legacy_startup=False)
            )
            state = asyncio.run(lifecycle.start())
            try:
                self.assertEqual(state.phase.value, "ready")
                names = (
                    "arena_weekly_rank_reduction_operations",
                    "arena_weekly_rank_reduction_targets",
                )
                for spec in context.database.specs():
                    with DatabaseUnitOfWork(spec.path) as uow:
                        rows = uow.query_all(
                            "SELECT name FROM sqlite_master WHERE type='table' AND name IN (?, ?)",
                            names,
                        )
                    expected = set(names) if spec.key == "player_db" else set()
                    self.assertEqual({row["name"] for row in rows}, expected)
            finally:
                asyncio.run(lifecycle.shutdown())

    def test_startup_routes_arena_daily_reward_schemas_to_owned_databases(self):
        with tempfile.TemporaryDirectory() as directory:
            data_dir = Path(directory) / "data"
            copy_static_data(Path(__file__).resolve().parents[1] / "data" / "xiuxian", data_dir)
            lifecycle, _, context = build_lifecycle(
                build_runtime_context(data_dir=data_dir, legacy_startup=False)
            )
            state = asyncio.run(lifecycle.start())
            try:
                self.assertEqual(state.phase.value, "ready")
                for spec in context.database.specs():
                    with DatabaseUnitOfWork(spec.path) as uow:
                        operations = uow.query_one(
                            "SELECT name FROM sqlite_master WHERE type='table' "
                            "AND name='arena_season_reward_operations'"
                        )
                        arena_columns = {
                            str(row[1]) for row in uow.execute("PRAGMA table_info(arena)").fetchall()
                        }
                    if spec.key == "game_db":
                        self.assertIsNotNone(operations)
                    else:
                        self.assertIsNone(operations)
                    if spec.key == "player_db":
                        self.assertTrue(
                            {
                                "daily_challenges_used",
                                "daily_extra_challenges",
                                "daily_challenge_buys",
                                "last_reset_date",
                                "last_buy_date",
                            }.issubset(arena_columns)
                        )
            finally:
                asyncio.run(lifecycle.shutdown())

    def test_startup_routes_arena_state_schema_only_to_player_database(self):
        with tempfile.TemporaryDirectory() as directory:
            data_dir = Path(directory) / "data"
            copy_static_data(Path(__file__).resolve().parents[1] / "data" / "xiuxian", data_dir)
            lifecycle, _, context = build_lifecycle(
                build_runtime_context(data_dir=data_dir, legacy_startup=False)
            )
            state = asyncio.run(lifecycle.start())
            try:
                self.assertEqual(state.phase.value, "ready")
                required = {
                    "score", "total_wins", "total_losses", "daily_challenges_used",
                    "daily_extra_challenges", "daily_challenge_buys", "last_reset_date",
                    "last_buy_date", "last_challenge_time", "win_streak", "max_win_streak",
                    "rank", "honor_points", "total_honor_earned", "weekly_purchases",
                }
                for spec in context.database.specs():
                    with DatabaseUnitOfWork(spec.path) as uow:
                        operation = uow.query_one(
                            "SELECT name FROM sqlite_master WHERE type='table' "
                            "AND name='arena_state_operations'"
                        )
                        columns = {str(row[1]) for row in uow.execute("PRAGMA table_info(arena)").fetchall()}
                    if spec.key == "player_db":
                        self.assertIsNotNone(operation)
                        self.assertTrue(required.issubset(columns))
                    else:
                        self.assertIsNone(operation)
            finally:
                asyncio.run(lifecycle.shutdown())

    def test_startup_routes_tower_state_schema_only_to_player_database(self):
        with tempfile.TemporaryDirectory() as directory:
            data_dir = Path(directory) / "data"
            copy_static_data(Path(__file__).resolve().parents[1] / "data" / "xiuxian", data_dir)
            lifecycle, _, context = build_lifecycle(
                build_runtime_context(data_dir=data_dir, legacy_startup=False)
            )
            state = asyncio.run(lifecycle.start())
            try:
                self.assertEqual(state.phase.value, "ready")
                required = {"current_floor", "max_floor", "score", "weekly_purchases"}
                for spec in context.database.specs():
                    with DatabaseUnitOfWork(spec.path) as uow:
                        operation = uow.query_one(
                            "SELECT name FROM sqlite_master WHERE type='table' "
                            "AND name='tower_state_operations'"
                        )
                        columns = {str(row[1]) for row in uow.execute("PRAGMA table_info(tower)").fetchall()}
                    if spec.key == "player_db":
                        self.assertIsNotNone(operation)
                        self.assertTrue(required.issubset(columns))
                    else:
                        self.assertIsNone(operation)
            finally:
                asyncio.run(lifecycle.shutdown())

    def test_startup_routes_training_state_schema_only_to_player_database(self):
        with tempfile.TemporaryDirectory() as directory:
            data_dir = Path(directory) / "data"
            copy_static_data(Path(__file__).resolve().parents[1] / "data" / "xiuxian", data_dir)
            lifecycle, _, context = build_lifecycle(
                build_runtime_context(data_dir=data_dir, legacy_startup=False)
            )
            state = asyncio.run(lifecycle.start())
            try:
                self.assertEqual(state.phase.value, "ready")
                for spec in context.database.specs():
                    with DatabaseUnitOfWork(spec.path) as uow:
                        operation = uow.query_one(
                            "SELECT name FROM sqlite_master WHERE type='table' "
                            "AND name='training_state_operations'"
                        )
                    if spec.key == "player_db":
                        self.assertIsNotNone(operation)
                    else:
                        self.assertIsNone(operation)
            finally:
                asyncio.run(lifecycle.shutdown())

    def test_startup_routes_work_daily_refresh_reset_schema_to_game_database(self):
        with tempfile.TemporaryDirectory() as directory:
            data_dir = Path(directory) / "data"
            copy_static_data(Path(__file__).resolve().parents[1] / "data" / "xiuxian", data_dir)
            lifecycle, _, context = build_lifecycle(
                build_runtime_context(data_dir=data_dir, legacy_startup=False)
            )
            state = asyncio.run(lifecycle.start())
            try:
                self.assertEqual(state.phase.value, "ready")
                for spec in context.database.specs():
                    with DatabaseUnitOfWork(spec.path) as uow:
                        operations = uow.query_one(
                            "SELECT name FROM sqlite_master WHERE type='table' "
                            "AND name='work_daily_refresh_reset_operations'"
                        )
                        targets = uow.query_one(
                            "SELECT name FROM sqlite_master WHERE type='table' "
                            "AND name='work_daily_refresh_reset_targets'"
                        )
                    if spec.key == "game_db":
                        self.assertIsNotNone(operations)
                        self.assertIsNotNone(targets)
                    else:
                        self.assertIsNone(operations)
                        self.assertIsNone(targets)
            finally:
                asyncio.run(lifecycle.shutdown())

    def test_startup_routes_puppet_status_column_to_game_database(self):
        try:
            nonebot.get_driver()
        except ValueError:
            nonebot.init()
        with tempfile.TemporaryDirectory() as directory:
            data_dir = Path(directory) / "data"
            copy_static_data(Path(__file__).resolve().parents[1] / "data" / "xiuxian", data_dir)
            lifecycle, _, context = build_lifecycle(
                build_runtime_context(data_dir=data_dir, legacy_startup=False)
            )
            with DatabaseUnitOfWork(context.database.path("game_db"), immediate=True) as uow:
                uow.execute("CREATE TABLE user_xiuxian(user_id TEXT PRIMARY KEY,stone INTEGER,is_ban INTEGER DEFAULT 0)")
            state = asyncio.run(lifecycle.start())
            try:
                self.assertEqual(state.phase.value, "ready", state.error)
                for spec in context.database.specs():
                    with DatabaseUnitOfWork(spec.path) as uow:
                        columns = {
                            str(row["name"]).casefold()
                            for row in uow.query_all('PRAGMA main.table_info("user_xiuxian")')
                        }
                    if spec.key == "game_db":
                        self.assertIn("puppet_status", columns)
                    else:
                        self.assertNotIn("puppet_status", columns)
            finally:
                asyncio.run(lifecycle.shutdown())

    def test_startup_routes_activity_claim_all_schema_to_game_database(self):
        with tempfile.TemporaryDirectory() as directory:
            data_dir = Path(directory) / "data"
            copy_static_data(Path(__file__).resolve().parents[1] / "data" / "xiuxian", data_dir)
            lifecycle, _, context = build_lifecycle(
                build_runtime_context(data_dir=data_dir, legacy_startup=False)
            )
            state = asyncio.run(lifecycle.start())
            try:
                self.assertEqual(state.phase.value, "ready")
                for spec in context.database.specs():
                    with DatabaseUnitOfWork(spec.path) as uow:
                        operations = uow.query_one("SELECT name FROM sqlite_master WHERE type='table' AND name='activity_claim_all_operations'")
                        steps = uow.query_one("SELECT name FROM sqlite_master WHERE type='table' AND name='activity_claim_all_steps'")
                        backfill = uow.query_one("SELECT version FROM schema_migrations WHERE version='activity_reward.003'")
                        task_claim = uow.query_one("SELECT version FROM schema_migrations WHERE version='activity_reward.004'")
                        task_receipts = uow.query_one("SELECT version FROM schema_migrations WHERE version='activity_reward.005'")
                        pass_claim = uow.query_one("SELECT version FROM schema_migrations WHERE version='activity_reward.006'")
                        pass_receipts = uow.query_one("SELECT version FROM schema_migrations WHERE version='activity_reward.007'")
                        boss_milestone_claim = uow.query_one("SELECT version FROM schema_migrations WHERE version='activity_reward.008'")
                        boss_milestone_receipts = uow.query_one("SELECT version FROM schema_migrations WHERE version='activity_reward.009'")
                        boss_rank_claim = uow.query_one("SELECT version FROM schema_migrations WHERE version='activity_reward.010'")
                        boss_rank_receipts = uow.query_one("SELECT version FROM schema_migrations WHERE version='activity_reward.011'")
                        pass_operations = uow.query_one(
                            "SELECT name FROM sqlite_master WHERE type='table' AND name='activity_pass_reward_claim_operations'"
                        )
                        pass_reservations = uow.query_one(
                            "SELECT name FROM sqlite_master WHERE type='table' AND name='activity_pass_reward_claim_reservations'"
                        )
                        boss_milestone_operations = uow.query_one(
                            "SELECT name FROM sqlite_master WHERE type='table' AND name='activity_boss_milestone_claim_operations'"
                        )
                        boss_milestone_reservations = uow.query_one(
                            "SELECT name FROM sqlite_master WHERE type='table' AND name='activity_boss_milestone_claim_reservations'"
                        )
                        boss_rank_operations = uow.query_one(
                            "SELECT name FROM sqlite_master WHERE type='table' AND name='activity_boss_rank_claim_operations'"
                        )
                        boss_rank_reservations = uow.query_one(
                            "SELECT name FROM sqlite_master WHERE type='table' AND name='activity_boss_rank_claim_reservations'"
                        )
                    if spec.key == "game_db":
                        self.assertIsNotNone(operations)
                        self.assertIsNotNone(steps)
                        self.assertIsNotNone(backfill)
                        self.assertIsNotNone(task_claim)
                        self.assertIsNotNone(task_receipts)
                        self.assertIsNotNone(pass_claim)
                        self.assertIsNotNone(pass_receipts)
                        self.assertIsNotNone(pass_operations)
                        self.assertIsNotNone(pass_reservations)
                        self.assertIsNotNone(boss_milestone_claim)
                        self.assertIsNotNone(boss_milestone_receipts)
                        self.assertIsNotNone(boss_milestone_operations)
                        self.assertIsNotNone(boss_milestone_reservations)
                        self.assertIsNotNone(boss_rank_claim)
                        self.assertIsNotNone(boss_rank_receipts)
                        self.assertIsNotNone(boss_rank_operations)
                        self.assertIsNotNone(boss_rank_reservations)
                        self.assertIsNone(context.services["activity_reward"].repository)
                    else:
                        self.assertIsNone(operations)
                        self.assertIsNone(steps)
                        self.assertIsNone(backfill)
                        self.assertIsNone(task_claim)
                        self.assertIsNone(task_receipts)
                        self.assertIsNone(pass_claim)
                        self.assertIsNone(pass_receipts)
                        self.assertIsNone(pass_operations)
                        self.assertIsNone(pass_reservations)
                        self.assertIsNone(boss_milestone_claim)
                        self.assertIsNone(boss_milestone_receipts)
                        self.assertIsNone(boss_milestone_operations)
                        self.assertIsNone(boss_milestone_reservations)
                        self.assertIsNone(boss_rank_claim)
                        self.assertIsNone(boss_rank_receipts)
                        self.assertIsNone(boss_rank_operations)
                        self.assertIsNone(boss_rank_reservations)
            finally:
                asyncio.run(lifecycle.shutdown())

    def test_startup_routes_map_interactive_resource_schema_to_expected_databases(self):
        with tempfile.TemporaryDirectory() as directory:
            data_dir = Path(directory) / "data"
            copy_static_data(Path(__file__).resolve().parents[1] / "data" / "xiuxian", data_dir)
            lifecycle, _, context = build_lifecycle(
                build_runtime_context(data_dir=data_dir, legacy_startup=False)
            )
            state = asyncio.run(lifecycle.start())
            try:
                self.assertEqual(state.phase.value, "ready")
                for spec in context.database.specs():
                    with DatabaseUnitOfWork(spec.path) as uow:
                        start = uow.query_one("SELECT name FROM sqlite_master WHERE type='table' AND name='map_interactive_start_operations'")
                        player = uow.query_one("SELECT name FROM sqlite_master WHERE type='table' AND name='map_interactive_actions'")
                        reward = uow.query_one("SELECT name FROM sqlite_master WHERE type='table' AND name='map_resource_reward_operations'")
                    if spec.key == "game_db":
                        self.assertIsNotNone(start)
                        self.assertIsNotNone(reward)
                    else:
                        self.assertIsNone(start)
                        self.assertIsNone(reward)
                    if spec.key == "player_db":
                        self.assertIsNotNone(player)
                    else:
                        self.assertIsNone(player)
            finally:
                asyncio.run(lifecycle.shutdown())

    def test_startup_routes_dungeon_team_schema_to_player_database(self):
        with tempfile.TemporaryDirectory() as directory:
            data_dir = Path(directory) / "data"
            copy_static_data(Path(__file__).resolve().parents[1] / "data" / "xiuxian", data_dir)
            lifecycle, _, context = build_lifecycle(
                build_runtime_context(data_dir=data_dir, legacy_startup=False)
            )
            state = asyncio.run(lifecycle.start())
            try:
                self.assertEqual(state.phase.value, "ready")
                for spec in context.database.specs():
                    with DatabaseUnitOfWork(spec.path) as uow:
                        operations = uow.query_one("SELECT name FROM sqlite_master WHERE type='table' AND name='dungeon_team_operations'")
                        invites = uow.query_one("SELECT name FROM sqlite_master WHERE type='table' AND name='dungeon_team_invites'")
                    if spec.key == "player_db":
                        self.assertIsNotNone(operations)
                        self.assertIsNotNone(invites)
                    else:
                        self.assertIsNone(operations)
                        self.assertIsNone(invites)
            finally:
                asyncio.run(lifecycle.shutdown())


if __name__ == "__main__":
    unittest.main()
