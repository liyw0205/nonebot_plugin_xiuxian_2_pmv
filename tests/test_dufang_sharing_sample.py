"""Sharing draws preserve membership, ordering, RNG state and read snapshots."""
from pathlib import Path
import random
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from nonebot_plugin_xiuxian_2.features.dufang.application import DufangApplication
from nonebot_plugin_xiuxian_2.features.dufang.sharing_preferences_repository import DufangSharingPreferencesSqlRepository
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork


class SharingSampleTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.database = Path(self.temporary.name) / "player.db"
        self.repository = DufangSharingPreferencesSqlRepository(self.database)

    def prepare(self, users):
        with sqlite3.connect(self.database) as connection:
            connection.execute("PRAGMA journal_mode=WAL")
            connection.execute("CREATE TABLE dufang_sharing_preferences(user_id TEXT PRIMARY KEY,enabled_at TEXT NOT NULL)")
            connection.executemany("INSERT INTO dufang_sharing_preferences VALUES(?,'now')", ((user,) for user in users))

    def test_exact_legacy_draw_and_random_tail_for_small_and_large_pools(self):
        self.prepare(["", " ", "self", "10", "2", *map(str, range(100, 160))])
        for excluded in ("self", " self ", "", "10", "absent"):
            legacy = [user for user in self.repository.enabled_users() if user != excluded]
            for count in (0, 1, 3, 100):
                for seed in range(12):
                    with self.subTest(excluded=excluded, count=count, seed=seed):
                        old, new = random.Random(seed), random.Random(seed)
                        expected = old.sample(legacy, min(count, len(legacy)))
                        actual = self.repository.sample_enabled_users(excluded, count, sample=new.sample)
                        self.assertEqual(actual, expected)
                        self.assertEqual(new.random(), old.random())

    def test_missing_file_or_schema_stays_unavailable_without_ddl(self):
        self.assertIsNone(self.repository.sample_enabled_users("u", 3, sample=random.sample))
        self.assertFalse(self.database.exists())
        with sqlite3.connect(self.database):
            pass
        self.assertIsNone(self.repository.sample_enabled_users("u", 3, sample=random.sample))
        with sqlite3.connect(self.database) as connection:
            self.assertEqual(connection.execute("SELECT name FROM sqlite_master").fetchall(), [])

    def test_empty_or_self_only_does_not_draw(self):
        self.prepare(["", "self"])
        with patch.object(random, "sample", side_effect=AssertionError("empty pool drew")) as sample:
            self.assertEqual(self.repository.sample_enabled_users("self", 3, sample=sample), [])

    def test_selected_rows_share_snapshot_and_later_request_sees_membership_change(self):
        self.prepare(["a", "b", "self"])

        def draw_and_change(population, count):
            with sqlite3.connect(self.database) as connection:
                connection.execute("DELETE FROM dufang_sharing_preferences WHERE user_id='a'")
                connection.execute("INSERT INTO dufang_sharing_preferences VALUES('c','later')")
            return [0, 1]

        self.assertEqual(self.repository.sample_enabled_users("self", 2, sample=draw_and_change), ["a", "b"])
        self.assertEqual(self.repository.sample_enabled_users("self", 2, sample=lambda _p, _k: [0, 1]), ["b", "c"])

    def test_only_count_and_selected_rows_are_materialized(self):
        self.prepare(map(str, range(1000)))
        original = DatabaseUnitOfWork.query_one
        fetched = []

        def observe(uow, sql, params=()):
            row = original(uow, sql, params)
            fetched.append(row)
            return row

        with patch.object(DatabaseUnitOfWork, "query_all", side_effect=AssertionError("full pool materialized")):
            with patch.object(DatabaseUnitOfWork, "query_one", observe):
                result = self.repository.sample_enabled_users("self", 3, sample=random.Random(52).sample)
        self.assertEqual(len(set(result)), 3)
        self.assertEqual(len(fetched), 4)

    def test_real_application_delegates_and_preserves_missing_player_database(self):
        self.prepare(["a", "b", "self"])
        app = DufangApplication(self.database.with_name("game.db"), self.database)
        self.assertEqual(app.random_sharing_user_ids("self", 2, sample=lambda _p, _k: [1, 0]), ["b", "a"])
        self.assertIsNone(DufangApplication(self.database.with_name("game.db")).random_sharing_user_ids("self", 3, sample=random.sample))


if __name__ == "__main__":
    unittest.main()
