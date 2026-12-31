from __future__ import annotations

import json
import sqlite3
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import patch

import nonebot

nonebot.init()

from nonebot_plugin_xiuxian_2.infrastructure.database.player_data_manager import (
    DocumentWriteRejected,
    PlayerDataManager,
)
from nonebot_plugin_xiuxian_2.features.boss import boss_limit as boss_limit_module


class A11PlayerDocAtomicityTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.db_path = self.root / "player.db"
        self.manager = PlayerDataManager.__new__(PlayerDataManager)
        self.manager.database_path = self.db_path
        self.manager.conn = self.manager.conn = self._connect()
        import threading

        self.manager._conn_lock = threading.RLock()
        self.manager.lock = self.manager._conn_lock
        self.manager._ensured_tables = set()
        self.manager._ensured_fields = set()
        self.manager._field_list_cache = {}
        self.manager._field_list_cache_charged_bytes = 0

    def _connect(self):
        from nonebot_plugin_xiuxian_2.infrastructure.database import backend as db_backend

        conn = db_backend.connect(self.db_path, check_same_thread=False)
        return conn

    def test_patch_doc_writes_json_fields_in_one_transaction(self) -> None:
        fields = ["boss_integral", "boss_stone", "boss_battle_count", "weekly_purchases"]
        data = {"boss_integral": 10, "boss_stone": 500, "boss_battle_count": 2, "weekly_purchases": {"a": 1}}

        def apply(doc):
            for k in fields:
                doc[k] = data[k]
            return True

        saved = self.manager.patch_doc("u1", "boss", fields, apply, default_factory=dict)
        self.assertEqual(saved["weekly_purchases"], {"a": 1})
        got = self.manager.get_fields("u1", "boss")
        self.assertEqual(got["weekly_purchases"], {"a": 1})
        self.assertEqual(got["boss_integral"], 10)

    def test_patch_doc_increments_json_counter_under_thread_contention(self) -> None:
        self.manager.patch_doc(
            "u1", "boss", ["weekly_purchases"],
            lambda doc: (doc.update(weekly_purchases={"x": 0}), True)[1],
            default_factory=lambda: {"weekly_purchases": {"x": 0}},
        )

        def bump(_):
            def mut(doc):
                weekly = dict(doc.get("weekly_purchases") or {})
                weekly["x"] = int(weekly.get("x") or 0) + 1
                doc["weekly_purchases"] = weekly
                return True

            self.manager.patch_doc("u1", "boss", ["weekly_purchases"], mut, default_factory=lambda: {"weekly_purchases": {}})

        with ThreadPoolExecutor(max_workers=6) as pool:
            list(pool.map(bump, range(30)))

        got = self.manager.get_fields("u1", "boss")
        self.assertEqual(got["weekly_purchases"]["x"], 30)

    def test_update_or_write_data_optional_cas(self) -> None:
        self.manager.update_or_write_data("u1", "boss", "weekly_purchases", {"x": 1})
        self.manager.update_or_write_data("u1", "boss", "weekly_purchases", {"x": 2}, expected_value={"x": 1})
        with self.assertRaises(DocumentWriteRejected):
            self.manager.update_or_write_data("u1", "boss", "weekly_purchases", {"x": 3}, expected_value={"x": 1})
        self.assertEqual(self.manager.get_fields("u1", "boss")["weekly_purchases"], {"x": 2})

    def test_boss_limit_uses_patch_doc_not_four_separate_updates(self) -> None:
        calls = []

        class SpyManager:
            def patch_doc(self, user_id, table, fields, mutator, default_factory=None):
                calls.append((user_id, table, tuple(fields)))
                doc = default_factory() if default_factory else {}
                doc["user_id"] = str(user_id)
                mutator(doc)
                return doc

            def update_or_write_data(self, *args, **kwargs):
                raise AssertionError("BossLimit must not call update_or_write_data 4 times")

        limiter = boss_limit_module.BossLimit()
        with patch.object(boss_limit_module, "_player_data_manager", return_value=SpyManager()):
            limiter._save_data("u1", dict(limiter.default_data))
            self.assertEqual(len(calls), 1)
            self.assertEqual(len(calls[0][2]), 4)

            calls.clear()
            limiter.update_integral("u1", 5)
            self.assertEqual(len(calls), 1)
            self.assertEqual(calls[0][2], ("boss_integral",))


if __name__ == "__main__":
    unittest.main()
