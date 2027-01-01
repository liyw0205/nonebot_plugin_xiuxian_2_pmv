from __future__ import annotations

import json
import sqlite3
import tempfile
import unittest
from datetime import datetime
from pathlib import Path

import nonebot

nonebot.init()

from nonebot_plugin_xiuxian_2.compatibility.legacy_base_breakthrough import (
    BreakthroughService as LegacyBreakthroughService,
)
from nonebot_plugin_xiuxian_2.core.numeric import (
    as_int_like,
    bind_sqlite_param,
    register_numeric_functions,
    require_exact_integer,
)
from nonebot_plugin_xiuxian_2.features.admin_asset.exp_repository import (
    AdminExpAdjustmentSqlRepository,
)
from nonebot_plugin_xiuxian_2.features.admin_asset.migrations import (
    apply_admin_exp_batch_adjustment,
)
from nonebot_plugin_xiuxian_2.features.base.breakthrough_relations import (
    DirectBreakthroughRelations,
)
from nonebot_plugin_xiuxian_2.features.base.breakthrough_repository import (
    BaseDirectBreakthroughSqlRepository,
)
from nonebot_plugin_xiuxian_2.features.base.economy_repository import (
    PlayerEconomySqlRepository,
)
from nonebot_plugin_xiuxian_2.features.base.migrations import (
    apply_base_direct_breakthrough_operations,
)
from nonebot_plugin_xiuxian_2.features.game_events.migrations import (
    apply_game_event_statistics_player,
)
from nonebot_plugin_xiuxian_2.infrastructure.database import (
    DatabaseCatalog,
    DatabaseUnitOfWork,
    ReadOnlyQuery,
)
from nonebot_plugin_xiuxian_2.infrastructure.database import backend as db_backend
from nonebot_plugin_xiuxian_2.infrastructure.database.game_repositories import (
    EconomyRepository,
)
from nonebot_plugin_xiuxian_2.infrastructure.database.game_storage import (
    TradeDataManager,
    XiuxianDateManage,
)
from nonebot_plugin_xiuxian_2.infrastructure.database.maintenance import (
    database_space,
    reclaim_space,
)


class A3JsonCasTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.trade_db = Path(self.temp.name) / "trade.db"
        with db_backend.transaction(self.trade_db) as conn:
            conn.execute(
                "CREATE TABLE guishi_info (user_id TEXT PRIMARY KEY, stored_stone INTEGER DEFAULT 0, items TEXT DEFAULT '{}')"
            )
            conn.execute(
                "CREATE TABLE auction_current ("
                "id TEXT PRIMARY KEY, item_id INTEGER NOT NULL, name TEXT NOT NULL, "
                "start_price INTEGER NOT NULL, current_price INTEGER NOT NULL, "
                "seller_id TEXT NOT NULL, seller_name TEXT NOT NULL, "
                "bids TEXT DEFAULT '{}', bid_times TEXT DEFAULT '{}', "
                "is_system INTEGER DEFAULT 0, last_bid_time REAL DEFAULT NULL)"
            )
            conn.execute("INSERT INTO guishi_info VALUES ('u1', 0, '{\"1001\": 1}')")
            conn.execute(
                "INSERT INTO auction_current VALUES ('a1', 1, 'item', 100, 100, 's1', 'seller', '{\"b1\": 100}', '{\"b1\": 1.0}', 0, 1.0)"
            )

        self.manager = TradeDataManager.__new__(TradeDataManager)
        self.manager.database_path = Path(self.temp.name)
        self.manager.trade_db_path = self.trade_db
        self.manager.conn = db_backend.connect(self.trade_db, check_same_thread=False)
        self.addCleanup(self.manager.conn.close)
        import threading
        self.manager._conn_lock = threading.RLock()
        self.manager.lock = self.manager._conn_lock
        self.manager._business_lock = threading.RLock()

    def test_add_and_remove_stored_item_merge_concurrent_external_write(self) -> None:
        original_state = self.manager._stored_items_state
        injected = {"done": False}

        def concurrent_state(user_id):
            result = original_state(user_id)
            if not injected["done"]:
                injected["done"] = True
                with db_backend.transaction(self.trade_db) as ext:
                    ext.execute(
                        "UPDATE guishi_info SET items=? WHERE user_id=?",
                        (json.dumps({"1001": 1, "2002": 3}), str(user_id)),
                    )
            return result

        self.manager._stored_items_state = concurrent_state
        self.manager.add_stored_item("u1", 3003, 2)
        self.assertEqual(self.manager.get_stored_items("u1"), {"1001": 1, "2002": 3, "3003": 2})

        injected["done"] = False

        def concurrent_remove_state(user_id):
            result = original_state(user_id)
            if not injected["done"]:
                injected["done"] = True
                with db_backend.transaction(self.trade_db) as ext:
                    ext.execute(
                        "UPDATE guishi_info SET items=? WHERE user_id=?",
                        (json.dumps({"1001": 1, "2002": 3, "3003": 2, "4004": 5}), str(user_id)),
                    )
            return result

        self.manager._stored_items_state = concurrent_remove_state
        self.manager.remove_stored_item("u1", 3003)
        self.assertEqual(self.manager.get_stored_items("u1"), {"1001": 1, "2002": 3, "4004": 5})

    def test_try_update_auction_bid_rejects_stale_bids_json_even_if_price_matches(self) -> None:
        # Simulate another process changing bids/bid_times at the same current_price
        with db_backend.transaction(self.trade_db) as ext:
            ext.execute(
                "UPDATE auction_current SET bids=?, bid_times=? WHERE id='a1'",
                ('{"b2": 100}', '{"b2": 2.0}'),
            )
        updated = self.manager.try_update_auction_bid(
            "a1",
            100,
            200,
            {"b3": 200},
            {"b3": 3.0},
            3.0,
            old_bids={"b1": 100},
        )
        self.assertFalse(updated)
        stored = self.manager.get_current_auction("a1")
        self.assertEqual(stored["bids"], {"b2": 100})
        self.assertEqual(stored["current_price"], 100)


class A4ExpIntStoreTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.game = self.root / "game.db"
        self.player = self.root / "player.db"
        with DatabaseUnitOfWork(self.game) as uow:
            uow.execute(
                "CREATE TABLE user_xiuxian ("
                "user_id TEXT PRIMARY KEY, level TEXT, exp NUMERIC, stone NUMERIC, "
                "hp NUMERIC, mp NUMERIC, atk NUMERIC, power NUMERIC, "
                "level_up_rate INTEGER DEFAULT 0, level_up_cd TEXT)"
            )
            uow.execute(
                "CREATE TABLE back (user_id TEXT, goods_id INTEGER, goods_name TEXT, "
                "goods_type TEXT, goods_num INTEGER, update_time TEXT, action_time TEXT, "
                "day_num INTEGER DEFAULT 0, all_num INTEGER DEFAULT 0, bind_num INTEGER DEFAULT 0, "
                "PRIMARY KEY(user_id, goods_id))"
            )
            apply_base_direct_breakthrough_operations(uow)
            apply_admin_exp_batch_adjustment(uow)
        with DatabaseUnitOfWork(self.player) as uow:
            from nonebot_plugin_xiuxian_2.features.base.migrations import (
                apply_base_direct_breakthrough_player,
            )
            apply_base_direct_breakthrough_player(uow)
            apply_game_event_statistics_player(uow)

    def _seed_user(self, user_id: str, exp_val: int) -> None:
        with DatabaseUnitOfWork(self.game) as uow:
            uow.execute(
                "INSERT INTO user_xiuxian VALUES(?, '筑基境初期', xiuxian_int_store(?,'exp','actor'), 0, 100, 100, 10, 100, 5, NULL)",
                (user_id, bind_sqlite_param(exp_val, exact=True)),
            )

    def _read_exp(self, user_id: str):
        with sqlite3.connect(self.game) as conn:
            val, kind = conn.execute(
                "SELECT exp, typeof(exp) FROM user_xiuxian WHERE user_id=?",
                (user_id,),
            ).fetchone()
        return require_exact_integer(val, field="exp", subject=user_id), kind

    def test_del_exp_decimal_preserves_huge_integer_exactness(self) -> None:
        huge = 10**25 + 12345
        self._seed_user("u_del", huge)
        mgr = XiuxianDateManage.__new__(XiuxianDateManage)
        mgr.database_path = self.game
        mgr.conn = db_backend.connect(self.game, check_same_thread=False)
        self.addCleanup(mgr.conn.close)
        import threading
        mgr._conn_lock = threading.RLock()
        mgr._read_cache = {}
        mgr._read_cache_lock = threading.RLock()
        mgr._read_cache_ttl = 0.0

        mgr.del_exp_decimal("u_del", huge)
        stored, kind = self._read_exp("u_del")
        self.assertEqual(stored, huge)
        self.assertEqual(kind, "blob")

    def test_legacy_base_breakthrough_preserves_huge_exp_exactness(self) -> None:
        huge = 10**25 + 12345
        self._seed_user("u_brk", huge)
        with DatabaseUnitOfWork(self.game) as uow:
            uow.execute("INSERT INTO back VALUES('u_brk', 1999, '渡厄丹', '丹药', 2, NULL, NULL, 0, 0, 0)")
        svc = LegacyBreakthroughService(self.game)
        res = svc.apply_tribulation_failure(
            "trib-1", "u_brk", "筑基境初期", huge, 100, 100, 5, 10, 1999, exp_gain=7
        )
        self.assertEqual(res.status, "applied")
        stored, kind = self._read_exp("u_brk")
        self.assertEqual(stored, huge + 7)
        self.assertEqual(kind, "blob")

        res_fail = svc.apply_failure(
            "dir-fail-1", "u_brk", "筑基境初期", huge + 7, 100, 100, 10, 5, 90, 90, 12
        )
        self.assertEqual(res_fail.status, "applied")
        stored2, kind2 = self._read_exp("u_brk")
        self.assertEqual(stored2, huge + 2)
        self.assertEqual(kind2, "blob")

    def test_base_breakthrough_repository_and_economy_preserve_huge_exp_exactness(self) -> None:
        huge = 10**25 + 12345
        self._seed_user("u_repo", huge)
        repo = BaseDirectBreakthroughSqlRepository(self.game)
        res = repo.apply(
            "repo-fail-1", "u_repo", "failure", "筑基境初期", "筑基境初期",
            huge, 100, 100, 5, exp_loss=100, new_hp=90, new_mp=90, new_rate=7,
            occurred_at=datetime(2026, 12, 31, 12, 0, 0),
        )
        self.assertTrue(res.applied)
        stored, kind = self._read_exp("u_repo")
        self.assertEqual(stored, huge - 100)
        self.assertEqual(kind, "blob")

        econ_repo = PlayerEconomySqlRepository(self.game)
        norm = econ_repo.normalize_experience("u_repo", huge - 100)
        self.assertEqual(norm.status, "unchanged")

        granted = econ_repo.grant_experience("u_repo", 9, max_exp=huge + 100, expected_exp=huge - 100)
        self.assertEqual(granted.status, "applied")
        stored_after_grant, kind_after_grant = self._read_exp("u_repo")
        self.assertEqual(stored_after_grant, huge - 91)
        self.assertEqual(kind_after_grant, "blob")

    def test_economy_repository_and_admin_batch_preserve_huge_exp_exactness(self) -> None:
        huge = 10**25 + 12345
        self._seed_user("u_econ", huge)
        with db_backend.connection(self.game) as conn:
            repo = EconomyRepository(lambda: db_backend.transaction(self.game), int, lambda **kw: None)
            repo.add_experience("u_econ", 111)
            stored, kind = self._read_exp("u_econ")
            self.assertEqual(stored, huge + 111)
            self.assertEqual(kind, "blob")

            repo.subtract_experience("u_econ", 11)
            stored2, kind2 = self._read_exp("u_econ")
            self.assertEqual(stored2, huge + 100)
            self.assertEqual(kind2, "blob")

        batch_res = AdminExpAdjustmentSqlRepository(self.game).adjust_all("batch-huge-1", "admin", 50)
        self.assertEqual(batch_res.status, "adjusted")
        stored3, kind3 = self._read_exp("u_econ")
        self.assertEqual(stored3, huge + 150)
        self.assertEqual(kind3, "blob")


class A6OpenSqliteTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.db_paths = {
            key: self.root / f"{key}.db"
            for key in ("game_db", "player_db", "trade_db", "impart_db", "message_db")
        }
        for path in self.db_paths.values():
            with db_backend.transaction(path) as conn:
                conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, val INTEGER)")
                conn.execute("INSERT INTO t VALUES (1, 1)")

    def test_readonly_and_catalog_set_busy_timeout(self) -> None:
        ro = ReadOnlyQuery(self.db_paths["game_db"])
        with ro._connect() as conn:
            timeout = conn.execute("PRAGMA busy_timeout").fetchone()[0]
            self.assertGreaterEqual(timeout, 30000)

        catalog = DatabaseCatalog.from_paths(self.db_paths)
        with catalog.readonly_connection("game_db") as conn:
            timeout = conn.execute("PRAGMA busy_timeout").fetchone()[0]
            self.assertGreaterEqual(timeout, 30000)

    def test_uow_sets_synchronous_normal(self) -> None:
        with DatabaseUnitOfWork(self.db_paths["game_db"], immediate=True) as uow:
            sync_mode = uow.query_one("PRAGMA synchronous")["synchronous"]
            self.assertEqual(sync_mode, 1)  # 1 == NORMAL

    def test_maintenance_and_game_resources_set_busy_timeout(self) -> None:
        from nonebot_plugin_xiuxian_2.infrastructure.database.maintenance import _ro
        with _ro(self.db_paths["game_db"]) as conn:
            timeout = conn.execute("PRAGMA busy_timeout").fetchone()[0]
            self.assertGreaterEqual(timeout, 30000)

        from nonebot_plugin_xiuxian_2.infrastructure.filesystem.game_resources import UpdateManager
        with UpdateManager._open_backup_sqlite(self.db_paths["game_db"], read_only=True) as conn:
            timeout = conn.execute("PRAGMA busy_timeout").fetchone()[0]
            self.assertGreaterEqual(timeout, 30000)


if __name__ == "__main__":
    unittest.main()
