from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

import nonebot

nonebot.init()

from nonebot_plugin_xiuxian_2.core.errors import DomainError
from nonebot_plugin_xiuxian_2.features._migrated_application import MigratedFeatureApplication
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork, OperationLedger
from nonebot_plugin_xiuxian_2.plugin import apply_platform_schema


class A1LedgerBusinessAtomicityTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.database = Path(self.temp.name) / "game.db"
        with DatabaseUnitOfWork(self.database) as uow:
            apply_platform_schema(uow)
            uow.execute("CREATE TABLE asset_wallet(user_id TEXT PRIMARY KEY, coin INTEGER NOT NULL)")
            uow.execute("INSERT INTO asset_wallet VALUES('u1', 100)")

    def _ledger_row(self, operation_id: str):
        with DatabaseUnitOfWork(self.database, read_only=True) as uow:
            return uow.query_one(
                "SELECT status,result_json FROM operation_ledger WHERE operation_id=?",
                (operation_id,),
            )

    def _coin(self) -> int:
        with DatabaseUnitOfWork(self.database, read_only=True) as uow:
            return uow.query_one("SELECT coin FROM asset_wallet WHERE user_id='u1'")["coin"]

    def test_uow_repository_crash_before_finish_leaves_no_started_row_and_no_partial_asset(self):
        class UowRepository:
            def execute_in_uow(self, uow, operation_id, user_id, action, payload):
                uow.execute("UPDATE asset_wallet SET coin=coin-30 WHERE user_id=?", (user_id,))
                # Simulate a crash right after business write and before ledger.finish.
                raise KeyboardInterrupt("simulated process death before ledger.finish")

            def execute(self, operation_id, user_id, action, payload):  # pragma: no cover - legacy path
                raise AssertionError("legacy non-UOW path must not be used when execute_in_uow exists")

        app = MigratedFeatureApplication(self.database, feature="demo", repository=UowRepository())
        with self.assertRaises(KeyboardInterrupt):
            app.execute(operation_id="op-crash", user_id="u1", payload={"action": "spend"})

        self.assertEqual(self._coin(), 100)
        self.assertIsNone(self._ledger_row("op-crash"))

    def test_uow_repository_success_commits_ledger_and_asset_together_once(self):
        class UowRepository:
            def execute_in_uow(self, uow, operation_id, user_id, action, payload):
                uow.execute("UPDATE asset_wallet SET coin=coin-40 WHERE user_id=?", (user_id,))
                return {"status": "applied", "coin_cost": 40}

        app = MigratedFeatureApplication(self.database, feature="demo", repository=UowRepository())
        outcome = app.execute(operation_id="op-ok", user_id="u1", payload={"action": "spend"})
        self.assertTrue(outcome.ok)
        self.assertEqual(self._coin(), 60)
        row = self._ledger_row("op-ok")
        self.assertEqual(row["status"], "applied")

        # Replay does not debit twice.
        replay = app.execute(operation_id="op-ok", user_id="u1", payload={"action": "spend"})
        self.assertTrue(replay.ok and replay.replayed)
        self.assertEqual(self._coin(), 60)

    def test_uow_repository_domain_rejection_rolls_back_partial_writes_and_records_rejected(self):
        class UowRepository:
            def execute_in_uow(self, uow, operation_id, user_id, action, payload):
                uow.execute("UPDATE asset_wallet SET coin=coin-20 WHERE user_id=?", (user_id,))
                # Business refusal with zero committed asset writes must preserve partial writes rolled back
                # if implemented via savepoint; otherwise return rejected before writing.
                return {"status": "insufficient", "reason": "coin_insufficient", "message": "余额不足"}

        app = MigratedFeatureApplication(self.database, feature="demo", repository=UowRepository())
        outcome = app.execute(operation_id="op-rej", user_id="u1", payload={"action": "spend"})
        self.assertFalse(outcome.ok)
        self.assertEqual(outcome.status, "rejected")
        self.assertEqual(self._coin(), 100)
        row = self._ledger_row("op-rej")
        self.assertEqual(row["status"], "rejected")
        replay = app.execute(operation_id="op-rej", user_id="u1", payload={"action": "spend"})
        self.assertEqual(replay.status, "rejected")
        self.assertTrue(replay.replayed)

    def test_uow_repository_raising_domain_error_rolls_back_all_without_stale_started_row(self):
        class UowRepository:
            def __init__(self):
                self.calls = 0

            def execute_in_uow(self, uow, operation_id, user_id, action, payload):
                self.calls += 1
                uow.execute("UPDATE asset_wallet SET coin=coin-25 WHERE user_id=?", (user_id,))
                if self.calls == 1:
                    raise DomainError("coin_write_rejected", "写入失败", {"reason": "coin_write_rejected", "subject": user_id})
                return {"status": "applied"}

        repo = UowRepository()
        app = MigratedFeatureApplication(self.database, feature="demo", repository=repo)
        with self.assertRaises(DomainError):
            app.execute(operation_id="op-dom-err", user_id="u1", payload={"action": "spend"})
        self.assertEqual(self._coin(), 100)
        self.assertIsNone(self._ledger_row("op-dom-err"))
        retried = app.execute(operation_id="op-dom-err", user_id="u1", payload={"action": "spend"})
        self.assertTrue(retried.ok)
        self.assertEqual(self._coin(), 75)

    def test_festival_lottery_and_community_claim_share_ledger_uow(self) -> None:
        from nonebot_plugin_xiuxian_2.features.activity.repository import ActivityRepository

        repo = ActivityRepository.__new__(ActivityRepository)
        # Verify ActivityRepository exposes uow-scoped execution for festival actions.
        self.assertTrue(callable(getattr(repo, "execute_in_uow", None)))
        self.assertTrue(callable(getattr(repo, "supports_uow_action", None)))
        self.assertTrue(repo.supports_uow_action("draw_activity_lottery"))
        self.assertTrue(repo.supports_uow_action("claim_community_rewards"))
        self.assertFalse(repo.supports_uow_action("claim_tasks"))


if __name__ == "__main__":
    unittest.main()


class A1LegacyUowCutoverTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.game = self.root / "game.db"
        self.player = self.root / "player.db"
        from nonebot_plugin_xiuxian_2.features.base.migrations import apply_base_player_rename_operations
        from nonebot_plugin_xiuxian_2.features.buff.migrations import apply_blessed_spot_operations
        from nonebot_plugin_xiuxian_2.features.map.migrations import apply_map_movement

        with DatabaseUnitOfWork(self.game, immediate=True) as uow:
            OperationLedger().ensure_schema(uow)
            apply_blessed_spot_operations(uow)
            apply_base_player_rename_operations(uow)
            apply_map_movement(uow)
            uow.execute("CREATE TABLE user_xiuxian(user_id TEXT PRIMARY KEY, user_name TEXT, stone INTEGER, exp INTEGER, power INTEGER, blessed_spot_flag INTEGER DEFAULT 0, blessed_spot_name TEXT, user_stamina INTEGER DEFAULT 20)")
            uow.execute("CREATE TABLE back(user_id TEXT, goods_id INTEGER, goods_name TEXT, goods_type TEXT, goods_num INTEGER, bind_num INTEGER DEFAULT 0, UNIQUE(user_id, goods_id))")
            uow.execute("INSERT INTO back(user_id,goods_id,goods_name,goods_type,goods_num,bind_num) VALUES('u1',20011,'易名符','道具',1,0)")
            uow.execute("INSERT INTO user_xiuxian(user_id,user_name,stone,exp,power,blessed_spot_flag,blessed_spot_name,user_stamina) VALUES('u1','旧道号',500,0,0,1,'旧名',20)")
        with DatabaseUnitOfWork(self.player, immediate=True) as uow:
            uow.execute("CREATE TABLE mix_elixir_info(user_id TEXT PRIMARY KEY, \"灵田数量\" TEXT)")
            uow.execute("INSERT INTO mix_elixir_info VALUES('u1','1')")
            uow.execute("CREATE TABLE map_status(user_id TEXT PRIMARY KEY, realm TEXT, heaven TEXT, node_id TEXT, visited_nodes TEXT)")
            uow.execute("INSERT INTO map_status VALUES('u1','凡界','一重天','n1','[\"n1\"]')")

    def _rows(self, db, sql):
        with DatabaseUnitOfWork(db, read_only=True) as uow:
            return uow.query_all(sql)

    def test_blessed_rename_commits_business_and_ledger_together_and_rolls_back_on_finish_failure(self):
        from unittest.mock import patch
        from nonebot_plugin_xiuxian_2.features.buff.application import BuffApplication

        app = BuffApplication(self.game, self.player)
        # Inject crash at ledger.finish inside the outer UOW.
        original_finish = app.ledger.finish

        def broken_finish(uow, outcome):
            uow.execute("UPDATE main.user_xiuxian SET blessed_spot_name='SHOULD_NOT_PERSIST' WHERE user_id='u1'")
            raise RuntimeError("lost ledger write")

        with patch.object(app.ledger, "finish", side_effect=broken_finish):
            with self.assertRaisesRegex(RuntimeError, "lost ledger write"):
                app.rename(operation_id="bless-r1", user_id="u1", expected_name="旧名", new_name="新名")

        self.assertEqual(self._rows(self.game, "SELECT blessed_spot_name FROM user_xiuxian WHERE user_id='u1'"), [{"blessed_spot_name": "旧名"}])
        self.assertEqual(self._rows(self.game, "SELECT * FROM blessed_spot_operations WHERE operation_id='bless-r1'"), [])
        # ledger.finish is mocked to fail for every transaction, so no partial started row survives rollback.
        self.assertEqual(self._rows(self.game, "SELECT status FROM operation_ledger WHERE operation_id='bless-r1'"), [])

        recovered = app.rename(operation_id="bless-r1", user_id="u1", expected_name="旧名", new_name="新名")
        self.assertTrue(recovered.ok, recovered)
        self.assertEqual(self._rows(self.game, "SELECT blessed_spot_name FROM user_xiuxian WHERE user_id='u1'"), [{"blessed_spot_name": "新名"}])
        replay = app.rename(operation_id="bless-r1", user_id="u1", expected_name="旧名", new_name="新名")
        self.assertTrue(replay.ok and replay.replayed)
        stale = app.rename(operation_id="bless-r2", user_id="u1", expected_name="旧名", new_name="另名")
        self.assertFalse(stale.ok)
        self.assertEqual(stale.code, "state_changed")
        self.assertEqual(stale.data.get("reason"), "blessed_name_changed")

    def test_blessed_upgrade_attaches_player_db_and_rolls_back_stone_and_level_on_failure(self):
        from unittest.mock import patch
        from nonebot_plugin_xiuxian_2.features.buff.application import BuffApplication

        app = BuffApplication(self.game, self.player)
        with patch.object(app.ledger, "finish", side_effect=RuntimeError("crash before commit")):
            with self.assertRaisesRegex(RuntimeError, "crash before commit"):
                app.upgrade_field(operation_id="bless-u1", user_id="u1", expected_level=1, stone_cost=200, max_level=10)

        self.assertEqual(self._rows(self.game, "SELECT stone FROM user_xiuxian WHERE user_id='u1'")[0]["stone"], 500)
        self.assertEqual(self._rows(self.player, 'SELECT "灵田数量" FROM mix_elixir_info WHERE user_id="u1"')[0]["灵田数量"], "1")

        ok = app.upgrade_field(operation_id="bless-u1", user_id="u1", expected_level=1, stone_cost=200, max_level=10)
        self.assertTrue(ok.ok, ok)
        self.assertEqual(self._rows(self.game, "SELECT stone FROM user_xiuxian WHERE user_id='u1'")[0]["stone"], 300)
        self.assertEqual(self._rows(self.player, 'SELECT "灵田数量" FROM mix_elixir_info WHERE user_id="u1"')[0]["灵田数量"], "2")

    def test_base_rename_uow_preserves_rejection_codes_and_atomicity(self):
        from nonebot_plugin_xiuxian_2.features.base.application import BaseApplication

        app = BaseApplication(self.game, self.player)
        unchanged = app.rename(operation_id="ren-u0", user_id="u1", rename_kind="user", new_name="旧道号", stone_cost=100)
        self.assertFalse(unchanged.ok)
        self.assertEqual(unchanged.code, "unchanged")

        applied = app.rename(operation_id="ren-u1", user_id="u1", rename_kind="user", new_name="新道号", item_id=20011)
        self.assertTrue(applied.ok, applied)
        replay = app.rename(operation_id="ren-u1", user_id="u1", rename_kind="user", new_name="新道号", item_id=20011)
        self.assertTrue(replay.ok and replay.replayed)
        self.assertEqual(self._rows(self.game, "SELECT goods_num FROM back WHERE user_id='u1' AND goods_id=20011")[0]["goods_num"], 0)
        self.assertEqual(len(self._rows(self.game, "SELECT * FROM operation_ledger WHERE operation_id='ren-u1' AND status='applied'")), 1)

    def test_map_move_shares_attached_uow_with_ledger_and_rollback(self):
        from unittest.mock import patch
        from nonebot_plugin_xiuxian_2.features.map.application import MapApplication

        app = MapApplication(self.game, self.player)
        kwargs = dict(
            expected_position={"realm": "凡界", "heaven": "一重天", "node_id": "n1"},
            target_position={"realm": "凡界", "heaven": "一重天", "node_id": "n2"},
            expected_stamina=20,
            cost=5,
        )
        with patch.object(app.ledger, "finish", side_effect=RuntimeError("move ledger failure")):
            with self.assertRaisesRegex(RuntimeError, "move ledger failure"):
                app.move(operation_id="mv-1", user_id="u1", **kwargs)
        self.assertEqual(self._rows(self.game, "SELECT user_stamina FROM user_xiuxian WHERE user_id='u1'")[0]["user_stamina"], 20)
        self.assertEqual(self._rows(self.player, "SELECT node_id FROM map_status WHERE user_id='u1'")[0]["node_id"], "n1")

        moved = app.move(operation_id="mv-1", user_id="u1", **kwargs)
        self.assertTrue(moved.ok, moved)
        self.assertEqual(self._rows(self.game, "SELECT user_stamina FROM user_xiuxian WHERE user_id='u1'")[0]["user_stamina"], 15)
        self.assertEqual(self._rows(self.player, "SELECT node_id FROM map_status WHERE user_id='u1'")[0]["node_id"], "n2")
