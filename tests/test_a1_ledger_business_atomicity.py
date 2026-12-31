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
