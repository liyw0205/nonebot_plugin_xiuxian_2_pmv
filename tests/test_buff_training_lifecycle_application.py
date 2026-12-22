import json
import tempfile
import unittest
from datetime import datetime, timedelta
from pathlib import Path

from nonebot_plugin_xiuxian_2.core.errors import OperationConflictError
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork, OperationLedger
from nonebot_plugin_xiuxian_2.features.tasks.migrations import apply_task_progress
from nonebot_plugin_xiuxian_2.features.buff.application import BuffApplication
from nonebot_plugin_xiuxian_2.features.buff.migrations import apply_normal_training_game, apply_normal_training_player
from nonebot_plugin_xiuxian_2.features.buff.training_complete_repository import NormalTrainingCompleteSqlRepository
from nonebot_plugin_xiuxian_2.features.buff.training_start_repository import NormalTrainingStartSqlRepository
from tests.test_db_backend import db_backend


class FixedClock:
    def now(self):
        return self.current

    def __init__(self):
        self.current = datetime(2026, 1, 4, 12, 0)


class NormalTrainingLifecycleApplicationTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        root = Path(self.temp.name)
        self.game, self.player = root / "game.db", root / "player.db"
        with db_backend.transaction(self.game) as conn:
            conn.execute(
                "CREATE TABLE user_xiuxian(user_id TEXT,exp INTEGER,stone INTEGER,"
                "hp INTEGER,mp INTEGER,atk INTEGER,power INTEGER)"
            )
            conn.execute(
                "CREATE TABLE user_cd(user_id TEXT,type INTEGER,create_time TEXT,scheduled_time TEXT)"
            )
            conn.executemany(
                "INSERT INTO user_xiuxian VALUES(?,?,?,?,?,?,?)",
                [("cultivator", 100, 50, 1, 2, 3, 4), ("miner", 0, 20, 0, 0, 0, 0)],
            )
            conn.executemany(
                "INSERT INTO user_cd VALUES(?,0,0,NULL)",
                [("cultivator",), ("miner",)],
            )
        with DatabaseUnitOfWork(self.game) as uow:
            OperationLedger(clock=FixedClock()).ensure_schema(uow)
            apply_normal_training_game(uow)
        with DatabaseUnitOfWork(self.player) as uow:
            apply_normal_training_player(uow)
            apply_task_progress(uow)
        self.clock = FixedClock()
        self.application = BuffApplication(self.game, self.player, clock=self.clock)

    def tearDown(self):
        self.temp.cleanup()

    def test_cultivation_completion_is_replayable_with_stats_and_weekly_task(self):
        started = self.application.training_start(
            operation_id="cultivation-op", user_id="cultivator", kind="cultivation",
            expected_exp=100, expected_stone=50, reward=30, exp_cap=120,
            power_multiplier=2,
        )
        self.assertTrue(started.ok)
        self.assertEqual("started", started.data["status"])
        self.clock.current += timedelta(seconds=60)

        completed = self.application.training_complete(
            operation_id="cultivation-op", user_id="cultivator", task_period="2026-W01"
        )
        replay = self.application.training_complete(
            operation_id="cultivation-op", user_id="cultivator", task_period="2026-W02"
        )
        self.assertTrue(completed.ok)
        self.assertEqual(20, completed.data["exp_gain"])
        self.assertTrue(replay.ok)
        self.assertTrue(replay.replayed)

        with db_backend.connection(self.game) as conn:
            self.assertEqual(
                (120, 11, 7, 10, 240),
                tuple(conn.execute(
                    "SELECT exp,hp,mp,atk,power FROM user_xiuxian WHERE user_id='cultivator'"
                ).fetchone()),
            )
            self.assertEqual(0, conn.execute(
                "SELECT type FROM user_cd WHERE user_id='cultivator'"
            ).fetchone()[0])
        with db_backend.connection(self.player) as conn:
            self.assertEqual(
                (1, 20),
                tuple(conn.execute(
                    'SELECT "修炼次数","修炼修为" FROM statistics WHERE user_id=?',
                    ("cultivator",),
                ).fetchone()),
            )
            task = conn.execute(
                "SELECT weekly_period,weekly_progress FROM xiuxian_tasks WHERE user_id=?",
                ("cultivator",),
            ).fetchone()
            self.assertEqual("2026-W01", task[0])
        self.assertEqual(1, json.loads(task[1])["weekly_out_closing"])

    def test_early_completion_is_retryable_with_the_same_operation(self):
        started = self.application.training_start(
            operation_id="early-complete", user_id="cultivator", kind="cultivation",
            expected_exp=100, expected_stone=50, reward=30, exp_cap=120,
            power_multiplier=2,
        )
        self.assertTrue(started.ok)

        early = self.application.training_complete(
            operation_id="early-complete", user_id="cultivator", task_period="2026-W01"
        )
        self.assertFalse(early.ok)
        self.assertEqual("not_due", early.code)
        self.assertEqual("training_not_due", early.data["reason"])
        self.assertEqual("early-complete", early.data["subject"])
        with DatabaseUnitOfWork(self.game, read_only=True) as uow:
            self.assertIsNone(uow.query_one(
                "SELECT 1 FROM operation_ledger WHERE operation_id='early-complete' "
                "AND action='buff.training_complete'"
            ))
            self.assertEqual("pending", uow.query_one(
                "SELECT status FROM normal_training_operations WHERE operation_id='early-complete'"
            )["status"])

        self.clock.current += timedelta(seconds=60)
        due = self.application.training_complete(
            operation_id="early-complete", user_id="cultivator", task_period="2026-W01"
        )
        self.assertTrue(due.ok)
        self.assertEqual(20, due.data["exp_gain"])

    def test_completion_rejects_a_changed_scheduled_time(self):
        self.application.training_start(
            operation_id="changed-schedule", user_id="cultivator", kind="cultivation",
            expected_exp=100, expected_stone=50, reward=20, exp_cap=500,
            power_multiplier=2,
        )
        with db_backend.transaction(self.game) as conn:
            conn.execute(
                "UPDATE user_cd SET scheduled_time='2026-01-04 12:02:00' "
                "WHERE user_id='cultivator'"
            )
        self.clock.current += timedelta(seconds=60)

        rejected = self.application.training_complete(
            operation_id="changed-schedule", user_id="cultivator", task_period="2026-W01"
        )

        self.assertFalse(rejected.ok)
        self.assertEqual("training_schedule_changed", rejected.data["reason"])
        with db_backend.connection(self.game) as conn:
            self.assertEqual(100, conn.execute(
                "SELECT exp FROM user_xiuxian WHERE user_id='cultivator'"
            ).fetchone()[0])
            self.assertEqual("pending", conn.execute(
                "SELECT status FROM normal_training_operations WHERE operation_id='changed-schedule'"
            ).fetchone()[0])

    def test_rejected_start_receipt_replays_before_replanning(self):
        with db_backend.transaction(self.game) as conn:
            conn.execute("UPDATE user_cd SET type=1 WHERE user_id='cultivator'")
        rejected = self.application.training_start(
            operation_id="rejected-start", user_id="cultivator", kind="cultivation",
            expected_exp=100, expected_stone=50, reward=30, exp_cap=120,
            power_multiplier=2,
        )
        self.assertFalse(rejected.ok)
        self.assertEqual("state_changed", rejected.code)

        replay = self.application.training_replay(
            operation_id="rejected-start", user_id="cultivator"
        )
        self.assertEqual("rejected", replay.status)
        self.assertTrue(replay.replayed)
        self.assertEqual("state_changed", replay.code)
        self.assertEqual("cultivator", replay.data["user_id"])

        with self.assertRaises(OperationConflictError):
            self.application.training_replay(
                operation_id="rejected-start", user_id="another-player"
            )

    def test_legacy_rejected_start_receipt_replays_from_historical_operation_id(self):
        operation_id = "training:real-message:normal:cultivator"
        with db_backend.transaction(self.game) as conn:
            conn.execute("UPDATE user_cd SET type=1 WHERE user_id='cultivator'")
        self.application.training_start(
            operation_id=operation_id, user_id="cultivator", kind="cultivation",
            expected_exp=100, expected_stone=50, reward=30, exp_cap=120,
            power_multiplier=2,
        )
        with DatabaseUnitOfWork(self.game) as uow:
            receipt = json.loads(uow.query_one(
                "SELECT result_json FROM operation_ledger WHERE operation_id=? "
                "AND action='buff.training_start'", (operation_id,),
            )["result_json"])
            receipt["data"].pop("user_id")
            uow.execute(
                "UPDATE operation_ledger SET result_json=? WHERE operation_id=? "
                "AND action='buff.training_start'",
                (json.dumps(receipt, ensure_ascii=False, sort_keys=True), operation_id),
            )

        replay = self.application.training_replay(
            operation_id=operation_id, user_id="cultivator"
        )
        self.assertEqual("rejected", replay.status)
        self.assertTrue(replay.replayed)
        self.assertEqual("state_changed", replay.code)

        with DatabaseUnitOfWork(self.game) as uow:
            uow.execute(
                "UPDATE operation_ledger SET result_json=NULL WHERE operation_id=? "
                "AND action='buff.training_start'",
                (operation_id,),
            )
        with self.assertRaises(OperationConflictError):
            self.application.training_replay(
                operation_id=operation_id, user_id="cultivator"
            )

    def test_mining_completion_projects_legacy_stats_without_weekly_task(self):
        started = self.application.training_start(
            operation_id="mining-op", user_id="miner", kind="mining",
            expected_exp=0, expected_stone=20, reward=500, exp_cap=0,
            power_multiplier=1,
        )
        self.clock.current += timedelta(seconds=60)
        completed = self.application.training_complete(
            operation_id="mining-op", user_id="miner", task_period="2026-W01"
        )
        self.assertTrue(started.ok)
        self.assertTrue(completed.ok)
        self.assertEqual(500, completed.data["stone_gain"])
        with db_backend.connection(self.game) as conn:
            self.assertEqual(520, conn.execute(
                "SELECT stone FROM user_xiuxian WHERE user_id='miner'"
            ).fetchone()[0])
        with db_backend.connection(self.player) as conn:
            self.assertEqual(
                (1, 500),
                tuple(conn.execute(
                    'SELECT "凡人挖矿次数","灵石获取" FROM statistics WHERE user_id=?',
                    ("miner",),
                ).fetchone()),
            )
            self.assertIsNone(conn.execute(
                "SELECT 1 FROM xiuxian_tasks WHERE user_id='miner'"
            ).fetchone())

    def test_late_receipt_failure_rolls_back_all_lifecycle_effects_and_can_retry(self):
        self.application.training_start(
            operation_id="late-failure", user_id="cultivator", kind="cultivation",
            expected_exp=100, expected_stone=50, reward=10, exp_cap=200,
            power_multiplier=2,
        )
        self.clock.current += timedelta(seconds=60)
        with db_backend.transaction(self.game) as conn:
            conn.execute(
                "CREATE TRIGGER fail_training_receipt "
                "BEFORE UPDATE OF status ON normal_training_operations "
                "WHEN NEW.status='applied' BEGIN SELECT RAISE(ABORT,'receipt failure'); END"
            )
        with self.assertRaises(Exception):
            self.application.training_complete(
                operation_id="late-failure", user_id="cultivator", task_period="2026-W01"
            )
        with db_backend.connection(self.game) as conn:
            self.assertEqual(100, conn.execute(
                "SELECT exp FROM user_xiuxian WHERE user_id='cultivator'"
            ).fetchone()[0])
            self.assertEqual(5, conn.execute(
                "SELECT type FROM user_cd WHERE user_id='cultivator'"
            ).fetchone()[0])
            self.assertEqual("pending", conn.execute(
                "SELECT status FROM normal_training_operations WHERE operation_id='late-failure'"
            ).fetchone()[0])
            conn.execute("DROP TRIGGER fail_training_receipt")
        with db_backend.connection(self.player) as conn:
            self.assertIsNone(conn.execute(
                "SELECT 1 FROM statistics WHERE user_id='cultivator'"
            ).fetchone())
            self.assertIsNone(conn.execute(
                "SELECT 1 FROM xiuxian_tasks WHERE user_id='cultivator'"
            ).fetchone())

        retried = self.application.training_complete(
            operation_id="late-failure", user_id="cultivator", task_period="2026-W01"
        )
        self.assertTrue(retried.ok)
        self.assertEqual(10, retried.data["exp_gain"])


class NormalTrainingLifecycleSchemaTests(unittest.TestCase):
    def test_repositories_do_not_create_request_schema(self):
        with tempfile.TemporaryDirectory() as temp:
            game, player = Path(temp) / "game.db", Path(temp) / "player.db"
            with db_backend.transaction(game) as conn:
                conn.execute("CREATE TABLE user_xiuxian(user_id TEXT,exp INTEGER,stone INTEGER)")
                conn.execute("CREATE TABLE user_cd(user_id TEXT,type INTEGER,create_time TEXT,scheduled_time TEXT)")
            with db_backend.transaction(player):
                pass
            start = NormalTrainingStartSqlRepository(game).start(
                "missing", "u", "cultivation", 0, 0, 1, 10, 1
            )
            complete = NormalTrainingCompleteSqlRepository(game, player).complete(
                "missing", "2026-W01", "u"
            )
            self.assertEqual("schema_missing", start.status)
            self.assertEqual("schema_missing", complete.status)
            with DatabaseUnitOfWork(game, read_only=True) as uow:
                self.assertIsNone(uow.query_one(
                    "SELECT 1 FROM sqlite_master WHERE type='table' AND name='normal_training_operations'"
                ))

    def test_missing_player_schema_does_not_poison_operation_and_can_retry(self):
        with tempfile.TemporaryDirectory() as temp:
            game, player = Path(temp) / "game.db", Path(temp) / "player.db"
            with db_backend.transaction(game) as conn:
                conn.execute(
                    "CREATE TABLE user_xiuxian(user_id TEXT,exp INTEGER,stone INTEGER,"
                    "hp INTEGER,mp INTEGER,atk INTEGER,power INTEGER)"
                )
                conn.execute(
                    "INSERT INTO user_xiuxian VALUES('u',100,50,1,2,3,4)"
                )
                conn.execute(
                    "CREATE TABLE user_cd(user_id TEXT,type INTEGER,create_time TEXT,scheduled_time TEXT)"
                )
                conn.execute("INSERT INTO user_cd VALUES('u',0,0,NULL)")
            with DatabaseUnitOfWork(game) as uow:
                OperationLedger(clock=FixedClock()).ensure_schema(uow)
                apply_normal_training_game(uow)
            with db_backend.transaction(player):
                pass

            application = BuffApplication(game, player, clock=FixedClock())
            started = application.training_start(
                operation_id="schema-retry", user_id="u", kind="cultivation",
                expected_exp=100, expected_stone=50, reward=10, exp_cap=200,
                power_multiplier=2,
            )
            self.assertTrue(started.ok)
            application.clock.current += timedelta(seconds=60)
            rejected = application.training_complete(
                operation_id="schema-retry", user_id="u", task_period="2026-W01"
            )
            self.assertFalse(rejected.ok)
            self.assertEqual("schema_missing", rejected.code)
            with DatabaseUnitOfWork(game, read_only=True) as uow:
                self.assertIsNone(uow.query_one(
                    "SELECT 1 FROM operation_ledger WHERE operation_id=? AND action='buff.training_complete'",
                    ("schema-retry",),
                ))
            with DatabaseUnitOfWork(player) as uow:
                apply_normal_training_player(uow)
                apply_task_progress(uow)
            retried = application.training_complete(
                operation_id="schema-retry", user_id="u", task_period="2026-W01"
            )
            self.assertTrue(retried.ok)
            self.assertEqual(10, retried.data["exp_gain"])


if __name__ == "__main__":
    unittest.main()
