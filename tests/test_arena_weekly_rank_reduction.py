from __future__ import annotations

import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import patch

import nonebot

nonebot.init()

from nonebot_plugin_xiuxian_2.features.arena.weekly_rank_application import (
    ArenaWeeklyRankApplication,
)
from nonebot_plugin_xiuxian_2.features.arena.migrations import (
    apply_arena_state,
    apply_arena_weekly_rank_reduction,
)
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork
from tests.test_db_backend import db_backend


class ArenaWeeklyRankReductionTests(unittest.TestCase):
    def test_feature_application_uses_injected_clock_for_default_week_and_stamp(self):
        class FixedClock:
            def now(self):
                return datetime(2026, 7, 17, 20, 0, 0, tzinfo=timezone.utc)

        with DatabaseUnitOfWork(str(self.database), immediate=True) as uow:
            self._migrate(uow)
        application = ArenaWeeklyRankApplication(self.database, clock=FixedClock())
        result = application.reduce(chunk_size=10)

        self.assertEqual(result.business_week, "2026-W29")
        with db_backend.connection(self.database) as conn:
            row = conn.execute(
                "SELECT created_at,updated_at FROM arena_weekly_rank_reduction_operations "
                "WHERE business_week=%s",
                ("2026-W29",),
            ).fetchone()
        self.assertEqual(tuple(row), ("2026-07-17 20:00:00", "2026-07-17 20:00:00"))

    def test_scheduler_entry_uses_arena_application_not_legacy_service(self):
        root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2'
        arena_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/arena/presentation/arena_commands.py').read_text(encoding="utf-8")
        repository_source = (
            Path(__file__).resolve().parents[1]
            / "nonebot_plugin_xiuxian_2/features/arena/weekly_rank_repository.py"
        ).read_text(encoding="utf-8")
        start = arena_source.index("async def reduce_arena_rank")
        handler = arena_source[start:arena_source.index("async def use_arena_challenge_ticket", start)]
        self.assertIn("arena_weekly_rank_application.reduce(", handler)
        self.assertNotIn("_arena_weekly_rank_reduction_service().reduce(", handler)
        self.assertNotIn("ArenaWeeklyRankReductionService", arena_source)
        self.assertIn("DatabaseUnitOfWork", repository_source)
        self.assertNotIn("xiuxian_utils", repository_source)
        self.assertNotIn("db_backend", repository_source)
        self.assertNotIn("datetime.now", repository_source)
        self.assertNotIn("date.today", repository_source)

    def test_arena_facade_uses_weekly_rank_application(self):
        from nonebot_plugin_xiuxian_2.features.arena.presentation import arena_commands as xiuxian_arena

        self.assertTrue(hasattr(xiuxian_arena, "arena_weekly_rank_application"))
        self.assertFalse(hasattr(xiuxian_arena, "_arena_weekly_rank_reduction_service_instance"))

    def test_arena_facade_defers_sql_manager_construction(self):
        source = (
            (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/arena/presentation/arena_commands.py'
        ).read_text(encoding="utf-8")
        self.assertIn("_sql_message_instance = None", source)
        self.assertIn("def _sql_message(", source)
        self.assertIn("_sql_message().get_user_names_by_ids(", source)
        self.assertIn("_sql_message().goods_num(", source)
        self.assertNotIn("sql_message = XiuxianDateManage()", source)

    business_week = "2026-W29"

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.database = Path(self.temp.name) / "player.db"
        with DatabaseUnitOfWork(str(self.database), immediate=True) as uow:
            apply_arena_state(uow)
            apply_arena_weekly_rank_reduction(uow)
        with db_backend.transaction(self.database) as conn:
            conn.executemany(
                "INSERT INTO arena(user_id,score,rank,win_streak) VALUES(%s,%s,%s,%s)",
                (
                    ("u1", 1100, "青铜", 2),
                    ("u2", 2000, "黄金", 3),
                    ("u3", 3300, "王者", 5),
                    ("u4", 1000, "青铜", 0),
                ),
            )
        self.service = ArenaWeeklyRankApplication(self.database)
        self.application = self.service

    def tearDown(self):
        self.temp.cleanup()

    @staticmethod
    def _migrate(uow):
        """The startup migrations own `arena` and the two reduction ledgers."""
        apply_arena_state(uow)
        apply_arena_weekly_rank_reduction(uow)

    def reduce(self, week=None, steps=2, chunk_size=500):
        return self.service.reduce(
            week or self.business_week,
            steps,
            chunk_size=chunk_size,
            updated_at="2026-07-17 20:00:00",
        )

    def reduce_with_application(self, week=None, steps=2, chunk_size=500):
        return self.application.reduce(
            week or self.business_week,
            steps,
            chunk_size=chunk_size,
            updated_at="2026-07-17 20:00:00",
        )

    def test_feature_application_preserves_weekly_reduction_state_machine(self):
        first = self.reduce_with_application(chunk_size=2)
        completed = self.reduce_with_application(chunk_size=10)
        duplicate = self.reduce_with_application()
        self.assertEqual(
            (first.task_status, completed.task_status, duplicate.status),
            ("running", "completed", "duplicate"),
        )
        self.assertEqual(self.users()["u2"], (1000, "青铜", 0))

    def test_legacy_text_score_reduction_replay_and_real_change(self):
        with db_backend.transaction(self.database) as conn:
            conn.execute('DROP TABLE arena')
            conn.execute('CREATE TABLE arena(user_id TEXT PRIMARY KEY,score TEXT,rank TEXT,win_streak TEXT)')
            conn.executemany('INSERT INTO arena VALUES(%s,%s,%s,%s)', [('a','2e3','黄金','3e0'), ('b','3.3e3','王者','5e0')])
        self.assertEqual('running', self.reduce(chunk_size=1).task_status)
        with db_backend.transaction(self.database) as conn:
            conn.execute("UPDATE arena SET score='3301' WHERE user_id='b'")
        done = self.reduce(chunk_size=1)
        self.assertEqual(('completed', 1), (done.task_status, done.conflicted))
        self.assertEqual('duplicate', self.reduce().status)
        with db_backend.connection(self.database) as conn:
            self.assertEqual(('1000', '青铜', '0'), tuple(conn.execute("SELECT score,rank,win_streak FROM arena WHERE user_id='a'").fetchone()))
            self.assertEqual(('3301', '5e0'), tuple(conn.execute("SELECT score,win_streak FROM arena WHERE user_id='b'").fetchone()))
        self.assertEqual('conflict', self.targets()[1][-2])

    def users(self):
        with db_backend.connection(self.database) as conn:
            return {
                str(row[0]): (int(row[1]), str(row[2]), int(row[3]))
                for row in conn.execute(
                    "SELECT user_id,score,rank,win_streak FROM arena ORDER BY user_id"
                ).fetchall()
            }

    def test_compatibility_text_reduction_preserves_changes_and_replay(self):
        from nonebot_plugin_xiuxian_2.compatibility.legacy_arena_transactions import ArenaWeeklyRankReductionService
        self.service = ArenaWeeklyRankReductionService(self.database)
        self.test_legacy_text_score_reduction_replay_and_real_change()

    def test_invalid_current_value_cannot_match_zero_target(self):
        with db_backend.transaction(self.database) as conn:
            conn.execute('DROP TABLE arena')
            conn.execute('CREATE TABLE arena(user_id TEXT PRIMARY KEY,score TEXT,rank TEXT,win_streak TEXT)')
            conn.executemany('INSERT INTO arena VALUES(%s,%s,%s,%s)', [('a', '2e3', '黄金', '3e0'), ('z', '1e3', '青铜', '0e0')])
        self.assertEqual('running', self.reduce(chunk_size=1).task_status)
        with db_backend.transaction(self.database) as conn:
            conn.execute("UPDATE arena SET win_streak='invalid' WHERE user_id='z'")
        done = self.reduce(chunk_size=1)
        self.assertEqual(('completed', 1), (done.task_status, done.conflicted))
        self.assertEqual(('conflict', 'state_changed'), self.targets()[1][-2:])
        with db_backend.connection(self.database) as conn:
            self.assertEqual(('1e3', '青铜', 'invalid'), tuple(conn.execute("SELECT score,rank,win_streak FROM arena WHERE user_id='z'").fetchone()))
        self.assertEqual('duplicate', self.reduce().status)

    def test_compatibility_invalid_current_value_cannot_match_zero_target(self):
        from nonebot_plugin_xiuxian_2.compatibility.legacy_arena_transactions import ArenaWeeklyRankReductionService
        self.service = ArenaWeeklyRankReductionService(self.database)
        self.test_invalid_current_value_cannot_match_zero_target()

    def test_compatibility_reduction_failure_rolls_back_chunk_and_resumes(self):
        from nonebot_plugin_xiuxian_2.compatibility.legacy_arena_transactions import ArenaWeeklyRankReductionService
        self.service = ArenaWeeklyRankReductionService(self.database)
        self.test_failed_chunk_rolls_back_and_records_error_before_resume()

    def targets(self):
        with db_backend.connection(self.database) as conn:
            return [
                tuple(row)
                for row in conn.execute(
                    "SELECT user_id,previous_score,previous_rank,previous_win_streak,"
                    "target_score,target_rank,status,error_text "
                    "FROM arena_weekly_rank_reduction_targets WHERE business_week=%s "
                    "ORDER BY ordinal",
                    (self.business_week,),
                ).fetchall()
            ]

    def test_freezes_targets_and_resumes_without_overwriting_new_state(self):
        first = self.reduce(chunk_size=2)
        self.assertEqual(
            (first.status, first.task_status, first.total, first.completed, first.changed),
            ("applied", "running", 4, 2, 2),
        )
        self.assertEqual(self.users()["u1"], (1000, "青铜", 0))
        self.assertEqual(self.users()["u2"], (1000, "青铜", 0))

        with db_backend.transaction(self.database) as conn:
            conn.execute("UPDATE arena SET score=3400 WHERE user_id='u3'")
            conn.execute("INSERT INTO arena(user_id,score,rank,win_streak) VALUES('u5',2800,'钻石',4)")
        completed = self.reduce(chunk_size=10)
        duplicate = self.reduce()

        self.assertEqual(
            (
                completed.task_status,
                completed.total,
                completed.completed,
                completed.changed,
                completed.skipped,
                completed.conflicted,
                duplicate.status,
            ),
            ("completed", 4, 4, 2, 1, 1, "duplicate"),
        )
        self.assertEqual(self.users()["u3"], (3400, "王者", 5))
        self.assertEqual(self.users()["u4"], (1000, "青铜", 0))
        self.assertEqual(self.users()["u5"], (2800, "钻石", 4))
        self.assertEqual(
            self.targets(),
            [
                ("u1", 1100, "青铜", 2, 1000, "青铜", "applied", ""),
                ("u2", 2000, "黄金", 3, 1000, "青铜", "applied", ""),
                ("u3", 3300, "王者", 5, 2300, "铂金", "conflict", "state_changed"),
                ("u4", 1000, "青铜", 0, 1000, "青铜", "applied", ""),
            ],
        )

    def test_business_week_is_idempotent_and_parameters_must_match(self):
        applied = self.reduce(week="2026-07-17")
        duplicate = self.reduce(week="2026-W29")
        conflict = self.reduce(week="2026-W29", steps=1)

        self.assertEqual("2026-W29", applied.business_week)
        self.assertEqual("duplicate", duplicate.status)
        self.assertEqual("operation_conflict", conflict.status)

        next_week = self.reduce(week="2026-W30")
        self.assertEqual(("applied", "completed", 4), (
            next_week.status,
            next_week.task_status,
            next_week.total,
        ))

    def test_failed_chunk_rolls_back_and_records_error_before_resume(self):
        first = self.reduce(chunk_size=1)
        self.assertEqual((first.completed, first.changed), (1, 1))
        with db_backend.transaction(self.database) as conn:
            conn.execute(
                "CREATE TRIGGER fail_second_rank BEFORE UPDATE OF status ON "
                "arena_weekly_rank_reduction_targets WHEN NEW.user_id='u2' "
                "AND NEW.status='applied' BEGIN SELECT RAISE(ABORT,'failed rank'); END"
            )

        with self.assertRaises(db_backend.IntegrityError):
            self.reduce(chunk_size=1)

        self.assertEqual(self.users()["u2"], (2000, "黄金", 3))
        with db_backend.connection(self.database) as conn:
            target_status = conn.execute(
                "SELECT status FROM arena_weekly_rank_reduction_targets "
                "WHERE business_week=%s AND user_id='u2'",
                (self.business_week,),
            ).fetchone()[0]
            last_error = conn.execute(
                "SELECT last_error FROM arena_weekly_rank_reduction_operations "
                "WHERE business_week=%s",
                (self.business_week,),
            ).fetchone()[0]
        self.assertEqual("pending", target_status)
        self.assertIn("failed rank", last_error)

        with db_backend.transaction(self.database) as conn:
            conn.execute("DROP TRIGGER fail_second_rank")
        resumed = self.reduce(chunk_size=10)
        self.assertEqual(
            ("applied", "completed", 4, 3, ""),
            (
                resumed.status,
                resumed.task_status,
                resumed.completed,
                resumed.changed,
                resumed.last_error,
            ),
        )

    def test_ignored_target_progress_write_is_visible_and_retryable(self):
        first = self.reduce(chunk_size=1)
        self.assertEqual((first.completed, first.changed), (1, 1))
        with db_backend.transaction(self.database) as conn:
            conn.execute(
                "CREATE TRIGGER ignore_second_rank BEFORE UPDATE OF status ON "
                "arena_weekly_rank_reduction_targets WHEN NEW.user_id='u2' "
                "AND NEW.status='applied' BEGIN SELECT RAISE(IGNORE); END"
            )

        with self.assertRaisesRegex(RuntimeError, "arena_weekly_rank_target_write_rejected: 2026-W29:u2"):
            self.reduce(chunk_size=1)
        self.assertEqual(self.users()["u2"], (2000, "黄金", 3))
        with db_backend.connection(self.database) as conn:
            self.assertEqual(
                "pending",
                conn.execute(
                    "SELECT status FROM arena_weekly_rank_reduction_targets "
                    "WHERE business_week=%s AND user_id='u2'", (self.business_week,)
                ).fetchone()[0],
            )
            self.assertIn(
                "arena_weekly_rank_target_write_rejected",
                conn.execute(
                    "SELECT last_error FROM arena_weekly_rank_reduction_operations "
                    "WHERE business_week=%s", (self.business_week,)
                ).fetchone()[0],
            )
        with db_backend.transaction(self.database) as conn:
            conn.execute("DROP TRIGGER ignore_second_rank")
        resumed = self.reduce(chunk_size=10)
        self.assertEqual((resumed.task_status, resumed.completed, resumed.changed), ("completed", 4, 3))

    def test_rewritten_player_state_rolls_back_chunk_and_recovers(self):
        first = self.reduce(chunk_size=1)
        self.assertEqual((first.completed, first.changed), (1, 1))
        with db_backend.transaction(self.database) as conn:
            conn.execute(
                "CREATE TRIGGER rewrite_second_rank AFTER UPDATE OF score ON arena "
                "WHEN NEW.user_id='u2' BEGIN UPDATE arena SET score=score+7 WHERE user_id=NEW.user_id; END"
            )

        with self.assertRaisesRegex(RuntimeError, "arena_weekly_rank_player_write_rejected: u2"):
            self.reduce(chunk_size=1)
        self.assertEqual(self.users()["u2"], (2000, "黄金", 3))
        self.assertEqual("pending", self.targets()[1][6])
        with db_backend.transaction(self.database) as conn:
            conn.execute("DROP TRIGGER rewrite_second_rank")
        resumed = self.reduce(chunk_size=10)
        self.assertEqual((resumed.task_status, resumed.completed, resumed.changed), ("completed", 4, 3))

    def test_ignored_operation_progress_write_is_visible_and_retryable(self):
        first = self.reduce(chunk_size=1)
        self.assertEqual((first.completed, first.changed), (1, 1))
        with db_backend.transaction(self.database) as conn:
            conn.execute(
                "CREATE TRIGGER ignore_rank_progress BEFORE UPDATE OF completed ON "
                "arena_weekly_rank_reduction_operations BEGIN SELECT RAISE(IGNORE); END"
            )

        with self.assertRaisesRegex(RuntimeError, "arena_weekly_rank_operation_write_rejected: 2026-W29"):
            self.reduce(chunk_size=10)
        self.assertEqual(self.users()["u2"], (2000, "黄金", 3))
        self.assertEqual("pending", self.targets()[1][6])
        with db_backend.transaction(self.database) as conn:
            conn.execute("DROP TRIGGER ignore_rank_progress")
        resumed = self.reduce(chunk_size=10)
        self.assertEqual((resumed.task_status, resumed.completed, resumed.changed), ("completed", 4, 3))

    def test_missing_frozen_user_is_skipped(self):
        first = self.reduce(chunk_size=1)
        self.assertEqual(first.completed, 1)
        with db_backend.transaction(self.database) as conn:
            conn.execute("DELETE FROM arena WHERE user_id='u2'")

        completed = self.reduce(chunk_size=10)

        self.assertEqual((4, 2, 1, 0), (
            completed.completed,
            completed.changed,
            completed.skipped,
            completed.conflicted,
        ))
        self.assertEqual("skipped", self.targets()[1][6])
        self.assertEqual("user_missing", self.targets()[1][7])

    def test_freeze_streams_snapshot_and_resume_does_not_rescan_arena(self):
        original = DatabaseUnitOfWork.query_all

        def bounded(uow, sql, params=()):
            if "FROM arena" in sql:
                self.assertIn("LIMIT", sql)
            return original(uow, sql, params)

        with patch.object(DatabaseUnitOfWork, "query_all", bounded):
            self.assertEqual(1, self.reduce(chunk_size=1).completed)
            self.assertEqual(4, self.reduce(chunk_size=10).completed)

    def test_target_insert_trigger_cannot_change_frozen_source_snapshot(self):
        with db_backend.transaction(self.database) as conn:
            conn.execute(
                "CREATE TRIGGER change_source AFTER INSERT ON arena_weekly_rank_reduction_targets "
                "WHEN NEW.user_id='u1' BEGIN "
                "UPDATE arena SET score=3401 WHERE user_id='u3'; "
                "DELETE FROM arena WHERE user_id='u4'; "
                "INSERT INTO arena(user_id,score,rank,win_streak) VALUES('u5',2800,'钻石',4); END"
            )
        result = self.reduce()
        self.assertEqual((4, 4, 2, 2, 1), (
            result.total, result.completed, result.changed, result.skipped, result.conflicted,
        ))
        self.assertEqual(["u1", "u2", "u3", "u4"], [row[0] for row in self.targets()])
        self.assertEqual((3300, "王者", 5), self.targets()[2][1:4])
        self.assertEqual(("conflict", "state_changed"), self.targets()[2][-2:])
        self.assertEqual(("skipped", "user_missing"), self.targets()[3][-2:])
        self.assertEqual((2800, "钻石", 4), self.users()["u5"])

    def test_freeze_rejected_targets_roll_back_and_retry_with_reason_subject(self):
        triggers = (
            "BEFORE INSERT ON arena_weekly_rank_reduction_targets "
            "WHEN NEW.user_id='u2' BEGIN SELECT RAISE(IGNORE); END",
            "AFTER INSERT ON arena_weekly_rank_reduction_targets "
            "WHEN NEW.user_id='u2' BEGIN UPDATE arena_weekly_rank_reduction_targets "
            "SET previous_score=previous_score+1 WHERE user_id='u2'; END",
            "AFTER INSERT ON arena_weekly_rank_reduction_targets "
            "WHEN NEW.user_id='u2' BEGIN UPDATE arena_weekly_rank_reduction_targets "
            "SET ordinal=99 WHERE user_id='u2'; END",
        )
        before = self.users()
        for trigger in triggers:
            with self.subTest(trigger=trigger):
                with db_backend.transaction(self.database) as conn:
                    conn.execute("CREATE TRIGGER reject_freeze " + trigger)
                with self.assertRaisesRegex(RuntimeError, "arena_weekly_rank_target_write_rejected") as caught:
                    self.reduce()
                self.assertEqual("arena_weekly_rank_target_write_rejected", caught.exception.reason)
                self.assertEqual(self.business_week, caught.exception.subject)
                self.assertEqual(before, self.users())
                self.assertEqual([], self.targets())
                with db_backend.transaction(self.database) as conn:
                    self.assertEqual(0, conn.execute(
                        "SELECT COUNT(*) FROM arena_weekly_rank_reduction_operations"
                    ).fetchone()[0])
                    conn.execute("DROP TRIGGER reject_freeze")
        self.assertEqual("completed", self.reduce().task_status)

    def test_large_exact_score_and_streak_freeze_cas_conflict_and_replay(self):
        from nonebot_plugin_xiuxian_2.core.numeric import bind_sqlite_param

        huge = 10**45 + 123
        with DatabaseUnitOfWork(self.database, immediate=True) as uow:
            uow.execute("DELETE FROM arena")
            uow.executemany("INSERT INTO arena(user_id,score,rank,win_streak) VALUES(?,?,?,?)", (
                (user_id, bind_sqlite_param(huge, exact=True), "王者",
                 bind_sqlite_param(huge + 1, exact=True)) for user_id in ("a", "b", "c")
            ))
        self.assertEqual(1, self.reduce(chunk_size=1).completed)
        self.assertEqual((2300, "铂金", 0), self.users()["a"])
        frozen = self.targets()[0]
        self.assertEqual((huge, "王者", huge + 1), (int(frozen[1]), frozen[2], int(frozen[3])))
        with DatabaseUnitOfWork(self.database, immediate=True) as uow:
            uow.execute("UPDATE arena SET score=? WHERE user_id='b'",
                        (bind_sqlite_param(huge + 1, exact=True),))
        done = self.reduce(chunk_size=10)
        self.assertEqual((3, 2, 1), (done.completed, done.changed, done.conflicted))
        self.assertEqual((huge + 1, "王者", huge + 1), self.users()["b"])
        self.assertEqual((2300, "铂金", 0), self.users()["c"])
        self.assertEqual("duplicate", self.reduce().status)

    def test_empty_arena_completes_and_replays(self):
        with db_backend.transaction(self.database) as conn:
            conn.execute("DELETE FROM arena")

        first = self.reduce()
        duplicate = self.reduce()

        self.assertEqual(
            ("applied", "completed", 0, "duplicate"),
            (first.status, first.task_status, first.total, duplicate.status),
        )

    def test_scheduler_entry_uses_resumable_weekly_service(self):
        root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2'
        arena_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/arena/presentation/arena_commands.py').read_text(encoding="utf-8")
        start = arena_source.index("async def reduce_arena_rank")
        handler = arena_source[start:arena_source.index("async def use_arena_challenge_ticket", start)]
        self.assertIn("arena_weekly_rank_application.reduce(", handler)
        self.assertIn("await asyncio.sleep(0)", handler)
        self.assertNotIn("arena_limit.reduce_all_users_rank(", handler)

        limit_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/arena/arena_limit.py').read_text(encoding="utf-8")
        self.assertNotIn("def reduce_all_users_rank(", limit_source)
        scheduler_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/scheduler/presentation/scheduler_commands.py').read_text(
            encoding="utf-8"
        )
        self.assertIn(
            'await _run_job("竞技场每周降段", reduce_arena_rank, 2)',
            scheduler_source,
        )


if __name__ == "__main__":
    unittest.main()
