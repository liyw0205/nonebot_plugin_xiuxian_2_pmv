import sqlite3
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

from nonebot_plugin_xiuxian_2.features.sign_in.tasks import SignInTaskRepository
from nonebot_plugin_xiuxian_2.features.sign_in.migrations import apply_sign_in_tasks
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork


class SignInTaskRepositoryTests(unittest.TestCase):
    def test_daily_and_weekly_completion_are_idempotent(self):
        with tempfile.TemporaryDirectory() as d:
            db = Path(d) / "game.db"
            with DatabaseUnitOfWork(db) as uow:
                apply_sign_in_tasks(uow)
            repo = SignInTaskRepository(db)
            now = datetime(2026, 9, 14, tzinfo=timezone.utc)
            self.assertEqual(repo.record(user_id="u1", operation_id="s1", occurred_at=now), ["今日问道"])
            self.assertEqual(repo.record(user_id="u1", operation_id="s1", occurred_at=now), [])
            result = []
            for i in range(2, 7):
                result = repo.record(user_id="u1", operation_id=f"s{i}", occurred_at=now + timedelta(days=i - 1))
            self.assertEqual(result, ["今日问道", "七日勤修"])
            self.assertEqual(repo.record(
                user_id="u1", operation_id="s7", occurred_at=now + timedelta(days=6),
            ), ["今日问道"])
            with sqlite3.connect(db) as c:
                self.assertEqual(c.execute("SELECT daily_progress,weekly_progress FROM sign_in_task_projection").fetchone(), (1, 6))

    def test_invalid_amount_is_rejected_by_effects(self):
        from nonebot_plugin_xiuxian_2.features.sign_in.task_effects import ApplicationSignInTaskEffects

        effects = ApplicationSignInTaskEffects.__new__(ApplicationSignInTaskEffects)
        with self.assertRaises(ValueError):
            effects.record(user_id="u1", operation_id="s1", amount=2)

    def test_late_events_keep_latest_periods_and_replay_once(self):
        for late_day, expected_weekly, completed in (
            (14, 6, ["七日勤修"]),
            (13, 5, []),
        ):
            with self.subTest(late_day=late_day), tempfile.TemporaryDirectory() as d:
                db = Path(d) / "game.db"
                with DatabaseUnitOfWork(db) as uow:
                    apply_sign_in_tasks(uow)
                repo = SignInTaskRepository(db)
                for day in (15, 16, 17, 18, 20):
                    repo.record(
                        user_id="u1", operation_id=f"sign-{day}",
                        occurred_at=datetime(2026, 12, day, tzinfo=timezone.utc),
                    )
                occurred_at = datetime(2026, 12, late_day, tzinfo=timezone.utc)

                result = repo.record(
                    user_id="u1", operation_id="late-sign", occurred_at=occurred_at,
                )
                self.assertEqual(repo.record(
                    user_id="u1", operation_id="late-sign", occurred_at=occurred_at,
                ), [])
                with sqlite3.connect(db) as c:
                    self.assertEqual(c.execute(
                        "SELECT daily_period,daily_progress,weekly_period,weekly_progress "
                        "FROM sign_in_task_projection WHERE user_id='u1'",
                    ).fetchone(), ("2026-12-20", 1, "2026-W51", expected_weekly))
                    self.assertEqual(c.execute(
                        "SELECT occurred_at FROM sign_in_task_events WHERE operation_id='late-sign'",
                    ).fetchone(), (occurred_at.isoformat(),))
                    self.assertEqual(c.execute(
                        "SELECT COUNT(*) FROM sign_in_task_events",
                    ).fetchone(), (6,))
                self.assertEqual(result, completed)

                self.assertEqual(repo.record(
                    user_id="u1", operation_id="next-week",
                    occurred_at=datetime(2026, 12, 21, tzinfo=timezone.utc),
                ), ["今日问道"])
                with sqlite3.connect(db) as c:
                    self.assertEqual(c.execute(
                        "SELECT daily_period,daily_progress,weekly_period,weekly_progress "
                        "FROM sign_in_task_projection WHERE user_id='u1'",
                    ).fetchone(), ("2026-12-21", 1, "2026-W52", 1))

    def test_missing_schema_is_not_created_at_request_time(self):
        with tempfile.TemporaryDirectory() as d:
            repo = SignInTaskRepository(Path(d) / "empty.db")
            with self.assertRaises(sqlite3.OperationalError):
                repo.record(user_id="u1", operation_id="s1", occurred_at=datetime(2026, 9, 16, tzinfo=timezone.utc))


if __name__ == "__main__":
    unittest.main()
