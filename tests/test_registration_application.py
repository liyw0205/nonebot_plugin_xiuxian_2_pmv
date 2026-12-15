from __future__ import annotations

import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from nonebot_plugin_xiuxian_2.core.errors import OperationConflictError
from nonebot_plugin_xiuxian_2.features.base.registration_application import (
    RegistrationApplication,
    RegistrationProfile,
)
from nonebot_plugin_xiuxian_2.infrastructure.database.uow import DatabaseUnitOfWork


class RegistrationApplicationTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.database = Path(self.temporary.name) / "game.db"
        with DatabaseUnitOfWork(self.database) as uow:
            uow.execute(
                "CREATE TABLE user_xiuxian ("
                "user_id TEXT, stone INTEGER, root TEXT, root_type TEXT, root_level INTEGER, "
                "level TEXT, power INTEGER, create_time TEXT, user_name TEXT, exp INTEGER, "
                "hp INTEGER, mp INTEGER, atk INTEGER, work_num INTEGER, sect_id INTEGER, "
                "sect_position INTEGER, user_stamina INTEGER, is_novice INTEGER)"
            )
        self.profile_calls = 0
        self.name_calls = 0

        def profile_factory(_role_id: str) -> RegistrationProfile:
            self.profile_calls += 1
            return RegistrationProfile("金", "极品", 123, "2026-12-15T12:00:00", 5)

        def name_factory() -> str:
            self.name_calls += 1
            return "清风道友"

        self.application = RegistrationApplication(
            self.database,
            profile_factory=profile_factory,
            name_factory=name_factory,
        )

    def test_committed_registration_replays_same_receipt_on_retry(self) -> None:
        first = self.application.register(
            "message:42", actor_id="platform-user", role_id="canonical-role"
        )
        self.assertEqual("applied", first.status)

        # The host may fail while sending this result; retrying the same source must replay it.
        replay = self.application.register(
            "message:42", actor_id="platform-user", role_id="canonical-role"
        )

        self.assertEqual("replayed", replay.status)
        self.assertEqual(first.data, replay.data)
        self.assertEqual(1, self.profile_calls)
        self.assertEqual(1, self.name_calls)
        with DatabaseUnitOfWork(self.database, read_only=True) as uow:
            self.assertEqual(1, uow.query_one("SELECT COUNT(*) AS n FROM user_xiuxian")["n"])
            self.assertEqual(1, uow.query_one("SELECT COUNT(*) AS n FROM operation_ledger")["n"])

    def test_same_operation_cannot_be_reused_for_another_actor_or_role(self) -> None:
        self.application.register("message:42", actor_id="platform-user", role_id="role-a")

        with self.assertRaises(OperationConflictError):
            self.application.register("message:42", actor_id="other-user", role_id="role-a")

        with self.assertRaises(OperationConflictError):
            self.application.register("message:42", actor_id="platform-user", role_id="role-b")

    def test_missing_operation_id_rejects_before_opening_or_writing_database(self) -> None:
        self.database.unlink()

        outcome = self.application.register("", actor_id="platform-user", role_id="role-a")

        self.assertEqual("source_message_id_required", outcome.code)
        self.assertEqual({"reason": "source_message_id_required", "subject": "role-a"}, outcome.data)
        self.assertFalse(self.database.exists())

    def test_existing_role_rejection_is_persisted_and_replayed(self) -> None:
        with DatabaseUnitOfWork(self.database) as uow:
            uow.execute(
                "INSERT INTO user_xiuxian(user_id, user_name) VALUES(?, ?)",
                ("role-a", "already-here"),
            )

        first = self.application.register("message:77", actor_id="platform-user", role_id="role-a")
        replay = self.application.register("message:77", actor_id="platform-user", role_id="role-a")

        self.assertEqual("rejected", first.status)
        self.assertEqual({"reason": "already_registered", "subject": "role-a", "role_id": "role-a"}, first.data)
        self.assertEqual("rejected", replay.status)
        self.assertTrue(replay.replayed)
        self.assertEqual(first.data, replay.data)
        self.assertEqual(0, self.profile_calls)


if __name__ == "__main__":
    unittest.main()
