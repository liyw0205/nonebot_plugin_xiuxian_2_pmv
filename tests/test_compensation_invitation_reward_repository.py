from __future__ import annotations

import tempfile
import unittest
import json
from pathlib import Path

from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork
from nonebot_plugin_xiuxian_2.features.compensation.invitation_repository import InvitationRewardClaimSqlRepository
from nonebot_plugin_xiuxian_2.features.compensation.migrations import (
    apply_compensation_invitation_definition_schema,
    apply_compensation_invitation_reward_schema,
    apply_compensation_invitation_snapshot_migration,
)
from tests.test_db_backend import db_backend


class InvitationRewardRepositoryTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.database = Path(self.temp.name) / "game.db"
        self.rewards = {
            "1": [{"type": "stone", "id": "stone", "name": "灵石", "quantity": 50}],
            "3": [{"type": "道具", "id": 101, "name": "邀请令", "quantity": 2}],
        }
        with db_backend.transaction(self.database) as conn:
            conn.execute("CREATE TABLE user_xiuxian(user_id TEXT PRIMARY KEY,stone INTEGER)")
            conn.execute("INSERT INTO user_xiuxian VALUES(?,?)", ("u1", 10))
            conn.execute(
                "CREATE TABLE back(user_id TEXT,goods_id INTEGER,goods_name TEXT,"
                "goods_type TEXT,goods_num INTEGER,create_time TEXT,update_time TEXT,"
                "bind_num INTEGER,UNIQUE(user_id,goods_id))"
            )
        with DatabaseUnitOfWork(self.database) as uow:
            apply_compensation_invitation_reward_schema(uow)
            apply_compensation_invitation_definition_schema(uow)
            apply_compensation_invitation_snapshot_migration(
                uow,
                Path(self.temp.name) / "invitation_records.json",
                Path(self.temp.name) / "invitation_claimed.json",
                Path(self.temp.name) / "invitation_rewards.json",
            )
        self.repository = InvitationRewardClaimSqlRepository(self.database)

    def tearDown(self) -> None:
        self.temp.cleanup()

    def test_claim_uses_startup_migrated_snapshots_and_replays_idempotently(self) -> None:
        (Path(self.temp.name) / "invitation_records.json").write_text(
            json.dumps({"u1": ["a", "b", "c"]}), encoding="utf-8"
        )
        (Path(self.temp.name) / "invitation_claimed.json").write_text(
            json.dumps({"u1": [1]}), encoding="utf-8"
        )
        (Path(self.temp.name) / "invitation_rewards.json").write_text(
            json.dumps(self.rewards), encoding="utf-8"
        )
        with DatabaseUnitOfWork(self.database) as uow:
            uow.execute(
                "DELETE FROM invitation_reward_migrations WHERE migration_key=?",
                ("legacy.compensation.invitation-json-v1",),
            )
            apply_compensation_invitation_snapshot_migration(
                uow,
                Path(self.temp.name) / "invitation_records.json",
                Path(self.temp.name) / "invitation_claimed.json",
                Path(self.temp.name) / "invitation_rewards.json",
            )
        result = self.repository.claim(
            "op-1", "u1", self.rewards, [1, 3], 1000
        )
        replay = self.repository.claim(
            "op-1", "u1", {"1": self.rewards["1"]}, [1, 3], 1000
        )

        self.assertEqual(("applied", (3,), 3), (result.status, result.thresholds, result.invitation_count))
        self.assertEqual("duplicate", replay.status)
        self.assertEqual({1, 3}, self.repository.claimed_thresholds("u1"))
        with db_backend.connection(self.database) as conn:
            self.assertEqual(10, conn.execute("SELECT stone FROM user_xiuxian WHERE user_id='u1'").fetchone()[0])

    def test_missing_migration_returns_schema_missing_without_creating_tables(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            database = Path(temp) / "game.db"
            with db_backend.transaction(database) as conn:
                conn.execute("CREATE TABLE user_xiuxian(user_id TEXT PRIMARY KEY,stone INTEGER)")
                conn.execute("INSERT INTO user_xiuxian VALUES(?,?)", ("u1", 0))
            result = InvitationRewardClaimSqlRepository(database).claim(
                "op", "u1", self.rewards, [1], 100
            )
            self.assertEqual("schema_missing", result.status)
            with db_backend.connection(database) as conn:
                tables = {
                    row[0] for row in conn.execute(
                        "SELECT name FROM sqlite_master WHERE type='table'"
                    ).fetchall()
                }
            self.assertNotIn("invitation_reward_operations", tables)

    def test_operation_failure_rolls_back_rewards_and_claims(self) -> None:
        with db_backend.transaction(self.database) as conn:
            conn.execute(
                "INSERT INTO invitation_reward_invites(inviter_id,invited_id,source) "
                "VALUES('u1','a','test')"
            )
            conn.execute(
                "CREATE TRIGGER fail_invitation_operation BEFORE INSERT ON "
                "invitation_reward_operations BEGIN SELECT RAISE(ABORT,'failed'); END"
            )
        with self.assertRaises(Exception):
            self.repository.claim("op-fail", "u1", self.rewards, [1], 1000)
        with db_backend.connection(self.database) as conn:
            self.assertEqual(10, conn.execute("SELECT stone FROM user_xiuxian WHERE user_id='u1'").fetchone()[0])
            self.assertEqual(0, conn.execute("SELECT COUNT(*) FROM invitation_reward_claims").fetchone()[0])

    def test_binding_uses_startup_migrated_snapshot_and_is_idempotent(self) -> None:
        (Path(self.temp.name) / "invitation_records.json").write_text(
            json.dumps({"u1": ["b"]}), encoding="utf-8"
        )
        with DatabaseUnitOfWork(self.database) as uow:
            uow.execute(
                "DELETE FROM invitation_reward_migrations WHERE migration_key=?",
                ("legacy.compensation.invitation-json-v1",),
            )
            apply_compensation_invitation_snapshot_migration(
                uow,
                Path(self.temp.name) / "invitation_records.json",
                Path(self.temp.name) / "missing-claimed.json",
                Path(self.temp.name) / "missing-rewards.json",
            )
        first = self.repository.bind("u1", "a")
        duplicate = self.repository.bind("u1", "a")
        conflict = self.repository.bind("u2", "a")

        self.assertEqual("applied", first.status)
        self.assertEqual("duplicate", duplicate.status)
        self.assertEqual("already_bound", conflict.status)
        self.assertEqual(2, self.repository.invitation_count("u1"))
        self.assertEqual("u1", self.repository.inviter_id("a"))
        self.assertTrue(self.repository.has_invitation_code("b"))

    def test_reward_definition_import_and_update_are_sql_owned(self) -> None:
        legacy = {"1": [{"type": "stone", "id": "stone", "name": "灵石", "quantity": 1}]}
        (Path(self.temp.name) / "invitation_rewards.json").write_text(
            json.dumps(legacy), encoding="utf-8"
        )
        with DatabaseUnitOfWork(self.database) as uow:
            uow.execute(
                "DELETE FROM invitation_reward_migrations WHERE migration_key=?",
                ("legacy.compensation.invitation-json-v1",),
            )
            apply_compensation_invitation_snapshot_migration(
                uow,
                Path(self.temp.name) / "missing-records.json",
                Path(self.temp.name) / "missing-claimed.json",
                Path(self.temp.name) / "invitation_rewards.json",
            )
        created = self.repository.set_reward_definition(
            3,
            [{"type": "道具", "id": 101, "name": "邀请令", "quantity": 2}],
        )
        self.assertEqual("applied", created["status"])
        self.assertEqual({"1", "3"}, set(self.repository.reward_definitions()))
        self.repository.set_reward_definition(3, [{"type": "stone", "id": "stone", "name": "灵石", "quantity": 9}])
        self.assertEqual(9, self.repository.reward_definitions()["3"][0]["quantity"])

    def test_binding_and_definition_writes_fail_closed_without_migration(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            database = Path(temp) / "game.db"
            with db_backend.transaction(database) as conn:
                conn.execute("CREATE TABLE user_xiuxian(user_id TEXT PRIMARY KEY,stone INTEGER)")
            repository = InvitationRewardClaimSqlRepository(database)
            self.assertEqual("schema_missing", repository.bind("u1", "a").status)
            self.assertEqual("schema_missing", repository.set_reward_definition(1, [{"type": "stone", "quantity": 1}])["status"])
            with db_backend.connection(database) as conn:
                tables = {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
            self.assertNotIn("invitation_reward_definitions", tables)
            self.assertNotIn("invitation_reward_invites", tables)


if __name__ == "__main__":
    unittest.main()
