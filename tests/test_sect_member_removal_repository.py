import json
import tempfile
import unittest
from pathlib import Path

from nonebot_plugin_xiuxian_2.features.sect.application import SectApplication
from nonebot_plugin_xiuxian_2.features.sect.repository import SectRenameSqlRepository
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork, OperationLedger
from tests.test_db_backend import db_backend


class SectMemberRemovalRepositoryTests(unittest.TestCase):
    def setUp(self):
        self.tempdir = tempfile.TemporaryDirectory()
        self.database = Path(self.tempdir.name) / "member-removal.db"
        with db_backend.transaction(self.database) as conn:
            conn.execute("CREATE TABLE sects(sect_id INTEGER PRIMARY KEY,sect_name TEXT)")
            conn.execute("INSERT INTO sects VALUES(1,'测试宗')")
            conn.execute("CREATE TABLE user_xiuxian(user_id TEXT PRIMARY KEY,sect_id INTEGER,sect_position INTEGER,user_name TEXT,sect_contribution INTEGER)")
            conn.executemany("INSERT INTO user_xiuxian VALUES(?,?,?,?,?)", [("owner", 1, 0, "宗主", 0), ("member", 1, 5, "成员", 88)])
            conn.execute("CREATE TABLE sect_member_removal_operations(operation_id TEXT PRIMARY KEY,operation_type TEXT,actor_id TEXT,target_id TEXT,sect_id INTEGER,sect_name TEXT,actor_name TEXT,target_name TEXT,actor_position INTEGER,target_position INTEGER)")
        self.repository = SectRenameSqlRepository(self.database)

    def tearDown(self):
        self.tempdir.cleanup()

    def _member(self):
        with db_backend.connection(self.database) as conn:
            return tuple(conn.execute("SELECT sect_id,sect_position,sect_contribution FROM user_xiuxian WHERE user_id='member'").fetchone())

    def _receipts(self):
        with db_backend.connection(self.database) as conn:
            return int(conn.execute("SELECT COUNT(*) FROM sect_member_removal_operations").fetchone()[0])

    def test_kick_receipt_ignore_rolls_back_and_recovers(self):
        with db_backend.transaction(self.database) as conn:
            conn.execute("CREATE TRIGGER removal_receipt_ignore BEFORE INSERT ON sect_member_removal_operations BEGIN SELECT RAISE(IGNORE); END")
        failed = self.repository.kick("kick-recover", "owner", "member", manager_max_position=2)
        self.assertEqual((failed["status"], failed["reason"], failed["subject"]), ("state_changed", "sect_kick_receipt_write_rejected", "kick-recover"))
        self.assertEqual((self._member(), self._receipts()), ((1, 5, 88), 0))
        with db_backend.transaction(self.database) as conn:
            conn.execute("DROP TRIGGER removal_receipt_ignore")
        recovered = self.repository.kick("kick-recover", "owner", "member", manager_max_position=2)
        self.assertEqual(recovered["status"], "kicked")
        self.assertEqual((self._member(), self._receipts()), ((None, None, 0), 1))

    def test_leave_receipt_ignore_rolls_back_and_recovers(self):
        with db_backend.transaction(self.database) as conn:
            conn.execute("CREATE TRIGGER removal_receipt_ignore BEFORE INSERT ON sect_member_removal_operations BEGIN SELECT RAISE(IGNORE); END")
        failed = self.repository.leave("leave-recover", "member", owner_position=0)
        self.assertEqual((failed["status"], failed["reason"], failed["subject"]), ("state_changed", "sect_leave_receipt_write_rejected", "leave-recover"))
        self.assertEqual((self._member(), self._receipts()), ((1, 5, 88), 0))
        with db_backend.transaction(self.database) as conn:
            conn.execute("DROP TRIGGER removal_receipt_ignore")
        recovered = self.repository.leave("leave-recover", "member", owner_position=0)
        self.assertEqual(recovered["status"], "left")
        self.assertEqual((self._member(), self._receipts()), ((None, None, 0), 1))

    def test_member_trigger_rewrite_is_rejected_without_receipt(self):
        with db_backend.transaction(self.database) as conn:
            conn.execute("CREATE TRIGGER removal_member_rewrite AFTER UPDATE OF sect_id ON user_xiuxian WHEN NEW.user_id='member' BEGIN UPDATE user_xiuxian SET sect_contribution=7 WHERE user_id='member'; END")
        result = self.repository.kick("kick-rewrite", "owner", "member", manager_max_position=2)
        self.assertEqual((result["status"], result["reason"], result["subject"]), ("state_changed", "sect_kick_member_write_rejected", "member"))
        self.assertEqual((self._member(), self._receipts()), ((1, 5, 88), 0))

    def test_operation_payload_conflict_is_not_duplicate(self):
        first = self.repository.kick("kick-conflict", "owner", "member", manager_max_position=2)
        self.assertEqual(first["status"], "kicked")
        result = self.repository.leave("kick-conflict", "member", owner_position=0)
        self.assertEqual((result["status"], result["reason"], result["subject"]), ("operation_conflict", "operation_conflict", "actor"))

    def test_leave_receipt_abort_preserves_exception_and_rolls_back(self):
        with db_backend.transaction(self.database) as conn:
            conn.execute("CREATE TRIGGER removal_receipt_abort BEFORE INSERT ON sect_member_removal_operations BEGIN SELECT RAISE(ABORT, 'removal receipt boom'); END")
        with self.assertRaisesRegex(db_backend.Error, "removal receipt boom"):
            self.repository.leave("leave-abort", "member", owner_position=0)
        self.assertEqual((self._member(), self._receipts()), ((1, 5, 88), 0))

    def test_kick_known_refusals_include_reason_and_subject(self):
        with db_backend.transaction(self.database) as conn:
            conn.execute("INSERT INTO user_xiuxian VALUES('elder',1,2,'长老',0)")

        cases = (
            ("self", "owner", "owner", "self_target", "self_target", "target"),
            ("actor-missing", "missing", "member", "actor_not_found", "actor_not_found", "actor"),
            ("target-missing", "elder", "missing", "target_not_found", "target_not_found", "target"),
            ("rank", "member", "owner", "insufficient_rank", "insufficient_rank", "actor"),
        )
        for operation_id, actor_id, target_id, status, reason, subject in cases:
            with self.subTest(status=status):
                result = self.repository.kick(
                    operation_id, actor_id, target_id, manager_max_position=2,
                )
                self.assertEqual(
                    (result["status"], result["reason"], result["subject"]),
                    (status, reason, subject),
                )

        with db_backend.transaction(self.database) as conn:
            conn.execute("UPDATE user_xiuxian SET sect_id=2 WHERE user_id='member'")
        different_sect = self.repository.kick(
            "different-sect", "owner", "member", manager_max_position=2,
        )
        self.assertEqual(
            (different_sect["status"], different_sect["reason"], different_sect["subject"]),
            ("different_sect", "different_sect", "target"),
        )

        with db_backend.transaction(self.database) as conn:
            conn.execute("UPDATE user_xiuxian SET sect_id=1,sect_position=0 WHERE user_id='member'")
        target_not_lower = self.repository.kick(
            "target-not-lower", "elder", "member", manager_max_position=2,
        )
        self.assertEqual(
            (target_not_lower["status"], target_not_lower["reason"], target_not_lower["subject"]),
            ("target_not_lower", "target_not_lower", "target"),
        )

        with db_backend.transaction(self.database) as conn:
            conn.execute("UPDATE user_xiuxian SET sect_id=NULL WHERE user_id='member'")
        actor_not_in_sect = self.repository.kick(
            "actor-not-in-sect", "member", "owner", manager_max_position=2,
        )
        self.assertEqual(
            (actor_not_in_sect["status"], actor_not_in_sect["reason"], actor_not_in_sect["subject"]),
            ("actor_not_in_sect", "actor_not_in_sect", "actor"),
        )

        with db_backend.transaction(self.database) as conn:
            conn.execute("UPDATE user_xiuxian SET sect_id=1,sect_position=5 WHERE user_id='member'")
            conn.execute("DELETE FROM sects WHERE sect_id=1")
        sect_not_found = self.repository.kick(
            "sect-missing", "elder", "member", manager_max_position=2,
        )
        self.assertEqual(
            (sect_not_found["status"], sect_not_found["reason"], sect_not_found["subject"]),
            ("sect_not_found", "sect_not_found", "sect"),
        )

    def test_kick_rejection_reason_survives_application_and_ledger_replay(self):
        with db_backend.transaction(self.database) as conn:
            conn.execute("INSERT INTO user_xiuxian VALUES('elder',1,2,'长老',0)")
        with DatabaseUnitOfWork(self.database) as uow:
            OperationLedger().ensure_schema(uow)

        application = SectApplication(self.database)
        args = {
            "operation_id": "kick-reason-receipt",
            "user_id": "elder",
            "target_id": "owner",
            "manager_max_position": 2,
        }
        outcome = application.kick(**args)
        self.assertEqual((outcome.status, outcome.code), ("rejected", "target_not_lower"))
        self.assertEqual(
            (outcome.data["reason"], outcome.data["subject"]),
            ("target_not_lower", "target"),
        )
        with DatabaseUnitOfWork(self.database, read_only=True) as uow:
            row = uow.query_one(
                "SELECT result_json FROM operation_ledger WHERE operation_id=? AND action=?",
                (args["operation_id"], "sect.kick"),
            )
        saved = json.loads(row["result_json"])
        self.assertEqual(
            (saved["data"]["reason"], saved["data"]["subject"]),
            ("target_not_lower", "target"),
        )

        replay = application.kick(**args)
        self.assertTrue(replay.replayed)
        self.assertEqual(
            (replay.data["reason"], replay.data["subject"]),
            ("target_not_lower", "target"),
        )

        with DatabaseUnitOfWork(self.database) as uow:
            saved["data"].pop("reason")
            saved["data"].pop("subject")
            uow.execute(
                "UPDATE operation_ledger SET result_json=? WHERE operation_id=? AND action=?",
                (json.dumps(saved), args["operation_id"], "sect.kick"),
            )
        legacy_replay = application.kick(**args)
        self.assertTrue(legacy_replay.replayed)
        self.assertEqual(legacy_replay.code, "target_not_lower")
        self.assertNotIn("reason", legacy_replay.data)
        self.assertNotIn("subject", legacy_replay.data)


if __name__ == "__main__":
    unittest.main()
