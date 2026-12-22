from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from nonebot_plugin_xiuxian_2.features.sect.application import SectApplication
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork, OperationLedger


class SectRenameApplicationTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp_dir = tempfile.TemporaryDirectory()
        self.database = Path(self.temp_dir.name) / "sect.sqlite3"
        with DatabaseUnitOfWork(self.database) as uow:
            uow.execute(
                "CREATE TABLE user_xiuxian "
                "(user_id TEXT PRIMARY KEY,sect_id INTEGER,sect_position INTEGER)"
            )
            uow.execute("INSERT INTO user_xiuxian VALUES('owner',1,0)")
            uow.execute(
                "CREATE TABLE sects "
                "(sect_id INTEGER PRIMARY KEY,sect_name TEXT,sect_owner TEXT,sect_used_stone INTEGER)"
            )
            uow.execute("INSERT INTO sects VALUES(1,'旧宗','owner',1000)")
            uow.execute("INSERT INTO sects VALUES(2,'已有宗','other',1000)")
            uow.execute(
                "CREATE TABLE back "
                "(user_id TEXT,goods_id INTEGER,goods_num INTEGER,bind_num INTEGER)"
            )
            uow.execute("INSERT INTO back VALUES('owner',1999,2,1)")
            uow.execute(
                "CREATE TABLE sect_rename_operations "
                "(operation_id TEXT PRIMARY KEY,payload TEXT,previous_name TEXT,new_name TEXT)"
            )
            OperationLedger().ensure_schema(uow)
        self.application = SectApplication(self.database)

    def tearDown(self) -> None:
        self.temp_dir.cleanup()

    def test_name_exists_reason_and_message_are_saved_and_replayed(self) -> None:
        request = {
            "operation_id": "rename-existing-name",
            "user_id": "owner",
            "sect_id": 1,
            "new_name": "已有宗",
            "cost": 300,
            "card_id": 1999,
        }

        first = self.application.rename(**request)
        replay = self.application.rename(**request)

        self.assertEqual(first.status, "rejected")
        self.assertEqual(first.code, "name_exists")
        self.assertEqual(first.operation_id, request["operation_id"])
        self.assertEqual(
            first.data,
            {
                "status": "name_exists",
                "reason": "name_exists",
                "subject": "sect_name",
            },
        )
        self.assertEqual(first.message, "该宗门名称已存在，请选择其他名称。")
        self.assertTrue(replay.replayed)
        self.assertEqual(
            (replay.status, replay.code, replay.operation_id, replay.message, replay.data),
            (first.status, first.code, first.operation_id, first.message, first.data),
        )

        with DatabaseUnitOfWork(self.database, read_only=True) as uow:
            ledger_row = uow.query_one(
                "SELECT status,result_json FROM operation_ledger "
                "WHERE operation_id=? AND action='sect.rename'",
                (request["operation_id"],),
            )
            rename_receipts = uow.query_one(
                "SELECT COUNT(*) AS n FROM sect_rename_operations"
            )
        self.assertEqual(ledger_row["status"], "rejected")
        saved = json.loads(ledger_row["result_json"])
        self.assertEqual(saved["operation_id"], request["operation_id"])
        self.assertEqual(saved["code"], "name_exists")
        self.assertEqual(saved["message"], first.message)
        self.assertEqual(saved["data"]["reason"], "name_exists")
        self.assertEqual(saved["data"]["subject"], "sect_name")
        self.assertEqual(rename_receipts["n"], 0)


if __name__ == "__main__":
    unittest.main()
