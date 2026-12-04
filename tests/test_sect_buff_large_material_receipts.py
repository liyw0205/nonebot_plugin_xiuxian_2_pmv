from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from nonebot_plugin_xiuxian_2.core.errors import DomainError
from nonebot_plugin_xiuxian_2.core.numeric import bind_sqlite_param, require_exact_integer
from nonebot_plugin_xiuxian_2.features.sect.application import SectApplication
from nonebot_plugin_xiuxian_2.features.sect.repository import SectRenameSqlRepository
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork, OperationLedger, request_hash


class SectBuffLargeMaterialReceiptTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.database = Path(self.temp.name) / "sect.db"

    def tearDown(self) -> None:
        self.temp.cleanup()

    def seed(self, balance: int) -> None:
        with DatabaseUnitOfWork(self.database) as uow:
            uow.execute("CREATE TABLE user_xiuxian(user_id TEXT PRIMARY KEY,sect_id INTEGER,sect_position INTEGER)")
            uow.execute("INSERT INTO user_xiuxian VALUES('u',1,3)")
            uow.execute("CREATE TABLE sects(sect_id INTEGER PRIMARY KEY,mainbuff TEXT,secbuff TEXT,sect_materials INTEGER)")
            uow.execute("INSERT INTO sects VALUES(1,'[101]','[201]',?)", (bind_sqlite_param(balance, exact=True),))
            uow.execute("CREATE TABLE BuffInfo(user_id TEXT PRIMARY KEY,main_buff INTEGER,sec_buff INTEGER)")
            uow.execute("INSERT INTO BuffInfo VALUES('u',0,0)")
            for table in ("sect_mainbuff_learn_operations", "sect_secbuff_learn_operations"):
                uow.execute(f"CREATE TABLE {table}(operation_id TEXT PRIMARY KEY,user_id TEXT,sect_id INTEGER,buff_id INTEGER,materials_cost INTEGER,materials_left INTEGER)")
            OperationLedger().ensure_schema(uow)

    @staticmethod
    def invoke(app: SectApplication, branch: str, operation_id: str, cost: int):
        method = app.learn_main if branch == "main" else app.learn_secondary
        return method(operation_id=operation_id, user_id="u", sect_id=1,
                      buff_id=101 if branch == "main" else 201, materials_cost=cost,
                      expected_catalog="[101]" if branch == "main" else "[201]")

    def values(self, branch: str):
        table = "sect_mainbuff_learn_operations" if branch == "main" else "sect_secbuff_learn_operations"
        buff_column = "main_buff" if branch == "main" else "sec_buff"
        with DatabaseUnitOfWork(self.database, read_only=True) as uow:
            sect = uow.query_one("SELECT sect_materials,typeof(sect_materials) AS storage FROM sects WHERE sect_id=1")
            buff = uow.query_one(f"SELECT {buff_column} AS value FROM BuffInfo WHERE user_id='u'")
            receipts = uow.query_all(f"SELECT operation_id,materials_cost,materials_left,typeof(materials_cost) AS cost_storage,typeof(materials_left) AS left_storage FROM {table} ORDER BY rowid")
            ledger = uow.query_all("SELECT operation_id,action,status,request_hash,result_json FROM operation_ledger ORDER BY rowid")
            return sect, buff, receipts, ledger

    def snapshot(self, *, include_ledger: bool = True):
        tables = ["user_xiuxian", "sects", "BuffInfo", "sect_mainbuff_learn_operations",
                  "sect_secbuff_learn_operations"]
        if include_ledger:
            tables.extend(("operation_ledger", "operation_audit"))
        with DatabaseUnitOfWork(self.database, read_only=True) as uow:
            return {table: uow.query_all(f"SELECT * FROM {table} ORDER BY rowid") for table in tables}

    def test_int64_boundary_and_oversized_materials_round_trip_through_receipt_and_ledger(self):
        cases = ((2**63 - 1, 2**63 - 2, "integer", "integer"),
                 (2**63, 1, "integer", "integer"),
                 (2**63 + 1, 2**63, "blob", "integer"),
                 (10**30 + 123, 10**30 + 100, "blob", "integer"),
                 (2 * 10**30 + 123, 10**30 + 100, "blob", "blob"))
        for branch in ("main", "secondary"):
            for index, (balance, cost, cost_storage, left_storage) in enumerate(cases):
                with self.subTest(branch=branch, balance=balance):
                    self.database = Path(self.temp.name) / f"{branch}-{index}.db"
                    self.seed(balance)
                    app = SectApplication(self.database)
                    operation_id = f"large-{branch}-{index}"
                    first = self.invoke(app, branch, operation_id, cost)
                    replay = self.invoke(app, branch, operation_id, cost)

                    self.assertTrue(first.ok)
                    self.assertTrue(replay.ok and replay.replayed)
                    self.assertEqual((cost, balance - cost),
                                     (first.data["materials_cost"], first.data["materials_left"]))
                    self.assertEqual(first.data, replay.data)
                    sect, buff, receipts, ledger = self.values(branch)
                    self.assertEqual(balance - cost, require_exact_integer(sect["sect_materials"], field="sect_materials", subject="1"))
                    self.assertEqual((101 if branch == "main" else 201,), (buff["value"],))
                    self.assertEqual(1, len(receipts))
                    self.assertEqual((cost, balance - cost), (
                        require_exact_integer(receipts[0]["materials_cost"], field="receipt_cost", subject=operation_id),
                        require_exact_integer(receipts[0]["materials_left"], field="receipt_balance", subject=operation_id)))
                    self.assertEqual((cost_storage, left_storage), (receipts[0]["cost_storage"], receipts[0]["left_storage"]))
                    self.assertEqual(1, len(ledger))
                    self.assertEqual(request_hash(dict(user_id="u", sect_id=1,
                        buff_id=101 if branch == "main" else 201, materials_cost=cost,
                        expected_catalog="[101]" if branch == "main" else "[201]")), ledger[0]["request_hash"])
                    self.assertEqual(first.to_dict(), json.loads(ledger[0]["result_json"]))
                    saved = self.snapshot()
                    repository = SectRenameSqlRepository(self.database)
                    method = repository.learn_main if branch == "main" else repository.learn_secondary
                    duplicate = method(operation_id, "u", 1, 101 if branch == "main" else 201, cost,
                                       expected_catalog="[101]" if branch == "main" else "[201]")
                    self.assertEqual(("duplicate", cost, balance - cost),
                                     (duplicate["status"], duplicate["materials_cost"], duplicate["materials_left"]))
                    conflict = self.invoke(app, branch, operation_id, cost + 1)
                    self.assertEqual("operation_conflict", conflict.code)
                    self.assertEqual(saved, self.snapshot())

    def test_oversized_write_rejections_roll_back_all_assets_and_retry_exact_request(self):
        balance, cost = 2 * 10**30 + 123, 10**30 + 100
        for branch in ("main", "secondary"):
            table = "sect_mainbuff_learn_operations" if branch == "main" else "sect_secbuff_learn_operations"
            for step, target, verb in (("materials", "sects", "UPDATE"),
                                       ("buff", "BuffInfo", "UPDATE"), ("receipt", table, "INSERT")):
                with self.subTest(branch=branch, step=step):
                    self.database = Path(self.temp.name) / f"rollback-{branch}-{step}.db"
                    self.seed(balance)
                    with DatabaseUnitOfWork(self.database) as uow:
                        uow.execute(f"CREATE TRIGGER reject_write BEFORE {verb} ON {target} BEGIN SELECT RAISE(IGNORE); END")
                    before = self.snapshot(include_ledger=False)
                    app = SectApplication(self.database)
                    operation_id = f"rollback-{branch}-{step}"
                    failed = self.invoke(app, branch, operation_id, cost)
                    reason = f"sect_{'mainbuff' if branch == 'main' else 'secbuff'}_{step}_write_rejected"
                    self.assertFalse(failed.ok)
                    self.assertEqual(reason, failed.code)
                    self.assertEqual(cost, failed.data["materials_cost"])
                    self.assertEqual("1" if step == "materials" else "u" if step == "buff" else operation_id,
                                     failed.data["subject"])
                    self.assertEqual(before, self.snapshot(include_ledger=False))
                    saved = self.snapshot()
                    ledger = saved["operation_ledger"][0]
                    self.assertEqual("failed", ledger["status"])
                    self.assertEqual(failed.to_dict(), json.loads(ledger["result_json"]))
                    self.assertEqual(1, len(saved["operation_audit"]))
                    self.assertEqual((operation_id, "failed"),
                                     (saved["operation_audit"][0]["operation_id"], saved["operation_audit"][0]["status"]))
                    retry = self.invoke(app, branch, operation_id, cost)
                    self.assertFalse(retry.ok or retry.replayed)
                    self.assertEqual(failed.data, retry.data)
                    self.assertEqual(reason, retry.code)
                    self.assertEqual(before, self.snapshot(include_ledger=False))
                    retried = self.snapshot()
                    self.assertEqual(ledger["request_hash"], retried["operation_ledger"][0]["request_hash"])
                    self.assertEqual(retry.to_dict(), json.loads(retried["operation_ledger"][0]["result_json"]))
                    self.assertEqual(2, len(retried["operation_audit"]))
                    with DatabaseUnitOfWork(self.database) as uow:
                        uow.execute("DROP TRIGGER reject_write")
                    recovered = self.invoke(app, branch, operation_id, cost)
                    self.assertTrue(recovered.ok and not recovered.replayed)
                    self.assertEqual((cost, balance - cost),
                                     (recovered.data["materials_cost"], recovered.data["materials_left"]))
                    settled = self.snapshot()
                    self.assertEqual(1, len(settled[table]))
                    self.assertEqual("applied", settled["operation_ledger"][0]["status"])
                    self.assertEqual(3, len(settled["operation_audit"]))
                    replay = self.invoke(app, branch, operation_id, cost)
                    self.assertTrue(replay.ok and replay.replayed)
                    self.assertEqual(recovered.data, replay.data)
                    self.assertEqual(settled, self.snapshot())

    def test_oversized_insufficient_materials_rejects_without_asset_or_receipt_change(self):
        balance, cost = 10**30 + 123, 10**30 + 124
        for branch in ("main", "secondary"):
            with self.subTest(branch=branch):
                self.database = Path(self.temp.name) / f"reject-{branch}.db"
                self.seed(balance)
                app = SectApplication(self.database)
                rejected = self.invoke(app, branch, f"reject-{branch}", cost)
                sect, buff, receipts, ledger = self.values(branch)
                self.assertFalse(rejected.ok)
                self.assertEqual("materials_insufficient", rejected.code)
                self.assertEqual(balance, require_exact_integer(sect["sect_materials"], field="sect_materials", subject="1"))
                self.assertEqual(0, buff["value"])
                self.assertEqual([], receipts)
                self.assertEqual("rejected", ledger[0]["status"])
                self.assertEqual(rejected.to_dict(), json.loads(ledger[0]["result_json"]))
                self.assertEqual(cost, json.loads(ledger[0]["result_json"])["data"]["materials_cost"])

    def test_historical_scientific_integer_is_read_exactly_and_lossy_real_is_refused(self):
        for branch in ("main", "secondary"):
            for stored_cost, stored_left, expected_error in (("1e2", "2e2", False), ("1e30", "200", True)):
                with self.subTest(branch=branch, stored_cost=stored_cost):
                    self.database = Path(self.temp.name) / f"history-{branch}-{int(expected_error)}.db"
                    self.seed(1000)
                    table = "sect_mainbuff_learn_operations" if branch == "main" else "sect_secbuff_learn_operations"
                    buff_id = 101 if branch == "main" else 201
                    with DatabaseUnitOfWork(self.database) as uow:
                        uow.execute(f"INSERT INTO {table} VALUES('old','u',1,?,?,?)", (buff_id, stored_cost, stored_left))
                        stored = uow.query_one(f"SELECT typeof(materials_cost) AS cost_type FROM {table} WHERE operation_id='old'")
                    self.assertEqual("real" if expected_error else "integer", stored["cost_type"])
                    repository = SectRenameSqlRepository(self.database)
                    method = repository.learn_main if branch == "main" else repository.learn_secondary
                    if expected_error:
                        with self.assertRaises(DomainError) as caught:
                            method("old", "u", 1, buff_id, int(2**63), expected_catalog="[101]" if branch == "main" else "[201]")
                        self.assertEqual("sect_" + ("mainbuff" if branch == "main" else "secbuff") + "_receipt_cost_precision_lost_real",
                                         caught.exception.details["reason"])
                    else:
                        replay = method("old", "u", 1, buff_id, 100, expected_catalog="[101]" if branch == "main" else "[201]")
                        self.assertEqual(("duplicate", 100, 200), (replay["status"], replay["materials_cost"], replay["materials_left"]))


if __name__ == "__main__":
    unittest.main()
