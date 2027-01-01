"""战报存储回归：入库、幂等、上限淘汰、保留期与损坏回执。

只使用临时库，且只喂入战斗已经生成的节点，绝不重新战斗。
"""
from __future__ import annotations

import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from nonebot_plugin_xiuxian_2.features.battle_report import repository as repository_module
from nonebot_plugin_xiuxian_2.features.battle_report.application import BattleReportApplication
from nonebot_plugin_xiuxian_2.features.battle_report.migrations import MIGRATIONS
from nonebot_plugin_xiuxian_2.features.battle_report.schemas import ReportRetention
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork
from tests.test_db_backend import db_backend

BASE_TIME = 1_770_000_000.0


def battle_node(speaker: str, content: str, uin: str = "10001") -> dict:
    """engine.BattleSystem.add_message 生成的节点形状。"""
    return {"type": "node", "data": {"name": f"{speaker} 当前血量：800 / 1000", "uin": uin, "content": content}}


def system_node(content: str) -> dict:
    """engine.BattleSystem.add_system_message 生成的节点形状。"""
    return {"type": "node", "data": {"name": "Bot", "uin": "999", "content": content}}


def play_list(hits: int = 2) -> list[dict]:
    """一段真实形状的战报：回合标记、技能伤害、普通攻击、宠物战绩、结算行。"""
    nodes = [system_node("参战宠物：\n李四携带灵狐参战（罕见·攻击，技能：灵火）")]
    for round_no in range(1, hits + 1):
        nodes.append(battle_node("李四", f"☆------李四的第{round_no}回合------☆"))
        nodes.append(battle_node("李四", f"李四使用焚天诀，对王五造成{1200 * round_no}伤害！"))
        nodes.append(battle_node("王五", f"王五发起攻击，对李四造成{800 * round_no}伤害！"))
    nodes.append(system_node("宠物战绩：\n李四的灵狐：触发2次，造成600伤害，减伤300"))
    nodes.append(system_node("战斗结束: 李四 方获胜!"))
    return nodes


class BattleReportStorageTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.database = Path(self.temp.name) / "battle_report.db"
        with DatabaseUnitOfWork(self.database) as uow:
            for migration in MIGRATIONS:
                migration.apply(uow)
        self.now = BASE_TIME
        self.app = BattleReportApplication(self.database, clock=lambda: self.now)

    def tearDown(self):
        self.temp.cleanup()

    def advance(self, seconds: float = 1.0):
        self.now += seconds
        return self.now

    def store(self, operation_id: str = "battle-report:msg1:u1", gameplay: str = "tower", **options):
        values = {
            "operation_id": operation_id,
            "owner_user_id": "u1",
            "gameplay": gameplay,
            "nodes": play_list(),
            "title": "通天塔第10层",
            "outcome": "胜",
        }
        values.update(options)
        return self.app.store(**values)

    def rows(self, sql: str, params: tuple = ()):
        with db_backend.connection(self.database) as connection:
            return [tuple(row) for row in connection.execute(sql, params).fetchall()]

    def test_stored_nodes_match_generated_report_without_refighting(self):
        with patch(
            "nonebot_plugin_xiuxian_2.features.combat_settlement.engine.BattleSystem.run_battle",
            side_effect=AssertionError("入库不得重新战斗"),
        ):
            result = self.store()
        self.assertTrue(result.ok, result.to_dict())
        report_id = result.data["report_id"]
        nodes = play_list()
        self.assertEqual(len(nodes), result.data["node_count"])
        self.assertEqual(len(nodes), result.data["stored_count"])
        self.assertEqual(2, result.data["round_count"])
        self.assertEqual(
            [(index, content["data"]["content"]) for index, content in enumerate(nodes)],
            self.rows(
                "SELECT seq, content FROM battle_report_nodes WHERE report_id=? ORDER BY seq", (report_id,)
            ),
        )
        self.assertEqual([("u1", "tower")], self.rows("SELECT owner_user_id, gameplay FROM battle_reports"))

    def test_round_markers_assign_rounds_and_system_nodes_are_flagged(self):
        report_id = self.store().data["report_id"]
        stored = self.rows(
            "SELECT seq, round, kind, speaker FROM battle_report_nodes WHERE report_id=? ORDER BY seq", (report_id,)
        )
        self.assertEqual([0, 1, 1, 1, 2, 2, 2, 2, 2], [row[1] for row in stored])
        self.assertEqual(["system", "node", "node", "node", "node", "node", "node", "system", "system"],
                         [row[2] for row in stored])
        self.assertEqual(["李四", "王五"], sorted({row[3] for row in stored if row[2] == "node"}))

    def test_repeated_operation_id_replays_the_same_report(self):
        first = self.store()
        second = self.store()
        self.assertTrue(second.ok)
        self.assertTrue(second.replayed)
        self.assertEqual(first.data["report_id"], second.data["report_id"])
        self.assertEqual(1, self.rows("SELECT COUNT(*) FROM battle_reports")[0][0])
        self.assertEqual(1, self.rows("SELECT COUNT(*) FROM battle_report_nodes")[0][0] // len(play_list()))

    def test_same_operation_id_with_other_payload_is_rejected(self):
        stored = self.store()
        conflict = self.store(nodes=play_list(hits=1))
        self.assertFalse(conflict.ok)
        self.assertEqual("battle_report_receipt_conflict", conflict.reason)
        self.assertEqual("battle-report:msg1:u1", conflict.subject)
        self.assertEqual([stored.data["report_id"]], [row[0] for row in self.rows("SELECT report_id FROM battle_reports")])

    def test_empty_or_malformed_nodes_are_rejected(self):
        empty = self.store(nodes=[])
        self.assertFalse(empty.ok)
        self.assertEqual("battle_report_nodes_empty", empty.reason)
        self.assertEqual("通天塔第10层", empty.subject)
        malformed = self.store(operation_id="battle-report:msg2:u1", nodes=[{"oops": True}])
        self.assertFalse(malformed.ok)
        self.assertEqual("battle_report_nodes_invalid", malformed.reason)
        self.assertEqual(0, self.rows("SELECT COUNT(*) FROM battle_reports")[0][0])

    def test_owner_and_gameplay_are_validated(self):
        no_owner = self.store(operation_id="battle-report:msg3:u1", owner_user_id="")
        self.assertFalse(no_owner.ok)
        self.assertEqual("battle_report_owner_invalid", no_owner.reason)
        no_gameplay = self.store(operation_id="battle-report:msg4:u1", gameplay="")
        self.assertFalse(no_gameplay.ok)
        self.assertEqual("battle_report_gameplay_invalid", no_gameplay.reason)
        self.assertEqual(0, self.rows("SELECT COUNT(*) FROM battle_reports")[0][0])

    def test_unknown_gameplay_is_normalized_to_other(self):
        result = self.store(operation_id="battle-report:msg5:u1", gameplay="未知玩法")
        self.assertTrue(result.ok)
        self.assertEqual("other", result.data["gameplay"])

    def test_long_report_is_truncated_and_marked(self):
        application = BattleReportApplication(
            self.database, retention=ReportRetention(max_nodes=4), clock=lambda: self.now
        )
        result = application.store(
            operation_id="battle-report:msg6:u1", owner_user_id="u1", gameplay="tower",
            nodes=play_list(hits=3), title="长战报", outcome="胜",
        )
        self.assertTrue(result.ok)
        full_nodes = play_list(hits=3)
        self.assertEqual(len(full_nodes), result.data["node_count"])
        self.assertEqual(4, result.data["stored_count"])
        self.assertTrue(result.data["truncated"])
        read = application.read("u1", result.data["report_id"])
        self.assertTrue(read.ok)
        self.assertTrue(read.data["truncated"])
        self.assertEqual(read.data["nodes"][-1]["content"], full_nodes[3]["data"]["content"])

    def test_owner_report_cap_evicts_oldest_reports(self):
        application = BattleReportApplication(
            self.database, retention=ReportRetention(max_reports=3, max_reports_per_gameplay=3), clock=lambda: self.now
        )
        identifiers = []
        for index in range(5):
            self.advance()
            outcome = application.store(
                operation_id=f"battle-report:cap{index}:u1", owner_user_id="u1", gameplay="tower",
                nodes=play_list(), title=f"第{index}场", outcome="胜",
            )
            identifiers.append(outcome.data["report_id"])
        self.assertEqual(list(reversed(identifiers[-3:])), self.remaining_ids(application, "u1"))
        self.assertFalse(application.read("u1", identifiers[0]).ok)
        self.assertEqual("battle_report_missing", application.read("u1", identifiers[0]).reason)
        self.assertEqual(identifiers[0], application.read("u1", identifiers[0]).subject)

    def test_per_gameplay_cap_only_evicts_that_gameplay(self):
        application = BattleReportApplication(
            self.database, retention=ReportRetention(max_reports=10, max_reports_per_gameplay=2), clock=lambda: self.now
        )
        tower_ids = []
        for index in range(3):
            self.advance()
            tower_ids.append(application.store(
                operation_id=f"battle-report:t{index}:u1", owner_user_id="u1", gameplay="tower",
                nodes=play_list(), title="塔", outcome="胜",
            ).data["report_id"])
        self.advance()
        map_id = application.store(
            operation_id="battle-report:m0:u1", owner_user_id="u1", gameplay="map",
            nodes=play_list(), title="节点", outcome="胜",
        ).data["report_id"]
        remaining = self.remaining_ids(application, "u1")
        self.assertEqual(3, len(remaining))
        self.assertEqual({tower_ids[1], tower_ids[2], map_id}, set(remaining))
        self.assertIn(map_id, remaining)
        self.assertNotIn(tower_ids[0], remaining)

    def test_eviction_is_scoped_per_owner(self):
        application = BattleReportApplication(
            self.database, retention=ReportRetention(max_reports=1, max_reports_per_gameplay=1), clock=lambda: self.now
        )
        self.advance()
        first = application.store(
            operation_id="battle-report:o1:u1", owner_user_id="u1", gameplay="tower",
            nodes=play_list(), title="甲", outcome="胜",
        ).data["report_id"]
        self.advance()
        other = application.store(
            operation_id="battle-report:o1:u2", owner_user_id="u2", gameplay="tower",
            nodes=play_list(), title="乙", outcome="胜",
        ).data["report_id"]
        self.assertEqual(1, len(self.remaining_ids(application, "u1")))
        self.assertIn(first, self.remaining_ids(application, "u1"))
        self.assertEqual([other], self.remaining_ids(application, "u2"))

    def test_expired_reports_are_pruned_and_surviving_ones_kept(self):
        application = BattleReportApplication(
            self.database, retention=ReportRetention(max_reports=10, max_reports_per_gameplay=10, keep_hours=1),
            clock=lambda: self.now,
        )
        self.advance()
        old = application.store(
            operation_id="battle-report:old:u1", owner_user_id="u1", gameplay="tower",
            nodes=play_list(), title="旧战报", outcome="胜",
        ).data["report_id"]
        self.advance(2 * 3600)
        pruned = application.prune()
        self.assertTrue(pruned.ok)
        self.assertEqual(1, pruned.data["expired"])
        self.assertEqual(1, pruned.data["deleted"])
        with db_backend.transaction(self.database) as connection:
            connection.execute("INSERT INTO battle_reports (report_id, owner_user_id, gameplay, title, outcome, summary_json, stats_json, node_count, stored_count, round_count, truncated, occurred_at, created_at, expires_at) VALUES ('exp-manual','u1','tower','旧','', '{}','{}',0,0,0,0,'',?,?)", (self.now - 10, self.now - 1))
        manual = application.prune()
        self.assertTrue(manual.ok)
        self.assertEqual(1, manual.data["deleted"])
        fresh = application.store(
            operation_id="battle-report:new:u1", owner_user_id="u1", gameplay="tower",
            nodes=play_list(), title="新战报", outcome="胜",
        ).data["report_id"]
        self.assertEqual([(fresh,)], self.rows("SELECT report_id FROM battle_reports"))
        self.assertEqual(
            [(fresh,)],
            self.rows("SELECT report_id FROM battle_report_nodes WHERE report_id=?", (fresh,))[:1],
        )
        self.assertEqual([], self.rows("SELECT 1 FROM battle_report_nodes WHERE report_id=?", (old,)))
        self.assertEqual("battle_report_missing", application.read("u1", old).reason)

    def test_store_prunes_expired_without_waiting_for_a_job(self):
        application = BattleReportApplication(
            self.database, retention=ReportRetention(max_reports=10, max_reports_per_gameplay=10, keep_hours=1),
            clock=lambda: self.now,
        )
        self.advance()
        old = application.store(
            operation_id="battle-report:old2:u1", owner_user_id="u1", gameplay="tower",
            nodes=play_list(), title="旧战报", outcome="胜",
        ).data["report_id"]
        self.advance(2 * 3600)
        result = application.store(
            operation_id="battle-report:new2:u1", owner_user_id="u1", gameplay="tower",
            nodes=play_list(), title="新战报", outcome="胜",
        )
        self.assertEqual(1, result.data["pruned"])
        self.assertEqual([], self.rows("SELECT 1 FROM battle_reports WHERE report_id=?", (old,)))

    def test_write_failure_is_reported_and_leaves_no_partial_rows(self):
        with patch.object(
            repository_module.BattleReportRepository, "insert_nodes",
            side_effect=sqlite3.OperationalError("database is locked"),
        ):
            result = self.store(operation_id="battle-report:fail:u1")
        self.assertFalse(result.ok)
        self.assertEqual("battle_report_write_rejected", result.reason)
        self.assertEqual("battle-report:fail:u1", result.subject)
        self.assertEqual(0, self.rows("SELECT COUNT(*) FROM battle_reports")[0][0])
        self.assertEqual(0, self.rows("SELECT COUNT(*) FROM battle_report_nodes")[0][0])
        self.assertEqual(0, self.rows("SELECT COUNT(*) FROM battle_report_participants")[0][0])
        self.assertEqual(0, self.rows("SELECT COUNT(*) FROM battle_report_operations")[0][0])

    def test_corrupt_receipt_is_reported_instead_of_replayed(self):
        report_id = self.store().data["report_id"]
        with db_backend.transaction(self.database) as connection:
            connection.execute("UPDATE battle_reports SET stats_json='{\"broken' WHERE report_id=?", (report_id,))
        read = self.app.read("u1", report_id)
        self.assertFalse(read.ok)
        self.assertEqual("battle_report_corrupt", read.reason)
        self.assertEqual(report_id, read.subject)
        self.assertNotIn("nodes", read.data)
        listed = self.app.list_reports("u1")
        self.assertEqual([], listed.data["reports"])
        self.assertEqual(1, listed.data["skipped_corrupt"])

    def test_missing_nodes_are_reported_as_corrupt(self):
        report_id = self.store().data["report_id"]
        with db_backend.transaction(self.database) as connection:
            connection.execute("DELETE FROM battle_report_nodes WHERE report_id=?", (report_id,))
        read = self.app.read("u1", report_id)
        self.assertFalse(read.ok)
        self.assertEqual("battle_report_corrupt", read.reason)

    def test_participants_are_recorded_with_the_report(self):
        result = self.store(participants=("u2", "u1", "", 3))
        self.assertTrue(result.ok)
        self.assertEqual(["u1", "u2"], sorted(str(user) for user in result.data["participants"]))
        stored = self.rows("SELECT user_id, role FROM battle_report_participants WHERE report_id=? ORDER BY user_id",
                           (result.data["report_id"],))
        self.assertEqual([("u1", "owner"), ("u2", "participant")], stored)

    def test_occurred_at_is_stored_for_display_and_indexing(self):
        result = self.store(occurred_at="2026-12-31 08:30:00")
        self.assertEqual("2026-12-31 08:30:00", result.data["occurred_at"])
        self.assertEqual(
            [("2026-12-31 08:30:00",)],
            self.rows("SELECT occurred_at FROM battle_reports WHERE report_id=?", (result.data["report_id"],)),
        )

    def test_retention_values_are_validated(self):
        for options in ({"max_reports": -1}, {"max_nodes": 0}, {"keep_hours": -1}):
            with self.subTest(**options):
                with self.assertRaises(ValueError):
                    ReportRetention(**options)

    def test_migrations_are_idempotent_and_versioned(self):
        with DatabaseUnitOfWork(self.database) as uow:
            for migration in MIGRATIONS:
                migration.apply(uow)
        self.assertEqual(
            ["battle_report.001", "battle_report.002", "battle_report.003"],
            [migration.version for migration in MIGRATIONS],
        )
        self.assertTrue(all(migration.checksum for migration in MIGRATIONS))

    def remaining_ids(self, application, user_id):
        listed = application.list_reports(user_id, limit=50)
        self.assertTrue(listed.ok)
        return [row["report_id"] for row in listed.data["reports"]]


if __name__ == "__main__":
    unittest.main()
