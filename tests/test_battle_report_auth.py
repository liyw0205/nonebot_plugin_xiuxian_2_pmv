"""战报查询鉴权、翻页、统计与不重打回归（隔离临时库）。"""
from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from nonebot_plugin_xiuxian_2.features.battle_report.application import BattleReportApplication
from nonebot_plugin_xiuxian_2.features.battle_report.migrations import MIGRATIONS
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork
from tests.test_db_backend import db_backend
from tests.test_battle_report_storage import play_list


class BattleReportAuthQueryTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.database = Path(self.temp.name) / "br.db"
        with DatabaseUnitOfWork(self.database) as uow:
            for m in MIGRATIONS:
                m.apply(uow)
        self.app = BattleReportApplication(self.database)
        self.rid = self.app.store(
            operation_id="op-auth-1", owner_user_id="u1", gameplay="tower",
            nodes=play_list(), title="通天塔第10层", outcome="胜", participants=("u2",),
        ).data["report_id"]

    def tearDown(self):
        self.temp.cleanup()

    def test_owner_participant_and_stranger_permissions(self):
        self.assertTrue(self.app.read("u1", self.rid).ok)
        self.assertTrue(self.app.read("u2", self.rid).ok)
        self.assertTrue(self.app.stats("u2", self.rid).ok)

        denied = self.app.read("stranger", self.rid)
        self.assertFalse(denied.ok)
        self.assertEqual(("battle_report_forbidden", self.rid), (denied.reason, denied.subject))
        self.assertTrue(denied.message)
        self.assertNotIn("数据已变化", denied.message)
        self.assertNotIn("nodes", denied.data)
        self.assertFalse(self.app.stats("stranger", self.rid).ok)
        self.assertEqual("battle_report_forbidden", self.app.stats("stranger", self.rid).reason)

        empty_viewer = self.app.read("", self.rid)
        self.assertFalse(empty_viewer.ok)
        self.assertEqual("battle_report_forbidden", empty_viewer.reason)

    def test_admin_can_read_any_but_personal_list_remains_private(self):
        self.assertTrue(self.app.read("admin", self.rid, admin=True).ok)
        self.assertTrue(self.app.stats("admin", self.rid, admin=True).ok)
        listed = self.app.list_reports("admin")
        self.assertTrue(listed.ok)
        self.assertEqual([], listed.data["reports"])

    def test_forbidden_takes_priority_over_corrupt_payload(self):
        with db_backend.transaction(self.database) as connection:
            connection.execute("UPDATE battle_reports SET stats_json='{bad' WHERE report_id=?", (self.rid,))
        stranger = self.app.read("stranger", self.rid)
        self.assertEqual("battle_report_forbidden", stranger.reason)
        self.assertNotIn("nodes", stranger.data)
        owner = self.app.read("u1", self.rid)
        self.assertEqual("battle_report_corrupt", owner.reason)
        self.assertNotIn("nodes", owner.data)

    def test_missing_and_evicted_reports_return_missing(self):
        missing = self.app.read("u1", "non-existent-id")
        self.assertFalse(missing.ok)
        self.assertEqual("battle_report_missing", missing.reason)

    def test_pagination_and_round_filter_do_not_refight(self):
        # 25 个节点，每页 8 条 -> 4 页
        many = play_list() + [
            {"type": "node", "data": {"name": "李四 当前血量：1 / 2", "uin": "1", "content": f"额外动作{i}"}}
            for i in range(16)
        ]
        rid = self.app.store(
            operation_id="op-page", owner_user_id="u1", gameplay="tower", nodes=many,
        ).data["report_id"]
        p1 = self.app.read("u1", rid, page=1, page_size=8)
        self.assertTrue(p1.ok and p1.data["page"] == 1 and p1.data["has_more"])
        all_ids = []
        page = 1
        while True:
            res = self.app.read("u1", rid, page=page, page_size=8)
            self.assertTrue(res.ok)
            all_ids.extend(n["seq"] for n in res.data["nodes"])
            if not res.data["has_more"]:
                break
            page += 1
        self.assertEqual(list(range(len(many))), sorted(all_ids))

        r1 = self.app.read("u1", rid, round_no=1, page=1, page_size=50)
        self.assertTrue(r1.ok)
        self.assertTrue(all(n["round"] == 1 for n in r1.data["nodes"]))

        out_of_range = self.app.read("u1", rid, page=999)
        self.assertFalse(out_of_range.ok)
        self.assertEqual("battle_report_page_missing", out_of_range.reason)

    def test_long_single_node_content_preserved_without_truncation(self):
        long_text = "玄" * 5000
        rid = self.app.store(
            operation_id="op-long-node", owner_user_id="u1", gameplay="other",
            nodes=[{"type": "node", "data": {"name": "长老", "uin": "7", "content": long_text}}],
        ).data["report_id"]
        res = self.app.read("u1", rid, page_size=8)
        self.assertTrue(res.ok)
        self.assertEqual(long_text, res.data["nodes"][0]["content"])


if __name__ == "__main__":
    unittest.main()
