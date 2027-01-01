from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from nonebot_plugin_xiuxian_2.bootstrap import build_runtime_context
from nonebot_plugin_xiuxian_2.features.status.consistency_inspection import (
    ALL_CHECKS,
    rehearse_backup_restore,
    run_inspection,
)

# 与服务端 checks 名称对齐（兼容别名集合）
CHK_BACKPACK = "inventory_bounds" if "inventory_bounds" in ALL_CHECKS else ALL_CHECKS[4]
CHK_RELATIONS = "sect_reference" if "sect_reference" in ALL_CHECKS else ALL_CHECKS[0]


def _execute(path: Path, statements: list[tuple[str, tuple]] | list[str]) -> None:
    with sqlite3.connect(path) as conn:
        for item in statements:
            if isinstance(item, str):
                conn.execute(item)
            else:
                conn.execute(item[0], item[1])
        conn.commit()


def _dir_fingerprint(root: Path) -> dict[str, tuple[int, int, str]]:
    result: dict[str, tuple[int, int, str]] = {}
    for path in sorted(root.rglob("*")):
        if not path.is_file():
            continue
        stat = path.stat()
        digest = hashlib.sha256(path.read_bytes()).hexdigest()
        result[str(path.relative_to(root))] = (stat.st_mtime_ns, stat.st_size, digest)
    return result


def _table_dump(path: Path) -> dict[str, list[tuple]]:
    with sqlite3.connect(path) as conn:
        tables = [
            row[0]
            for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table' ORDER BY name"
            ).fetchall()
        ]
        return {
            table: conn.execute(f'SELECT * FROM "{table}" ORDER BY 1').fetchall()
            for table in tables
        }


def _has_table_issue(report: dict, table_keyword: str) -> bool:
    return any(
        table_keyword.lower() in str(issue.get("table", "")).lower()
        for issue in report.get("issues", [])
    )


class ConsistencyInspectionTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="xiuxian-inspection-test-")
        self.root = Path(self._tmp.name)
        # build_runtime_context 会配置独立 data_dir，绝不触碰真实运行库
        self.context = build_runtime_context(data_dir=str(self.root))
        self.game_db = Path(self.context.database.path("game_db"))
        self.player_db = Path(self.context.database.path("player_db"))
        self.game_db.parent.mkdir(parents=True, exist_ok=True)
        self.player_db.parent.mkdir(parents=True, exist_ok=True)

        _execute(self.game_db, [
            "CREATE TABLE user_xiuxian (user_id TEXT PRIMARY KEY, sect_id INTEGER, user_name TEXT)",
            "CREATE TABLE sects (sect_id INTEGER PRIMARY KEY, sect_name TEXT, sect_owner TEXT, leader TEXT)",
            "CREATE TABLE back (user_id TEXT, goods_id INTEGER, goods_name TEXT, goods_num INTEGER)",
            "CREATE TABLE user_cd (user_id TEXT PRIMARY KEY, type INTEGER, create_time TEXT, scheduled_time TEXT, last_check_info_time TEXT)",
            """CREATE TABLE operation_ledger (
                operation_id TEXT, action TEXT, status TEXT, result_json TEXT,
                created_at TEXT, updated_at TEXT, PRIMARY KEY (operation_id, action)
            )""",
        ])
        _execute(self.player_db, [
            "CREATE TABLE avatar (user_id TEXT PRIMARY KEY, main_id TEXT, avatar_id TEXT, active_id TEXT, create_time TEXT)",
            "CREATE TABLE partner (user_id TEXT PRIMARY KEY, partner_id TEXT, bind_time TEXT, affection INTEGER)",
            "CREATE TABLE map_combat_settlement (user_id TEXT PRIMARY KEY, snapshot TEXT NOT NULL DEFAULT '')",
        ])

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _seed_clean_baseline(self) -> None:
        _execute(self.game_db, [
            ("INSERT INTO sects (sect_id, sect_name, sect_owner, leader) VALUES (?, ?, ?, ?)", (1, "青云宗", "u_main_0001", None)),
            ("INSERT INTO user_xiuxian (user_id, sect_id, user_name) VALUES (?, ?, ?)", ("u_main_0001", 1, "宗主")),
            ("INSERT INTO user_xiuxian (user_id, sect_id, user_name) VALUES (?, ?, ?)", ("u_p1_00000001", 1, "成员甲")),
            ("INSERT INTO user_xiuxian (user_id, sect_id, user_name) VALUES (?, ?, ?)", ("u_p2_00000002", 1, "成员乙")),
            ("INSERT INTO user_xiuxian (user_id, sect_id, user_name) VALUES (?, ?, ?)", ("u_free_000001", None, "散修")),
            ("INSERT INTO back (user_id, goods_id, goods_name, goods_num) VALUES (?, ?, ?, ?)", ("u_main_0001", 1001, "灵草", 10)),
            ("INSERT INTO operation_ledger (operation_id, action, status, created_at, updated_at) VALUES (?, ?, ?, ?, ?)",
             ("op-ok-1", "map_explore", "applied", "2027-01-01 00:00:00", "2027-01-01 00:00:01")),
        ])
        _execute(self.player_db, [
            ("INSERT INTO avatar (user_id, main_id, avatar_id, active_id, create_time) VALUES (?, ?, ?, ?, ?)",
             ("u_main_0001", "u_main_0001", "u_av1_0000001", "u_main_0001", "2027-01-01 00:00:00")),
            ("INSERT INTO partner (user_id, partner_id) VALUES (?, ?)", ("u_p1_00000001", "u_p2_00000002")),
            ("INSERT INTO partner (user_id, partner_id) VALUES (?, ?)", ("u_p2_00000002", "u_p1_00000001")),
            ("INSERT INTO map_combat_settlement (user_id, snapshot) VALUES (?, ?)", ("u_main_0001", "")),
        ])

    def test_clean_baseline_has_no_issues_and_contract_shape(self) -> None:
        self._seed_clean_baseline()
        report = run_inspection(self.context)

        for key in ("sampled_at", "scope", "summary", "issues", "duration_ms", "missing"):
            self.assertIn(key, report)
        for key in ("checks", "issues", "critical", "warnings"):
            self.assertIn(key, report["summary"])
        self.assertIsInstance(report["sampled_at"], str)
        self.assertTrue(report["sampled_at"])
        self.assertIsInstance(report["duration_ms"], (int, float))
        self.assertGreaterEqual(report["duration_ms"], 0)
        self.assertIsInstance(report["issues"], list)
        self.assertIsInstance(report["missing"], list)
        self.assertEqual(report["issues"], [], f"干净基线不应误报: {report['issues']}")
        self.assertEqual(report["summary"]["issues"], 0)
        self.assertEqual(report["summary"]["critical"], 0)
        self.assertEqual(report["summary"]["warnings"], 0)

    def test_discovers_every_issue_category(self) -> None:
        self._seed_clean_baseline()
        now_text = "2027-01-02 00:00:00.000000"
        # 1) sect_id 指向不存在宗门 + avatar.user_id/main_id 指向不存在档案
        _execute(self.game_db, [
            ("INSERT INTO user_xiuxian (user_id, sect_id, user_name) VALUES (?, ?, ?)", ("u_orphan_sect", 9999, "孤儿宗门用户")),
        ])
        _execute(self.player_db, [
            ("INSERT INTO avatar (user_id, main_id, avatar_id, active_id, create_time) VALUES (?, ?, ?, ?, ?)",
             ("u_av_owner", "u_missing_main_999", "u_missing_av_888", "u_main_0001", "2027-01-01")),
            # 多条 active_id 指向同一主号
            ("INSERT INTO avatar (user_id, main_id, avatar_id, active_id, create_time) VALUES (?, ?, ?, ?, ?)",
             ("u_av_owner2", "u_missing_main_777", "u_missing_av_777", "u_main_0001", "2027-01-01")),
            # active_id 指向不存在档案
            ("INSERT INTO avatar (user_id, main_id, avatar_id, active_id, create_time) VALUES (?, ?, ?, ?, ?)",
             ("u_av_owner3", "u_av_owner3", "u_av_id_3", "u_no_such_active_555", "2027-01-01")),
            # 2) 道侣单向关系
            ("UPDATE partner SET partner_id=? WHERE user_id=?", ("u_p3_00000003", "u_p2_00000002")),
            # 6) map_combat_settlement 超期非空快照
            ("INSERT INTO map_combat_settlement (user_id, snapshot) VALUES (?, ?)",
             ("u_p1_00000001", json.dumps({"task_id": "t-stale", "status": "planned", "created_at": "2026-12-30 00:00:00.000000"}))),
        ])
        _execute(self.game_db, [
            # 3) 宗主 sect_owner 不是该宗成员（把宗门 1 的宗主改成散修）
            ("UPDATE sects SET sect_owner=? WHERE sect_id=?", ("u_free_000001", 1)),
            # 5) 背包 goods_num 负数和聚合超上限（两笔合计超过 max_goods_num）
            ("INSERT INTO back (user_id, goods_id, goods_name, goods_num) VALUES (?, ?, ?, ?)", ("u_main_0001", 1002, "灵石袋", -5)),
            ("INSERT INTO back (user_id, goods_id, goods_name, goods_num) VALUES (?, ?, ?, ?)", ("u_main_0001", 1003, "丹药", 900)),
            ("INSERT INTO back (user_id, goods_id, goods_name, goods_num) VALUES (?, ?, ?, ?)", ("u_main_0001", 1003, "丹药", 900)),
            # 6) operation_ledger started 超 1 小时（使用带微秒本地时间字符串）
            ("INSERT INTO operation_ledger (operation_id, action, status, created_at, updated_at) VALUES (?, ?, ?, ?, ?)",
             ("op-stale-started", "map_explore", "started", "2026-01-01 00:00:00.000000", "2026-01-01 00:00:00.000000")),
            # 7) failed / needs_reconcile 回执
            ("INSERT INTO operation_ledger (operation_id, action, status, created_at, updated_at) VALUES (?, ?, ?, ?, ?)",
             ("op-failed-1", "map_explore", "failed", "2027-01-02 00:00:00.000000", "2027-01-02 00:00:00.000000")),
            ("INSERT INTO operation_ledger (operation_id, action, status, created_at, updated_at) VALUES (?, ?, ?, ?, ?)",
             ("op-nr-1", "map_explore", "needs_reconcile", "2027-01-02 00:00:00.000000", "2027-01-02 00:00:00.000000")),
        ])

        report = run_inspection(self.context)
        self.assertTrue(_has_table_issue(report, "user_xiuxian"), "应报告 user_xiuxian 孤儿 sect_id")
        self.assertTrue(_has_table_issue(report, "partner"), "应报告 partner 双向不对称")
        self.assertTrue(_has_table_issue(report, "sects"), "应报告宗主身份不一致")
        self.assertTrue(_has_table_issue(report, "avatar"), "应报告化身异常")
        self.assertTrue(_has_table_issue(report, "back"), "应报告背包数量越界")
        self.assertTrue(
            _has_table_issue(report, "map_combat_settlement") or _has_table_issue(report, "operation_ledger"),
            "应报告超期待结算或超期 started 任务",
        )
        self.assertTrue(_has_table_issue(report, "operation_ledger"), "应报告异常回执计数")

        # 验证超期 1 小时口径与异常回执被准确捕获
        flat_reasons = " ".join(
            f"{i.get('code','')} {i.get('reason','')} {i.get('entity_id','')} {' '.join(i.get('sample_ids') or [])}"
            for i in report["issues"]
        )
        self.assertIn("op-failed-1", flat_reasons)
        self.assertIn("op-nr-1", flat_reasons)

        summary = report["summary"]
        self.assertGreaterEqual(summary["issues"], 5)
        self.assertEqual(summary["issues"], len(report["issues"]))
        self.assertLessEqual(summary["critical"] + summary["warnings"], summary["issues"])
        for issue in report["issues"]:
            for field in ("code", "severity", "entity_id", "table", "reason", "sample_ids", "count"):
                self.assertIn(field, issue)
            self.assertIn(issue["severity"], ("critical", "warning", "info"))

    def test_goods_limit_uses_xiuconfig_value(self) -> None:
        self._seed_clean_baseline()
        # 构造超过配置上限但低于硬编码默认 1000 的数量
        with mock.patch("nonebot_plugin_xiuxian_2.infrastructure.config.main.XiuConfig") as cfg_cls:
            cfg_cls.return_value.max_goods_num = 50
            _execute(self.game_db, [
                ("UPDATE back SET goods_num=? WHERE user_id=? AND goods_id=?", (80, "u_main_0001", 1001)),
            ])
            report = run_inspection(self.context, checks=[CHK_BACKPACK])
        self.assertTrue(_has_table_issue(report, "back"), "背包越界阈值必须取 XiuConfig().max_goods_num 而非硬编码")

    def test_missing_tables_are_skipped_and_reported(self) -> None:
        self._seed_clean_baseline()
        with sqlite3.connect(self.player_db) as conn:
            conn.execute("DROP TABLE partner")
            conn.commit()
        with sqlite3.connect(self.game_db) as conn:
            conn.execute("DROP TABLE operation_ledger")
            conn.commit()

        report = run_inspection(self.context)
        self.assertIsInstance(report["missing"], list)
        missing_text = json.dumps(report["missing"], ensure_ascii=False)
        self.assertIn("partner", missing_text)
        self.assertIn("operation_ledger", missing_text)
        self.assertFalse(_has_table_issue(report, "partner"))

    def test_run_inspection_is_strictly_readonly_for_mtime_and_data(self) -> None:
        self._seed_clean_baseline()
        _execute(self.game_db, [
            ("INSERT INTO user_xiuxian (user_id, sect_id, user_name) VALUES (?, ?, ?)", ("u_bad", 8888, "坏数据")),
        ])
        # 将文件 mtime 设为过去固定时刻，避免读取本身或未来写库被时间精度掩盖
        fixed_ns = 1_600_000_000_000_000_000
        os.utime(self.game_db, ns=(fixed_ns, fixed_ns))
        os.utime(self.player_db, ns=(fixed_ns, fixed_ns))

        before_files = _dir_fingerprint(self.root)
        before_game = _table_dump(self.game_db)
        before_player = _table_dump(self.player_db)

        run_inspection(self.context)

        after_files = _dir_fingerprint(self.root)
        after_game = _table_dump(self.game_db)
        after_player = _table_dump(self.player_db)

        self.assertEqual(after_files, before_files, "巡检不得修改库文件 mtime/内容或产生新文件")
        self.assertEqual(after_game, before_game, "巡检不得修改 game_db 业务数据")
        self.assertEqual(after_player, before_player, "巡检不得修改 player_db 业务数据")

    def test_sample_limit_truncates_samples_but_keeps_count(self) -> None:
        self._seed_clean_baseline()
        with sqlite3.connect(self.game_db) as conn:
            for idx in range(25):
                conn.execute(
                    "INSERT INTO back (user_id, goods_id, goods_name, goods_num) VALUES (?, ?, ?, ?)",
                    (f"u_bulk_{idx:03d}", 2000 + idx, "溢出物品", -10),
                )
            conn.commit()

        report = run_inspection(self.context, checks=[CHK_BACKPACK], sample_limit=5)
        back_issues = [i for i in report["issues"] if "back" in str(i.get("table", "")).lower()]
        self.assertTrue(back_issues, "应发现背包越界")
        for issue in back_issues:
            self.assertLessEqual(len(issue["sample_ids"]), 5)
            self.assertGreaterEqual(issue["count"], len(issue["sample_ids"]))

    def test_checks_filter_limits_scope(self) -> None:
        self._seed_clean_baseline()
        _execute(self.game_db, [
            ("INSERT INTO back (user_id, goods_id, goods_name, goods_num) VALUES (?, ?, ?, ?)", ("u_main_0001", 1002, "负物品", -5)),
            ("INSERT INTO user_xiuxian (user_id, sect_id, user_name) VALUES (?, ?, ?)", ("u_orphan", 7777, "孤儿")),
        ])
        report = run_inspection(self.context, checks=[CHK_BACKPACK])
        self.assertTrue(_has_table_issue(report, "back"))
        self.assertFalse(_has_table_issue(report, "user_xiuxian"))

    def test_rehearse_backup_restore_rejects_non_empty_target(self) -> None:
        source_dir = self.root / "rehearse-src"
        target_dir = self.root / "rehearse-dst-nonempty"
        source_dir.mkdir()
        target_dir.mkdir()
        _execute(source_dir / "xiuxian.db", [
            "CREATE TABLE demo (id INTEGER PRIMARY KEY, val TEXT)",
            "INSERT INTO demo (id, val) VALUES (1, 'backup-value')",
        ])
        (target_dir / "keep.txt").write_text("precious-existing-file", encoding="utf-8")
        before = _dir_fingerprint(target_dir)

        rejected = False
        try:
            outcome = rehearse_backup_restore(source_dir, target_dir)
            # 若实现采用返回字典而非抛错，必须明确失败且绝不覆盖
            rejected = isinstance(outcome, dict) and outcome.get("ok") is False
            self.assertTrue(rejected, f"非空目标目录必须拒绝恢复，实际返回 {outcome}")
        except (FileExistsError, FileNotFoundError, OSError, ValueError, RuntimeError):
            rejected = True

        self.assertTrue(rejected, "rehearse_backup_restore 必须拒绝非空目标目录")
        self.assertEqual(_dir_fingerprint(target_dir), before, "拒绝恢复时不得改动非空目标目录内任何文件")

    def test_rehearse_backup_restore_copies_to_empty_temp_dir(self) -> None:
        source_dir = self.root / "rehearse-src-ok"
        target_dir = self.root / "rehearse-dst-empty"
        source_dir.mkdir()
        target_dir.mkdir()
        _execute(source_dir / "xiuxian.db", [
            "CREATE TABLE demo (id INTEGER PRIMARY KEY, val TEXT)",
            "INSERT INTO demo (id, val) VALUES (1, 'restored-ok')",
            "INSERT INTO demo (id, val) VALUES (2, 'second-row')",
        ])
        _execute(source_dir / "player.db", [
            "CREATE TABLE partner (user_id TEXT PRIMARY KEY, partner_id TEXT)",
            "INSERT INTO partner (user_id, partner_id) VALUES ('a', 'b')",
        ])

        result = rehearse_backup_restore(source_dir, target_dir)
        self.assertIsInstance(result, dict)
        self.assertNotEqual(result.get("ok"), False)
        self.assertTrue(result.get("verified", result.get("ok", True)), f"隔离临时空目录恢复应成功: {result}")

        self.assertTrue((target_dir / "xiuxian.db").is_file())
        self.assertTrue((target_dir / "player.db").is_file())
        with sqlite3.connect(target_dir / "xiuxian.db") as conn:
            rows = conn.execute("SELECT id, val FROM demo ORDER BY id").fetchall()
        self.assertEqual(rows, [(1, "restored-ok"), (2, "second-row")])
        # 源目录保持原样未被破坏
        self.assertTrue((source_dir / "xiuxian.db").is_file())


if __name__ == "__main__":
    unittest.main()
