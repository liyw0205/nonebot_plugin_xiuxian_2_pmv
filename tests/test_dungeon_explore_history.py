"""玩家「我的副本记录」只读聚合与命令合同。"""

from __future__ import annotations

import json
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

from nonebot_plugin_xiuxian_2.features.dungeon import migrations as dungeon_migrations
from nonebot_plugin_xiuxian_2.features.dungeon.explore_history import (
    EMPTY_TEXT,
    DungeonExploreHistoryApplication,
    format_dungeon_explore_history,
)
from nonebot_plugin_xiuxian_2.features.dungeon.manifest import FEATURE
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork
from tests.test_db_backend import db_backend

ROOT = Path(__file__).resolve().parents[1]
DUNGEON = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/dungeon/presentation/dungeon_commands.py'
HELP = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/base/presentation/base_commands.py'

NOW = datetime(2026, 1, 10, 12, 0, 0)


class FixedClock:
    def now(self) -> datetime:
        return NOW


def _identity(user_id: str) -> str:
    return json.dumps(
        {"action": "explore", "user_id": user_id}, ensure_ascii=True, sort_keys=True
    )


class HistoryFixture:
    def __init__(self, root: Path, *, migrate: bool = True) -> None:
        self.database = root / "game.db"
        if migrate:
            with DatabaseUnitOfWork(str(self.database), immediate=True) as uow:
                dungeon_migrations.apply_dungeon_explore(uow)

    def add(
        self,
        operation_id: str,
        user_id: str,
        *,
        layer: int = 2,
        dungeon_status: str = "exploring",
        result_status: str = "applied",
        message: str = "探索结果",
        battles: int = 1,
        updated_at: str = "2026-01-09 12:00:00",
    ) -> None:
        response = {
            "message": message,
            "battle_messages": [f"battle-{index}" for index in range(battles)],
        }
        with db_backend.transaction(self.database) as conn:
            conn.execute(
                "INSERT INTO dungeon_explore_operations("
                "operation_id,request_identity,phase,prepared_json,result_status,"
                "result_json,current_layer,dungeon_status,created_at,updated_at"
                ") VALUES (?,?,?,?,?,?,?,?,?,?)",
                (
                    operation_id,
                    _identity(user_id),
                    "completed",
                    "{}",
                    result_status,
                    json.dumps(response, ensure_ascii=True),
                    layer,
                    dungeon_status,
                    updated_at,
                    updated_at,
                ),
            )

    def raw(
        self,
        operation_id: str,
        identity: str,
        result_json: str,
        *,
        result_status: str = "applied",
        updated_at: str = "2026-01-09 12:00:00",
    ) -> None:
        with db_backend.transaction(self.database) as conn:
            conn.execute(
                "INSERT INTO dungeon_explore_operations("
                "operation_id,request_identity,phase,prepared_json,result_status,"
                "result_json,current_layer,dungeon_status,created_at,updated_at"
                ") VALUES (?,?,?,?,?,?,?,?,?,?)",
                (
                    operation_id,
                    identity,
                    "completed",
                    "{}",
                    result_status,
                    result_json,
                    1,
                    "exploring",
                    updated_at,
                    updated_at,
                ),
            )

    def tables(self) -> set[str]:
        with db_backend.connection(self.database) as conn:
            return {
                str(row[0])
                for row in conn.execute(
                    "SELECT name FROM sqlite_master WHERE type='table'"
                ).fetchall()
            }


class DungeonExploreHistoryTests(unittest.TestCase):
    def _fixture(self, root: Path) -> HistoryFixture:
        fixture = HistoryFixture(root)
        fixture.add(
            "r1",
            "u",
            layer=2,
            dungeon_status="exploring",
            message="获得灵石 100\n继续前进",
            battles=2,
            updated_at="2026-01-09 12:00:00",
        )
        fixture.add(
            "r2",
            "u",
            layer=3,
            dungeon_status="completed",
            message="通关",
            battles=1,
            updated_at="2026-01-08 12:00:00",
        )
        fixture.add(
            "r3",
            "u",
            result_status="state_changed",
            message="状态冲突",
            updated_at="2026-01-09 13:00:00",
        )
        fixture.add("r4", "x", layer=9, updated_at="2026-01-09 12:00:00")
        fixture.add("r5", "u", layer=1, updated_at="2026-01-01 12:00:00")
        return fixture

    def test_summary_window_aggregation_and_ordering(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            fixture = self._fixture(Path(temp))
            summary = DungeonExploreHistoryApplication(
                fixture.database, clock=FixedClock()
            ).summary("u")
            self.assertTrue(summary["ok"])
            self.assertEqual(
                (
                    summary["total"],
                    summary["cleared"],
                    summary["best_layer"],
                    summary["battles"],
                ),
                (2, 1, 3, 3),
            )
            self.assertEqual(
                [row["current_layer"] for row in summary["recent"]], [2, 3]
            )
            self.assertEqual(
                summary["recent"][0]["message"], "获得灵石 100\n继续前进"
            )

    def test_other_players_do_not_leak(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            fixture = self._fixture(Path(temp))
            summary = DungeonExploreHistoryApplication(
                fixture.database, clock=FixedClock()
            ).summary("x")
            self.assertEqual((summary["total"], summary["best_layer"]), (1, 9))

    def test_missing_table_degrades_without_creating_it(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            fixture = HistoryFixture(Path(temp), migrate=False)
            summary = DungeonExploreHistoryApplication(
                fixture.database, clock=FixedClock()
            ).summary("u")
            self.assertFalse(summary["ok"])
            self.assertEqual(summary["notice"], EMPTY_TEXT)
            self.assertNotIn("dungeon_explore_operations", fixture.tables())

    def test_malformed_and_wrong_identity_rows_are_skipped(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            fixture = HistoryFixture(Path(temp))
            fixture.raw("bad1", _identity("u"), "not-json")
            fixture.raw("bad2", _identity("u"), "[]")
            fixture.raw("bad3", _identity("other"), json.dumps({"message": "x"}))
            fixture.add("ok1", "u", updated_at="2026-01-09 12:00:00")
            summary = DungeonExploreHistoryApplication(
                fixture.database, clock=FixedClock()
            ).summary("u")
            self.assertEqual((summary["total"], summary["best_layer"]), (1, 2))

    def test_renderer_full_and_empty(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            fixture = self._fixture(Path(temp))
            text = format_dungeon_explore_history(
                DungeonExploreHistoryApplication(
                    fixture.database, clock=FixedClock()
                ).summary("u")
            )
            self.assertIn("近7天副本探索记录", text)
            self.assertIn("探索：2 次（通关 1）", text)
            self.assertIn("最高层：3 层 · 战斗 3 场", text)
            self.assertIn("最近：", text)
            self.assertIn("第2层 探索中：获得灵石 100 / 继续前进", text)
            self.assertIn("第3层 通关：通关", text)
            self.assertEqual(
                format_dungeon_explore_history({"ok": True, "total": 0}), EMPTY_TEXT
            )

    def test_invalid_history_time_cannot_affect_recent_totals_or_order(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            fixture = HistoryFixture(Path(temp))
            fixture.add("valid", "u", layer=2, updated_at="2026-01-09 12:00:00")
            for index, stamp in enumerate(("not-a-time", "2026-01-09 garbage", "", " ")):
                fixture.add(f"invalid-{index}", "u", layer=999, updated_at=stamp)
            before = fixture.database.read_bytes()
            summary = DungeonExploreHistoryApplication(fixture.database, clock=FixedClock()).summary("u")
            self.assertEqual((summary["total"], summary["best_layer"], summary["battles"]), (1, 2, 1))
            self.assertEqual([row["updated_at"] for row in summary["recent"]], ["2026-01-09 12:00:00"])
            self.assertEqual(fixture.database.read_bytes(), before)

    def test_time_window_and_sorting_compare_instants_in_compatible_formats(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            fixture = HistoryFixture(Path(temp))
            fixture.add("before", "u", updated_at="2026-01-03T11:59:59+00:00", message="expired")
            fixture.add("boundary", "u", updated_at="2026-01-03T20:00:00+08:00", message="boundary")
            fixture.add("newer", "u", updated_at="2026-01-09 12:00:00", message="newer")
            fixture.add("older", "u", updated_at="2026-01-09T19:00:00+08:00", message="older")
            before = fixture.database.read_bytes()
            summary = DungeonExploreHistoryApplication(fixture.database, clock=FixedClock()).summary("u")
            self.assertEqual(summary["total"], 3)
            self.assertEqual([row["message"] for row in summary["recent"]], ["newer", "older", "boundary"])
            self.assertEqual(fixture.database.read_bytes(), before)

    def test_aware_clock_preserves_offset_for_utc_receipt_boundary(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            fixture = HistoryFixture(Path(temp))
            fixture.add("boundary", "u", updated_at="2026-01-03 12:00:00")
            clock = SimpleNamespace(now=lambda: NOW.replace(tzinfo=timezone.utc).astimezone(timezone(timedelta(hours=8))))
            summary = DungeonExploreHistoryApplication(fixture.database, clock=clock).summary("u")
            self.assertEqual(summary["total"], 1)

    def test_handler_manifest_and_help_contract(self) -> None:
        source = DUNGEON.read_text(encoding="utf-8")
        adapter = (DUNGEON.parents[3] / "adapters/nonebot/dungeon_queries.py").read_text(encoding="utf-8")
        service = (DUNGEON.parents[1] / "query_command_service.py").read_text(encoding="utf-8")
        self.assertIn(
            'on_command(\n    "我的副本记录", aliases={"副本记录", "副本探索记录"}',
            adapter,
        )
        self.assertIn("format_dungeon_explore_history(self.history.summary(user_id))", service)
        self.assertIn("legacy.dungeon_explore_history_application", adapter)
        self.assertIn("我的副本记录", [spec.name for spec in FEATURE.commands])
        self.assertIn("__dungeon_help__", source)
        self.assertIn("- 我的副本记录", service)
        self.assertIn("查看近7天探索结果与奖励摘要", service)
        help_text = HELP.read_text(encoding="utf-8")
        self.assertIn("- 我的副本记录", help_text)
        self.assertIn("近7天副本探索层数与结果摘要", help_text)


if __name__ == "__main__":
    unittest.main()
