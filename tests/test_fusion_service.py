from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

import nonebot

nonebot.init(command_start={"", "/"})

from nonebot_plugin_xiuxian_2.features.fusion.fusion_service import FusionService
from nonebot_plugin_xiuxian_2.core.errors import DomainError
from tests.test_db_backend import db_backend


class FusionServiceTests(unittest.TestCase):
    def test_fusion_facade_defers_service_construction(self) -> None:
        from nonebot_plugin_xiuxian_2.features.fusion.presentation import fusion_commands as xiuxian_fusion

        self.assertFalse(hasattr(xiuxian_fusion, "_fusion_service_instance"))

    def test_fusion_facade_defers_item_catalog_construction(self) -> None:
        from nonebot_plugin_xiuxian_2.features.fusion.presentation import fusion_commands as xiuxian_fusion

        self.assertIsNone(xiuxian_fusion._items_instance)

    def test_fusion_facade_defers_sql_manager_construction(self) -> None:
        from pathlib import Path
        source = Path('nonebot_plugin_xiuxian_2/features/fusion/presentation/fusion_commands.py').read_text(encoding="utf-8")
        self.assertIn("_sql_message_instance = None", source)
        self.assertIn("def _sql_message(", source)
        self.assertIn("_sql_message().get_back_msg(", source)
        self.assertIn("_sql_message().get_user_info_with_id(", source)
        self.assertNotIn("sql_message = XiuxianDateManage()", source)

    def setUp(self) -> None:
        self.temp_dir = tempfile.TemporaryDirectory()
        self.database = Path(self.temp_dir.name) / "fusion.sqlite3"
        with db_backend.transaction(self.database) as conn:
            conn.execute("CREATE TABLE user_xiuxian (user_id TEXT PRIMARY KEY, stone INTEGER NOT NULL)")
            conn.execute("CREATE TABLE back (user_id TEXT NOT NULL, goods_id INTEGER NOT NULL, goods_name TEXT, goods_type TEXT, goods_num INTEGER NOT NULL, bind_num INTEGER DEFAULT 0, UNIQUE(user_id, goods_id))")
            conn.execute("INSERT INTO user_xiuxian VALUES (%s, %s)", ("user", 100))
            conn.execute("INSERT INTO back VALUES (%s, %s, %s, %s, %s, %s)", ("user", 1, "material", "道具", 5, 0))
            conn.execute("INSERT INTO back VALUES (%s, %s, %s, %s, %s, %s)", ("user", 20006, "protection", "道具", 1, 0))
        self.service = FusionService(self.database)
        self.service.get_result("schema-probe")

    def tearDown(self) -> None:
        self.temp_dir.cleanup()

    def state(self):
        with db_backend.connection(self.database) as conn:
            stone = int(conn.execute("SELECT stone FROM user_xiuxian WHERE user_id=%s", ("user",)).fetchone()[0])
            items = {int(row[0]): int(row[1]) for row in conn.execute("SELECT goods_id, goods_num FROM back WHERE user_id=%s", ("user",)).fetchall()}
            return stone, items

    def target_binding(self) -> int:
        with db_backend.connection(self.database) as conn:
            row = conn.execute("SELECT bind_num FROM back WHERE user_id=%s AND goods_id=%s", ("user", 2)).fetchone()
            return int(row[0]) if row else 0

    def apply(self, operation_id, successful, protection_item_id=None):
        return self.service.apply(operation_id, "user", 30, {1: 2}, 2, "target", "装备", successful=successful, protection_item_id=protection_item_id, max_goods_num=999)

    def test_success_consumes_all_costs_and_grants_reward(self) -> None:
        result = self.apply("success", True)
        self.assertEqual((result.status, result.successful), ("applied", True))
        self.assertEqual(self.state(), (70, {1: 3, 2: 1, 20006: 1}))
        self.assertEqual(self.target_binding(), 1)

    def test_failed_fusion_consumes_costs_without_reward(self) -> None:
        result = self.apply("failed", False)
        self.assertEqual((result.status, result.protected), ("applied", False))
        self.assertEqual(self.state(), (70, {1: 3, 20006: 1}))

    def test_protection_consumes_only_protection_item(self) -> None:
        result = self.apply("protected", False, 20006)
        self.assertTrue(result.protected)
        self.assertEqual(self.state(), (100, {1: 5, 20006: 0}))

    def test_insufficient_live_material_changes_nothing(self) -> None:
        result = self.service.apply("short", "user", 30, {1: 6}, 2, "target", "装备", successful=True, max_goods_num=999)
        self.assertEqual(result.status, "item_insufficient")
        self.assertEqual(self.state(), (100, {1: 5, 20006: 1}))

    def test_duplicate_reuses_first_roll_and_conflict_is_rejected(self) -> None:
        first = self.apply("repeat", True)
        # mutable successful roll must not break same-op replay
        duplicate = self.apply("repeat", False)
        self.assertEqual((first.status, duplicate.status), ("applied", "duplicate"))
        self.assertTrue(duplicate.successful)
        self.assertIsNotNone(self.service.get_result("repeat"))
        # different target identity conflicts
        conflict = self.service.apply("repeat", "user", 30, {1: 2}, 3, "other", "装备", successful=True, max_goods_num=999)
        self.assertEqual(conflict.status, "state_changed")
        self.assertEqual(self.state(), (70, {1: 3, 2: 1, 20006: 1}))

    def test_operation_failure_rolls_back_every_change(self) -> None:
        with db_backend.transaction(self.database) as conn:
            conn.execute("CREATE TRIGGER fail_fusion BEFORE INSERT ON fusion_operations BEGIN SELECT RAISE(ABORT, 'failed'); END")
        with self.assertRaises(db_backend.IntegrityError):
            self.apply("rollback", True)
        self.assertEqual(self.state(), (100, {1: 5, 20006: 1}))

    def test_ignored_reward_write_rolls_back_every_change(self) -> None:
        with db_backend.transaction(self.database) as conn:
            conn.execute(
                "CREATE TRIGGER ignore_fusion_reward BEFORE INSERT ON back "
                "WHEN NEW.goods_id=2 BEGIN SELECT RAISE(IGNORE); END"
            )
        with self.assertRaises(DomainError) as raised:
            self.apply("reward-ignore", True)
        self.assertEqual(raised.exception.code, "fusion_reward_write_rejected")
        self.assertEqual(raised.exception.details["subject"], "item:2")
        self.assertEqual(self.state(), (100, {1: 5, 20006: 1}))
        with db_backend.connection(self.database) as conn:
            self.assertEqual(
                conn.execute("SELECT COUNT(*) FROM fusion_operations").fetchone()[0], 0,
            )

    def test_ignored_stone_write_rolls_back_with_wallet_reason(self) -> None:
        with db_backend.transaction(self.database) as conn:
            conn.execute(
                "CREATE TRIGGER ignore_fusion_stone BEFORE UPDATE OF stone ON user_xiuxian "
                "BEGIN SELECT RAISE(IGNORE); END"
            )
        with self.assertRaises(DomainError) as raised:
            self.apply("stone-ignore", True)
        self.assertEqual(raised.exception.code, "fusion_stone_write_rejected")
        self.assertEqual(raised.exception.details["subject"], "stone_wallet")
        self.assertEqual(self.state(), (100, {1: 5, 20006: 1}))

    def test_ignored_material_write_rolls_back_with_item_subject(self) -> None:
        with db_backend.transaction(self.database) as conn:
            conn.execute(
                "CREATE TRIGGER ignore_fusion_material BEFORE UPDATE OF goods_num ON back "
                "WHEN OLD.goods_id=1 BEGIN SELECT RAISE(IGNORE); END"
            )
        with self.assertRaises(DomainError) as raised:
            self.apply("material-ignore", True)
        self.assertEqual(raised.exception.code, "fusion_material_write_rejected")
        self.assertEqual(raised.exception.details["subject"], "item:1")
        self.assertEqual(self.state(), (100, {1: 5, 20006: 1}))

    def test_rewritten_reward_projection_rolls_back(self) -> None:
        with db_backend.transaction(self.database) as conn:
            conn.execute(
                "INSERT INTO back(user_id,goods_id,goods_name,goods_type,goods_num,bind_num) "
                "VALUES('user',2,'target','装备',1,0)"
            )
            conn.execute(
                "CREATE TRIGGER rewrite_fusion_reward AFTER UPDATE OF goods_num ON back "
                "WHEN NEW.goods_id=2 BEGIN UPDATE back SET goods_num=goods_num+3 WHERE user_id=NEW.user_id AND goods_id=NEW.goods_id; END"
            )
        with self.assertRaises(DomainError) as raised:
            self.apply("reward-rewrite", True)
        self.assertEqual(raised.exception.code, "fusion_reward_projection_mismatch")
        self.assertEqual(raised.exception.details["subject"], "item:2")
        self.assertEqual(self.state(), (100, {1: 5, 2: 1, 20006: 1}))

    def test_ignored_receipt_rolls_back_and_same_operation_can_retry(self) -> None:
        with db_backend.transaction(self.database) as conn:
            conn.execute(
                "CREATE TRIGGER ignore_fusion_receipt BEFORE INSERT ON fusion_operations "
                "BEGIN SELECT RAISE(IGNORE); END"
            )
        with self.assertRaises(DomainError) as raised:
            self.apply("receipt-ignore", True)
        self.assertEqual(raised.exception.code, "fusion_receipt_write_rejected")
        self.assertEqual(raised.exception.details["subject"], "receipt")
        self.assertEqual(self.state(), (100, {1: 5, 20006: 1}))
        with db_backend.connection(self.database) as conn:
            self.assertEqual(
                conn.execute("SELECT COUNT(*) FROM fusion_operations").fetchone()[0], 0,
            )

        with db_backend.transaction(self.database) as conn:
            conn.execute("DROP TRIGGER ignore_fusion_receipt")
        result = self.apply("receipt-ignore", True)
        replay = self.apply("receipt-ignore", False)
        self.assertEqual((result.status, replay.status, replay.successful), ("applied", "duplicate", True))
        self.assertEqual(self.state(), (70, {1: 3, 2: 1, 20006: 1}))

    def test_receipt_projection_rewrite_rolls_back_every_change(self) -> None:
        with db_backend.transaction(self.database) as conn:
            conn.execute(
                "CREATE TRIGGER rewrite_fusion_receipt AFTER INSERT ON fusion_operations "
                "BEGIN UPDATE fusion_operations SET successful=0 WHERE operation_id=NEW.operation_id; END"
            )
        with self.assertRaises(DomainError) as raised:
            self.apply("receipt-rewrite", True)
        self.assertEqual(raised.exception.code, "fusion_receipt_projection_mismatch")
        self.assertEqual(raised.exception.details["subject"], "receipt")
        self.assertEqual(self.state(), (100, {1: 5, 20006: 1}))
        with db_backend.connection(self.database) as conn:
            self.assertEqual(
                conn.execute("SELECT COUNT(*) FROM fusion_operations").fetchone()[0], 0,
            )


if __name__ == "__main__":
    unittest.main()
