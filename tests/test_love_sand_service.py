import tempfile
import unittest
from pathlib import Path

import nonebot
nonebot.init()

from nonebot_plugin_xiuxian_2.features.impart.transaction_service import LoveSandUseService
from nonebot_plugin_xiuxian_2.features.impart.migrations import (
    apply_impart_exact_crystal_balances,
    apply_impart_exact_crystal_game_receipts,
    apply_impart_love_sand_operations,
)
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork
from tests.test_db_backend import db_backend


class LoveSandUseServiceTests(unittest.TestCase):
    def test_impart_facade_no_longer_exposes_legacy_love_sand_service(self):
        from nonebot_plugin_xiuxian_2.features.impart.presentation import impart_commands as xiuxian_impart

        self.assertFalse(hasattr(xiuxian_impart, "_love_sand_service_instance"))

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        root = Path(self.temp.name)
        self.game, self.impart, self.player = root / "game.db", root / "impart.db", root / "player.db"
        with db_backend.transaction(self.game) as conn:
            conn.execute("CREATE TABLE back(user_id TEXT,goods_id INTEGER,goods_num INTEGER,bind_num INTEGER,PRIMARY KEY(user_id,goods_id))")
            conn.execute("INSERT INTO back VALUES (%s,%s,%s,%s)", ("u", 20016, 3, 3))
        with db_backend.transaction(self.impart) as conn:
            conn.execute("CREATE TABLE xiuxian_impart(user_id TEXT PRIMARY KEY,stone_num INTEGER)")
            conn.execute("INSERT INTO xiuxian_impart VALUES (%s,%s)", ("u", 7))
        with DatabaseUnitOfWork(self.game) as uow:
            apply_impart_love_sand_operations(uow)
            apply_impart_exact_crystal_game_receipts(uow)
        with DatabaseUnitOfWork(self.impart) as uow:
            apply_impart_exact_crystal_balances(uow)
        self.service = LoveSandUseService(self.game, self.impart, self.player)

    def tearDown(self): self.temp.cleanup()

    def test_success_duplicate_conflict_and_state_change(self):
        first = self.service.apply("op", "u", 20016, 2, 40, 3, 7)
        duplicate = self.service.apply("op", "u", 20016, 2, 40, 3, 7)
        conflict = self.service.apply("op", "u", 20016, 1, 20, 1, 47)
        stale = self.service.apply("stale", "u", 20016, 1, 10, 2, 47)
        self.assertEqual((first.status, duplicate.status, conflict.status, stale.status), ("applied", "duplicate", "operation_conflict", "state_changed"))
        with db_backend.connection(self.game) as conn: self.assertEqual(conn.execute("SELECT goods_num FROM back").fetchone()[0], 1)
        with db_backend.connection(self.impart) as conn: self.assertEqual(conn.execute("SELECT stone_num FROM xiuxian_impart").fetchone()[0], 47)
        with db_backend.connection(self.player) as conn: self.assertEqual(tuple(conn.execute('SELECT "思恋流沙使用","思恋结晶获取" FROM statistics').fetchone()), (2, 40))

    def test_operation_failure_rolls_back(self):
        with db_backend.transaction(self.game) as conn:
            conn.execute("CREATE TRIGGER fail_love_sand BEFORE INSERT ON love_sand_operations BEGIN SELECT RAISE(ABORT,'failed'); END")
        with self.assertRaises(db_backend.IntegrityError): self.service.apply("fail", "u", 20016, 1, 30, 3, 7)
        with db_backend.connection(self.game) as conn: self.assertEqual(conn.execute("SELECT goods_num FROM back").fetchone()[0], 3)
        with db_backend.connection(self.impart) as conn: self.assertEqual(conn.execute("SELECT stone_num FROM xiuxian_impart").fetchone()[0], 7)

    def test_love_sand_handler_uses_feature_application(self):
        source = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/impart/presentation/impart_commands.py'
        text = source.read_text(encoding="utf-8")
        handler = text[text.index("async def use_love_sand"):text.index("@impart_back.handle")]
        self.assertIn("impart_application.love_sand(", handler)

    def test_card_compose_handler_uses_feature_application(self):
        source = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/impart/presentation/impart_commands.py'
        text = source.read_text(encoding="utf-8")
        handler = text[text.index("async def impart_compose_"):text.index("@impart_disassemble.handle")]
        self.assertIn("impart_application.compose(", handler)

    def test_card_disassemble_handler_uses_feature_application(self):
        source = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/impart/presentation/impart_commands.py'
        text = source.read_text(encoding="utf-8")
        handler = text[text.index("async def impart_disassemble_"):]
        self.assertIn("impart_application.disassemble(", handler)


if __name__ == "__main__": unittest.main()
