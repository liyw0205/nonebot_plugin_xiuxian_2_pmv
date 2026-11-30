import tempfile
import unittest
from pathlib import Path

import nonebot

nonebot.init()

from nonebot_plugin_xiuxian_2.features.sect.transaction_service import (
    SectCloseJoinService,
)
from nonebot_plugin_xiuxian_2.compatibility.legacy_sect_join_state import (
    SectCloseJoinService as CompatibilitySectCloseJoinService,
)
from tests.test_db_backend import db_backend


class SectCloseJoinServiceTests(unittest.TestCase):
    def test_transaction_service_import_remains_a_compatibility_shim(self) -> None:
        self.assertIs(SectCloseJoinService, CompatibilitySectCloseJoinService)

    def test_sect_facade_does_not_wire_close_join_legacy_service(self):
        from nonebot_plugin_xiuxian_2.features.sect.presentation import sect_commands as sect_plugin

        self.assertFalse(hasattr(sect_plugin, "_sect_close_join_service_instance"))
        self.assertFalse(hasattr(sect_plugin, "_sect_close_join_service"))

    def setUp(self) -> None:
        self.temp_dir = tempfile.TemporaryDirectory()
        self.database = Path(self.temp_dir.name) / "sect.sqlite3"
        with db_backend.transaction(self.database) as conn:
            conn.execute(
                "CREATE TABLE user_xiuxian ("
                "user_id TEXT PRIMARY KEY, sect_id INTEGER, sect_position INTEGER)"
            )
            conn.execute(
                "CREATE TABLE sects ("
                "sect_id INTEGER PRIMARY KEY, sect_name TEXT, sect_owner TEXT, "
                "join_open INTEGER, closed INTEGER)"
            )
            conn.execute("INSERT INTO sects VALUES (1, '青云宗', 'owner', 1, 0)")
            conn.execute("INSERT INTO user_xiuxian VALUES ('owner', 1, 0)")
            conn.execute("INSERT INTO user_xiuxian VALUES ('elder', 1, 2)")
        self.service = SectCloseJoinService(self.database)

    def tearDown(self) -> None:
        self.temp_dir.cleanup()

    def value(self, sql):
        with db_backend.connection(self.database) as conn:
            return conn.execute(sql).fetchone()[0]

    def test_owner_closes_join_and_repeat_is_idempotent(self) -> None:
        first = self.service.close("close-1", "owner", expected_sect_id=1)
        second = self.service.close("close-1", "owner", expected_sect_id=1)

        self.assertEqual(first.status, "closed")
        self.assertEqual(second.status, "duplicate")
        self.assertEqual(self.value("SELECT join_open FROM sects WHERE sect_id=1"), 0)
        self.assertEqual(self.value("SELECT COUNT(*) FROM sect_close_join_operations"), 1)

    def test_close_rechecks_owner_closed_and_current_state(self) -> None:
        self.assertEqual(self.service.close("elder", "elder").status, "not_owner")
        with db_backend.transaction(self.database) as conn:
            conn.execute("UPDATE sects SET closed=1 WHERE sect_id=1")
        self.assertEqual(self.service.close("closed", "owner").status, "sect_closed")
        with db_backend.transaction(self.database) as conn:
            conn.execute("UPDATE sects SET closed=0, join_open=0 WHERE sect_id=1")
        self.assertEqual(self.service.close("already", "owner").status, "already_closed")

    def test_failure_rolls_back_state_and_operation(self) -> None:
        with db_backend.transaction(self.database) as conn:
            self.service._ensure_operations(conn)
            conn.execute(
                "CREATE TRIGGER fail_close_operation BEFORE INSERT "
                "ON sect_close_join_operations BEGIN "
                "SELECT RAISE(ABORT, 'operation failed'); END"
            )

        with self.assertRaises(db_backend.IntegrityError):
            self.service.close("fail", "owner")

        self.assertEqual(self.value("SELECT join_open FROM sects WHERE sect_id=1"), 1)

    def test_production_entry_uses_service_without_direct_update(self) -> None:
        source = (
            (Path(__file__).parents[1]) / 'nonebot_plugin_xiuxian_2/features/sect/presentation/sect_commands.py'
        ).read_text(encoding="utf-8")
        start = source.index("async def sect_close_join_")
        end = source.index("@sect_open_join.handle", start)
        handler = source[start:end]
        self.assertIn("sect_application.close_join(", handler)
        self.assertNotIn("_sect_close_join_service_instance", source)
        self.assertNotIn("def _sect_close_join_service(", source)
        self.assertNotIn("sql_message.update_sect_join_status(", handler)


if __name__ == "__main__":
    unittest.main()
