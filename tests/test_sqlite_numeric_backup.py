from __future__ import annotations

import sqlite3
import subprocess
import tempfile
import unittest
import zipfile
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

from nonebot_plugin_xiuxian_2.core.numeric import register_numeric_functions
from nonebot_plugin_xiuxian_2.infrastructure.database import BackupService, DatabaseCatalog
from nonebot_plugin_xiuxian_2.infrastructure.filesystem import game_resources as updater


class NumericBackupTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory(prefix="numeric-backup-")
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.source = self.root / "source ? #" / "xiuxian.db"
        self.source.parent.mkdir()
        self.target = self.root / "target.db"
        self.manager = updater.UpdateManager.__new__(updater.UpdateManager)
        with closing(sqlite3.connect(self.source)) as connection:
            register_numeric_functions(connection)
            connection.executescript("""
                CREATE TABLE user_xiuxian (
                    user_id TEXT PRIMARY KEY,
                    exp TEXT COLLATE xiuxian_integer NOT NULL,
                    stone TEXT NOT NULL
                );
                CREATE INDEX idx_user_xiuxian_exp_numeric_rank
                    ON user_xiuxian(xiuxian_int_text(exp) COLLATE xiuxian_integer DESC, user_id);
                CREATE INDEX idx_user_xiuxian_stone_numeric_rank
                    ON user_xiuxian(xiuxian_int_sort_key(stone) DESC, user_id);
                CREATE TABLE numeric_keys (
                    value TEXT COLLATE xiuxian_integer PRIMARY KEY
                ) WITHOUT ROWID;
                CREATE TABLE audit (value TEXT);
                CREATE TRIGGER record_insert AFTER INSERT ON numeric_keys BEGIN
                    INSERT INTO audit VALUES ('semi;colon');
                    INSERT INTO audit VALUES (NEW.value);
                END;
                CREATE VIEW numeric_view AS SELECT value FROM numeric_keys;
            """)
            connection.executemany(
                "INSERT INTO user_xiuxian VALUES (?, ?, ?)",
                [("a", "9", "99999999999999999999999999999999999"),
                 ("b", "10000000000000000000000000000000001", "10"),
                 ("c", "10000000000000000000000000000000000", "2"),
                 ("d", "-11", "-3")],
            )
            connection.executemany("INSERT INTO numeric_keys VALUES (?)", [("2",), ("10",), ("-1",)])
            connection.commit()
        self.original = self.source.read_bytes()

    def projection(self, path):
        with closing(sqlite3.connect(f"{path.resolve().as_uri()}?mode=ro", uri=True)) as connection:
            register_numeric_functions(connection)
            self.assertEqual(connection.execute("PRAGMA integrity_check").fetchall(), [("ok",)])
            return {
                "schema": connection.execute(
                    "SELECT type,name,sql FROM sqlite_master WHERE sql IS NOT NULL ORDER BY type,name"
                ).fetchall(),
                "players": connection.execute("SELECT * FROM user_xiuxian ORDER BY user_id").fetchall(),
                "ranking": connection.execute(
                    "SELECT user_id FROM user_xiuxian INDEXED BY idx_user_xiuxian_exp_numeric_rank "
                    "ORDER BY xiuxian_int_text(exp) COLLATE xiuxian_integer DESC,user_id"
                ).fetchall(),
                "keys": connection.execute("SELECT * FROM numeric_keys ORDER BY value").fetchall(),
                "audit": connection.execute("SELECT * FROM audit ORDER BY rowid").fetchall(),
            }

    def assert_preserved(self):
        self.assertEqual(self.source.read_bytes(), self.original)
        self.assertEqual(self.projection(self.source), self.projection(self.target))
        self.assertEqual(self.projection(self.target)["ranking"], [("b",), ("c",), ("a",), ("d",)])

    def recovery_dump(self):
        with closing(sqlite3.connect(self.source)) as connection:
            register_numeric_functions(connection)
            return "\n".join(connection.iterdump())

    def cli_extract(self, *args, **kwargs):
        self.assertIn("-readonly", args[0])
        self.assertIn(str(self.source), args[0])
        kwargs["stdout"].write(self.recovery_dump())
        return subprocess.CompletedProcess(args[0], 0, stderr="")

    def test_unregistered_connection_reproduces_official_failure(self):
        with closing(sqlite3.connect(self.source)) as connection:
            with self.assertRaisesRegex(sqlite3.DatabaseError, "no such collation sequence: xiuxian_integer"):
                connection.execute("PRAGMA quick_check").fetchall()
        self.assertEqual(self.source.read_bytes(), self.original)

    def test_validate_source_and_target_with_real_numeric_indexes(self):
        self.assertEqual(self.manager._validate_sqlite_file(self.source), (True, ""))
        self.target.write_bytes(self.original)
        self.assertEqual(self.manager._validate_sqlite_file(self.target), (True, ""))
        self.assert_preserved()

    def test_normal_snapshot_never_enters_recovery(self):
        with patch.object(self.manager, "_recover_sqlite_db", side_effect=AssertionError("healthy database")):
            self.assertEqual(self.manager._snapshot_sqlite_db(self.source, self.target), (True, ""))
        self.assert_preserved()

    def test_normal_snapshot_keeps_quick_check_cost_boundary(self):
        statements = []
        original_open = self.manager._open_backup_sqlite

        def traced_open(*args, **kwargs):
            connection = original_open(*args, **kwargs)
            connection.set_trace_callback(statements.append)
            return connection

        with patch.object(self.manager, "_open_backup_sqlite", side_effect=traced_open):
            self.assertEqual(self.manager._snapshot_sqlite_db(self.source, self.target), (True, ""))
        self.assertIn("PRAGMA quick_check", statements)
        self.assertNotIn("PRAGMA integrity_check", statements)
        self.assert_preserved()

    def test_python_fallback_preserves_declared_collation_and_all_objects(self):
        with patch.object(updater.shutil, "which", return_value=None):
            self.assertEqual(self.manager._recover_sqlite_db(self.source, self.target), (True, ""))
        self.assert_preserved()

    def test_snapshot_with_live_wal_copies_committed_rows(self):
        with closing(sqlite3.connect(self.source)) as writer:
            register_numeric_functions(writer)
            writer.execute("PRAGMA journal_mode=WAL")
            writer.execute("PRAGMA wal_autocheckpoint=0")
            writer.execute("INSERT INTO user_xiuxian VALUES ('wal', '42', '100')")
            writer.commit()
            self.assertTrue(Path(str(self.source) + "-wal").is_file())
            self.assertEqual(self.manager._snapshot_sqlite_db(self.source, self.target), (True, ""))
            self.assertEqual(self.projection(self.source), self.projection(self.target))

    def test_actual_corrupt_source_enters_recovery_after_handles_close(self):
        broken = self.root / "broken.db"
        broken.write_bytes(b"not a database")
        self.target.write_bytes(b"keep target")
        with patch.object(self.manager, "_recover_sqlite_db", return_value=(False, "unrecoverable")) as recover:
            self.assertEqual(self.manager._snapshot_sqlite_db(broken, self.target), (False, "unrecoverable"))
        recover.assert_called_once()
        self.assertEqual(broken.read_bytes(), b"not a database")
        self.assertEqual(self.target.read_bytes(), b"keep target")

    def test_cli_dump_is_imported_with_registered_numeric_functions(self):
        with (
            patch.object(updater.shutil, "which", return_value="sqlite3"),
            patch.object(updater.subprocess, "run", side_effect=self.cli_extract) as run,
            patch.object(self.manager, "_python_salvage_sqlite_db", side_effect=AssertionError("CLI import must work")),
        ):
            self.assertEqual(self.manager._recover_sqlite_db(self.source, self.target), (True, ""))
        self.assertEqual(run.call_count, 1)
        self.assert_preserved()

    def test_failed_recovery_keeps_existing_target_and_source(self):
        self.target.write_bytes(b"existing target must survive")
        before = self.target.read_bytes()
        with (
            patch.object(updater.shutil, "which", return_value="sqlite3"),
            patch.object(updater.subprocess, "run", side_effect=self.cli_extract),
            patch.object(self.manager, "_validate_sqlite_file", return_value=(False, "injected integrity failure")),
        ):
            ok, message = self.manager._recover_sqlite_db(self.source, self.target)
        self.assertFalse(ok)
        self.assertIn("injected integrity failure", message)
        self.assertEqual(self.source.read_bytes(), self.original)
        self.assertEqual(self.target.read_bytes(), before)

    def test_cli_failure_or_timeout_falls_back_without_loading_partial_output(self):
        def partial_dump(*args, **kwargs):
            kwargs["stdout"].write("CREATE TABLE incomplete(value);")
            return subprocess.CompletedProcess(args[0], 1, stderr="extraction failed")

        for failure in (partial_dump, subprocess.TimeoutExpired("sqlite3", 300)):
            with (
                self.subTest(failure=type(failure).__name__),
                patch.object(updater.shutil, "which", return_value="sqlite3"),
                patch.object(updater.subprocess, "run", side_effect=failure),
            ):
                self.assertEqual(self.manager._recover_sqlite_db(self.source, self.target), (True, ""))
                self.assert_preserved()

    def test_python_rebuild_failure_cannot_silently_drop_an_index(self):
        self.target.write_bytes(b"keep target")
        original_register = register_numeric_functions

        def omit_expression_function(connection):
            original_register(connection)
            connection.create_function("xiuxian_int_sort_key", 1, None, deterministic=True)

        with patch.object(updater, "register_numeric_functions", side_effect=omit_expression_function, create=True):
            ok, message = self.manager._python_salvage_sqlite_db(self.source, self.target)
        self.assertFalse(ok)
        self.assertIn("idx_user_xiuxian_stone_numeric_rank", message)
        self.assertEqual(self.target.read_bytes(), b"keep target")
        self.assertEqual(self.source.read_bytes(), self.original)

    def test_unknown_collation_is_not_corruption_or_a_reason_to_recover(self):
        other = self.root / "other.db"
        with closing(sqlite3.connect(other)) as connection:
            connection.create_collation("external_collation", lambda a, b: (a > b) - (a < b))
            connection.executescript(
                "CREATE TABLE other(value TEXT COLLATE external_collation PRIMARY KEY);"
                "INSERT INTO other VALUES ('value');"
            )
        self.target.write_bytes(b"keep target")
        with patch.object(self.manager, "_recover_sqlite_db", side_effect=AssertionError("not corruption")):
            ok, message = self.manager._snapshot_sqlite_db(other, self.target)
        self.assertFalse(ok)
        self.assertIn("external_collation", message)
        self.assertEqual(self.target.read_bytes(), b"keep target")

    def test_missing_source_is_not_created(self):
        missing = self.root / "missing.db"
        self.target.write_bytes(b"keep target")
        with patch.object(self.manager, "_recover_sqlite_db", side_effect=AssertionError("not corruption")):
            ok, message = self.manager._snapshot_sqlite_db(missing, self.target)
        self.assertFalse(ok)
        self.assertIn("unable to open", message)
        self.assertFalse(missing.exists())
        self.assertEqual(self.target.read_bytes(), b"keep target")

    def test_integrity_check_rejects_an_index_built_with_wrong_order(self):
        corrupt = self.root / "wrong-order.db"
        with closing(sqlite3.connect(corrupt)) as connection:
            register_numeric_functions(connection)
            connection.create_collation("xiuxian_integer", lambda a, b: (a > b) - (a < b))
            connection.executescript(
                "CREATE TABLE sample(value TEXT); INSERT INTO sample VALUES ('2'),('10');"
                "CREATE INDEX wrong_order ON sample(value COLLATE xiuxian_integer);"
            )
        self.assertEqual(self.manager._validate_sqlite_file(corrupt), (True, ""))
        ok, message = self.manager._validate_sqlite_file(corrupt, full=True)
        self.assertFalse(ok)
        self.assertIn("wrong_order", message)

    def test_infrastructure_backup_includes_numeric_indexes_and_activity(self):
        catalog = DatabaseCatalog.from_paths({key: self.root / f"{key}.db" for key in DatabaseCatalog.KEYS})
        catalog.path("game_db").write_bytes(self.original)
        activity = self.root / "activity.db"
        activity.write_bytes(self.original)
        service = BackupService(catalog, extra_files={"legacy_activity": activity})
        backup = service.create(self.root / "backups")
        self.assertEqual(self.projection(backup / "game_db.db"), self.projection(self.source))
        self.assertEqual(self.projection(backup / "activity.db"), self.projection(self.source))
        self.assertEqual(set(service.restore(backup, dry_run=True)["restored"]), {"game_db", "legacy_activity"})

    def test_real_database_backup_owner_uses_numeric_snapshot(self):
        self.manager.database_backup_database_names = lambda: ["xiuxian.db"]
        self.manager.database_backup_database_path = lambda _name: self.source
        self.manager.database_backup_cloud_enabled = lambda: False
        self.manager.database_backup_keep_days = lambda: 0
        paths = SimpleNamespace(data=self.source.parent, backups=self.root / "backups")
        self.manager.prepare_release_asset = Mock(return_value=(True, {"name": "project.tar.gz"}))
        self.manager.enhanced_backup_current_version = Mock(return_value=(True, "plugin backup"))
        self.manager.backup_all_configs_for_update = Mock(return_value=(True, self.root / "config-backup.json"))
        self.manager.cleanup_update_config_backup = Mock()
        self.manager.download_release = Mock(return_value=(False, "download boundary reached"))
        with patch(
            "nonebot_plugin_xiuxian_2.features.database_backups.factory.get_paths", return_value=paths
        ):
            self.assertEqual(
                self.manager.perform_update_with_backup("v1.3.23"),
                (False, "download boundary reached"),
            )
        self.manager.download_release.assert_called_once_with("v1.3.23", target_asset={"name": "project.tar.gz"})
        archives = list((paths.backups / "db_backup").glob("*.zip"))
        self.assertEqual(len(archives), 1)
        with zipfile.ZipFile(archives[0]) as compressed:
            self.target.write_bytes(compressed.read("xiuxian.db"))
        self.assert_preserved()


if __name__ == "__main__":
    unittest.main()
