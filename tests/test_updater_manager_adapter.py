from __future__ import annotations

import tempfile
import tarfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

from nonebot_plugin_xiuxian_2.infrastructure.filesystem import game_resources as updater_module


class UpdateManagerAdapterTests(unittest.TestCase):
    def setUp(self) -> None:
        self.manager = updater_module.UpdateManager.__new__(updater_module.UpdateManager)
        self.manager.repo_owner = "owner"
        self.manager.repo_name = "repo"
        self.manager.api_url = "https://api.github.com/repos/owner/repo/releases"
        self.manager.current_version = "v1.0.0"

    def test_release_preflight_requires_requested_official_asset(self) -> None:
        response = Mock()
        response.json.return_value = {
            "tag_name": "v2.0.0",
            "assets": [
                {
                    "name": "project.tar.gz",
                    "browser_download_url": (
                        "https://github.com/owner/repo/releases/download/v2.0.0/project.tar.gz"
                    ),
                }
            ],
        }
        with patch.object(updater_module.requests, "get", return_value=response) as get:
            ok, asset = self.manager.prepare_release_asset("v2.0.0")

        self.assertTrue(ok)
        self.assertEqual(asset["name"], "project.tar.gz")
        get.assert_called_once_with(
            "https://api.github.com/repos/owner/repo/releases/tags/v2.0.0", timeout=10
        )

    def test_release_preflight_rejects_non_official_asset(self) -> None:
        response = Mock()
        response.json.return_value = {
            "tag_name": "v2.0.0",
            "assets": [
                {"name": "project.tar.gz", "browser_download_url": "https://evil.invalid/file"}
            ],
        }
        with patch.object(updater_module.requests, "get", return_value=response):
            ok, message = self.manager.prepare_release_asset("v2.0.0")

        self.assertFalse(ok)
        self.assertIn("不受信任", message)

    def test_failed_download_removes_temporary_directory(self) -> None:
        with tempfile.TemporaryDirectory(prefix="updater-download-") as directory:
            download_dir = Path(directory) / "download"
            download_dir.mkdir()
            self.manager.get_proxy_list = lambda: []
            self.manager.test_proxies = lambda proxies, url: []
            asset = {
                "name": "project.tar.gz",
                "browser_download_url": (
                    "https://github.com/owner/repo/releases/download/v2.0.0/project.tar.gz"
                ),
            }
            with (
                patch.object(updater_module.tempfile, "mkdtemp", return_value=str(download_dir)),
                patch.object(updater_module.wget, "download", side_effect=RuntimeError("network error")),
            ):
                ok, message = self.manager.download_release("v2.0.0", target_asset=asset)

            self.assertFalse(ok)
            self.assertIn("下载失败", message)
            self.assertFalse(download_dir.exists())

    def test_invalid_archive_does_not_write_version_or_create_target(self) -> None:
        with tempfile.TemporaryDirectory(prefix="updater-extract-") as directory:
            root = Path(directory)
            archive = root / "release.tar.gz"
            with tarfile.open(archive, "w:gz") as tar:
                pass
            data_root = root / "data"
            plugin_root = root / "plugin"
            with (
                patch.object(updater_module, "get_paths", return_value=SimpleNamespace(data_root=data_root)),
                patch.object(updater_module, "Xiu_Plugin", plugin_root),
            ):
                updated, message = self.manager.extract_update(
                    archive, backup=False, release_tag="v2.0.0"
                )

            self.assertFalse(updated)
            self.assertIn("data目录", message)
            self.assertFalse(data_root.exists())
            self.assertFalse(plugin_root.exists())

    def test_version_marker_records_requested_tag(self) -> None:
        with tempfile.TemporaryDirectory(prefix="updater-version-") as directory:
            data_dir = Path(directory) / "data"
            with patch.object(updater_module, "get_paths", return_value=SimpleNamespace(data=data_dir)):
                self.manager.update_version_file("v2.0.0")

            self.assertEqual((data_dir / "version.txt").read_text(encoding="utf-8"), "v2.0.0")
            self.assertEqual(self.manager.current_version, "v2.0.0")

    def test_directory_upgrade_keeps_custom_config_and_boss_state(self) -> None:
        with tempfile.TemporaryDirectory(prefix="updater-layout-") as directory:
            root = Path(directory)
            plugin_root = root / "installed"
            old = plugin_root / "xiuxian"
            (old / "xiuxian_boss").mkdir(parents=True)
            (old / "xiuxian_config.py").write_text("class XiuConfig:\n def __init__(self):\n  self.limit = 37\n", encoding="utf-8")
            (old / "xiuxian_boss/boss_info.json").write_text('{"hp":103}', encoding="utf-8")
            mixed_config = plugin_root / "infrastructure/config/main.py"
            mixed_config.parent.mkdir(parents=True)
            mixed_config.write_text("class XiuConfig:\n def __init__(self):\n  self.limit = 100\n", encoding="utf-8")
            release = root / "release"
            config = release / "nonebot_plugin_xiuxian_2/infrastructure/config/main.py"
            config.parent.mkdir(parents=True)
            config.write_text("class XiuConfig:\n def __init__(self):\n  self.limit = 100\n  self.added = True\n", encoding="utf-8")
            (release / "data").mkdir()
            archive = root / "release.tar.gz"
            with tarfile.open(archive, "w:gz") as tar:
                tar.add(release / "nonebot_plugin_xiuxian_2", arcname="nonebot_plugin_xiuxian_2")
                tar.add(release / "data", arcname="data")
            paths = SimpleNamespace(data_root=root / "data", data=root / "data/xiuxian")
            with patch.object(updater_module, "get_paths", return_value=paths), patch.object(updater_module, "Xiu_Plugin", plugin_root):
                updated, message = self.manager.extract_update(archive, backup=False, release_tag="v2.0.0")
            self.assertTrue(updated, message)
            self.assertFalse(old.exists())
            self.assertIn("self.limit = 37", (plugin_root / "infrastructure/config/main.py").read_text())
            self.assertIn("self.added = True", (plugin_root / "infrastructure/config/main.py").read_text())
            self.assertEqual((plugin_root / "features/boss/presentation/boss_info.json").read_text(), '{"hp":103}')
            self.assertEqual((paths.data / "version.txt").read_text(), "v2.0.0")

    def test_plugin_backup_sqlite_restore_stages_on_destination_filesystem(self) -> None:
        with tempfile.TemporaryDirectory(prefix="updater-sqlite-restore-") as directory:
            root = Path(directory)
            source = root / "staged" / "player.db"
            source.parent.mkdir()
            source.write_bytes(b"archive snapshot")
            target = root / "data" / "xiuxian" / "player.db"
            observations: list[Path] = []

            def snapshot(source_path: Path, clean_path: Path):
                observations.append(clean_path.parent.parent)
                clean_path.write_bytes(source_path.read_bytes())
                return True, ""

            self.manager._snapshot_sqlite_db = snapshot
            self.manager._backup_current_db_before_restore = Mock()
            self.manager._close_database_handles = Mock()
            self.manager._remove_sqlite_sidecars = Mock()

            self.manager.restore_plugin_backup_database(source, target, "player.db")

            self.assertEqual(observations, [target.parent])
            self.assertEqual(target.read_bytes(), b"archive snapshot")
            self.manager._backup_current_db_before_restore.assert_called_once_with(
                target, "player.db"
            )

    def test_plugin_backup_cloud_compatibility_methods_delegate_to_feature_owner(self) -> None:
        cloud_application = Mock()
        cloud_application.list_cloud_backups.return_value = (True, [])
        cloud_application.sync_cloud_backup.return_value = (True, Path("backup.zip"))
        cloud_application.delete_cloud_backup.return_value = (True, "deleted")

        with patch(
            "nonebot_plugin_xiuxian_2.features.plugin_backups.build_plugin_backup_cloud_application",
            return_value=cloud_application,
        ):
            self.assertEqual(self.manager.list_webdav_backups(), (True, []))
            self.assertEqual(
                self.manager.download_from_webdav("backup.zip"),
                (True, Path("backup.zip")),
            )
            self.assertEqual(self.manager.delete_webdav_backup("backup.zip"), (True, "deleted"))

        cloud_application.list_cloud_backups.assert_called_once_with()
        cloud_application.sync_cloud_backup.assert_called_once_with(
            "backup.zip", overwrite=True
        )
        cloud_application.delete_cloud_backup.assert_called_once_with("backup.zip")

    def test_plugin_backup_creation_compatibility_method_delegates_to_feature_owner(self) -> None:
        application = Mock()
        application.create_backup.return_value = (True, Path("backup.zip"))

        with patch(
            "nonebot_plugin_xiuxian_2.features.plugin_backups.build_plugin_backup_creation_application",
            return_value=application,
        ):
            self.assertEqual(
                self.manager.enhanced_backup_current_version(),
                (True, Path("backup.zip")),
            )

        application.create_backup.assert_called_once_with()

    def test_plugin_backup_cloud_runtime_port_keeps_existing_webdav_configuration(self) -> None:
        paths = (True, "ok", {"plugin_rel": "backups/plugin"})
        self.manager._get_webdav_paths = Mock(return_value=paths)
        self.manager._webdav_join_url = Mock(return_value="https://dav.invalid/a.zip")
        self.manager._gmt_to_cst_str = Mock(return_value="2026-10-06 09:00:00")

        self.assertEqual(self.manager.plugin_backup_webdav_paths(), paths)
        self.assertEqual(
            self.manager.plugin_backup_webdav_join_url(
                "https://dav.invalid", "backups/plugin/a.zip"
            ),
            "https://dav.invalid/a.zip",
        )
        self.assertEqual(
            self.manager.plugin_backup_webdav_format_time("raw"),
            "2026-10-06 09:00:00",
        )
        self.manager._webdav_join_url.assert_called_once_with(
            "https://dav.invalid", "backups/plugin/a.zip"
        )
        self.manager._gmt_to_cst_str.assert_called_once_with("raw")

    def test_database_backup_compatibility_methods_delegate_to_feature_owner(self) -> None:
        application = Mock()
        application.create_backup.return_value = (True, "created")
        application.list_local_backups.return_value = [{"filename": "db.zip"}]
        application.restore_local_backup.return_value = (True, "restored")
        application.list_cloud_backups.return_value = (True, [])
        application.sync_cloud_backup.return_value = (True, Path("db.zip"))
        application.restore_cloud_backup.return_value = (True, "cloud restored")
        application.delete_cloud_backup.return_value = (True, "deleted")

        with patch(
            "nonebot_plugin_xiuxian_2.features.database_backups.build_database_backup_application",
            return_value=application,
        ):
            self.assertEqual(self.manager.backup_db_files(), (True, "created"))
            self.assertEqual(self.manager.get_db_backups(), [{"filename": "db.zip"}])
            self.assertEqual(
                self.manager.restore_db_files("db.zip", ["player"]),
                (True, "restored"),
            )
            self.assertEqual(self.manager.list_webdav_db_backups(), (True, []))
            self.assertEqual(
                self.manager.download_db_backup_from_webdav("db.zip", overwrite=True),
                (True, Path("db.zip")),
            )
            self.assertEqual(
                self.manager.cloud_restore_db_files("db.zip", ["player"]),
                (True, "cloud restored"),
            )
            self.assertEqual(
                self.manager.delete_webdav_db_backup("db.zip"),
                (True, "deleted"),
            )

        application.create_backup.assert_called_once_with()
        application.list_local_backups.assert_called_once_with()
        application.restore_local_backup.assert_called_once_with("db.zip", ["player"])
        application.list_cloud_backups.assert_called_once_with()
        application.sync_cloud_backup.assert_called_once_with("db.zip", overwrite=True)
        application.restore_cloud_backup.assert_called_once_with("db.zip", ["player"])
        application.delete_cloud_backup.assert_called_once_with("db.zip")

    def test_config_backup_compatibility_methods_delegate_to_feature_owner(self) -> None:
        application = Mock()
        application.create_cloud_backup.return_value = (True, "uploaded")
        application.list_cloud_backups.return_value = (True, [])
        application.sync_cloud_backup.return_value = (True, Path("config.json"))
        application.restore_cloud_backup.return_value = (True, {"data": {}})
        application.backup_all_configs.return_value = (True, Path("full.json"))
        application.restore_config_from_backup.return_value = (True, "restored")

        with patch(
            "nonebot_plugin_xiuxian_2.features.config_backups.build_config_backup_application",
            return_value=application,
        ):
            self.assertEqual(
                self.manager.upload_config_backup_to_webdav("config.json"),
                (True, "uploaded"),
            )
            self.assertEqual(self.manager.list_webdav_config_backups(), (True, []))
            self.assertEqual(
                self.manager.download_config_backup_from_webdav("config.json", overwrite=True),
                (True, Path("config.json")),
            )
            self.assertEqual(
                self.manager.cloud_restore_config_backup("config.json"),
                (True, {"data": {}}),
            )
            self.assertEqual(self.manager.backup_all_configs(), (True, Path("full.json")))
            self.assertEqual(
                self.manager.restore_config_from_backup(Path("full.json")),
                (True, "restored"),
            )

        application.create_cloud_backup.assert_called_once_with("config.json")
        application.list_cloud_backups.assert_called_once_with()
        application.sync_cloud_backup.assert_called_once_with("config.json", overwrite=True)
        application.restore_cloud_backup.assert_called_once_with("config.json")
        application.backup_all_configs.assert_called_once_with()
        application.restore_config_from_backup.assert_called_once_with(Path("full.json"))


if __name__ == "__main__":
    unittest.main()
