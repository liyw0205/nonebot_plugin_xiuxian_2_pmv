from __future__ import annotations

import ast
import importlib.util
import json
import os
from pathlib import Path
import py_compile
import shutil
import subprocess
import sys
import tarfile
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import tests  # Isolate data before importing the plugin.

from nonebot_plugin_xiuxian_2.infrastructure.config import upgrade
from nonebot_plugin_xiuxian_2.infrastructure.filesystem import startup_upgrade as recovery


ROOT = Path(__file__).resolve().parents[1]
PACKAGE = ROOT / "nonebot_plugin_xiuxian_2"
OLD_COMMIT = "3cb3bd141583e707c505fc3f5ac5fc796a934d18"  # v1.3.24
OLD_CONFIG = '''raise RuntimeError("never execute the legacy config")
class XiuConfig:
    def __init__(self):
        self.response_group = False
        self.shield_group = []
        self.shield_private = False
        self.img_type = "jpeg"
        self.put_bot = ["fixture-bot"]
        self.group_welcome_msg = "custom\\nwelcome"
        self.limit = 37
        self.custom_deployment_field = "keep-me"
'''
NEW_CONFIG = '''class XiuConfig:
    def __init__(self):
        self.response_group = True
        self.shield_group = ["default-a", "default-b"]
        self.shield_private = True
        self.img_type = "webp"
        self.put_bot = ["fixture-bot"]
        self.group_welcome_msg = "default"
        self.limit = 100
        self.new_field = True
'''


def _old_class(path, name, namespace):
    """Execute the actual historical implementation, not a re-created updater."""
    source = subprocess.run(
        ["git", "show", f"{OLD_COMMIT}:nonebot_plugin_xiuxian_2/{path}"],
        cwd=ROOT, check=True, capture_output=True, text=True, timeout=10,
    ).stdout
    node = next(node for node in ast.parse(source).body if isinstance(node, ast.ClassDef) and node.name == name)
    exec(compile(ast.Module(body=[node], type_ignores=[]), path, "exec"), namespace)
    return namespace[name]


class StartupLayoutRecoveryTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory(prefix="startup-layout-")
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.package = self.root / "installed/nonebot_plugin_xiuxian_2"
        self.legacy = self.package / "xiuxian"
        self.old = self.legacy / "xiuxian_config.py"
        self.current = self.package / "infrastructure/config/main.py"
        self.backups = self.root / "data/xiuxian/backups"
        self.old.parent.mkdir(parents=True)
        self.current.parent.mkdir(parents=True)
        self.old.write_text(OLD_CONFIG, encoding="utf-8")
        self.current.write_text(NEW_CONFIG, encoding="utf-8")
        self.data = self.backups.parent
        self.data.mkdir(parents=True, exist_ok=True)
        (self.data / "untouched.json").write_bytes(b'{"runtime":true}')

    def recover(self):
        return recovery.recover_legacy_layout(self.package, self.backups)

    def values(self):
        return upgrade._assignments(self.current.read_text(encoding="utf-8"))

    def assert_preserved(self):
        values = self.values()
        for name, value in upgrade._assignments(OLD_CONFIG).items():
            self.assertEqual(ast.dump(values[name]), ast.dump(value), name)
        self.assertTrue(ast.literal_eval(values["new_field"]))

    def receipt(self):
        path = next(self.backups.glob("source_layout/*/receipt.json"))
        return path, json.loads(path.read_text(encoding="utf-8"))

    def test_private_backups_all_fields_resources_cleanup_and_idempotence(self):
        resources = {
            "xiuxian_boss/boss_info.json": b'{"hp":103}',
            "xiuxian_activity/activity_config.json": b'{"custom_activity":true}',
            "xiuxian_utils/按钮模板/custom.json": b'{"custom_button":true}',
            "unmapped/custom.json": b'{"preserve_unknown":true}',
        }
        for name, content in resources.items():
            path = self.legacy / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(content)
        boss = self.package / "features/boss/presentation/boss_info.json"
        boss.parent.mkdir(parents=True)
        boss.write_bytes(b"{}")  # The old merger already installed release defaults.
        snapshot = self.recover()
        self.assert_preserved()
        self.assertFalse(self.legacy.exists())
        self.assertEqual((snapshot / "old_config.py").read_text(), OLD_CONFIG)
        self.assertEqual((snapshot / "original_main.py").read_text(), NEW_CONFIG)
        with tarfile.open(snapshot / "legacy_resources.tar") as archive:
            for name, content in resources.items():
                self.assertEqual(archive.extractfile(name).read(), content)
        self.assertEqual(boss.read_bytes(), resources["xiuxian_boss/boss_info.json"])
        self.assertEqual((self.package / "features/activity/presentation/activity_config.json").read_bytes(), resources["xiuxian_activity/activity_config.json"])
        self.assertEqual((self.package / "resources/messages/按钮模板/custom.json").read_bytes(), resources["xiuxian_utils/按钮模板/custom.json"])
        self.assertEqual((self.data / "untouched.json").read_bytes(), b'{"runtime":true}')
        for path in snapshot.iterdir():
            self.assertEqual(path.stat().st_mode & 0o777, 0o600)
        self.assertEqual(snapshot.stat().st_mode & 0o777, 0o700)
        edited = self.current.read_text().replace("self.limit = 37", "self.limit = 99")
        self.current.write_text(edited)
        before = self.current.stat().st_mtime_ns
        self.assertIsNone(self.recover())
        self.assertEqual(self.current.read_text(), edited)
        self.assertEqual(self.current.stat().st_mtime_ns, before)

    def test_invalid_config_and_atomic_write_failure_keep_old_source(self):
        self.old.write_text("class XiuConfig:\n def __init__(self):\n  self.value = [")
        with self.assertRaises(SyntaxError):
            self.recover()
        self.assertTrue(self.legacy.is_dir())
        self.assertEqual(self.current.read_text(), NEW_CONFIG)
        self.old.write_text(OLD_CONFIG)
        with patch.object(recovery, "atomic_write_config", side_effect=OSError("injected write failure")):
            with self.assertRaisesRegex(OSError, "injected write failure"):
                self.recover()
        self.assertTrue(self.old.is_file())
        self.assertEqual(self.current.read_text(), NEW_CONFIG)
        self.recover()
        self.assert_preserved()

    def test_atomic_replace_failure_does_not_remove_legacy(self):
        real_replace = os.replace

        def fail_config(source, destination):
            if Path(destination) == self.current:
                raise OSError("injected config rename failure")
            return real_replace(source, destination)

        with patch.object(upgrade.os, "replace", side_effect=fail_config):
            with self.assertRaisesRegex(OSError, "config rename"):
                self.recover()
        self.assertEqual(self.current.read_text(), NEW_CONFIG)
        self.assertTrue(self.old.is_file())
        self.recover()
        self.assert_preserved()

    def test_cleanup_failure_and_interruption_do_not_reapply_stale_config(self):
        def partial_cleanup(path):
            (Path(path) / "xiuxian_config.py").unlink()
            raise OSError("injected cleanup failure")

        with patch.object(recovery.shutil, "rmtree", side_effect=partial_cleanup):
            with self.assertRaisesRegex(OSError, "cleanup failure"):
                self.recover()
        self.assertEqual(self.receipt()[1]["phase"], "cleaning")
        self.assertFalse(self.legacy.exists())
        self.current.write_text(self.current.read_text().replace("self.limit = 37", "self.limit = 99"))
        self.recover()
        self.assertEqual(ast.literal_eval(self.values()["limit"]), 99)
        self.assertEqual(self.receipt()[1]["phase"], "complete")
        self.assertFalse(list(self.package.glob(".xiuxian-retired-*")))

    def test_interruption_between_config_replace_and_receipt_is_recoverable(self):
        real_write = recovery._private_write

        def interrupt(path, content):
            if path.name == "receipt.json" and json.loads(content)["phase"] == "configured":
                raise OSError("injected checkpoint interruption")
            real_write(path, content)

        with patch.object(recovery, "_private_write", side_effect=interrupt):
            with self.assertRaisesRegex(OSError, "checkpoint interruption"):
                self.recover()
        self.assertEqual(self.receipt()[1]["phase"], "prepared")
        self.assert_preserved()
        self.assertTrue(self.old.exists())
        self.recover()
        self.assert_preserved()

    def test_changed_main_during_prepared_phase_is_not_overwritten(self):
        real_write = recovery._private_write

        def interrupt(path, content):
            if path.name == "receipt.json" and json.loads(content)["phase"] == "configured":
                raise OSError("interrupt after config commit")
            real_write(path, content)

        with patch.object(recovery, "_private_write", side_effect=interrupt):
            with self.assertRaises(OSError):
                self.recover()
        changed = self.current.read_text().replace("self.limit = 37", "self.limit = 99")
        self.current.write_text(changed)
        with self.assertRaisesRegex(ValueError, "main config changed"):
            self.recover()
        self.assertEqual(self.current.read_text(), changed)
        self.assertTrue(self.old.exists())

    def test_interruption_after_retirement_rename_resumes_cleanup(self):
        real_write = recovery._private_write

        def interrupt(path, content):
            if path.name == "receipt.json" and json.loads(content)["phase"] == "cleaning":
                raise OSError("interrupt after source retirement")
            real_write(path, content)

        with patch.object(recovery, "_private_write", side_effect=interrupt):
            with self.assertRaisesRegex(OSError, "source retirement"):
                self.recover()
        self.assertFalse(self.legacy.exists())
        self.assertEqual(self.receipt()[1]["phase"], "cleanup_ready")
        self.recover()
        self.assertEqual(self.receipt()[1]["phase"], "complete")
        self.assert_preserved()

    def test_changed_resources_before_cleanup_are_not_deleted(self):
        real_write = recovery._private_write

        def interrupt(path, content):
            real_write(path, content)
            if path.name == "receipt.json" and json.loads(content)["phase"] == "state_migrated":
                raise OSError("interrupt before cleanup")

        with patch.object(recovery, "_private_write", side_effect=interrupt):
            with self.assertRaises(OSError):
                self.recover()
        new_resource = self.legacy / "new-resource.json"
        new_resource.write_bytes(b'{"changed":true}')
        with self.assertRaisesRegex(ValueError, "changed before cleanup"):
            self.recover()
        self.assertEqual(new_resource.read_bytes(), b'{"changed":true}')
        self.assertTrue(self.old.exists())

    def test_reappeared_or_changed_old_directory_is_never_silently_deleted(self):
        self.recover()
        self.legacy.mkdir()
        self.old.write_text(OLD_CONFIG.replace("37", "55"))
        (self.legacy / "new-resource.json").write_text('{"new":true}')
        with self.assertRaisesRegex(ValueError, "reappeared"):
            self.recover()
        self.assertTrue(self.old.exists())
        self.assertEqual(ast.literal_eval(self.values()["limit"]), 37)

    def test_same_second_same_length_bytecode_cannot_restore_defaults(self):
        source = "class XiuConfig:\n def __init__(self):\n  self.img_type = 'webp'\n"
        self.current.write_text(source)
        self.old.write_text(source.replace("'webp'", "'jpeg'"))
        stamp = int(self.current.stat().st_mtime)
        os.utime(self.current, (stamp, stamp))
        cached = Path(py_compile.compile(str(self.current), doraise=True))
        real_replace = os.replace

        def same_second_replace(temporary, destination):
            result = real_replace(temporary, destination)
            if Path(destination) == self.current:
                os.utime(self.current, (stamp, stamp))
            return result

        with patch.object(upgrade.os, "replace", side_effect=same_second_replace):
            with patch.object(upgrade, "invalidate_config_bytecode", side_effect=OSError("interrupt after replace")):
                with self.assertRaisesRegex(OSError, "interrupt after replace"):
                    self.recover()
            self.assertTrue(cached.exists())
            self.recover()
        self.assertEqual(len(self.current.read_text()), len(source))
        self.assertFalse(cached.exists())
        spec = importlib.util.spec_from_file_location("recovered_main", self.current)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        self.assertEqual(module.XiuConfig().img_type, "jpeg")

    def install_startup_fixture(self, package):
        files = (
            "__init__.py", "paths.py", "infrastructure/filesystem/__init__.py",
            "infrastructure/filesystem/atomic.py", "infrastructure/filesystem/layout_upgrade.py",
            "infrastructure/filesystem/startup_upgrade.py", "infrastructure/config/upgrade.py",
            "infrastructure/config/runtime_settings.py",
            "infrastructure/config/main.py", "features/admin/config_application.py",
            "features/admin/config_repository.py",
            "adapters/nonebot/settings.py",
            "compatibility/__init__.py", "compatibility/framework.py",
        )
        for relative in files:
            destination = package / relative
            destination.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(PACKAGE / relative, destination)
        # Small import fixture: omit unrelated database/framework composition.
        for relative in ("infrastructure", "infrastructure/config", "features", "features/admin"):
            (package / relative / "__init__.py").write_text("")
        early = package / "adapters/nonebot/transport/early_inject.py"
        early.parent.mkdir(parents=True)
        early.write_text('''def force_builtin_qq_adapter():
    import ast
    import os
    from pathlib import Path
    from nonebot_plugin_xiuxian_2.infrastructure.config.main import XiuConfig
    config = XiuConfig()
    assert config.response_group is False
    assert config.shield_group == []
    assert config.shield_private is False
    assert config.img_type == "jpeg"
    assert not Path(__file__).resolve().parents[3].joinpath("xiuxian").exists()
    tree = ast.parse(Path(os.environ["FILTER_SOURCE"]).read_text())
    snapshots = [node for node in tree.body if isinstance(node, ast.Assign)
                 and any(isinstance(target, ast.Name) and target.id in
                         {"put_bot", "shield_group", "response_group", "shield_private"}
                         for target in node.targets)]
    scope = {"XiuConfig": XiuConfig}
    exec(compile(ast.Module(body=snapshots, type_ignores=[]), "events-snapshots", "exec"), scope)
    assert scope["response_group"] is False
    assert scope["shield_group"] == []
    assert scope["shield_private"] is False
    Path(os.environ["EARLY_EVIDENCE"]).write_text("first-config-and-filter-snapshots-preserved")
''')
    def assert_fresh_start(self):
        evidence = self.root / "early.txt"
        command = "import nonebot_plugin_xiuxian_2; print('startup-import-ok')"
        environment = os.environ | {
            "PYTHONPATH": str(self.package.parent), "XIUXIAN_DATA_DIR": str(self.data),
            "EARLY_EVIDENCE": str(evidence), "FILTER_SOURCE": str(PACKAGE / "adapters/nonebot/events.py"),
        }
        result = subprocess.run([sys.executable, "-c", command], cwd=self.root,
                                env=environment, capture_output=True, text=True, timeout=30)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(evidence.read_text(), "first-config-and-filter-snapshots-preserved")
        self.assertFalse(list(self.data.rglob("*.db")))

    def test_first_real_config_import_precedes_qq_and_filter_snapshot(self):
        self.install_startup_fixture(self.package)
        self.assert_fresh_start()

    def test_two_lightweight_startup_processes_share_one_recovery(self):
        command = '''import importlib, sys, types
from pathlib import Path
source, installed, backups = map(Path, sys.argv[1:])
for name, directory in (("probe", source), ("probe.infrastructure", source / "infrastructure"),
                        ("probe.infrastructure.config", source / "infrastructure/config")):
    module = types.ModuleType(name)
    module.__path__ = [str(directory)]
    sys.modules[name] = module
module = importlib.import_module("probe.infrastructure.filesystem.startup_upgrade")
module.recover_legacy_layout(installed, backups)
'''
        arguments = [sys.executable, "-c", command, str(PACKAGE), str(self.package), str(self.backups)]
        first = subprocess.Popen(arguments, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        second = subprocess.Popen(arguments, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        try:
            _, first_error = first.communicate(timeout=30)
            _, second_error = second.communicate(timeout=30)
            self.assertEqual(first.returncode, 0, first_error)
            self.assertEqual(second.returncode, 0, second_error)
        finally:
            for process in (first, second):
                if process.poll() is None:
                    process.kill()
                    process.communicate()
        self.assert_preserved()
        self.assertEqual(len(list(self.backups.glob("source_layout/*/backup-*"))), 1)

    def test_links_and_data_inside_legacy_are_rejected(self):
        outside = self.root / "outside.json"
        outside.write_bytes(b"private")
        link = self.legacy / "linked.json"
        link.symlink_to(outside)
        with self.assertRaisesRegex(ValueError, "links"):
            self.recover()
        link.unlink()
        with self.assertRaisesRegex(ValueError, "boundary"):
            recovery.recover_legacy_layout(self.package, self.legacy / "data/backups")
        target = self.package / "features/boss/presentation"
        target.parent.mkdir(parents=True)
        target.symlink_to(self.root, target_is_directory=True)
        source = self.legacy / "xiuxian_boss/boss_info.json"
        source.parent.mkdir()
        source.write_bytes(b"{}")
        with self.assertRaisesRegex(ValueError, "symlink"):
            self.recover()
        self.assertTrue(self.old.exists())
        self.assertEqual(outside.read_bytes(), b"private")

    def test_real_v124_updater_and_cached_writer_then_new_start(self):
        from nonebot_plugin_xiuxian_2.infrastructure.filesystem import game_resources
        from nonebot_plugin_xiuxian_2.infrastructure.config import literal
        from nonebot_plugin_xiuxian_2.features.plugin_config import runtime
        from nonebot_plugin_xiuxian_2.features.plugin_config.schema import CONFIG_EDITABLE_FIELDS
        from nonebot_plugin_xiuxian_2.features.config_backups.factory import build_config_backup_application
        from nonebot_plugin_xiuxian_2.features.updater.application import UpdateApplication

        namespace = dict(vars(game_resources))
        paths = SimpleNamespace(package_root=self.package, data=self.data, data_root=self.data.parent, backups=self.backups)
        namespace.update(get_paths=lambda: paths, Xiu_Plugin=self.package, XiuConfig=lambda: SimpleNamespace(cloud_backup_enabled=False))
        old_manager_type = _old_class("xiuxian/xiuxian_utils/download_xiuxian_data.py", "UpdateManager", namespace)
        manager = old_manager_type.__new__(old_manager_type)
        manager.current_version = "v1.3.24"
        config_type = _old_class("features/plugin_config/application.py", "PluginConfigApplication", {
            "ast": ast, "Path": Path, "Any": object, "Callable": __import__("typing").Callable,
            "get_paths": lambda: paths, "CONFIG_EDITABLE_FIELDS": CONFIG_EDITABLE_FIELDS,
            "__package__": runtime.__package__,
        })
        legacy_values = {name: ast.literal_eval(value) for name, value in upgrade._assignments(OLD_CONFIG).items()}
        application = config_type(config_factory=lambda: SimpleNamespace(**legacy_values))
        self.assertEqual(application.config_file, self.old)
        release = self.root / "release/nonebot_plugin_xiuxian_2/infrastructure/config/main.py"
        self.install_startup_fixture(release.parents[2])
        release.write_text(NEW_CONFIG)
        data_source = self.root / "release/data"
        data_source.mkdir()
        archive = self.root / "project.tar.gz"
        with tarfile.open(archive, "w:gz") as handle:
            handle.add(release.parents[2], arcname="nonebot_plugin_xiuxian_2")
            handle.add(data_source, arcname="data")
        self.current.unlink()  # Genuine old layout before the running updater.
        asset = {"name": "project.tar.gz"}
        manager.prepare_release_asset = lambda tag: (True, asset)
        manager.enhanced_backup_current_version = lambda: (True, self.root / "plugin.zip")
        manager.backup_db_files = lambda: (True, self.root / "databases.zip")
        manager.download_release = lambda tag, target_asset: (True, archive)
        manager.cleanup_download = lambda path: None
        old_literal_name = "nonebot_plugin_xiuxian_2.xiuxian.xiuxian_utils.config_literal"
        with patch.object(runtime, "plugin_config_application", application), patch.dict(sys.modules, {old_literal_name: literal}):
            with patch("nonebot_plugin_xiuxian_2.features.config_backups.factory.get_paths", return_value=paths):
                backup_app = build_config_backup_application(manager)
            manager._config_backup_application = lambda: backup_app
            manager.backup_all_configs_for_update = backup_app.backup_all_configs_for_update
            ok, message = UpdateApplication(manager).perform_update_with_backup("v1.3.25")
            self.assertTrue(ok, message)
            self.assertEqual(self.current.read_text(), NEW_CONFIG)
            self.assertFalse(ast.literal_eval(upgrade._assignments(self.old.read_text())["response_group"]))
            self.assertTrue(application.save_values({"img_type": "jpeg", "group_welcome_msg": "edited-after-update"})[0])
            self.assertEqual(self.current.read_text(), NEW_CONFIG)
        self.assert_fresh_start()
        values = self.values()
        self.assertFalse(ast.literal_eval(values["response_group"]))
        self.assertEqual(ast.literal_eval(values["shield_group"]), [])
        self.assertFalse(ast.literal_eval(values["shield_private"]))
        self.assertEqual(ast.literal_eval(values["img_type"]), "jpeg")
        self.assertEqual(ast.literal_eval(values["group_welcome_msg"]), "edited-after-update")
        self.assertEqual(ast.literal_eval(values["custom_deployment_field"]), "keep-me")
        self.assertFalse(self.legacy.exists())

    def test_new_path_editor_and_backup_restore_keep_new_config_authority(self):
        from nonebot_plugin_xiuxian_2.features.plugin_config.application import PluginConfigApplication
        from nonebot_plugin_xiuxian_2.infrastructure.filesystem.game_resources import UpdateManager
        from nonebot_plugin_xiuxian_2.features.plugin_config import runtime
        from nonebot_plugin_xiuxian_2.features.config_backups.factory import build_config_backup_application

        self.recover()
        application = PluginConfigApplication(config_file=self.current)
        manager = UpdateManager.__new__(UpdateManager)
        manager.current_version = "v1.3.25"
        backup_file = self.backups / "config_backups/restore.json"
        backup_file.parent.mkdir(parents=True)
        backup_file.write_text(json.dumps({"img_type": "jpeg", "shield_private": True}))
        paths = SimpleNamespace(backups=self.backups)
        with patch.object(runtime, "plugin_config_application", application):
            self.assertTrue(application.save_values({"img_type": "png"})[0])
            self.assertEqual(ast.literal_eval(self.values()["img_type"]), "png")
            with patch("nonebot_plugin_xiuxian_2.features.config_backups.factory.get_paths", return_value=paths):
                restored, message = build_config_backup_application(manager).restore_config_from_backup(backup_file)
            self.assertTrue(restored, message)
        self.assertIsNone(self.recover())
        self.assertEqual(ast.literal_eval(self.values()["img_type"]), "jpeg")
        self.assertTrue(ast.literal_eval(self.values()["shield_private"]))
        self.assertFalse(self.old.exists())


if __name__ == "__main__":
    unittest.main()
