from __future__ import annotations

import ast
import importlib.util
import os
from pathlib import Path
import shutil
import subprocess
import sys

import pytest


ROOT = Path(__file__).resolve().parents[1]
MODULE = ROOT / "nonebot_plugin_xiuxian_2/infrastructure/config/upgrade.py"
SPEC = importlib.util.spec_from_file_location("config_directory_upgrade", MODULE)
assert SPEC is not None and SPEC.loader is not None
upgrade = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(upgrade)


OLD = '''raise RuntimeError("configuration must not be executed")
class XiuConfig:
    def __init__(self):
        self.welcome = "line one\\nline two"
        self.groups = [
            "group-1", "group-2",
        ]
        self.mapping = {"group-1": ["bot-1", "bot-2"]}
        self.limit = 37
        self.derived = self.limit * 2
        self.removed = "historical"
'''
NEW = '''class XiuConfig:
    def __init__(self):
        self.welcome = "default"
        self.groups = ["default"]
        self.mapping = {}
        self.limit = 100
        self.derived = self.limit * 3
        self.added = True
'''


def test_source_upgrade_preserves_literals_expressions_and_new_fields():
    result, fields = upgrade.migrate_config_source(OLD, NEW)
    values = upgrade._assignments(result)
    assert fields == ("derived", "groups", "limit", "mapping", "removed", "welcome")
    assert ast.literal_eval(values["welcome"]) == "line one\nline two"
    assert ast.literal_eval(values["groups"]) == ["group-1", "group-2"]
    assert ast.literal_eval(values["mapping"]) == {"group-1": ["bot-1", "bot-2"]}
    assert ast.literal_eval(values["limit"]) == 37
    assert ast.unparse(values["derived"]) == "self.limit * 2"
    assert ast.literal_eval(values["added"]) is True
    assert ast.literal_eval(values["removed"]) == "historical"
    assert "RuntimeError" not in result


def test_invalid_old_config_does_not_modify_target(tmp_path):
    old, new = tmp_path / "old.py", tmp_path / "main.py"
    old.write_text("class XiuConfig:\n def __init__(self):\n  self.value = [", encoding="utf-8")
    new.write_text(NEW, encoding="utf-8")
    with pytest.raises(SyntaxError):
        upgrade.migrate_config_file(old, new)
    assert new.read_text(encoding="utf-8") == NEW
    assert not list(tmp_path.glob(".config-upgrade-*"))


def test_config_upgrade_preserves_source_mode_and_source_snapshot(tmp_path):
    old, new = tmp_path / "old.py", tmp_path / "main.py"
    old.write_text(OLD, encoding="utf-8")
    new.write_text(NEW, encoding="utf-8")
    new.chmod(0o640)
    assert len(upgrade.migrate_config_file(old, new)) == 6
    assert new.stat().st_mode & 0o777 == 0o640
    assert old.read_text(encoding="utf-8") == OLD
    assert not list(tmp_path.glob(".config-upgrade-*"))


@pytest.mark.parametrize("installer", ["install.sh", "install_termux.sh"])
@pytest.mark.parametrize("layout", ["xiuxian/xiuxian_config.py", "infrastructure/config/main.py", "mixed"])
def test_installer_preserves_old_or_new_config_without_importing_runtime(tmp_path, installer, layout):
    plugin = tmp_path / "src/plugins/nonebot_plugin_xiuxian_2"
    old = plugin / ("xiuxian/xiuxian_config.py" if layout == "mixed" else layout)
    old.parent.mkdir(parents=True)
    old.write_text(OLD, encoding="utf-8")
    next_config = plugin / "infrastructure/config/main.py"
    migrator = plugin / "infrastructure/config/upgrade.py"
    replacement = tmp_path / "replacement.py"
    replacement.write_text(NEW, encoding="utf-8")
    migrator.parent.mkdir(parents=True, exist_ok=True)
    if layout == "mixed":
        next_config.write_text(NEW, encoding="utf-8")
    shutil.copyfile(MODULE, migrator)
    command = '''set -e
export XIUXIAN_INSTALLER_LIBRARY_ONLY=1
source "$1"
DIR="$2"
extract_old_config_values
test "$(stat -c %a "$TEMP_OLD_CONFIG_DATA")" = 600
mkdir -p "$(dirname "$3")"
cp "$4" "$3"
apply_old_config_values
test ! -f "$TEMP_OLD_CONFIG_DATA"
'''
    subprocess.run(
        ["bash", "-c", command, "config-upgrade-test", str(ROOT / "scripts" / installer), str(tmp_path), str(next_config), str(replacement)],
        check=True, capture_output=True, text=True,
        env=os.environ | {
            "PATH": str(Path(sys.executable).parent) + ":" + os.environ["PATH"],
            "VENV_PATH": str(Path(sys.executable).parents[1]),
        },
    )
    result = upgrade._assignments(next_config.read_text(encoding="utf-8"))
    assert ast.literal_eval(result["limit"]) == 37
    assert ast.literal_eval(result["welcome"]) == "line one\nline two"
    assert ast.literal_eval(result["groups"]) == ["group-1", "group-2"]
    assert ast.literal_eval(result["added"]) is True


def test_current_main_configuration_is_a_single_parseable_definition():
    main = ROOT / "nonebot_plugin_xiuxian_2/infrastructure/config/main.py"
    source = main.read_text(encoding="utf-8")
    fields = upgrade._assignments(source)
    result, preserved = upgrade.migrate_config_source(source, source)
    assert len(preserved) == len(fields)
    assert all(ast.dump(fields[name]) == ast.dump(upgrade._assignments(result)[name]) for name in fields)
    assert not (ROOT / "nonebot_plugin_xiuxian_2/xiuxian/xiuxian_config.py").exists()


def test_shared_imports_do_not_load_old_runtime_or_open_databases(tmp_path):
    command = '''import importlib
import importlib.abc
import sqlite3
import sys
import nonebot

class NoOldRuntime(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname == "nonebot_plugin_xiuxian_2.xiuxian" or fullname.startswith("nonebot_plugin_xiuxian_2.xiuxian."):
            raise AssertionError("shared imports reached the old runtime")

def no_database(*args, **kwargs):
    raise AssertionError("shared imports opened a database")

sys.meta_path.insert(0, NoOldRuntime())
sqlite3.connect = no_database
for name in (
    "infrastructure.config.main", "infrastructure.config.runtime_settings",
    "infrastructure.database.backend", "infrastructure.database.message_archive",
    "adapters.nonebot.event_bridge", "adapters.nonebot.transport.selector",
    "adapters.nonebot.qq", "infrastructure.messaging.delivery",
    "adapters.nonebot.matchers", "bootstrap.runtime",
    "infrastructure.database.player_data_access", "adapters.nonebot.player_checks",
    "core.number_format", "infrastructure.messaging.text_image",
    "infrastructure.observability.player_logs", "features.info.statistics_service",
):
    importlib.import_module("nonebot_plugin_xiuxian_2." + name)
try:
    nonebot.get_driver()
except ValueError:
    pass
else:
    raise AssertionError("shared imports initialized NoneBot")
assert not any(name.startswith("nonebot_plugin_xiuxian_2.xiuxian") for name in sys.modules)
'''
    environment = os.environ | {"XIUXIAN_DATA_DIR": str(tmp_path / "data")}
    result = subprocess.run([sys.executable, "-c", command], cwd=ROOT, env=environment, capture_output=True, text=True)
    assert result.returncode == 0, result.stderr
    assert not list(tmp_path.rglob("*.db"))
