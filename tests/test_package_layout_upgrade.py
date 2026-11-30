from __future__ import annotations

import importlib.util
from pathlib import Path
from unittest.mock import patch

import pytest


ROOT = Path(__file__).resolve().parents[1]
MODULE = ROOT / "nonebot_plugin_xiuxian_2/infrastructure/filesystem/layout_upgrade.py"
SPEC = importlib.util.spec_from_file_location("package_layout_upgrade", MODULE)
assert SPEC is not None and SPEC.loader is not None
upgrade = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(upgrade)


@pytest.mark.parametrize("layout", ["historical", "current"])
def test_state_survives_source_replacement_without_preserving_old_code(tmp_path, layout):
    previous, replacement = tmp_path / "installed", tmp_path / "release"
    source = previous / ("xiuxian/xiuxian_boss" if layout == "historical" else "features/boss/presentation")
    source.mkdir(parents=True)
    (source / "boss_info.json").write_bytes(b'{"global":[{"hp":103}]}')
    destination = replacement / "features/boss/presentation/boss_info.json"
    destination.parent.mkdir(parents=True)
    destination.write_bytes(b"{}")
    old_code = previous / "xiuxian/xiuxian_boss/__init__.py"
    old_code.parent.mkdir(parents=True, exist_ok=True)
    old_code.write_text("raise RuntimeError('must not execute')", encoding="utf-8")
    (replacement / "__init__.py").write_text("value = 'new'", encoding="utf-8")
    copied = upgrade.preserve_package_state(previous, replacement)
    assert copied == ("features/boss/presentation/boss_info.json",)
    assert old_code.exists()
    upgrade.replace_package_source(replacement, previous)
    assert (previous / "features/boss/presentation/boss_info.json").read_bytes() == b'{"global":[{"hp":103}]}'
    assert not (previous / "xiuxian").exists()
    assert (previous / "__init__.py").read_text() == "value = 'new'"


def test_current_state_takes_precedence_over_stale_historical_state(tmp_path):
    previous, replacement = tmp_path / "installed", tmp_path / "release"
    for directory, value in (("xiuxian/xiuxian_impart_pk", b"old"), ("features/impart_pk/presentation", b"current")):
        path = previous / directory / "x_world.json"
        path.parent.mkdir(parents=True)
        path.write_bytes(value)
    upgrade.preserve_package_state(previous, replacement)
    assert (replacement / "features/impart_pk/presentation/x_world.json").read_bytes() == b"current"


def test_source_replacement_restores_old_tree_on_rename_failure(tmp_path):
    previous, replacement = tmp_path / "installed", tmp_path / "release"
    previous.mkdir()
    replacement.mkdir()
    (previous / "existing.txt").write_bytes(b"old")
    (replacement / "new.txt").write_bytes(b"new")
    real_replace = upgrade.os.replace

    def replace(source, destination):
        if Path(source).name == "new":
            raise OSError("injected rename failure")
        return real_replace(source, destination)

    with patch.object(upgrade.os, "replace", side_effect=replace):
        with pytest.raises(OSError, match="rename failure"):
            upgrade.replace_package_source(replacement, previous)
    assert (previous / "existing.txt").read_bytes() == b"old"
    assert not list(tmp_path.glob(".xiuxian-source-*"))
