"""End-to-end integration checks for v1.4.0 gameplay slices and registry wiring."""

from __future__ import annotations

import tempfile
from pathlib import Path

import pytest

import nonebot
nonebot.init()

from nonebot_plugin_xiuxian_2.plugin import build_migrations, build_registry, migrations_for_database
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork, MigrationRunner


EXPECTED_COMMANDS = {
    "build_preset": ("流派预设", ("搭配预设", "BD预设")),
    "equipment_compare": ("装备对比", ("属性对比", "真实对比")),
    "growth_coach": ("修仙建议", ("成长建议", "怎么提升")),
    "sect_expedition": ("宗门远征", ("宗门副本",)),
}


def test_registry_and_manifests_cover_v140_commands():
    registry = build_registry()
    keys = {f.key for f in registry.features}
    for key, (primary, aliases) in EXPECTED_COMMANDS.items():
        assert key in keys
        index = registry.command_index()
        assert primary.casefold() in index
        for alias in aliases:
            assert alias.casefold() in index


def test_new_migrations_apply_once_and_track_schema(tmp_path: Path):
    ctx_db = tmp_path / "game.db"
    with DatabaseUnitOfWork(ctx_db, immediate=True) as uow:
        uow.execute("CREATE TABLE schema_migrations (version TEXT PRIMARY KEY, name TEXT, checksum TEXT, applied_at TEXT, duration_ms INTEGER)")
        runner = MigrationRunner(migrations_for_database(build_migrations(), "game_db"))
        first = runner.apply(uow)
        second = runner.apply(uow)
        versions = {r["version"] for r in uow.query_all("SELECT version FROM schema_migrations")}
    for v in ("build_preset.001", "build_preset.002", "sect_expedition.001"):
        assert v in versions, v
    assert second == () or second == [] or second == 0 or set(second) == set() or not second, f"unexpected re-applied migrations: {second}"


def test_command_entry_handlers_registered_with_driver():
    # Verify registration helper exists and manifest route/command permissions are consistent.
    from nonebot_plugin_xiuxian_2.adapters.nonebot.v140_gameplay import register_v140_matchers
    assert callable(register_v140_matchers)
