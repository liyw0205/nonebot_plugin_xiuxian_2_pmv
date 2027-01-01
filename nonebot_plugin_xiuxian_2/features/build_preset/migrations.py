"""Build preset schema migrations.

Both tables live in **game.db** (the main database of the migration runner and
of ``AttachedDatabaseUnitOfWork``). ``player.db`` is only attached as
``player_data`` at runtime for reading/writing ``player_accessory``.

Registration hints for ``plugin.py`` (new versions only):
- ``Migration("build_preset.001", "build_presets", apply_build_presets)``
- ``Migration("build_preset.002", "build_preset_operations", apply_build_preset_operations)``
"""

from __future__ import annotations

from typing import Any


MIGRATION_PRESETS_VERSION = "build_preset.001"
MIGRATION_OPERATIONS_VERSION = "build_preset.002"


def apply_build_presets(uow: Any) -> None:
    uow.execute(
        "CREATE TABLE IF NOT EXISTS build_presets("
        "user_id TEXT NOT NULL,"
        "preset_name TEXT NOT NULL,"
        "content_json TEXT NOT NULL,"
        "updated_at TEXT NOT NULL,"
        "PRIMARY KEY(user_id, preset_name))"
    )


def apply_build_preset_operations(uow: Any) -> None:
    uow.execute(
        "CREATE TABLE IF NOT EXISTS build_preset_operations("
        "operation_id TEXT PRIMARY KEY,"
        "user_id TEXT NOT NULL,"
        "action TEXT NOT NULL,"
        "payload_hash TEXT NOT NULL,"
        "result_json TEXT NOT NULL,"
        "created_at TEXT NOT NULL)"
    )


__all__ = [
    "MIGRATION_OPERATIONS_VERSION",
    "MIGRATION_PRESETS_VERSION",
    "apply_build_preset_operations",
    "apply_build_presets",
]
