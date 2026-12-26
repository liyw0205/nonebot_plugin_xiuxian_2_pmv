from __future__ import annotations

from ...infrastructure.database import DatabaseUnitOfWork


def apply_skins(uow: DatabaseUnitOfWork) -> None:
    """Create the skin-owned tables in ``player_db``.

    Skin unlocks are deliberately independent from the ordinary item inventory
    (``back``): skins are account-wide appearances, not stackable goods.
    """
    uow.execute("CREATE TABLE IF NOT EXISTS skin_feature_migrations (version TEXT PRIMARY KEY)")
    uow.execute(
        "INSERT OR IGNORE INTO skin_feature_migrations(version) VALUES ('skins.001')"
    )
    uow.execute(
        "CREATE TABLE IF NOT EXISTS skin_unlocks ("
        "user_id TEXT NOT NULL,"
        "skin_id INTEGER NOT NULL,"
        "source TEXT NOT NULL DEFAULT '',"
        "acquired_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,"
        "PRIMARY KEY(user_id, skin_id))"
    )
    uow.execute(
        "CREATE INDEX IF NOT EXISTS skin_unlocks_skin_idx ON skin_unlocks(skin_id)"
    )
    uow.execute(
        "CREATE TABLE IF NOT EXISTS skin_equipped ("
        "user_id TEXT NOT NULL,"
        "category TEXT NOT NULL,"
        "skin_id INTEGER NOT NULL,"
        "equipped_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,"
        "PRIMARY KEY(user_id, category))"
    )
    uow.execute(
        "CREATE TABLE IF NOT EXISTS skin_operations ("
        "operation_id TEXT PRIMARY KEY,"
        "user_id TEXT NOT NULL,"
        "action TEXT NOT NULL,"
        "skin_id INTEGER NOT NULL,"
        "source TEXT NOT NULL DEFAULT '',"
        "result_status TEXT NOT NULL,"
        "result_json TEXT NOT NULL DEFAULT '{}',"
        "created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP)"
    )
    uow.execute(
        "CREATE INDEX IF NOT EXISTS skin_operations_user_idx "
        "ON skin_operations(user_id, created_at)"
    )


def apply_skins_operation_result(uow: DatabaseUnitOfWork) -> None:
    """Upgrade the old operation table; the migration runner owns history."""
    columns = {row["name"] for row in uow.query_all("PRAGMA table_info(skin_operations)")}
    for name, definition in (
        ("source", "TEXT NOT NULL DEFAULT ''"),
        ("result_json", "TEXT NOT NULL DEFAULT '{}'"),
    ):
        if name not in columns:
            uow.execute(f"ALTER TABLE skin_operations ADD COLUMN {name} {definition}")


def apply_skins_global_overrides(uow: DatabaseUnitOfWork) -> None:
    from .global_theme import apply_skins_global_theme

    apply_skins_global_theme(uow)


__all__ = ["apply_skins", "apply_skins_operation_result", "apply_skins_global_overrides"]
