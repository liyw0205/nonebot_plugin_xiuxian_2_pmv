from __future__ import annotations

from nonebot_plugin_xiuxian_2.plugin import build_migrations, migrations_for_database


def test_fairyland_claim_schema_migration_is_player_only():
    migrations = build_migrations()
    game = {migration.version for migration in migrations_for_database(migrations, "game_db")}
    player = {migration.version for migration in migrations_for_database(migrations, "player_db")}
    assert "sect_fairyland.002" not in game
    assert "sect_fairyland.002" in player
