from pathlib import Path


SOURCE = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/dongfu/presentation/dongfu_commands.py'


def test_dongfu_status_schema_is_player_startup_migration_only():
    from nonebot_plugin_xiuxian_2.plugin import build_migrations, migrations_for_database

    migrations = build_migrations()
    player = {item.version for item in migrations_for_database(migrations, "player_db")}
    game = {item.version for item in migrations_for_database(migrations, "game_db")}
    assert "map.017" in player
    assert "map.017" not in game


