from pathlib import Path


ROOT = Path(__file__).parents[1]
PACKAGE = ROOT / "nonebot_plugin_xiuxian_2"


def test_base_manifest_tracks_latest_registered_migration():
    from nonebot_plugin_xiuxian_2.features.base.manifest import FEATURE
    from nonebot_plugin_xiuxian_2.plugin import build_migrations

    versions = [migration.version for migration in build_migrations() if migration.version.startswith("base.")]
    assert FEATURE.migration_version == max(versions, key=lambda version: int(version.split(".")[1]))


def test_stone_contest_migration_routes_only_to_game_database():
    from nonebot_plugin_xiuxian_2.plugin import build_migrations, migrations_for_database

    migrations = build_migrations()
    version = "base.003"
    assert version in {migration.version for migration in migrations_for_database(migrations, "game_db")}
    for database_key in ("player_db", "trade_db", "impart_db", "message_db"):
        assert version not in {
            migration.version for migration in migrations_for_database(migrations, database_key)
        }
