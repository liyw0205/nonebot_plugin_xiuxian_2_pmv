from ...bootstrap.registry import CommandSpec, ConfigSpec, FeatureManifest


FEATURE = FeatureManifest(
    key="sect_expedition",
    title="宗门远征",
    owner="gameplay",
    commands=(
        CommandSpec("宗门远征", aliases=("宗门副本",), permission="user"),
    ),
    config=(
        ConfigSpec("sect_expedition_enabled", "bool", default=True, reloadable=True, description="是否开启宗门远征"),
        ConfigSpec("sect_expedition_entry_stone", "int", default=0, reloadable=True, description="宗门远征每人入场灵石，0为免费"),
    ),
    migration_version="sect_expedition.001",
    test_tag="sect_expedition",
)

__all__ = ["FEATURE"]
