from ...bootstrap.registry import CommandSpec, ConfigSpec, FeatureManifest


FEATURE = FeatureManifest(
    key="build_preset",
    title="流派预设",
    owner="gameplay",
    commands=(
        CommandSpec("流派预设", aliases=("搭配预设", "BD预设"), permission="user"),
    ),
    config=(
        ConfigSpec("build_preset_enabled", "bool", default=True, reloadable=True, description="是否开启流派预设"),
    ),
    migration_version="build_preset.002",
    test_tag="build_preset",
)

__all__ = ["FEATURE"]
