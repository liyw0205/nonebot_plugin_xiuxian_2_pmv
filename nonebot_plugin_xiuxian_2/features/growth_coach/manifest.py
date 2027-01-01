from ...bootstrap.registry import CommandSpec, ConfigSpec, FeatureManifest


FEATURE = FeatureManifest(
    key="growth_coach",
    title="成长建议",
    owner="gameplay",
    commands=(
        CommandSpec("修仙建议", aliases=("成长建议", "怎么提升"), permission="user"),
    ),
    config=(
        ConfigSpec("growth_coach_enabled", "bool", default=True, reloadable=True, description="是否开启成长建议"),
    ),
    test_tag="growth_coach",
)

__all__ = ["FEATURE"]
