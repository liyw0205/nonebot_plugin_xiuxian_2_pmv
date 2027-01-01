from ...bootstrap.registry import CommandSpec, ConfigSpec, FeatureManifest


FEATURE = FeatureManifest(
    key="equipment_compare",
    title="装备属性对比",
    owner="gameplay",
    commands=(
        CommandSpec("装备对比", aliases=("属性对比", "真实对比"), permission="user"),
    ),
    config=(
        ConfigSpec("equipment_compare_enabled", "bool", default=True, reloadable=True, description="是否开启装备属性对比"),
    ),
    test_tag="equipment_compare",
)

__all__ = ["FEATURE"]
