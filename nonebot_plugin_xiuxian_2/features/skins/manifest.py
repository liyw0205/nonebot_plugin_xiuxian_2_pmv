from ...bootstrap.registry import ConfigSpec, FeatureManifest
from ...compatibility.command_inventory import commands_for


FEATURE = FeatureManifest(
    key="skins",
    title="皮肤",
    owner="gameplay",
    commands=commands_for("skins"),
    config=(ConfigSpec("skins_enabled", "bool", default=True, reloadable=True, description="皮肤切片灰度开关"),),
    migration_version="skins.003",
    test_tag="skins",
)

__all__ = ["FEATURE"]
