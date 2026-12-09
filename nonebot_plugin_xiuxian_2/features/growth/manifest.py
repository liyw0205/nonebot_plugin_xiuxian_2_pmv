from ...bootstrap.registry import CommandSpec, ConfigSpec, FeatureManifest, JobSpec


FEATURE = FeatureManifest(
    key="growth", title="修行目标", owner="gameplay", test_tag="growth", migration_version="growth.002",
    commands=tuple(CommandSpec(name, permission="user") for name in ("修行目标", "领取成长奖励", "修行目标帮助")),
    jobs=(JobSpec("growth.project", "成长目标记录恢复", "growth", "interval:60s", timeout=12),),
    config=(ConfigSpec("growth_guide_enabled", "bool", default=True, reloadable=True, description="是否开放修行目标"),
            ConfigSpec("growth_step_stone", "int", default=5000, reloadable=True, description="单项目灵石奖励，非负整数"),
            ConfigSpec("growth_graduation_stone", "int", default=10000, reloadable=True, description="结业灵石奖励，非负整数")),
)
