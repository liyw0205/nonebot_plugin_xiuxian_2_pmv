from ...bootstrap.registry import CommandSpec, ConfigSpec, FeatureManifest, JobSpec


FEATURE = FeatureManifest(
    key="growth", title="修行目标", owner="gameplay", test_tag="growth", migration_version="growth.002",
    commands=(CommandSpec("修行目标", aliases=("新手引导", "修仙目标", "成长目标"), permission="user"),
              CommandSpec("领取成长奖励", permission="user"), CommandSpec("修行目标帮助", permission="user")),
    jobs=(JobSpec("growth.project", "成长目标记录恢复", "growth", "interval:60s", timeout=12),),
    config=(ConfigSpec("growth_guide_enabled", "bool", default=True, reloadable=True, description="是否开放修行目标"),
            ConfigSpec("growth_step_stone", "int", default=5000000, reloadable=True, description="单项目灵石奖励，非负整数"),
            ConfigSpec("growth_graduation_stone", "int", default=10000000, reloadable=True, description="结业灵石奖励，非负整数")),
)
