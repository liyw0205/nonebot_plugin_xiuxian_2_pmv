from ...bootstrap.registry import CommandSpec, ConfigSpec, FeatureManifest, JobSpec


FEATURE = FeatureManifest(
    key="daily", title="今日修行", owner="gameplay", test_tag="daily", migration_version="daily.003",
    commands=tuple(CommandSpec(name, permission="user") for name in (
        "今日修行", "修行领取", "修行追回", "确认修行追回", "取消修行追回", "修行领取记录", "修行帮助",
    )),
    jobs=(JobSpec("daily.recover", "修行领取与追回恢复", "daily", "interval:30s", timeout=12),
          JobSpec("daily.cleanup", "修行过期历史清理", "daily", "interval:300s", timeout=12)),
    config=(
        ConfigSpec("daily_relief_enabled", "bool", default=True, reloadable=True, description="今日修行总览和安全领取"),
        ConfigSpec("daily_recovery_enabled", "bool", default=False, reloadable=True, description="昨日三项修行追回"),
        ConfigSpec("daily_recovery_base_stone", "int", default=10000, reloadable=True, description="单项基础灵石，非负整数"),
        ConfigSpec("daily_recovery_rate_bp", "int", default=6000, reloadable=True, description="奖励比例，0至10000"),
        ConfigSpec("daily_recovery_cost", "int", default=2000, reloadable=True, description="单项灵石费用，非负整数"),
        ConfigSpec("daily_recovery_preview_seconds", "int", default=300, reloadable=True, description="预览有效时间，60至300秒"),
    ),
)
