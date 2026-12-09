from ...bootstrap.registry import CommandSpec, ConfigSpec, FeatureManifest, JobSpec


FEATURE = FeatureManifest(
    key="void_realm", title="虚空幻境", owner="gameplay",
    commands=(CommandSpec("虚空幻境", permission="user"), CommandSpec("幻境帮助", permission="user"),
              CommandSpec("幻境战绩", permission="user"), CommandSpec("幻境榜", permission="user"),
              CommandSpec("幻境PVP", permission="user")),
    jobs=(JobSpec("void_realm.pvp", "幻境自动对局", "void_realm", "interval:3s", timeout=15),
          JobSpec("void_realm.daily", "每日幻境到期整理", "void_realm", "interval:60s", timeout=15)),
    config=(ConfigSpec("void_daily_enabled", "bool", default=False, reloadable=True, description="是否开放每日虚空挑战"),
            ConfigSpec("void_daily_finish_grace_minutes", "int", default=120, reloadable=True, description="每日挑战次日结算宽限分钟，0至1440；已开局不受变更影响")),
    migration_version="feature.void_realm.004", test_tag="void_realm",
)
