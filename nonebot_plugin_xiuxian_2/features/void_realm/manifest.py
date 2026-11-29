from ...bootstrap.registry import CommandSpec, FeatureManifest, JobSpec


FEATURE = FeatureManifest(
    key="void_realm", title="虚空幻境", owner="gameplay",
    commands=(CommandSpec("虚空幻境", permission="user"), CommandSpec("幻境帮助", permission="user"),
              CommandSpec("幻境战绩", permission="user"), CommandSpec("幻境榜", permission="user"),
              CommandSpec("幻境PVP", permission="user")),
    jobs=(JobSpec("void_realm.pvp", "幻境自动对局", "void_realm", "interval:3s", timeout=15),),
    migration_version="feature.void_realm.001", test_tag="void_realm",
)
