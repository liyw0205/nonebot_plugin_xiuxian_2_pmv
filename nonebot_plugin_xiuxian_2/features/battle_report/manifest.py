from ...bootstrap.registry import CommandSpec, ConfigSpec, FeatureManifest, RouteSpec


FEATURE = FeatureManifest(
    key="battle_report",
    title="战报回放",
    owner="gameplay",
    commands=(
        CommandSpec(
            "战报",
            aliases=("最近战报", "战斗回放"),
            permission="user",
        ),
    ),
    routes=(
        RouteSpec("/api/v1/battle-report/recent", methods=("GET",), permission="admin"),
        RouteSpec("/api/v1/battle-report/detail", methods=("GET",), permission="admin"),
    ),
    config=(
        ConfigSpec("battle_report_enabled", "bool", default=True, reloadable=False,
                   description="是否开启战报落库与回放查询"),
        ConfigSpec("battle_report_max_reports", "int", default=200, reloadable=False,
                   description="每位玩家战报总保留上限条数"),
        ConfigSpec("battle_report_max_per_gameplay", "int", default=50, reloadable=False,
                   description="每位玩家每个玩法最多保留的战报条数"),
        ConfigSpec("battle_report_keep_hours", "int", default=168, reloadable=False,
                   description="战报保留小时数，默认168小时（7天）"),
        ConfigSpec("battle_report_max_nodes", "int", default=1200, reloadable=False,
                   description="单场战报最多保存的战斗节点条数"),
    ),
    migration_version="battle_report.003",
    test_tag="battle_report",
)

__all__ = ["FEATURE"]
