from ...bootstrap.registry import CommandSpec, ConfigSpec, FeatureManifest, RouteSpec
from ...compatibility.command_inventory import commands_for


FEATURE = FeatureManifest(
    key="activity",
    title="Activity lifecycle",
    owner="gameplay",
    commands=(
        CommandSpec("活动帮助", permission="user"), CommandSpec("活动管理", permission="superuser"),
        CommandSpec("活动", aliases=("活动信息", "活动进度", "活动日程"), permission="user"),
        CommandSpec("活动中心", aliases=("活动大厅",), permission="user"),
        CommandSpec("活动奖励", permission="user"),
        CommandSpec("活动任务", aliases=("活动目标", "活动日常"), permission="user"),
        CommandSpec("活动战令", aliases=("活动通行证", "活动活跃"), permission="user"),
        CommandSpec("活动玩法", permission="user"), CommandSpec("活动排行", permission="user"),
        CommandSpec("活动背包", aliases=("活动字牌", "集字背包"), permission="user"),
        CommandSpec("活动积分", aliases=("积分活动",), permission="user"),
        CommandSpec("活动商店", aliases=("积分商店",), permission="user"),
        CommandSpec("活动首领", aliases=("活动BOSS",), permission="user"),
        CommandSpec("活动首领排行", aliases=("活动BOSS排行", "首领伤害榜"), permission="user"),
        CommandSpec("活动阶段", permission="user"), CommandSpec("活动共建", permission="user"),
        *commands_for("activity"),
    ),
    routes=(
        RouteSpec("/api/v1/activity/state", methods=("GET",), permission="user"),
        RouteSpec("/api/v1/activity/sign-in", methods=("POST",), permission="admin"),
    ),
    config=(ConfigSpec("activity_enabled", "bool", default=True, reloadable=True, description="Enable Activity lifecycle"),),
    migration_version="legacy.activity.001",
    test_tag="activity",
)

__all__ = ["FEATURE"]
