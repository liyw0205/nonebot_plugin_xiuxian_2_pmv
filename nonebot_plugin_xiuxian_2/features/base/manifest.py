from ...bootstrap.registry import CommandSpec, ConfigSpec, FeatureManifest, JobSpec, RouteSpec

_ACTIONS = ("breakthrough", "tribulation", "rename", "stone_contest", "stone_robbery", "sign")
FEATURE = FeatureManifest(
    key="base", title="修炼与基础资产", owner="gameplay",
    commands=(
        CommandSpec("修炼", aliases=("突破", "修行"), permission="user"),
        CommandSpec("修行记录帮助", permission="user"),
        CommandSpec("我的灵石流水", aliases=("灵石流水", "灵石收支"), permission="user"),
        CommandSpec("我的资产总览", aliases=("资产总览", "我的资产"), permission="user"),
        CommandSpec("我的突破统计", aliases=("突破统计", "突破记录"), permission="user"),
        CommandSpec("修行周报", aliases=("我的周报", "本周修行"), permission="user"),
        CommandSpec("战力拆解", aliases=("我的战力", "战力明细"), permission="user"),
        CommandSpec("赛季奖励", permission="user"),
        CommandSpec("领取赛季奖励", permission="user"),
        CommandSpec("赛季记录", permission="user"),
        CommandSpec("赛季历史", permission="user"),
    ),
    routes=tuple(RouteSpec(f"/api/v1/base/{action}", methods=("POST",), permission="user") for action in _ACTIONS)
    + (
        RouteSpec("/api/v1/base/xiangyuan/create", methods=("POST",), permission="user"),
        RouteSpec("/api/v1/base/xiangyuan/claim", methods=("POST",), permission="user"),
        RouteSpec("/api/v1/base/xiangyuan/group", methods=("GET",), permission="user"),
    ),
    jobs=(JobSpec("base.season_rewards", "月榜封榜与称号确认", "base", "interval:60s", timeout=20),),
    config=(ConfigSpec("base_enabled", "bool", default=True, reloadable=True, description="基础修炼事务灰度开关"),
            ConfigSpec("season_rewards_enabled", "bool", default=False, reloadable=True, description="是否开放公共月榜称号奖励"),
            ConfigSpec("season_reward_mode", "str", default="monthly", reloadable=True, description="奖励周期，仅支持monthly"),
            ConfigSpec("season_reward_min_active_days", "int", default=5, reloadable=True, description="每榜有效参与天数，1至5"),
            ConfigSpec("season_reward_close_grace_minutes", "int", default=15, reloadable=True, description="封榜宽限分钟，0至1440"),
            ConfigSpec("season_reward_claim_days", "int", default=30, reloadable=True, description="封榜后领奖天数，1至90")),
    migration_version="base.013", test_tag="base",
)

__all__ = ["FEATURE"]
