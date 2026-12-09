from ...bootstrap.registry import CommandSpec, ConfigSpec, FeatureManifest, JobSpec, RouteSpec


FEATURE = FeatureManifest(
    key="dungeon",
    title="副本探索与兑换",
    owner="gameplay",
    commands=(CommandSpec("副本兑换", permission="user"), CommandSpec("探索副本", permission="user"), CommandSpec("我的副本记录", aliases=("副本记录", "副本探索记录"), permission="user"),
              CommandSpec("协作试炼", permission="user"), CommandSpec("退出协作", permission="user"), CommandSpec("协作试炼帮助", permission="user")),
    routes=(
        RouteSpec("/api/v1/dungeon/purchase", methods=("POST",), permission="user"),
        RouteSpec("/api/v1/dungeon/explore/replay", methods=("POST",), permission="user"),
        RouteSpec("/api/v1/dungeon/explore/intent", methods=("POST",), permission="user"),
        RouteSpec("/api/v1/dungeon/explore/prepare", methods=("POST",), permission="user"),
        RouteSpec("/api/v1/dungeon/explore/settle", methods=("POST",), permission="user"),
    ),
    jobs=(JobSpec("dungeon.cooperative", "协作试炼阶段恢复", "dungeon", "interval:60s", timeout=10),),
    config=(ConfigSpec("dungeon_enabled", "bool", default=True, reloadable=True, description="副本新资产边界灰度开关"),
            ConfigSpec("cooperative_trial_enabled", "bool", default=False, reloadable=True, description="是否开放协作试炼"),
            ConfigSpec("cooperative_entry_stone", "int", default=10000, reloadable=True, description="协作试炼每人入场灵石"),
            ConfigSpec("cooperative_clear_stone", "int", default=60000, reloadable=True, description="协作试炼每人通关灵石"),
            ConfigSpec("cooperative_prepare_seconds", "int", default=600, reloadable=True, description="协作试炼准备秒数，30至600"),
            ConfigSpec("cooperative_vote_seconds", "int", default=300, reloadable=True, description="协作试炼投票秒数，30至600")),
    migration_version="dungeon.001",
    test_tag="dungeon",
)

__all__ = ["FEATURE"]
