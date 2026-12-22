from ...bootstrap.registry import CommandSpec, ConfigSpec, FeatureManifest, JobSpec, RouteSpec
from .cooperative_domain import DEFAULT_CLEAR_STONE, DEFAULT_ENTRY_STONE


FEATURE = FeatureManifest(
    key="dungeon",
    title="副本探索与兑换",
    owner="gameplay",
    commands=(CommandSpec("副本兑换", permission="user"), CommandSpec("探索副本", permission="user"), CommandSpec("我的副本记录", aliases=("副本记录", "副本探索记录"), permission="user"),
              CommandSpec("查看队伍", aliases=("队伍信息", "我的队伍"), permission="user"),
              CommandSpec("队伍帮助", aliases=("组队帮助", "组队指令"), permission="user"),
              CommandSpec("副本信息", aliases=("今日副本",), permission="user"),
              CommandSpec("副本商店", permission="user"),
              CommandSpec("我的副本状态", aliases=("副本状态", "我的副本信息"), permission="user"),
              CommandSpec("副本帮助", aliases=("副本指令",), permission="user"),
              CommandSpec("仙途共闯", aliases=("协作试炼",), permission="user"), CommandSpec("退出共闯", aliases=("退出协作",), permission="user"), CommandSpec("仙途共闯帮助", aliases=("协作试炼帮助",), permission="user")),
    routes=(
        RouteSpec("/api/v1/dungeon/purchase", methods=("POST",), permission="user"),
        RouteSpec("/api/v1/dungeon/explore/replay", methods=("POST",), permission="user"),
        RouteSpec("/api/v1/dungeon/explore/intent", methods=("POST",), permission="user"),
        RouteSpec("/api/v1/dungeon/explore/prepare", methods=("POST",), permission="user"),
        RouteSpec("/api/v1/dungeon/explore/settle", methods=("POST",), permission="user"),
    ),
    jobs=(JobSpec("dungeon.cooperative", "仙途共闯进度恢复", "dungeon", "interval:60s", timeout=10),),
    config=(ConfigSpec("dungeon_enabled", "bool", default=True, reloadable=True, description="副本新资产边界灰度开关"),
            ConfigSpec("cooperative_trial_enabled", "bool", default=False, reloadable=True, description="是否开放仙途共闯"),
            ConfigSpec("cooperative_entry_stone", "int", default=DEFAULT_ENTRY_STONE, reloadable=True, description="仙途共闯每人入境灵石"),
            ConfigSpec("cooperative_clear_stone", "int", default=DEFAULT_CLEAR_STONE, reloadable=True, description="仙途共闯每人通关灵石"),
            ConfigSpec("cooperative_prepare_seconds", "int", default=600, reloadable=True, description="仙途共闯集结秒数，30至600"),
            ConfigSpec("cooperative_vote_seconds", "int", default=300, reloadable=True, description="仙途共闯议策秒数，30至600")),
    migration_version="dungeon.001",
    test_tag="dungeon",
)

__all__ = ["FEATURE"]
