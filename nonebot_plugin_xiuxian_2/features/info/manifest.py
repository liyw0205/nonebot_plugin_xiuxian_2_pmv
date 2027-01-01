from ...bootstrap.registry import CommandSpec, ConfigSpec, FeatureManifest, RouteSpec
from ...compatibility.command_inventory import commands_for


FEATURE = FeatureManifest(
    key="info",
    title="Player information",
    owner="gameplay",
    # The manifest case-folds names; the matcher still accepts both ID spellings.
    commands=(CommandSpec("身外化身", permission="user"),
              CommandSpec("我的ID", aliases=("myid", "id"), permission="user"),
              CommandSpec("修仙绑定QQ号", aliases=("绑定QQ号",), permission="user"),
              CommandSpec("我的修仙信息", aliases=("我的存档", "存档", "修仙信息"), permission="user"),
              CommandSpec("我的修仙信息图片版", aliases=("我的存档图片版", "存档图片版", "修仙信息图片版"), permission="user"),
              CommandSpec("更新日志", aliases=("更新记录",), permission="user"),
              *commands_for("info")),
    routes=(RouteSpec("/api/v1/info/users/search", methods=("GET",), permission="admin"),),
    config=(ConfigSpec("info_enabled", "bool", default=True, reloadable=True, description="Enable Player information"),),
    migration_version="legacy.info.001",
    test_tag="info",
)

__all__ = ["FEATURE"]
