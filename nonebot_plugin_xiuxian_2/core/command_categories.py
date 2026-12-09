"""Stable user-facing categories; identities are not inferred from file paths."""

_GAMEPLAY_CATEGORIES = {
    "cultivation": ("基础修炼", ("base", "training", "info", "status", "buff", "title")),
    "inventory": ("背包与合成", ("back", "fusion")),
    "inheritance": ("传承", ("impart",)),
    "virtual_god": ("虚神界", ("impart_pk",)),
    "sect": ("宗门", ("sect",)),
    "void_realm": ("虚空幻境", ("void_realm",)),
    "activity": ("活动与任务", ("activity", "tasks", "daily", "growth", "compensation", "scheduler", "world_events")),
    "social": ("互动与仙缘", ("interactive", "beg")),
    "trade": ("交易", ("trade",)),
    "bank": ("灵庄", ("bank",)),
    "arena": ("擂台", ("arena",)),
    "boss": ("世界BOSS", ("boss",)),
    "dongfu": ("洞府", ("dongfu",)),
    "dufang": ("赌坊", ("dufang",)),
    "dungeon": ("副本", ("dungeon",)),
    "entertainment": ("娱乐", ("entertainment",)),
    "illusion": ("幻境", ("illusion",)),
    "lunhui": ("轮回", ("lunhui", "past_life")),
    "map": ("地图", ("map", "work")),
    "mixelixir": ("炼丹", ("mixelixir",)),
    "natal_treasure": ("本命法宝", ("natal_treasure",)),
    "pet": ("灵宠与傀儡", ("pet", "puppet")),
    "rift": ("秘境", ("rift",)),
    "tianti": ("天梯", ("tianti",)),
    "tower": ("通天塔", ("tower",)),
    "admin": ("管理员", ("admin",)),
}
CATEGORY_LABELS = {key: value[0] for key, value in _GAMEPLAY_CATEGORIES.items()}
_FEATURE_CATEGORIES = {
    feature: category
    for category, (_, features) in _GAMEPLAY_CATEGORIES.items()
    for feature in features
}


def command_category(identity: str, name: str = "") -> tuple[str, str]:
    key = identity.removeprefix("xiuxian_").casefold()
    category = _FEATURE_CATEGORIES.get(key, "other")
    # Gameplay spans owners: e.g. virtual-god help lives beside inheritance.
    if key != "admin":
        if "虚神界" in name:
            category = "virtual_god"
        elif name.startswith("传承"):
            category = "inheritance"
        elif name.startswith("灵庄"):
            category = "bank"
        elif name in {"赛季奖励", "领取赛季奖励", "赛季记录", "赛季历史"}:
            category = "activity"
    return category, CATEGORY_LABELS.get(category, "其他指令")


def group_command_rows(rows: list[tuple[str, str, str]]) -> list[dict]:
    groups: dict[str, dict] = {}
    for name, identity, status in rows:
        category, label = command_category(identity, name)
        group = groups.setdefault(category, {
            "category": category, "label": label, "commands": [], "total": 0, "disabled_count": 0,
        })
        group["commands"].append({"name": name, "disabled": status == "禁用"})
        group["total"] += 1
        group["disabled_count"] += status == "禁用"
    return list(groups.values())
