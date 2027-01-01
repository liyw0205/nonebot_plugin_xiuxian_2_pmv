"""Feature command entrypoints and stable command-control identities."""

from __future__ import annotations


FEATURE_COMMAND_IDENTITIES = {
    "illusion": "xiuxian_Illusion",
    "interactive": "xiuxian_Interactive",
    **{name: "xiuxian_" + name for name in (
        "activity", "admin", "arena", "back", "bank", "base", "beg", "boss",
        "buff", "compensation", "daily", "dongfu", "dufang", "dungeon", "entertainment",
        "fusion", "growth", "impart", "impart_pk", "info", "lunhui", "map", "mixelixir",
        "natal_treasure", "past_life", "pet", "puppet", "rift", "scheduler",
        "sect", "skins", "status", "tasks", "tianti", "title", "tower", "trade",
        "training", "work", "world_events",
    )},
}

ADAPTER_COMMAND_FEATURES = {
    "growth": "growth", "daily": "daily", "bank": "bank", "season_rewards": "base", "cooperative": "dungeon",
    "dungeon_queries": "dungeon", "dungeon_team_mutations": "dungeon",
    "avatar_identity": "info", "user_info": "info", "changelog": "info",
    "qq_identity_bind": "info",
    "activity_queries": "activity", "activity_mutations": "activity",
}


def feature_plugin_modules(package: str) -> tuple[str, ...]:
    return tuple(
        f"{package}.features.{key}.presentation.{key}_commands"
        for key in sorted(FEATURE_COMMAND_IDENTITIES)
    )


def command_feature_identity(module: str) -> str:
    _, found, remainder = module.partition(".features.")
    if not found:
        _, adapter_found, adapter_module = module.partition(".adapters.nonebot.")
        key = ADAPTER_COMMAND_FEATURES.get(adapter_module) if adapter_found else None
        return FEATURE_COMMAND_IDENTITIES.get(key, "")
    key, _, tail = remainder.partition(".")
    if tail == "presentation" or tail.startswith("presentation."):
        return FEATURE_COMMAND_IDENTITIES.get(key, "")
    return ""
