from __future__ import annotations

from collections.abc import Mapping


def work_eligibility(profile: Mapping | None, enabled: bool | None, rank_reader) -> tuple[str, str, str]:
    if profile is None:
        return "false", "user_missing", "actor"
    if enabled is not True:
        return ("false", "feature_disabled", "work") if enabled is False else ("unknown", "feature_unavailable", "work")
    try:
        rank = rank_reader(profile.get("level"))[0]
    except (TypeError, ValueError, LookupError):
        return "unknown", "work_level_invalid", "level"
    if type(rank) is not int:
        return "unknown", "work_level_invalid", "level"
    if rank == 0:
        return "false", "work_level_unsupported", "level"
    return "true", "", ""
