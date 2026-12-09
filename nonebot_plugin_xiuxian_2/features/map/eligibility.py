from __future__ import annotations

from collections.abc import Mapping


def map_mission_eligibility(profile: Mapping | None, enabled: bool | None) -> tuple[str, str, str]:
    if profile is None:
        return "false", "user_missing", "actor"
    if enabled is not True:
        return ("false", "feature_disabled", "map") if enabled is False else ("unknown", "feature_unavailable", "map")
    return "true", "", ""
