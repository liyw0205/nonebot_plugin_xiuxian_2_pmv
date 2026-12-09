from __future__ import annotations

from collections.abc import Mapping


def sect_task_eligibility(profile: Mapping | None, enabled: bool | None, *, sect_exists: bool | None) -> tuple[str, str, str]:
    if profile is None:
        return "false", "user_missing", "actor"
    if enabled is not True:
        return ("false", "feature_disabled", "sect") if enabled is False else ("unknown", "feature_unavailable", "sect")
    raw = profile.get("sect_id")
    if isinstance(raw, bool):
        return "unknown", "sect_id_invalid", "sect_id"
    if raw in (None, "", 0, "0"):
        return "false", "sect_not_joined", "actor"
    try:
        if int(str(raw)) <= 0:
            raise ValueError("invalid sect ID")
    except (TypeError, ValueError):
        return "unknown", "sect_id_invalid", "sect_id"
    if sect_exists is None:
        return "unknown", "sect_record_unavailable", "sect_id"
    if not sect_exists:
        return "false", "sect_missing", "sect_id"
    return "true", "", ""
