from datetime import datetime
from pathlib import Path

from ...paths import get_paths
from ..world_events.spirit_vein_effect import SpiritVeinExperienceEffectReader


def spirit_vein_exp_effect(
    player_database: str | Path | None = None,
    *,
    now: datetime | None = None,
) -> tuple[float, str]:
    """Read one persisted training event snapshot without host imports."""
    result = SpiritVeinExperienceEffectReader(
        player_database or get_paths().player_db
    ).read(now)
    return result.multiplier, result.message


def get_spirit_vein_exp_effect() -> tuple[float, str]:
    return spirit_vein_exp_effect()


def get_spirit_vein_exp_multiplier() -> float:
    # Preserve legacy callers that patch/observe the presentation lifecycle;
    # neutral consumers use spirit_vein_exp_effect directly.
    from ..world_events.presentation.world_events_commands import (
        get_spirit_vein_exp_multiplier as legacy_multiplier,
    )

    return legacy_multiplier()


def get_spirit_vein_exp_bonus_msg() -> str:
    from ..world_events.presentation.world_events_commands import (
        get_spirit_vein_exp_bonus_msg as legacy_message,
    )

    return legacy_message()


def apply_spirit_vein_exp_bonus(exp: int, cap: int | None = None) -> tuple[int, str]:
    multiplier = get_spirit_vein_exp_multiplier()
    exp = max(0, int(exp))
    if multiplier <= 1:
        return exp, ""
    exp = int(exp * multiplier)
    if cap is not None:
        exp = min(exp, max(0, int(cap)))
    return exp, get_spirit_vein_exp_bonus_msg()
