"""Platform-neutral planner for ordinary ``修炼`` rewards."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from ...core.numeric import as_int_like
from ...infrastructure.database.number_binding import compute_fate_root_rate


@dataclass(frozen=True)
class NormalTrainingPlan:
    kind: str
    reward: int
    exp_cap: int
    power_multiplier: float
    root_rate: float
    realm_rate: float
    experience_rate: float
    spirit_vein_message: str


def plan_normal_training(
    *,
    level: str,
    current_exp: Any,
    root_type: str,
    root_level: Any,
    realm_order: Sequence[str],
    realm_data: Mapping[str, Mapping[str, Any]],
    root_data: Mapping[str, Mapping[str, Any]],
    closing_exp: Any,
    closing_exp_upper_limit: Any,
    main_rate: Any,
    closing_rate: Any,
    blessed_rate: Any,
    spirit_vein_multiplier: Any,
    spirit_vein_message: str,
    random_source: Any,
) -> NormalTrainingPlan:
    """Resolve old realm/root inputs and reward without host or storage access.

    The caller supplies a single spirit-vein event snapshot and a random source.
    ``exp_cap`` is the absolute cap persisted by ``BuffApplication``; the
    application still owns the atomic start/complete receipt lifecycle.
    """
    level_index = list(realm_order).index(str(level))
    next_need = (
        0.001
        if level_index + 1 == len(realm_order)
        else realm_data[realm_order[level_index + 1]]["power"]
    )
    # Keep the legacy truncation order: truncate the next realm requirement
    # before applying the configured cap multiplier.
    exp_cap = int(int(next_need) * closing_exp_upper_limit)
    remaining_exp = max(0, exp_cap - as_int_like(current_exp))

    if str(root_type) == "命运道果":
        root_rate = float(
            compute_fate_root_rate(
                int(root_level or 0),
                root_data["永恒道果"]["type_speeds"],
                root_data["命运道果"]["type_speeds"],
            )
        )
    else:
        root_rate = float(root_data[str(root_type)]["type_speeds"])
    realm_rate = float(realm_data[str(level)]["spend"])
    power_multiplier = root_rate * realm_rate

    experience_multiplier = (
        root_rate
        * realm_rate
        * (1 + float(main_rate))
        * (1 + float(closing_rate))
        * (1 + float(blessed_rate))
    )
    base_reward = int(float(closing_exp) * experience_multiplier)
    experience_rate = float(random_source.uniform(0.9, 1.3))

    if str(root_type) == "伪灵根":
        reward = int(random_source.randint(10000, 300000) * experience_rate)
        return NormalTrainingPlan(
            kind="mining",
            reward=reward,
            exp_cap=exp_cap,
            power_multiplier=power_multiplier,
            root_rate=root_rate,
            realm_rate=realm_rate,
            experience_rate=experience_rate,
            spirit_vein_message="",
        )

    reward = int(max(0, base_reward) * experience_rate)
    multiplier = float(spirit_vein_multiplier)
    message = ""
    if multiplier > 1.0:
        reward = min(int(reward * multiplier), remaining_exp)
        message = str(spirit_vein_message or "")

    return NormalTrainingPlan(
        kind="cultivation",
        reward=reward,
        exp_cap=exp_cap,
        power_multiplier=power_multiplier,
        root_rate=root_rate,
        realm_rate=realm_rate,
        experience_rate=experience_rate,
        spirit_vein_message=message,
    )


__all__ = ["NormalTrainingPlan", "plan_normal_training"]
