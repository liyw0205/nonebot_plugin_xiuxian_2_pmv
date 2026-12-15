"""Pure planning for the existing sect task costs and rewards."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from math import isfinite
from typing import Any

from ...core.errors import DomainError
from ...core.numeric import require_exact_integer
from ..base.direct_breakthrough_rewards import cap_for, percent_exp_reward


EXP_CAP_NOTE = "⚠️ 修为已近当前境界上限，本次所得修为收束为1点！\n"


@dataclass(frozen=True)
class SectTaskCompletionPlan:
    status: str
    cost_type: str = ""
    cost: int = 0
    exp_reward: int | float = 0
    sect_reward: int = 0
    exp_cap_note: str = ""
    reason: str = ""
    subject: str = ""


def _number(value: Any) -> int | float:
    if isinstance(value, bool):
        raise ValueError("boolean is not a task number")
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        if not isfinite(value):
            raise ValueError("task number must be finite")
        return value
    if isinstance(value, (bytes, bytearray, memoryview)):
        value = bytes(value).decode("ascii")
    number = Decimal(str(value))
    if not number.is_finite():
        raise ValueError("task number must be finite")
    return int(number) if number == number.to_integral_value() else float(number)


def plan_sect_task_completion(
    *,
    profile: Mapping[str, Any] | None,
    frozen_task: Mapping[str, Any] | None,
    sect: Mapping[str, Any] | None,
    position_catalog: Mapping[str, Mapping[str, Any]],
    level_data: Mapping[str, Mapping[str, Any]],
    levels: Sequence[str],
    closing_exp_upper_limit: Any,
) -> SectTaskCompletionPlan:
    """Plan a frozen ``任务内容`` snapshot without reading or mutating state.

    ``levels`` is the same ascending realm list used by ``convert_rank``;
    ``level_data`` retains its catalog order for the existing gap reward.
    A ready result is input to ``SectApplication.settle_task``, whose live
    checks and durable receipt still decide whether settlement commits.
    """
    if profile is None:
        return SectTaskCompletionPlan("rejected", reason="user_missing", subject="actor")
    if not frozen_task:
        return SectTaskCompletionPlan("rejected", reason="task_missing", subject="actor")
    if sect is None:
        return SectTaskCompletionPlan("rejected", reason="sect_missing", subject="sect_id")
    level = profile.get("level")
    if level not in levels:
        return SectTaskCompletionPlan("rejected", reason="level_unknown", subject="realm")

    cost_type = ""
    cost = 0
    subject = "task"
    try:
        task = frozen_task["任务内容"]
        task_type = task["type"]
        if isinstance(task_type, bool) or task_type not in (1, 2):
            return SectTaskCompletionPlan("rejected", reason="invalid_cost_type", subject="task")
        subject = "actor"
        exp = _number(profile["exp"])
        if exp < 0:
            raise ValueError("negative experience")
        subject = "task"
        cost_type = "hp" if task_type == 1 else "stone"
        if task_type == 1:
            rate = _number(task["cost"])
            if rate < 0:
                raise ValueError("negative hp cost")
            cost = int((exp / 2) * rate)
            subject = "actor"
            hp = _number(profile["hp"])
            if hp < exp / 10 or cost >= hp:
                return SectTaskCompletionPlan(
                    "rejected", cost_type=cost_type, cost=cost,
                    reason="hp_insufficient", subject="actor",
                )
        else:
            cost = require_exact_integer(task["cost"], field="cost", subject="task")
            if cost < 0:
                raise ValueError("negative stone cost")
            balance = require_exact_integer(profile["stone"], field="stone", subject="actor")
            if cost > balance:
                return SectTaskCompletionPlan(
                    "rejected", cost_type=cost_type, cost=cost,
                    reason="stone_insufficient", subject="actor",
                )

        subject = "task"
        give = _number(task["give"])
        sect_reward = int(task["sect"])
        if give < 0 or sect_reward < 0:
            raise ValueError("negative reward")
        subject = "realm"
        if level not in level_data:
            raise ValueError("realm reward data is unavailable")
        reward = percent_exp_reward(
            exp, give, level, level_data=level_data,
            rank_resolver=lambda name: len(levels) - levels.index(name) - 1,
            divide_by_three=True, anchor="gap",
        )
        position = profile.get("sect_position")
        position = 4 if position is None else position
        subject = f"sect_position:{position}"
        speeds = _number(position_catalog[str(position)]["speeds"])
        if speeds < 0:
            raise ValueError("negative position multiplier")
        subject = "sect_scale"
        scale = _number(sect["sect_scale"])
        if scale < 0:
            raise ValueError("negative sect scale")
        # The construction ceiling is applied before the position multiplier.
        max_reward = min(int(scale * 100), 100_000_000_000_000) * speeds
        if reward >= max_reward:
            reward = max_reward
        subject = "realm"
        multiplier = _number(closing_exp_upper_limit)
        if multiplier < 0 or not isfinite(float(multiplier)):
            raise ValueError("invalid realm cap multiplier")
        max_exp_next = int(cap_for(
            profile, level_data=level_data, levels=levels,
            closing_exp_upper_limit=multiplier,
        ))
        cap_note = ""
        if int(reward + exp) > max_exp_next:
            reward = 1
            cap_note = EXP_CAP_NOTE
        return SectTaskCompletionPlan(
            "ready", cost_type=cost_type, cost=cost, exp_reward=reward,
            sect_reward=sect_reward, exp_cap_note=cap_note,
        )
    except DomainError as exc:
        return SectTaskCompletionPlan(
            "rejected", cost_type=cost_type, cost=cost,
            reason=str(exc.details.get("reason") or exc.code),
            subject=str(exc.details.get("subject") or subject),
        )
    except (KeyError, TypeError, ValueError, OverflowError, InvalidOperation, UnicodeError):
        return SectTaskCompletionPlan(
            "rejected", cost_type=cost_type, cost=cost,
            reason="sect_task_config_invalid", subject=subject,
        )


__all__ = ["SectTaskCompletionPlan", "plan_sect_task_completion"]
