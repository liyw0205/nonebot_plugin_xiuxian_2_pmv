"""Platform-neutral planning for the ordinary direct breakthrough action."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from math import isfinite
from typing import Any

from ...core.numeric import as_int_like


@dataclass(frozen=True)
class DirectBreakthroughPlan:
    """A deterministic plan which can be handed to ``BaseApplication``."""

    status: str
    message: str
    core: Mapping[str, Any] | None = None
    effects: Mapping[str, Any] | None = None
    reason: str = ""
    subject: str = ""

    def as_application_plan(self) -> dict[str, Any]:
        plan: dict[str, Any] = {"message": self.message}
        if self.core is not None:
            plan["core"] = dict(self.core)
            plan["effects"] = dict(self.effects or {})
        if self.reason:
            plan["reason"] = self.reason
        if self.subject:
            plan["subject"] = self.subject
        return plan


def _root_rate(
    snapshot: Mapping[str, Any],
    *,
    root_rate: Any = None,
    root_rate_calculator: Callable[[Mapping[str, Any]], Any] | None = None,
    root_data: Mapping[str, Mapping[str, Any]] | None = None,
) -> float:
    if root_rate is not None:
        return float(root_rate)
    if root_rate_calculator is not None:
        return float(root_rate_calculator(snapshot))
    if root_data is None:
        raise ValueError("direct breakthrough root rate is unavailable")
    root_type = str(snapshot.get("root_type") or "")
    if root_type == "命运道果":
        raise ValueError("fate root rate calculator is required")
    return float(root_data[root_type]["type_speeds"])


def plan_direct_breakthrough(
    *,
    snapshot: Mapping[str, Any],
    levels: Sequence[str],
    level_data: Mapping[str, Mapping[str, Any]],
    level_rates: Mapping[str, Any],
    random_source: Any,
    main_rate: Any = 0,
    exp_buff: Any = 0,
    level_up_probability: Any = 0.2,
    punishment_floor: Any = 10,
    punishment_limit: Any = 20,
    root_rate: Any = None,
    root_rate_calculator: Callable[[Mapping[str, Any]], Any] | None = None,
    root_data: Mapping[str, Mapping[str, Any]] | None = None,
    format_number: Callable[[Any], str] = str,
) -> DirectBreakthroughPlan:
    """Plan one direct breakthrough without host, database, or message access.

    Randomness is consumed only after the level and experience preconditions
    pass.  This preserves the legacy roll and loss order while allowing a
    target host to inject a replay-safe random source.
    """
    level = str(snapshot.get("level") or "")
    if level not in levels:
        return DirectBreakthroughPlan(
            "rejected", "无法识别当前境界，暂时不能突破。",
            reason="level_unknown", subject="realm",
        )
    index = list(levels).index(level)
    if index >= len(levels) - 1:
        return DirectBreakthroughPlan(
            "rejected", "道友已是最高境界，无法突破！",
            reason="highest_realm", subject="realm",
        )
    target = str(levels[index + 1])
    def required_int(name: str) -> int:
        if name not in snapshot or snapshot[name] is None:
            raise ValueError(name)
        value = as_int_like(snapshot[name], default=None)
        if value is None:
            raise ValueError(name)
        return value

    try:
        current_exp = required_int("exp")
        if level_data[target].get("power") is None:
            raise ValueError("missing power")
        need_exp = as_int_like(level_data[target]["power"], default=None)
        if need_exp is None or need_exp < 0:
            raise ValueError("invalid power")
    except (KeyError, TypeError, ValueError, OverflowError):
        return DirectBreakthroughPlan(
            "rejected", "突破所需境界数据暂不可用。",
            reason="level_data_unavailable", subject="realm",
        )
    if current_exp < need_exp:
        return DirectBreakthroughPlan(
            "rejected",
            f"道友的修为不足以突破！距离下次突破需要{format_number(need_exp - current_exp)}修为！突破境界为：{target}",
            reason="insufficient_exp", subject="cultivation",
        )

    try:
        base_rate = float(level_rates[level])
        failure_bonus = required_int("level_up_rate")
        skill_bonus = float(main_rate)
        probability = base_rate + failure_bonus + skill_bonus
        exp_reduction = float(exp_buff)
        rate_increment = float(level_up_probability)
        floor = int(punishment_floor)
        limit = int(punishment_limit)
        hp = required_int("hp")
        mp = required_int("mp")
        if not all(isfinite(value) for value in (base_rate, skill_bonus, probability, exp_reduction, rate_increment)):
            raise ValueError("non-finite breakthrough configuration")
        if not 0 <= exp_reduction <= 1 or floor < 0 or limit < 0 or floor > limit:
            raise ValueError("invalid breakthrough configuration")
    except (KeyError, TypeError, ValueError, OverflowError):
        return DirectBreakthroughPlan(
            "rejected", "突破概率配置暂不可用。",
            reason="breakthrough_config_invalid", subject="breakthrough_rule",
        )

    if random_source.randint(0, 100) >= probability:
        percentage = random_source.randint(floor, limit)
        loss = int(current_exp * ((percentage / 100) * (1 - exp_reduction)))
        update_rate = max(1, int(base_rate * rate_increment))
        core = {
            "outcome": "failure", "target_level": level, "exp_loss": loss,
            "expected_level": level, "expected_exp": current_exp,
            "expected_hp": hp, "expected_mp": mp,
            "expected_rate": failure_bonus, "new_hp": max(hp - loss / 2, 1),
            "new_mp": max(mp - loss, 1), "new_rate": failure_bonus + update_rate,
        }
        return DirectBreakthroughPlan(
            "ready",
            "**突破结果**\n---\n❌ 突破失败\n境界受损，修为减少\n> "
            f"{format_number(loss)}\n下次突破成功率增加\n> {update_rate}%\n道友不要放弃！",
            core=core,
            effects={
                "statistics": {"突破次数": 1, "突破失败": 1, "突破损失修为": loss},
                "log_message": f"[直接突破] 突破失败，尝试1次，失败1次，损失修为{format_number(loss)}",
                "relations": [],
            },
        )

    try:
        rate = _root_rate(snapshot, root_rate=root_rate,
                          root_rate_calculator=root_rate_calculator, root_data=root_data)
        spend = float(level_data[target]["spend"])
        if not isfinite(rate) or not isfinite(spend):
            raise ValueError("non-finite breakthrough attributes")
    except (KeyError, TypeError, ValueError, OverflowError):
        return DirectBreakthroughPlan(
            "rejected", "突破属性配置暂不可用。",
            reason="breakthrough_config_invalid", subject="breakthrough_rule",
        )
    if rate <= 0 or spend <= 0:
        return DirectBreakthroughPlan(
            "rejected", "突破属性配置暂不可用。",
            reason="breakthrough_config_invalid", subject="breakthrough_rule",
        )
    core = {
        "outcome": "success", "target_level": target,
        "expected_level": level, "expected_exp": current_exp,
        "expected_hp": required_int("hp"),
        "expected_mp": required_int("mp"),
        "expected_rate": failure_bonus, "root_rate": rate, "level_spend": spend,
    }
    return DirectBreakthroughPlan(
        "ready", f"**突破结果**\n---\n✅ 恭喜道友突破{target}成功！",
        core=core,
        effects={
            "statistics": {"突破次数": 1, "突破成功": 1},
            "log_message": f"[直接突破] 突破成功，尝试1次，目标境界：{target}",
            "relations": [],
        },
    )


__all__ = ["DirectBreakthroughPlan", "plan_direct_breakthrough"]
