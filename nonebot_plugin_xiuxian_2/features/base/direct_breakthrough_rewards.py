"""Existing percentage and mentor rewards with explicit realm rules."""

from __future__ import annotations

from collections.abc import Mapping
from math import isfinite
from typing import Any

try:
    from ...core.numeric import as_int_like, compute_fate_root_rate
except ImportError:  # legacy number_binding can be loaded as a source file
    import importlib.util
    from pathlib import Path

    _numeric_path = Path(__file__).resolve().parents[2] / "core" / "numeric.py"
    _numeric_spec = importlib.util.spec_from_file_location("_xiuxian_reward_numeric", _numeric_path)
    if _numeric_spec is None or _numeric_spec.loader is None:
        raise ImportError(f"Cannot load numeric rules: {_numeric_path}")
    _numeric = importlib.util.module_from_spec(_numeric_spec)
    _numeric_spec.loader.exec_module(_numeric)
    as_int_like = _numeric.as_int_like
    compute_fate_root_rate = _numeric.compute_fate_root_rate


GAP_JUMP_SOFT_MULT = 8


def rank_suppress_factor(level_or_rank: Any, *, rank_resolver, divide_by_three: bool = False) -> float:
    try:
        if isinstance(level_or_rank, (int, float)) and not isinstance(level_or_rank, bool):
            rank = int(level_or_rank)
        else:
            rank = int(rank_resolver(str(level_or_rank or "")))
    except Exception:
        rank = 1
    slot = max(rank // 3 if divide_by_three else rank, 1)
    return float(min(0.1 * slot, 1.0))


def raw_adjacent_gap(levels: Mapping, keys: list, index: int) -> int:
    if index < 0 or index + 1 >= len(keys):
        return 0
    current = as_int_like(levels[keys[index]].get("power"), 0)
    following = as_int_like(levels[keys[index + 1]].get("power"), 0)
    return max(0, following - current)


def stage_power_gap(level_name: Any, *, level_data: Mapping, gap_jump_soft_mult=GAP_JUMP_SOFT_MULT) -> int:
    try:
        name = str(level_name or "").strip()
        if not name or not isinstance(level_data, Mapping) or name not in level_data:
            return 0
        keys = list(level_data)
        index = keys.index(name)
        mult = max(1, int(gap_jump_soft_mult))
        if index + 1 >= len(keys):
            if index <= 0:
                return 0
            return stage_power_gap(
                keys[index - 1], level_data=level_data, gap_jump_soft_mult=mult,
            )
        raw = raw_adjacent_gap(level_data, keys, index)
        if raw <= 0 or index <= 0:
            return raw
        previous = raw_adjacent_gap(level_data, keys, index - 1)
        if previous > 0 and raw > previous * mult:
            return int(previous * mult)
        return raw
    except Exception:
        return 0


def stage_next_power(level_name: Any, *, level_data: Mapping) -> int:
    try:
        name = str(level_name or "").strip()
        if not name or not isinstance(level_data, Mapping) or name not in level_data:
            return 0
        keys = list(level_data)
        index = keys.index(name)
        target = keys[index + 1] if index + 1 < len(keys) else name
        return max(0, as_int_like(level_data[target].get("power"), 0))
    except Exception:
        return 0


def percent_exp_reward(
    current_exp: Any,
    percent: float,
    level_or_rank: Any = None,
    *,
    level_data: Mapping,
    rank_resolver,
    divide_by_three: bool = False,
    apply_rank_suppress: bool = True,
    anchor: str = "current",
    once_cap: Any = None,
    gap_jump_soft_mult=GAP_JUMP_SOFT_MULT,
) -> int:
    try:
        rate = float(percent or 0.0)
    except (TypeError, ValueError):
        rate = 0.0
    if rate <= 0:
        return 0
    mode = str(anchor or "current").strip().lower()
    if mode in ("gap", "next_power") and level_or_rank is not None and not (
        isinstance(level_or_rank, (int, float)) and not isinstance(level_or_rank, bool)
    ):
        if mode == "gap":
            base = stage_power_gap(
                level_or_rank, level_data=level_data, gap_jump_soft_mult=gap_jump_soft_mult,
            )
        else:
            base = stage_next_power(level_or_rank, level_data=level_data)
        # A missing realm must not turn a progress reward into accumulated exp.
        if base <= 0:
            return 0
    else:
        base = max(0, as_int_like(current_exp, 0))
    if base <= 0:
        return 0
    factor = 1.0
    if apply_rank_suppress and level_or_rank is not None:
        factor = rank_suppress_factor(
            level_or_rank, rank_resolver=rank_resolver, divide_by_three=divide_by_three,
        )
    reward = int(base * rate * factor)
    if once_cap is not None:
        try:
            cap = as_int_like(once_cap, 0)
            if cap > 0:
                reward = min(reward, cap)
        except Exception:
            pass
    return max(0, reward)


def _config_rate(value, default):
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def _rule_error(subject):
    from ...core.errors import DomainError

    raise DomainError(
        "breakthrough_effects_config_invalid", "mentor breakthrough rules are invalid",
        {"reason": "breakthrough_effects_config_invalid", "subject": subject},
    )


def _finite_rule_number(value, subject):
    try:
        number = float(value)
        if isinstance(value, bool) or not isfinite(number) or number < 0:
            raise ValueError("rule must be finite and nonnegative")
        return number
    except (TypeError, ValueError, OverflowError):
        _rule_error(subject)


def _rank_number(value):
    if isinstance(value, int) and not isinstance(value, bool) and value >= 0:
        return value
    number = _finite_rule_number(value, "mentor_rank_map")
    if not number.is_integer():
        _rule_error("mentor_rank_map")
    return int(number)


def mentor_breakthrough_reward_rate(
    apprentice_level,
    *,
    rank_map: Mapping,
    base_rate=0.005,
    min_rate=0.001,
    max_rate=0.01,
    legacy_rank_fallback=False,
) -> float:
    if legacy_rank_fallback:
        base_rate = _config_rate(base_rate, 0.005)
        min_rate = _config_rate(min_rate, 0.001)
        max_rate = _config_rate(max_rate, 0.01)
    else:
        base_rate = _finite_rule_number(base_rate, "base_rate")
        min_rate = _finite_rule_number(min_rate, "min_rate")
        max_rate = _finite_rule_number(max_rate, "max_rate")
    if min_rate > max_rate:
        min_rate, max_rate = max_rate, min_rate
    subject = "mentor_rank_map"
    try:
        if not isinstance(rank_map, Mapping):
            raise TypeError("mentor rank map is required")
        max_rank = rank_map["江湖好手"]
        subject = "realm"
        apprentice_rank = rank_map[apprentice_level]
        subject = "mentor_rank_map"
        if not legacy_rank_fallback:
            max_rank, apprentice_rank = _rank_number(max_rank), _rank_number(apprentice_rank)
        progress = max(max_rank - apprentice_rank, 0)
        stage = (max(progress - 1, 0) // 3) + 1
    except (KeyError, TypeError, ValueError):
        if not legacy_rank_fallback:
            _rule_error(subject)
        stage = 1
    factor = min(stage * 0.2, 2)
    return max(min_rate, min(max_rate, base_rate * factor))


def power_for(row, exp, *, level_data: Mapping, root_data: Mapping,
              fate_root_calculator=compute_fate_root_rate):
    from .direct_breakthrough_inputs import direct_breakthrough_root_rate

    return round(
        as_int_like(exp) * direct_breakthrough_root_rate(
            row, root_data, fate_root_calculator=fate_root_calculator,
        ) * level_data[row["level"]]["spend"],
        0,
    )


def cap_for(row, *, level_data: Mapping, levels, closing_exp_upper_limit):
    index = levels.index(row["level"])
    threshold = 0.001 if index == len(levels) - 1 else level_data[levels[index + 1]]["power"]
    return int(threshold) * closing_exp_upper_limit


__all__ = [
    "GAP_JUMP_SOFT_MULT", "cap_for", "mentor_breakthrough_reward_rate", "percent_exp_reward",
    "power_for", "rank_suppress_factor", "stage_next_power", "stage_power_gap",
]
