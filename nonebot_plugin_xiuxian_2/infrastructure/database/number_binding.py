"""SQLite-safe numeric binding for economy / combat / score fields.

History: ``number_count`` lived only on ``xiuxian2_handle`` write helpers.
After atomic ``transaction_service`` paths, many plugins write large counters
(exp, stone, contribution, scores, combat power, …) directly and skipped that
normalization, causing:

    OverflowError: Python int too large to convert to SQLite INTEGER

Rules:
1. Bind-time safety belongs in ``db_backend._adapt_param`` (all SQL params) —
   every oversized Python int is rewritten, regardless of column name.
2. ``number_count`` is the original write-path helper, preserved and
   generalized into the shared ``bind_sqlite_param``; domain code may still
   call ``number_count`` / ``sql_num`` for clarity and for result payloads that
   re-bind values.  **Current** behavior for values beyond int64 is plain
   decimal digits — no scientific notation, no int64 clamp.  That formatting
   changed long before v1.2.7, in ``636cab6e`` (2026-07-21), which replaced
   ``"{:.2e}".format(...)`` (three significant digits — massive precision
   loss) with ``str(val_int)`` for both ``number_count`` and
   ``bind_sqlite_param``.
3. Read-path ``normalize_user_row`` / ``normalize_numeric_row`` /
   ``as_int_like`` coerce numeric TEXT back to int.  The scientific-notation
   tolerance exists for rows written **before** ``636cab6e`` — it is legacy
   compatibility, not something the current write path produces.
4. Core table schema (``user_xiuxian`` / ``user_cd`` / …) is still ensured only
   by ``XiuxianDateManage._check_data`` at plugin load — services must not
   recreate core columns; op tables may ``CREATE TABLE IF NOT EXISTS``.

Note: binding plain digits keeps the statement alive, but SQLite's
NUMERIC/INTEGER affinity still stores a value beyond int64 as REAL (double,
~15–17 significant digits). Crystal balances therefore use the TEXT shadow
column ``stone_num_exact``; binding alone is not a precision strategy. Other
money writers use ``xiuxian_int_store`` / ``bind_sqlite_param(exact=True)``:
int64 stays INTEGER, larger integers are ASCII digit BLOBs that bypass affinity.
The existing numeric readers decode these values. Ambiguous historical REAL
money is refused, never recovered by guessing; non-money legacy fields retain
their documented historical storage limitation.
"""

from __future__ import annotations

import re
from decimal import Decimal, InvalidOperation
import json
from typing import Any

try:
    from ...core import numeric as _core_numeric
except ImportError:  # source-file loading has no package context
    import importlib.util
    from pathlib import Path

    _core_numeric_path = Path(__file__).resolve().parents[2] / "core" / "numeric.py"
    _core_numeric_spec = importlib.util.spec_from_file_location(
        "_xiuxian_core_numeric", _core_numeric_path
    )
    if _core_numeric_spec is None or _core_numeric_spec.loader is None:
        raise ImportError(f"无法加载数值模块: {_core_numeric_path}")
    _core_numeric = importlib.util.module_from_spec(_core_numeric_spec)
    _core_numeric_spec.loader.exec_module(_core_numeric)

OVERFLOW_NUM_FIELDS = _core_numeric.OVERFLOW_NUM_FIELDS
as_int_like = _core_numeric.as_int_like
normalize_numeric_row = _core_numeric.normalize_numeric_row
normalize_sect_row = _core_numeric.normalize_sect_row
normalize_user_row = _core_numeric.normalize_user_row

SQLITE_MAX_INT = _core_numeric.SQLITE_MAX_INT  # 9_223_372_036_854_775_807
SQLITE_MIN_INT = _core_numeric.SQLITE_MIN_INT  # -9_223_372_036_854_775_808

# Single implementation lives in ``core.numeric`` (shared with the UoW/readonly
# SQLite boundary); this module only re-exports it for legacy call sites.
bind_sqlite_param = _core_numeric.bind_sqlite_param

_NUM_LIKE_RE = re.compile(
    r"^[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?$"
)

# backward-compatible alias
_COMBAT_NUM_FIELDS = OVERFLOW_NUM_FIELDS


def number_count(num: Any):
    """
    数据库安全处理：
    若数值超过 SQLite INTEGER 限制，返回纯数字 TEXT（避免 float/{:.2e} 丢精度）。
    否则返回 int。

    适用于修为 / 灵石 / 贡献 / 积分 / 战力等任意大整数计数器。
    读路径 as_int_like / format_plain_number 兼容历史科学计数法 TEXT。
    """
    try:
        if isinstance(num, (bytes, bytearray, memoryview)):
            num = bytes(num).decode("ascii")
        if isinstance(num, bool):
            return int(num)
        if isinstance(num, int):
            val_int = num
        elif isinstance(num, float):
            val_int = int(num)
        else:
            text = str(num).strip()
            if not text:
                raise ValueError("输入必须是数字")
            if re.fullmatch(r"[+-]?\d+", text):
                val_int = int(text)
            else:
                # scientific / decimal text
                try:
                    dec = Decimal(text)
                except (InvalidOperation, ValueError) as exc:
                    raise ValueError("输入必须是数字") from exc
                if dec == dec.to_integral_value():
                    val_int = int(dec)
                else:
                    # non-integer rates shouldn't go through number_count often
                    val_int = int(dec)
    except (TypeError, ValueError, OverflowError, InvalidOperation) as exc:
        raise ValueError("输入必须是数字") from exc

    if val_int > SQLITE_MAX_INT or val_int < SQLITE_MIN_INT:
        return str(val_int)
    return val_int


def sql_num(value: Any):
    """Alias for write-path large counters (exp/stone/score/power/…)."""
    return number_count(value)


def sql_num_nonneg(value: Any):
    out = number_count(value)
    if as_int_like(out) < 0:
        raise ValueError("numeric field must be non-negative")
    return out


# 命运道果：阶梯衰减（与历史 get_root_rate 一致）；默认无软顶。
# 「每5次降约30%、单次加成最低约0.5」；soft_cap_ratio 仅可选审计/实验。
FATE_ROOT_MIN_STEP = 0.5
FATE_ROOT_STEP_LEVELS = 5
FATE_ROOT_STEP_DECAY = 0.3


def compute_fate_root_rate(
    root_level: Any,
    eternal_rate: Any,
    fate_step: Any,
    *,
    soft_cap_ratio: Any = None,
    min_step: float = FATE_ROOT_MIN_STEP,
    step_levels: int = FATE_ROOT_STEP_LEVELS,
    step_decay: float = FATE_ROOT_STEP_DECAY,
) -> float:
    """命运道果倍率：base(永恒) + 阶梯 bonus。

    与 ``XiuxianDateManage.get_root_rate`` / Web 面板共用。
    默认无软顶（恢复无限轮回高 root_level 的旧效率）；
    soft_cap_ratio 若传入正数，则可选 min(rate, base×ratio)。
    """
    try:
        base = float(eternal_rate or 0.0)
    except (TypeError, ValueError):
        base = 0.0
    try:
        step = float(fate_step or 0.0)
    except (TypeError, ValueError):
        step = 0.0
    try:
        lv = int(root_level or 0)
    except (TypeError, ValueError):
        lv = 0
    lv = max(0, lv)

    total_bonus = 0.0
    remaining = lv
    current = step
    levels_per = max(1, int(step_levels or 5))
    floor_step = float(min_step if min_step is not None else 0.5)
    decay = float(step_decay if step_decay is not None else 0.3)

    while remaining > 0:
        n = min(remaining, levels_per)
        total_bonus += n * current
        remaining -= n
        current = round(max(floor_step, current - decay), 2)
        if current <= floor_step:
            total_bonus += remaining * floor_step
            break

    rate = base + total_bonus
    if soft_cap_ratio is not None:
        try:
            ratio = float(soft_cap_ratio)
        except (TypeError, ValueError):
            ratio = 0.0
        if ratio > 0 and base > 0:
            rate = min(rate, base * ratio)
    return float(rate)


def rank_suppress_factor(level_or_rank: Any, *, divide_by_three: bool = False) -> float:
    """双修同款境界压制：min(0.1 * rank_slot, 1)。

    - 传入境界名：用 convert_rank(level)[0]
    - 传入 int：视为已算好的 rank 值
    - divide_by_three=True：与 BOSS/历练完成轮等「rank//3」口径一致
    """
    try:
        if isinstance(level_or_rank, (int, float)) and not isinstance(level_or_rank, bool):
            rank_val = int(level_or_rank)
        else:
            from ..config.main import convert_rank

            rank_val = int(convert_rank(str(level_or_rank or ""))[0])
    except Exception:
        rank_val = 1
    if divide_by_three:
        rank_val = max(rank_val // 3, 1)
    else:
        rank_val = max(rank_val, 1)
    return float(min(0.1 * rank_val, 1.0))


def _level_power_table() -> dict:
    """境界 power 表。可被单测 patch；运行时走 jsondata.level_data()。"""
    from ..config.game_catalog import jsondata

    return jsondata.level_data()


# 百分比 gap 锚：相邻境正常；表上「一跳到顶」过大时相对上一境 gap 软顶。
# 末境无下一境：禁止 gap=full power（至高 1e29 会把 1% 奖打飞），沿用上一境有效 gap。
GAP_JUMP_SOFT_MULT = 8


def _raw_adjacent_gap(levels: dict, keys: list, index: int) -> int:
    """keys[index] → keys[index+1] 的 raw power 差；无下一境返回 0。"""
    if index < 0 or index + 1 >= len(keys):
        return 0
    cur = as_int_like(levels[keys[index]].get("power"), 0)
    nxt = as_int_like(levels[keys[index + 1]].get("power"), 0)
    return max(0, nxt - cur)


def stage_power_gap(level_name: Any) -> int:
    """当前境界 → 下一境界的 **有效** gap（供百分比锚）。

    - 正常相邻：raw gap
    - raw 相对「上一境 raw gap」超过 ``GAP_JUMP_SOFT_MULT`` 倍：软顶为 prev_raw × mult
      （永恒圆满→至高 这类表断层，避免日常按 1e29 进度发奖）
    - 已是最后一境：不用 full power；沿用上一境的 **有效** gap
    - 仅一境/未知：0
    """
    try:
        name = str(level_name or "").strip()
        if not name:
            return 0
        levels = _level_power_table()
        if not isinstance(levels, dict) or name not in levels:
            return 0
        keys = list(levels.keys())
        i = keys.index(name)
        mult = max(1, int(GAP_JUMP_SOFT_MULT))

        if i + 1 >= len(keys):
            # 末境：沿用上一境有效 gap（已含断层 soft cap）
            if i <= 0:
                return 0
            return stage_power_gap(keys[i - 1])

        raw = _raw_adjacent_gap(levels, keys, i)
        if raw <= 0:
            return 0
        if i <= 0:
            return raw
        prev_raw = _raw_adjacent_gap(levels, keys, i - 1)
        if prev_raw > 0 and raw > prev_raw * mult:
            return int(prev_raw * mult)
        return raw
    except Exception:
        return 0


def stage_next_power(level_name: Any) -> int:
    """下一境界 power；无下一境则返回当前 power。

    注意：``anchor=next_power`` 仍用表值。超大顶境百分比请优先 ``anchor=gap``
   （gap 已对断层/末境做有效进度）。
    """
    try:
        name = str(level_name or "").strip()
        if not name:
            return 0
        levels = _level_power_table()
        if not isinstance(levels, dict) or name not in levels:
            return 0
        keys = list(levels.keys())
        i = keys.index(name)
        cur = as_int_like(levels[name].get("power"), 0)
        if i + 1 >= len(keys):
            return max(0, cur)
        return max(0, as_int_like(levels[keys[i + 1]].get("power"), 0))
    except Exception:
        return 0


def percent_exp_reward(
    current_exp: Any,
    percent: float,
    level_or_rank: Any = None,
    *,
    divide_by_three: bool = False,
    apply_rank_suppress: bool = True,
    anchor: str = "current",
    once_cap: Any = None,
) -> int:
    """百分比修为奖励。返回非负 int（可超 SQLite INTEGER）。

    anchor:
      - ``current``（默认）：current_exp × % × rank_suppress（旧行为）
      - ``gap``：本境→下境 power gap × % × rank_suppress（L3 进度预算）
      - ``next_power``：下一境 power × % × rank_suppress

    once_cap: 可选单次上限（与 anchor 结果取 min）；None 表示不封顶。
    gap/next_power 需要境界名字符串；若只有 rank int 则回退 current。
    """
    try:
        rate = float(percent or 0.0)
    except (TypeError, ValueError):
        rate = 0.0
    if rate <= 0:
        return 0

    mode = str(anchor or "current").strip().lower()
    base = 0
    if mode in ("gap", "next_power") and level_or_rank is not None and not (
        isinstance(level_or_rank, (int, float)) and not isinstance(level_or_rank, bool)
    ):
        if mode == "gap":
            base = stage_power_gap(level_or_rank)
        else:
            base = stage_next_power(level_or_rank)
        # 未知境界名 fail-closed：gap/next_power 取不到基准时**不得**回退到
        # current 锚定，否则单次奖励会随累计修为一起膨胀（后期崩塌源）。
        # 只有 int/float 境界序号与 None 保留 current 锚定的历史语义。
        if base <= 0:
            return 0
    else:
        base = max(0, as_int_like(current_exp, 0))

    if base <= 0:
        return 0

    factor = 1.0
    if apply_rank_suppress and level_or_rank is not None:
        factor = rank_suppress_factor(level_or_rank, divide_by_three=divide_by_three)
    reward = int(base * rate * factor)
    if once_cap is not None:
        try:
            cap = as_int_like(once_cap, 0)
            if cap > 0:
                reward = min(reward, cap)
        except Exception:
            pass
    return max(0, reward)


def format_plain_number(value: Any) -> str:
    """Web/UI display: scientific TEXT/float/int → plain decimal digits (no e+).

    Non-numeric strings are returned unchanged. Empty/None → \"\".
    """
    if value is None:
        return ""
    if isinstance(value, (bytes, bytearray, memoryview)):
        value = bytes(value).decode("ascii")
    if isinstance(value, bool):
        return str(int(value))
    if isinstance(value, int):
        return str(value)
    text = str(value).strip()
    if not text:
        return ""
    # already plain integer digits
    if re.fullmatch(r"[+-]?\d+", text):
        return text if not text.startswith("+") else text[1:] or "0"
    if not _NUM_LIKE_RE.fullmatch(text):
        return text
    try:
        dec = Decimal(text)
    except (InvalidOperation, ValueError):
        return text
    # integer-like → no fractional part
    if dec == dec.to_integral_value():
        # format(..., 'f') avoids scientific notation for huge magnitudes
        return format(dec.to_integral_value(), "f").split(".", 1)[0]
    s = format(dec, "f")
    if "." in s:
        s = s.rstrip("0").rstrip(".")
    return s or "0"


def parse_web_number(value: Any) -> Any:
    """Parse Web form input: plain digits or scientific notation → int / number_count.

    Empty → None. Non-numeric text is returned as stripped str (for text columns).
    """
    if value is None:
        return None
    if isinstance(value, bool):
        return int(value)
    if isinstance(value, int):
        return number_count(value)
    if isinstance(value, float):
        return number_count(int(value)) if value == int(value) else value
    text = str(value).strip()
    if not text:
        return None
    if re.fullmatch(r"[+-]?\d+", text):
        return number_count(int(text))
    if _NUM_LIKE_RE.fullmatch(text):
        try:
            dec = Decimal(text)
            if dec == dec.to_integral_value():
                return number_count(int(dec))
            return float(dec)
        except (InvalidOperation, ValueError, OverflowError):
            return text
    return text


def _semantic_leaf(value: Any) -> Any:
    """Normalize a single leaf for payload/state equality (int/str num, plain digits)."""
    if value is None:
        return None
    if isinstance(value, (bytes, bytearray, memoryview)):
        value = bytes(value).decode("ascii")
    if isinstance(value, bool):
        return int(value)
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        if value == int(value):
            try:
                return int(value)
            except (OverflowError, ValueError):
                return as_int_like(value)
        return value
    text = str(value).strip()
    if not text:
        return ""
    if re.fullmatch(r"[+-]?\d+", text):
        try:
            return int(text)
        except (TypeError, ValueError, OverflowError):
            return text
    if _NUM_LIKE_RE.fullmatch(text):
        try:
            dec = Decimal(text)
            if dec == dec.to_integral_value():
                return int(dec)
            return float(dec)
        except (InvalidOperation, ValueError, OverflowError):
            return text
    return text


def semantic_normalize(value: Any) -> Any:
    """Deep-normalize JSON-like values for semantic equality (not string equality).

    - dict keys sorted via dumps later; values recurse
    - list/tuple recurse in order
    - numeric strings / ints / float-integers unify to int when safe
    - empty / \"0\" for missing mix-elixir style records handled by callers
    """
    if isinstance(value, dict):
        return {str(k): semantic_normalize(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [semantic_normalize(v) for v in value]
    return _semantic_leaf(value)


def semantic_dumps(value: Any, *, ensure_ascii: bool = True) -> str:
    """Canonical JSON string for operation payload / state snapshots."""
    return json.dumps(
        semantic_normalize(value),
        ensure_ascii=ensure_ascii,
        sort_keys=True,
        separators=(",", ":"),
        default=str,
    )


def semantic_equal(left: Any, right: Any) -> bool:
    """True if two values are equal after semantic_normalize.

    Accepts raw objects or JSON strings (auto-parsed when possible).
    """

    def _coerce(v: Any) -> Any:
        if isinstance(v, (bytes, bytearray)):
            v = v.decode("utf-8", errors="replace")
        if isinstance(v, str):
            text = v.strip()
            if not text:
                return ""
            if text[0] in "{[":
                try:
                    return json.loads(text)
                except Exception:
                    return text
            return text
        return v

    return semantic_normalize(_coerce(left)) == semantic_normalize(_coerce(right))


def operation_payload_matches(stored: Any, expected: Any) -> bool:
    """Compare operation table payload column with newly built payload.

    Prefer this over ``str(previous[0]) == payload`` to avoid false
    ``state_changed`` when key order or int/str digits differ.
    """
    return semantic_equal(stored, expected)
