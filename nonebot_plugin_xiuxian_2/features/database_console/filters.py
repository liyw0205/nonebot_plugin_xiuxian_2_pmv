from __future__ import annotations

from decimal import Decimal, InvalidOperation
from typing import Any, Callable, Mapping

from ...infrastructure.database.number_binding import parse_web_number
from ...core.numeric import OVERFLOW_NUM_FIELDS
from .schemas import EXACT_SEARCH_OPERATOR, LIKE_SEARCH_OPERATOR, MAX_RANGE_SEARCH_VALUES, RANGE_SEARCH_OPERATORS


def build_filter(
    fields: list[str], search_field: str | None, search_value: str | None,
    search_condition: str, quote: Callable[[str], str], like: Callable[[str], str],
    types: Mapping[str, str] | None = None,
) -> tuple[str, list[Any]]:
    if search_field and search_field not in fields:
        raise ValueError("搜索字段不存在")
    value = (search_value or "").strip()
    if not value:
        return "", []
    if not search_field:
        return "(" + " OR ".join(like(field) for field in fields) + ")", [f"%{value}%"] * len(fields)
    if search_condition == LIKE_SEARCH_OPERATOR:
        values = value.split()
        return "(" + " OR ".join(like(search_field) for _ in values) + ")", [f"%{part}%" for part in values]
    if search_condition == EXACT_SEARCH_OPERATOR:
        if search_field in OVERFLOW_NUM_FIELDS:
            parsed = parse_web_number(value)
            if isinstance(parsed, int) or isinstance(parsed, str) and parsed.lstrip("+-").isdigit():
                return f"xiuxian_int_cmp({quote(search_field)}, %s) = 0", [parsed]
        return f"{quote(search_field)} = %s", [value]
    if search_condition not in RANGE_SEARCH_OPERATORS:
        raise ValueError("无效的搜索条件")
    parts = value.split()
    if len(parts) > MAX_RANGE_SEARCH_VALUES:
        raise ValueError("搜索值过多")
    try:
        number = Decimal(parts[0])
        if not number.is_finite():
            raise InvalidOperation
    except (InvalidOperation, ValueError):
        raise ValueError("搜索值必须是数值") from None
    parsed = parse_web_number(parts[0])
    # SQLite affinity cannot order historical scientific TEXT or exact integer BLOBs.
    kind = (types or {}).get(search_field, "").upper()
    integer_column = "INT" in kind or search_field in OVERFLOW_NUM_FIELDS or not kind
    if number == number.to_integral_value() and integer_column:
        condition = f"xiuxian_int_cmp({quote(search_field)}, %s) {search_condition} 0"
    else:
        condition = f"CAST({quote(search_field)} AS REAL) {search_condition} %s"
    params: list[Any] = [parsed]
    if len(parts) == 2:
        condition += " AND (" + " OR ".join(like(field) for field in fields) + ")"
        params.extend([f"%{parts[1]}%"] * len(fields))
    return condition, params
