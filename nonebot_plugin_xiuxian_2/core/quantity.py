"""指令中的件数和次数；不用于灵石金额、单价或数据库历史字段。"""


def parse_quantity(raw: str, maximum: int, *, minimum: int = 1) -> int | None:
    """仅接受完整的十进制数量，先检查位数，再转换；越界不代为下单。"""
    if not isinstance(raw, str) or maximum < minimum or minimum < 0:
        return None
    digits = raw.lstrip("0")
    if not digits or len(digits) > len(str(maximum)) or not digits.isascii() or not digits.isdecimal():
        return None
    value = int(digits)
    return value if minimum <= value <= maximum else None
