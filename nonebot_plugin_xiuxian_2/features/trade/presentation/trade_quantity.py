"""交易指令与帮助共用的件数规则，不用于灵石金额。"""

from ....core.quantity import parse_quantity

MAX_QUANTITY = 999  # 仙肆单次交易，快速购买按整单计算
AUTO_LIST_MAX_QUANTITY = 10  # 自动上架每种物品
GUISHI_MAX_QUANTITY = 10  # 鬼市每笔求购或摆摊


def trade_quantity(raw: str, maximum: int = MAX_QUANTITY) -> int:
    quantity = parse_quantity(raw, maximum)
    if quantity is None:
        raise ValueError("invalid trade quantity")
    return quantity
