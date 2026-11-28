from __future__ import annotations


def listing_fee(total_price: int) -> int:
    if total_price <= 5_000_000:
        rate = 10
    elif total_price <= 10_000_000:
        rate = 15
    elif total_price <= 20_000_000:
        rate = 20
    else:
        rate = 30
    return total_price * rate // 100


def listing_id(raw_id: str) -> str:
    try:
        numeric_id = int(str(raw_id), 16)
    except ValueError as exc:
        raise ValueError("ID generator must return a hexadecimal identifier") from exc
    return str(numeric_id % 9_000_000_000_000 + 1_000_000_000_000)
