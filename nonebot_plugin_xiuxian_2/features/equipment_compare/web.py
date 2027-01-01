"""Read-only Web query helpers for 装备属性对比 (no global Flask app registration)."""

from typing import Any


def list_for_user(user_id: str) -> dict[str, Any]:
    from .service import compare_for_user
    return dict(compare_for_user(str(user_id), ""))


__all__ = ["list_for_user"]
