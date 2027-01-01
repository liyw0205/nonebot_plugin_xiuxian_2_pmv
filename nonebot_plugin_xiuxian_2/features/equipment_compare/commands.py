"""Pure-Python command dispatch for 装备属性对比 (no NoneBot imports)."""

from typing import Any


def dispatch(user_id: str, raw_args: str, operation_id: str = "", scene: str = "") -> dict[str, Any]:
    from .service import compare_for_user
    result = compare_for_user(str(user_id), str(raw_args or ""))
    if isinstance(result, str):
        return {"ok": True, "text": result, "message": result}
    return dict(result or {})

__all__ = ["dispatch"]
