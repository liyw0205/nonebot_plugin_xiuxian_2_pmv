"""Pure-Python command dispatch for 成长建议 (no NoneBot imports)."""

from typing import Any


def dispatch(user_id: str, raw_args: str, operation_id: str = "", scene: str = "") -> dict[str, Any]:
    from .service import advise_for_user
    result = advise_for_user(str(user_id), )
    if isinstance(result, str):
        return {"ok": True, "text": result, "message": result}
    return dict(result or {})

__all__ = ["dispatch"]
