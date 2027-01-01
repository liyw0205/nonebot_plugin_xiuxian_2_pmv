"""Pure-Python command dispatch for 宗门远征 (no NoneBot imports)."""

from typing import Any


def dispatch(user_id: str, raw_args: str, operation_id: str = "", scene: str = "") -> dict[str, Any]:
    from .service import execute_sect_expedition
    kwargs = {"scene": scene} if "sect_expedition" == "sect_expedition" else {}
    result = execute_sect_expedition(str(user_id), str(raw_args or ""), str(operation_id or "manual"), **kwargs)
    if isinstance(result, str):
        return {"ok": True, "text": result, "message": result}
    return dict(result or {})

__all__ = ["dispatch"]
