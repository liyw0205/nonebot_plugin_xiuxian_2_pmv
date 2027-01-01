"""Pure-Python command dispatch for 流派预设 (no NoneBot imports)."""

from typing import Any


def dispatch(user_id: str, raw_args: str, operation_id: str = "", scene: str = "") -> dict[str, Any]:
    from .application import execute_build_preset
    kwargs = {"scene": scene} if "build_preset" == "sect_expedition" else {}
    result = execute_build_preset(str(user_id), str(raw_args or ""), str(operation_id or "manual"), **kwargs)
    if isinstance(result, str):
        return {"ok": True, "text": result, "message": result}
    return dict(result or {})

__all__ = ["dispatch"]
