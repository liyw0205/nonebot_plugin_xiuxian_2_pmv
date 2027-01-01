"""Read-only Web query helpers for 流派预设 (no global Flask app registration)."""

from typing import Any


def _json_view(result: Any) -> dict[str, Any]:
    """Drop transport-only reply objects so web callers can serialise plain data."""
    if not isinstance(result, dict):
        return {"ok": True, "text": str(result)}
    view = dict(result)
    view.pop("reply", None)
    return view


def list_for_user(user_id: str) -> dict[str, Any]:
    from .application import execute_build_preset
    result = execute_build_preset(str(user_id), "", "web-read")
    return _json_view(result)


__all__ = ["list_for_user"]
