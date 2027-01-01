"""Read-only Web query helpers for 装备属性对比 (no global Flask app registration)."""

from typing import Any


def _json_view(result: Any) -> dict[str, Any]:
    """Drop transport-only reply objects so web callers can serialise plain data."""
    if not isinstance(result, dict):
        return {"ok": True, "text": str(result)}
    view = dict(result)
    view.pop("reply", None)
    return view


def list_for_user(user_id: str) -> dict[str, Any]:
    from .service import compare_for_user
    return _json_view(compare_for_user(str(user_id), ""))


__all__ = ["list_for_user"]
