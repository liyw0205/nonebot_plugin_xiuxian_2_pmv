"""Read-only Web query helpers for 宗门远征 (no global Flask app registration)."""

from typing import Any


def list_for_user(user_id: str) -> dict[str, Any]:
    from .service import execute_sect_expedition
    result = execute_sect_expedition(str(user_id), "状态", "web-status")
    return dict(result) if isinstance(result, dict) else {"ok": True, "text": str(result)}


__all__ = ["list_for_user"]
