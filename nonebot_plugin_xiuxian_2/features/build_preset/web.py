"""Read-only Web query helpers for 流派预设 (no global Flask app registration)."""

from typing import Any


def list_for_user(user_id: str) -> dict[str, Any]:
    from .application import execute_build_preset
    result = execute_build_preset(str(user_id), "", "web-read")
    return dict(result) if isinstance(result, dict) else {"ok": True, "text": str(result)}


__all__ = ["list_for_user"]
