"""Read-only query helpers for the battle report HTTP API.

This module deliberately does not register Flask routes on a global app; the
web adapter (``adapters/web``) calls the pure helpers below with its own
authenticated viewer context and declared ``RouteSpec`` permissions.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from .commands import _resolve_method, _safe_call, gameplay_filter
from .presentation.battle_report_messages import extract_nodes


def blueprint(application: Any, *, permission, settings=None):
    from ...adapters.web.blueprints.battle_report import create_blueprint

    return create_blueprint(application=application, settings=settings, permission=permission)


def _json_safe(value: Any) -> Any:
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    if isinstance(value, Mapping):
        return {str(k): _json_safe(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json_safe(item) for item in value]
    if hasattr(value, "to_dict") and callable(value.to_dict):
        return _json_safe(value.to_dict())
    if hasattr(value, "__dict__"):
        return {k: _json_safe(v) for k, v in vars(value).items() if not k.startswith("_")}
    return str(value)


def pagination(page: Any, page_size: Any) -> tuple[int, int]:
    if not all(str(n).isdecimal() and len(str(n)) <= 9 and int(n) > 0 for n in (page, page_size)):
        raise ValueError("page 与 page_size 必须为正整数")
    return int(page), min(50, int(page_size))


def recent_page(rows, page: int, page_size: int) -> dict[str, Any]:
    items = rows[:page_size]
    return {
        "reports": items, "count": len(items), "page": page, "page_size": page_size,
        "has_more": len(rows) > page_size,
    }


async def query_recent_reports(
    application: Any,
    viewer_id: str | int,
    *,
    gameplay: str | None = None,
    limit: int = 10,
    page: int = 1,
    before: int | None = None,
    is_admin: bool = False,
) -> dict[str, Any]:
    """Read recent battle reports visible to ``viewer_id`` as a response dict.

    Returns ``{"ok": True, "reports": [...], "count": n, ...}`` on success, or
    ``{"ok": False, "reason": ..., "subject": ..., "message": ...}`` on rejection.
    """
    method = _resolve_method(application, ("list_reports", "list_recent", "recent_reports"))
    try:
        page, limit = pagination(page, limit)
    except ValueError as exc:
        return {"ok": False, "reason": "battle_report_limit_invalid", "subject": "page", "message": str(exc)}
    gameplay_key = gameplay_filter((gameplay or "").strip())
    if gameplay_key is None:
        return {"ok": False, "reason": "battle_report_gameplay_invalid", "subject": gameplay}
    if method is None:
        return {"ok": False, "reason": "battle_report_list_unavailable", "subject": "", "reports": [], "count": 0}
    uid = str(viewer_id)
    values = {
        "viewer_user_id": uid,
        "user_id": uid,
        "gameplay": gameplay_key,
        "limit": limit + 1,
        "offset": (page - 1) * limit,
        "before": before,
        "is_admin": bool(is_admin),
        "admin": bool(is_admin),
    }
    data, rejection = await _safe_call(method, values, (uid,))
    if rejection is not None:
        reason, subject, message, _ = rejection
        return {"ok": False, "reason": reason, "subject": subject, "message": message}
    if data is None:
        reports: list[Any] = []
        meta: dict[str, Any] = {}
    elif isinstance(data, Mapping):
        meta = dict(data)
        reports = list(data.get("reports") or data.get("items") or [])
    else:
        meta = {}
        reports = list(data)
    meta.pop("items", None)
    return _json_safe({**meta, **recent_page(reports, page, limit), "ok": True})


async def query_report_detail(
    application: Any,
    viewer_id: str | int,
    report_id: Any,
    *,
    round_no: int | None = None,
    page: int = 1,
    page_size: int = 8,
    is_admin: bool = False,
) -> dict[str, Any]:
    """Read a persisted battle report replay page without re-running battle."""
    method = _resolve_method(application, ("read", "get_report", "get_detail", "get_replay"))
    if method is None:
        return {"ok": False, "reason": "battle_report_detail_unavailable", "subject": str(report_id)}
    uid = str(viewer_id)
    normalized_id: Any = str(report_id).strip()
    try:
        page, page_size = pagination(page, page_size)
    except ValueError as exc:
        return {"ok": False, "reason": "battle_report_limit_invalid", "subject": "page", "message": str(exc)}
    values = {
        "viewer_user_id": uid,
        "user_id": uid,
        "report_id": normalized_id,
        "round_no": round_no,
        "page": page,
        "page_size": page_size,
        "is_admin": bool(is_admin),
        "admin": bool(is_admin),
    }
    data, rejection = await _safe_call(method, values, (uid, normalized_id))
    if rejection is not None:
        reason, subject, message, extra = rejection
        result: dict[str, Any] = {"ok": False, "reason": reason, "subject": subject, "message": message}
        if isinstance(extra, Mapping):
            result["details"] = _json_safe(extra)
        return result
    if data is None:
        return {"ok": False, "reason": "missing", "subject": str(report_id)}
    result = _json_safe(dict(data) if isinstance(data, Mapping) else extract_nodes(data)[1])
    result["ok"] = True
    return result


async def query_report_statistics(
    application: Any,
    viewer_id: str | int,
    report_id: Any,
    *,
    is_admin: bool = False,
) -> dict[str, Any]:
    """Read structured statistics for a stored battle report."""
    method = _resolve_method(application, ("stats", "get_statistics", "statistics", "get_stats"))
    if method is None:
        return {"ok": False, "reason": "battle_report_stats_unavailable", "subject": str(report_id)}
    uid = str(viewer_id)
    normalized_id: Any = str(report_id).strip()
    values = {
        "viewer_user_id": uid,
        "user_id": uid,
        "report_id": normalized_id,
        "is_admin": bool(is_admin),
        "admin": bool(is_admin),
    }
    data, rejection = await _safe_call(method, values, (uid, normalized_id))
    if rejection is not None:
        reason, subject, message, _ = rejection
        return {"ok": False, "reason": reason, "subject": subject, "message": message}
    if data is None:
        return {"ok": False, "reason": "missing", "subject": str(report_id)}
    result = _json_safe(dict(data) if isinstance(data, Mapping) else {"statistics": data})
    result["ok"] = True
    return result


__all__ = [
    "blueprint",
    "query_recent_reports",
    "query_report_detail",
    "query_report_statistics",
]
