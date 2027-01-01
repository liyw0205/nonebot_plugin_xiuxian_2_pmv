"""Maintenance helper for pruning expired or excess battle reports.

No background task or scheduler job is registered from this module. Reports are
normally pruned synchronously on write; operators may also call
``prune_old_reports`` manually for an extra sweep.
"""

from __future__ import annotations

import inspect
from typing import Any


def _deleted_from(result: Any) -> int:
    if result is None:
        return 0
    data = getattr(result, "data", None)
    if isinstance(data, dict):
        value = data.get("deleted")
        if value is not None:
            return int(value)
    if isinstance(result, dict):
        if result.get("ok") is False:
            return 0
        if result.get("data") and isinstance(result["data"], dict):
            return int(result["data"].get("deleted") or 0)
        if result.get("deleted") is not None:
            return int(result["deleted"])
    if isinstance(result, int) and not isinstance(result, bool):
        return result
    return 0


def prune_old_reports(application: Any, now: int | float | None = None) -> int:
    """Prune expired / over-limit reports via ``application.prune(now=now)``.

    Returns the number of deleted report rows. Does not start any background
    worker; callers are responsible for invoking it synchronously.
    """
    method = getattr(application, "prune", None)
    if not callable(method):
        method = getattr(getattr(application, "repository", None), "prune", None)
    if not callable(method):
        return 0
    try:
        signature = inspect.signature(method)
        kwargs: dict[str, Any] = {}
        if "now" in signature.parameters or any(p.kind == inspect.Parameter.VAR_KEYWORD for p in signature.parameters.values()):
            if now is not None:
                kwargs["now"] = now
        result = method(**kwargs)
    except TypeError:
        result = method()
    if inspect.isawaitable(result):
        raise RuntimeError("prune_old_reports expects a synchronous prune method")
    return _deleted_from(result)


__all__ = ["prune_old_reports"]
