"""Shared assertions for parameter probe reports (scenario completion, not quotas)."""
from __future__ import annotations

from typing import Any


def parameter_suite_passed(payload: dict[str, Any], message: str | None = None) -> bool:
    """True when every reported scenario executed, dispatched commands, and passed.

    Does not hardcode outcome counts (success/rejection/recovery quotas) or compare
    against the aggregate summary count, so per-group reports from a multi-group
    probe run work identically to single-group reports.
    """
    results = payload.get("results")
    if not isinstance(results, list) or not results:
        return False
    return all(
        isinstance(row, dict) and row.get("status") == "pass" and bool(row.get("calls"))
        for row in results
    )
