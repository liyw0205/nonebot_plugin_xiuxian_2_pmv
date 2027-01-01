"""Schemas and retention policy for stored battle reports."""

from __future__ import annotations

from dataclasses import asdict, dataclass
from typing import Any


@dataclass(frozen=True)
class ReportRetention:
    max_reports: int = 200
    max_reports_per_gameplay: int = 50
    keep_hours: float = 168.0
    max_nodes: int = 1200
    batch_limit: int = 200

    def __post_init__(self) -> None:
        for field in ("max_reports", "max_reports_per_gameplay", "keep_hours", "batch_limit"):
            value = getattr(self, field)
            if isinstance(value, bool) or not isinstance(value, (int, float)) or value < 0:
                raise ValueError(f"{field} must be non-negative number")
        if isinstance(self.max_nodes, bool) or not isinstance(self.max_nodes, int) or self.max_nodes <= 0:
            raise ValueError("max_nodes must be positive integer")


@dataclass(frozen=True)
class BattleReportResult:
    ok: bool
    action: str
    data: dict[str, Any]
    reason: str = ""
    subject: str = ""
    message: str = ""
    replayed: bool = False

    def to_dict(self) -> dict[str, Any]:
        payload = asdict(self)
        if not self.ok and not payload["reason"]:
            payload["reason"] = "battle_report_write_rejected"
            payload["subject"] = payload["subject"] or "receipt"
        return payload


__all__ = ["ReportRetention", "BattleReportResult"]
