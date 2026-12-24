from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Mapping

from ...core.errors import DomainError


@dataclass(frozen=True)
class SkinOperationResult:
    """Stable outcome shared by skin commands, tests and audit callers."""

    status: str
    skin_id: int | None = None
    skin_name: str = ""
    category: str = ""
    reason: str = ""
    data: Mapping[str, Any] = field(default_factory=dict)

    @property
    def succeeded(self) -> bool:
        return self.status in {
            "applied",
            "duplicate",
            "already_owned",
            "already_equipped",
            "already_default",
        }

    def to_dict(self) -> dict[str, Any]:
        return {
            "status": self.status,
            "skin_id": self.skin_id,
            "skin_name": self.skin_name,
            "category": self.category,
            "reason": self.reason,
            **dict(self.data),
        }

    def to_record(self) -> dict[str, Any]:
        """Persist the complete result, not a projection of today's state."""
        return {
            "status": self.status,
            "skin_id": self.skin_id,
            "skin_name": self.skin_name,
            "category": self.category,
            "reason": self.reason,
            "data": dict(self.data),
        }

    @classmethod
    def from_record(cls, record: Mapping[str, Any], *, replayed: bool = False) -> SkinOperationResult:
        data = dict(record.get("data") or {})
        if "categories" in data:
            data["categories"] = tuple(data["categories"])
        if replayed:
            data["replayed"] = True
        return cls(
            status=record["status"], skin_id=record.get("skin_id"),
            skin_name=record.get("skin_name", ""), category=record.get("category", ""),
            reason=record.get("reason", ""), data=data,
        )


def reject(reason: str, subject: str) -> None:
    """Known write rejection must escape the UOW so all changes roll back."""
    raise DomainError("skin_operation_rejected", "皮肤操作被拒绝", {
        "reason": reason, "subject": str(subject),
    })


__all__ = ["SkinOperationResult", "reject"]
