from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Literal

DeliveryScene = Literal["group", "private", "channel_group", "channel_private"]
DeliveryStatus = Literal["sent", "pending_audit"]


@dataclass(frozen=True)
class SendResult:
    message_id: str | None
    reference_id: str | None
    raw: Any
    status: DeliveryStatus = "sent"
    audit_id: str | None = None


@dataclass(frozen=True)
class SendRequest:
    scene: DeliveryScene
    target_id: str
    message: Any
    reference_id: str | None = None
    source_message_id: str | None = None
    revoke_after: int | float = 0
    audit_timeout: float = 0
    record_message: Any | None = None


__all__ = ["DeliveryScene", "DeliveryStatus", "SendRequest", "SendResult"]
