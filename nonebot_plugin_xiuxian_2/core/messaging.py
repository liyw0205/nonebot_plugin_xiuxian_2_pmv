from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Literal

from .result import DeliveryResult


DeliveryScene = Literal["group", "private", "channel_group", "channel_private"]
DeliveryStatus = Literal["sent", "pending_audit"]


@dataclass(frozen=True)
class SendRequest:
    """Transport-neutral delivery intent; adapters interpret the opaque payload."""

    scene: DeliveryScene
    target_id: str
    message: Any
    reference_id: str | None = None
    source_message_id: str | None = None
    revoke_after: int | float = 0
    audit_timeout: float = 0
    record_message: Any | None = None


@dataclass(frozen=True)
class SendResult:
    """Transport response IDs plus the opaque response kept for legacy callers."""

    message_id: str | None
    reference_id: str | None
    raw: Any
    status: DeliveryStatus = "sent"
    audit_id: str | None = None


class DeliveryOutcome(DeliveryResult):
    """Compatibility constructor for callers that still produce a boolean result."""

    __slots__ = ()

    def __init__(
        self,
        ok: bool,
        message_id: str | None = None,
        error_code: str | None = None,
        elapsed_ms: int = 0,
        request_id: str = "",
        operation_id: str = "",
        job_id: str = "",
        user_scope: str = "",
    ) -> None:
        super().__init__(
            status="sent" if ok else "failed",
            message_id=message_id,
            error_code=error_code,
            elapsed_ms=elapsed_ms,
            request_id=request_id,
            operation_id=operation_id,
            job_id=job_id,
            user_scope=user_scope,
        )


__all__ = ["DeliveryOutcome", "DeliveryScene", "DeliveryStatus", "SendRequest", "SendResult"]
