from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Generic, Literal, Mapping, Protocol, TypeVar


T = TypeVar("T")

INTENT_PLAIN = "plain"
INTENT_MARKDOWN = "markdown"


class _Clock(Protocol):
    def now(self) -> Any: ...


def utc_now(clock: _Clock | None = None) -> str:
    """Format an injected clock value for an operation result.

    Core result objects do not own a wall clock.  Callers that need a
    timestamp pass their RuntimeContext clock; persistence adapters fill a
    timestamp at commit time when a legacy caller omitted one.
    """
    if clock is None:
        return ""
    return clock.now().isoformat()


@dataclass(frozen=True)
class ReplyPlan:
    """A transport-neutral response returned by an application use case.

    ``intent`` declares how the content wants to be rendered, not how the
    transport happens to be able to render it.  ``plain`` (the default) keeps
    every existing caller byte-identical; ``markdown`` asks the adapter to use
    its Markdown-capable delivery when the Bot supports it, and to fall back to
    the same text otherwise.  Media/segment content keeps going out untouched.
    """

    content: Any
    reference: bool = True
    revoke_after: float | None = None
    audit_timeout: float = 0
    intent: str = INTENT_PLAIN
    buttons: tuple[tuple[str, str], ...] = ()


@dataclass(frozen=True)
class DeliveryResult:
    """Transport-neutral result of a message delivery attempt."""

    status: Literal["sent", "pending_audit", "rejected", "failed"]
    message_id: str | None = None
    reference_id: str | None = None
    audit_id: str | None = None
    reason: str | None = None
    subject: str | None = None
    error_code: str | None = None
    elapsed_ms: int = 0
    request_id: str = ""
    operation_id: str = ""
    job_id: str = ""
    user_scope: str = ""
    diagnostic_id: str | None = None

    def __post_init__(self) -> None:
        if self.status not in {"sent", "pending_audit", "rejected", "failed"}:
            raise ValueError(f"unsupported delivery status: {self.status}")
        if self.status == "rejected" and not str(self.reason or "").strip():
            raise ValueError("rejected delivery results require a reason")
        object.__setattr__(self, "elapsed_ms", max(0, int(self.elapsed_ms)))

    @property
    def ok(self) -> bool:
        return self.status == "sent"

    def to_dict(self) -> dict[str, Any]:
        return {
            "status": self.status,
            "ok": self.ok,
            "message_id": self.message_id,
            "reference_id": self.reference_id,
            "audit_id": self.audit_id,
            "reason": self.reason,
            "subject": self.subject,
            "error_code": self.error_code,
            "elapsed_ms": self.elapsed_ms,
            "request_id": self.request_id,
            "operation_id": self.operation_id,
            "job_id": self.job_id,
            "user_scope": self.user_scope,
            "diagnostic_id": self.diagnostic_id,
        }


def is_markdown_intent(intent: Any) -> bool:
    return str(intent or "").strip().casefold() == INTENT_MARKDOWN


@dataclass(frozen=True)
class OperationOutcome(Generic[T]):
    """Serializable result for an idempotent business operation."""

    status: str
    operation_id: str
    action: str
    data: T | None = None
    code: str | None = None
    message: str = ""
    before: Mapping[str, Any] = field(default_factory=dict)
    after: Mapping[str, Any] = field(default_factory=dict)
    consumed: Mapping[str, Any] = field(default_factory=dict)
    granted: Mapping[str, Any] = field(default_factory=dict)
    audit_category: str = ""
    occurred_at: str = ""
    replayed: bool = False

    @property
    def ok(self) -> bool:
        return self.status in {"applied", "replayed"}

    @classmethod
    def applied(
        cls,
        operation_id: str,
        action: str,
        data: T | None = None,
        **kwargs: Any,
    ) -> "OperationOutcome[T]":
        clock = kwargs.pop("clock", None)
        kwargs.setdefault("occurred_at", utc_now(clock))
        return cls("applied", operation_id, action, data=data, **kwargs)

    @classmethod
    def rejected(
        cls,
        operation_id: str,
        action: str,
        message: str,
        *,
        code: str = "rejected",
        **kwargs: Any,
    ) -> "OperationOutcome[T]":
        clock = kwargs.pop("clock", None)
        kwargs.setdefault("occurred_at", utc_now(clock))
        return cls(
            "rejected", operation_id, action, code=code, message=message, **kwargs
        )

    @classmethod
    def failed(
        cls,
        operation_id: str,
        action: str,
        message: str,
        *,
        code: str = "internal_error",
        **kwargs: Any,
    ) -> "OperationOutcome[T]":
        clock = kwargs.pop("clock", None)
        kwargs.setdefault("occurred_at", utc_now(clock))
        return cls(
            "failed", operation_id, action, code=code, message=message, **kwargs
        )

    def replay(self) -> "OperationOutcome[T]":
        return OperationOutcome(
            # Replaying a rejected request must remain rejected; otherwise a
            # second call could turn a business refusal into a successful API
            # response merely because it used the same idempotency key.
            status="replayed" if self.status == "applied" else self.status,
            operation_id=self.operation_id,
            action=self.action,
            data=self.data,
            code=self.code,
            message=self.message,
            before=self.before,
            after=self.after,
            consumed=self.consumed,
            granted=self.granted,
            audit_category=self.audit_category,
            occurred_at=self.occurred_at,
            replayed=True,
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "status": self.status,
            "ok": self.ok,
            "operation_id": self.operation_id,
            "action": self.action,
            "data": self.data,
            "code": self.code,
            "message": self.message,
            "before": dict(self.before),
            "after": dict(self.after),
            "consumed": dict(self.consumed),
            "granted": dict(self.granted),
            "audit_category": self.audit_category,
            "occurred_at": self.occurred_at,
            "replayed": self.replayed,
        }


__all__ = [
    "DeliveryResult",
    "INTENT_MARKDOWN",
    "INTENT_PLAIN",
    "OperationOutcome",
    "ReplyPlan",
    "is_markdown_intent",
    "utc_now",
]
