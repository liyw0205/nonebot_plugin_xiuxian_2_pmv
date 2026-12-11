from __future__ import annotations

from time import monotonic
from typing import Any, Awaitable, Callable

from ...core.result import DeliveryResult, ReplyPlan
from ..observability import current_context


class DeliveryOutcome(DeliveryResult):
    """Compatibility constructor for the former boolean delivery result."""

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


class MessageGatewayAdapter:
    """Transport-neutral facade around the existing delivery implementation."""

    def __init__(
        self,
        sender: Callable[[Any, ReplyPlan], Any | Awaitable[Any]] | None = None,
        *,
        propagate_errors: bool = False,
    ) -> None:
        self.sender = sender
        self.propagate_errors = bool(propagate_errors)

    async def send(self, context: Any, reply: ReplyPlan) -> DeliveryResult:
        trace = current_context()
        trace.update(
            {
                key: str(getattr(context, key, "") or value)
                for key, value in trace.items()
            }
        )
        if self.sender is None:
            return DeliveryResult(
                status="failed",
                error_code="gateway_unavailable",
                **trace,
            )
        started = monotonic()
        try:
            result = self.sender(context, reply)
            if hasattr(result, "__await__"):
                result = await result
            status = getattr(result, "status", None)
            if status not in {"sent", "pending_audit", "rejected", "failed"}:
                status = "failed" if getattr(result, "ok", True) is False else "sent"
            reason = getattr(result, "reason", None)
            if status == "rejected" and not str(reason or "").strip():
                status = "failed"
            message_id = getattr(result, "message_id", None)
            if message_id is None and result is not None and not hasattr(result, "status"):
                message_id = str(result)
            return DeliveryResult(
                status=status,
                message_id=str(message_id) if message_id not in (None, "") else None,
                reference_id=_optional_text(getattr(result, "reference_id", None)),
                audit_id=_optional_text(getattr(result, "audit_id", None)),
                reason=_optional_text(reason),
                subject=_optional_text(getattr(result, "subject", None)),
                error_code=_optional_text(getattr(result, "error_code", None)),
                elapsed_ms=int((monotonic() - started) * 1000),
                **trace,
            )
        except Exception as exc:
            if self.propagate_errors:
                raise
            kind = str(getattr(exc, "kind", "") or "")
            if kind == "audit_rejected":
                return DeliveryResult(
                    status="rejected",
                    reason="message failed content audit",
                    subject="message",
                    error_code=kind,
                    elapsed_ms=int((monotonic() - started) * 1000),
                    **trace,
                )
            return DeliveryResult(
                status="failed",
                error_code=kind or type(exc).__name__,
                elapsed_ms=int((monotonic() - started) * 1000),
                **trace,
            )


def _optional_text(value: Any) -> str | None:
    text = str(value or "").strip()
    return text or None


__all__ = ["DeliveryOutcome", "MessageGatewayAdapter"]
