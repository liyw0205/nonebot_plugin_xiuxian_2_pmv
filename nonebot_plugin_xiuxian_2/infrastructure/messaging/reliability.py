from __future__ import annotations

from dataclasses import dataclass
from typing import Literal


DeliveryErrorKind = Literal[
    "audit_rejected",
    "invalid_request",
    "rate_limited",
    "retryable",
    "unauthorized",
    "unsupported",
    "unknown",
]


def _exception_code(exc: BaseException) -> int | None:
    for name in ("code", "retcode", "status_code"):
        try:
            value = getattr(exc, name, None)
            if value is not None:
                return int(value)
        except (TypeError, ValueError):
            continue
    return None


def classify_delivery_error(exc: BaseException) -> tuple[DeliveryErrorKind, bool]:
    name = exc.__class__.__name__.lower()
    code = _exception_code(exc)
    text = str(exc).lower()
    if "ratelimit" in name or code == 429 or "rate limit" in text or "频率" in text:
        return "rate_limited", True
    if "network" in name or isinstance(exc, (ConnectionError, TimeoutError)):
        return "retryable", True
    if "unauthorized" in name or code in {401, 403}:
        return "unauthorized", False
    if "apinotavailable" in name or "not supported" in text or "不支持" in text:
        return "unsupported", False
    if code is not None and 400 <= code < 500:
        return "invalid_request", False
    return "unknown", False


@dataclass
class DeliveryError(RuntimeError):
    kind: DeliveryErrorKind
    retryable: bool
    cause: BaseException

    def __post_init__(self) -> None:
        RuntimeError.__init__(self, str(self))

    def __str__(self) -> str:
        return f"消息投递失败[{self.kind}]: {self.cause}"


__all__ = [
    "DeliveryError",
    "DeliveryErrorKind",
    "classify_delivery_error",
]
