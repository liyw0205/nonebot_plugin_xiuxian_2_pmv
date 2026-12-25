from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Literal

from .result import DeliveryResult


DeliveryScene = Literal["group", "private", "channel_group", "channel_private"]
DeliveryStatus = Literal["sent", "pending_audit"]


@dataclass(frozen=True)
class TextReply:
    """Text and command actions; the host owns link and keyboard rendering."""

    lines: tuple[str, ...]
    links: tuple[tuple[str, str], ...] = ()
    buttons: tuple[tuple[str, str], ...] = ()
    reason: str = ""
    subject: str = ""
    button_fallbacks: tuple[str, ...] = ()
    link_fallbacks: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        object.__setattr__(self, "lines", tuple(self.lines))
        object.__setattr__(self, "links", tuple(tuple(link) for link in self.links))
        object.__setattr__(self, "buttons", tuple(tuple(button) for button in self.buttons))
        object.__setattr__(self, "button_fallbacks", tuple(self.button_fallbacks))
        object.__setattr__(self, "link_fallbacks", tuple(self.link_fallbacks))
        if self.button_fallbacks and len(self.button_fallbacks) != len(self.buttons):
            raise ValueError("button fallbacks must match the button count")
        if self.link_fallbacks and len(self.link_fallbacks) != len(self.links):
            raise ValueError("link fallbacks must match the link count")

    @property
    def plain(self) -> str:
        def _plain_seg(seg):
            return f"{seg[0]}（{seg[1]}）" if isinstance(seg, tuple) and len(seg) == 2 else str(seg)

        lines = [
            "".join(_plain_seg(seg) for seg in item) if isinstance(item, list) else _plain_seg(item)
            for item in self.lines
        ]
        lines.extend(self.link_fallbacks or tuple(f"{label}：{command}" for label, command in self.links))
        if self.buttons:
            actions = self.button_fallbacks or tuple(command for _, command in self.buttons)
            lines.append("操作：" + "；".join(actions))
        return "\n".join(lines)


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


__all__ = ["DeliveryOutcome", "DeliveryScene", "DeliveryStatus", "SendRequest", "SendResult", "TextReply"]
