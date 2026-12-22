from __future__ import annotations

import inspect
import re
from typing import Any
from urllib.parse import parse_qs

from ...infrastructure.config.runtime_settings import settings
from ...infrastructure.messaging.delivery import configure_delivery_transport
from ...core.ports.contracts import MessageTransport
from .delivery_errors import classify_nonebot_delivery_error, is_msg_seq_conflict
from .delivery_sequence import MessageSequenceStrategy
from .event_bridge import (
    MessageSegment,
    get_chat_scene,
    get_group_id,
    get_message_reference_id,
    get_user_id,
)
from .message_actions import delete_message_compat
from .message_records import (
    extract_result_message_id,
    extract_result_reference_id,
    record_send_message,
)
from .message_sender import is_qq_bot, send_group_message, send_private_message
from .qq.capabilities import QQCapabilityRegistry


_INLINE_COMMAND_LINK_RE = re.compile(
    r"\[([^\]\r\n]+)\]\(mqqapi://aio/inlinecmd\?([^\)\r\n]+)\)"
)


def _command_target(command: Any) -> str:
    return str(command or "").strip()


def _deduplicate_message_actions(
    markdown: str,
    rows: list[list[tuple[str, str]]],
) -> tuple[str, list[list[tuple[str, str]]]]:
    """Keep each command target once, preferring contextual Markdown links."""
    seen: set[str] = set()
    lines: list[str] = []
    for line in str(markdown or " ").split("\r"):
        def keep_first(match: re.Match[str]) -> str:
            command = parse_qs(match.group(2), keep_blank_values=True).get("command", [""])[0]
            target = _command_target(command)
            if not target:
                return match.group(0)
            if target in seen:
                return match.group(1)
            seen.add(target)
            return match.group(0)

        lines.append(_INLINE_COMMAND_LINK_RE.sub(keep_first, line))

    unique_rows: list[list[tuple[str, str]]] = []
    for row in rows:
        unique_row = []
        for label, command in row:
            target = _command_target(command)
            if target and target in seen:
                continue
            if target:
                seen.add(target)
            unique_row.append((label, command))
        if unique_row:
            unique_rows.append(unique_row)

    return "\r".join(lines).strip("\r") or " ", unique_rows


class NoneBotMessageTransport:
    def __init__(self, capabilities: QQCapabilityRegistry) -> None:
        self.capabilities = capabilities
        self._sequences = MessageSequenceStrategy()

    def get_chat_scene(self, event: Any) -> str:
        return get_chat_scene(event)

    def get_group_id(self, event: Any) -> Any:
        return get_group_id(event)

    def get_message_reference_id(self, source: Any) -> str | None:
        return get_message_reference_id(source)

    def get_source_message_id(self, event: Any) -> str:
        return str(getattr(event, "message_id", "") or getattr(event, "id", "") or "")

    def get_event_id(self, event: Any) -> str | None:
        value = getattr(event, "event_id", None)
        return str(value) if value else None

    def get_guild_id(self, event: Any) -> Any:
        return getattr(event, "guild_id", None)

    def get_user_id(self, event: Any) -> Any:
        return get_user_id(event)

    def is_qq_bot(self, bot: Any) -> bool:
        return is_qq_bot(bot)

    def supports(self, bot: Any, capability: str) -> bool:
        capability = str(capability)
        if capability == "message_sequence":
            return is_qq_bot(bot)
        if capability not in {"markdown", "keyboard"} or not is_qq_bot(bot):
            return False
        return bool(getattr(self.capabilities.get(bot), capability, False))

    def next_message_sequence(self, bot: Any, scene: str, target_id: str) -> int:
        return self._sequences.next(str(getattr(bot, "self_id", "")), scene, target_id)

    def is_sequence_conflict(self, exc: BaseException) -> bool:
        return is_msg_seq_conflict(exc)

    def classify_error(self, exc: BaseException):
        return classify_nonebot_delivery_error(exc)

    async def send_group_message(
        self, bot: Any, *, group_id: Any, message: Any, **kwargs: Any
    ) -> Any:
        return await send_group_message(
            bot, group_id=group_id, message=message, **kwargs
        )

    async def send_private_message(
        self, bot: Any, *, user_id: Any, message: Any, **kwargs: Any
    ) -> Any:
        return await send_private_message(
            bot, user_id=user_id, message=message, **kwargs
        )

    async def send_channel_message(
        self, bot: Any, *, channel_id: Any, message: Any, **kwargs: Any
    ) -> Any:
        return await bot.send_to_channel(channel_id=channel_id, message=message, **kwargs)

    async def send_channel_private_message(
        self, bot: Any, *, guild_id: Any, message: Any, **kwargs: Any
    ) -> Any:
        return await bot.send_to_dms(guild_id=guild_id, message=message, **kwargs)

    async def send_event_message(
        self, bot: Any, *, event: Any, message: Any, **kwargs: Any
    ) -> Any:
        return await bot.send(event=event, message=message, **kwargs)

    def extract_result_message_id(self, result: Any) -> str:
        return extract_result_message_id(result)

    def extract_result_reference_id(self, result: Any) -> str:
        return extract_result_reference_id(result)

    def record_send_message(self, bot: Any, **kwargs: Any) -> Any:
        return record_send_message(bot, **kwargs)

    def prepare_markdown(
        self, markdown: str, rows: list[list[tuple[str, str]]]
    ) -> tuple[str, list[list[tuple[str, str]]]]:
        return _deduplicate_message_actions(markdown, rows)

    def build_markdown(self, bot: Any, markdown: str, button_id: str) -> Any:
        return MessageSegment.markdown(bot, markdown, button_id)

    def build_markdown_keyboard(
        self, bot: Any, markdown: str, rows: list[list[tuple[str, str]]]
    ) -> Any:
        return MessageSegment.markdown_keyboard(bot, markdown, rows)

    def build_media_segment(self, bot: Any, media: Any) -> Any:
        builder = getattr(MessageSegment, media.media_type)
        try:
            if "filename" in inspect.signature(builder).parameters:
                return builder(bot, media.content, filename=media.filename)
        except (TypeError, ValueError):
            pass
        return builder(bot, media.content)

    def is_audit_exception(self, exc: BaseException) -> bool:
        return exc.__class__.__name__ == "AuditException" or hasattr(exc, "audit_id")

    def get_audit_id(self, exc: BaseException) -> str | None:
        return str(getattr(exc, "audit_id", "") or "") or None

    async def resolve_audit_result(
        self, exc: BaseException, timeout: float
    ) -> tuple[bool, Any]:
        resolver = getattr(exc, "get_audit_result", None)
        if timeout <= 0 or not callable(resolver):
            return False, None
        return True, await resolver(timeout=timeout)

    def is_audit_passed(self, result: Any) -> bool:
        return "MESSAGE_AUDIT_PASS" in self.audit_failure_detail(result)

    def audit_failure_detail(self, result: Any) -> str:
        return str(
            getattr(result, "__type__", "")
            or getattr(result, "event_type", "")
            or ""
        ).upper()

    async def delete_message(
        self,
        bot: Any,
        *,
        scene: str,
        message_id: str,
        group_id: str = "",
        user_id: str = "",
    ) -> Any:
        return await delete_message_compat(
            bot,
            scene=scene,
            message_id=message_id,
            group_id=group_id,
            user_id=user_id,
        )


def _make_transport() -> NoneBotMessageTransport:
    config = type(
        "CapabilityConfig",
        (),
        {"xiuxian_qq_capabilities": settings.get("xiuxian_qq_capabilities", None)},
    )()
    return NoneBotMessageTransport(QQCapabilityRegistry.from_config(config))


def configure_default_delivery_transport() -> None:
    configure_delivery_transport(_make_transport)


__all__ = ["NoneBotMessageTransport", "configure_default_delivery_transport"]
