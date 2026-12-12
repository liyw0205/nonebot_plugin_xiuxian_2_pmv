from __future__ import annotations

import asyncio
import re
from typing import Any
from urllib.parse import parse_qs

from ...adapters.nonebot.event_bridge import (
    get_chat_scene,
    get_group_id,
    get_message_reference_id,
    get_user_id,
)
from ...adapters.nonebot.message_actions import delete_message_compat
from ...adapters.nonebot.message_records import (
    extract_result_message_id,
    extract_result_reference_id,
    record_send_message,
)
from ...adapters.nonebot.message_sender import is_qq_bot, send_group_message, send_private_message
from ...adapters.nonebot.qq import QQCapabilityRegistry
from ..runtime_services import RuntimeMetrics, runtime_metrics, settings
from ...core.messaging import SendRequest, SendResult
from .media import MediaInput, MediaResolver, media_resolver
from .reliability import (
    DeliveryError,
    MessageSequenceStrategy,
    classify_delivery_error,
    is_msg_seq_conflict,
)


_INLINE_COMMAND_LINK_RE = re.compile(
    r"\[([^\]\r\n]+)\]\(mqqapi://aio/inlinecmd\?([^\)\r\n]+)\)"
)


def _send_result_from_raw(raw: Any) -> SendResult:
    return SendResult(
        message_id=extract_result_message_id(raw) or None,
        reference_id=extract_result_reference_id(raw) or None,
        raw=raw,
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


class MessageDeliveryService:
    """收敛主动发送与回复入口，底层继续复用现有 Adapter 兼容实现。"""

    def __init__(
        self,
        *,
        max_msg_seq_retries: int = 3,
        capabilities: QQCapabilityRegistry | None = None,
        metrics: RuntimeMetrics | None = None,
        media: MediaResolver | None = None,
    ) -> None:
        self._sequences = MessageSequenceStrategy()
        self._max_msg_seq_retries = max(0, int(max_msg_seq_retries))
        self._capabilities = capabilities or QQCapabilityRegistry()
        self._metrics = metrics or runtime_metrics
        self._media = media or media_resolver

    async def _send_with_policy(
        self,
        bot: Any,
        request: SendRequest,
        kwargs: dict[str, Any],
    ) -> Any:
        generated_sequence = (
            is_qq_bot(bot)
            and request.scene in {"group", "private"}
            and "msg_seq" not in kwargs
        )
        attempts = self._max_msg_seq_retries + 1 if generated_sequence else 1
        for attempt in range(attempts):
            call_kwargs = dict(kwargs)
            if generated_sequence:
                call_kwargs["msg_seq"] = self._sequences.next(
                    bot, request.scene, request.target_id
                )
            try:
                if request.scene == "group":
                    return await send_group_message(
                        bot,
                        group_id=request.target_id,
                        message=request.message,
                        **call_kwargs,
                    )
                return await send_private_message(
                    bot,
                    user_id=request.target_id,
                    message=request.message,
                    **call_kwargs,
                )
            except Exception as exc:
                if generated_sequence and is_msg_seq_conflict(exc) and attempt + 1 < attempts:
                    self._metrics.increment("delivery.retry.msg_seq_conflict")
                    await asyncio.sleep(0)
                    continue
                raise
        raise RuntimeError("消息投递重试流程异常结束")

    async def _audit_result(self, exc: BaseException, timeout: float) -> SendResult:
        audit_id = str(getattr(exc, "audit_id", "") or "") or None
        if timeout <= 0 or not callable(getattr(exc, "get_audit_result", None)):
            self._metrics.increment("delivery.audit.pending")
            return SendResult(None, None, exc, status="pending_audit", audit_id=audit_id)
        try:
            raw = await exc.get_audit_result(timeout=timeout)  # type: ignore[attr-defined]
        except Exception as audit_exc:
            if isinstance(audit_exc, (asyncio.TimeoutError, TimeoutError)):
                self._metrics.increment("delivery.audit.timeout")
            kind, retryable = classify_delivery_error(audit_exc)
            raise DeliveryError(kind, retryable, audit_exc) from audit_exc
        event_type = str(
            getattr(raw, "__type__", "")
            or getattr(raw, "event_type", "")
            or ""
        ).upper()
        if "MESSAGE_AUDIT_PASS" not in event_type:
            self._metrics.increment("delivery.audit.rejected")
            rejected = RuntimeError(f"消息审核未通过: {event_type or 'unknown'}")
            raise DeliveryError("audit_rejected", False, rejected)
        return _send_result_from_raw(raw)

    async def send(self, bot: Any, request: SendRequest, **kwargs: Any) -> SendResult:
        if request.reference_id:
            kwargs.setdefault("message_reference_id", request.reference_id)
        if request.source_message_id:
            kwargs.setdefault("source_message_id", request.source_message_id)
        if request.revoke_after:
            kwargs.setdefault("revoke_after", request.revoke_after)
        if request.record_message is not None:
            kwargs.setdefault("record_message", request.record_message)

        try:
            if request.scene in {"group", "private"}:
                raw = await self._send_with_policy(bot, request, kwargs)
            elif request.scene == "channel_group":
                return await self._send_channel(bot, request, kwargs, private=False)
            elif request.scene == "channel_private":
                return await self._send_channel(bot, request, kwargs, private=True)
            else:
                raise ValueError(f"不支持的消息场景: {request.scene}")
        except Exception as exc:
            if exc.__class__.__name__ == "AuditException" or hasattr(exc, "audit_id"):
                return await self._audit_result(exc, request.audit_timeout)
            if isinstance(exc, DeliveryError):
                raise
            kind, retryable = classify_delivery_error(exc)
            raise DeliveryError(kind, retryable, exc) from exc
        return _send_result_from_raw(raw)

    async def _send_channel(
        self,
        bot: Any,
        request: SendRequest,
        kwargs: dict[str, Any],
        *,
        private: bool,
    ) -> SendResult:
        kwargs = dict(kwargs)
        source_message_id = str(kwargs.pop("source_message_id", "") or "")
        record_message = kwargs.pop("record_message", None)
        kwargs.pop("message_reference_id", None)
        kwargs.pop("msg_seq", None)
        if source_message_id:
            kwargs.setdefault("msg_id", source_message_id)
        if private:
            raw = await bot.send_to_dms(
                guild_id=request.target_id,
                message=request.message,
                **kwargs,
            )
        else:
            raw = await bot.send_to_channel(
                channel_id=request.target_id,
                message=request.message,
                **kwargs,
            )
        result = _send_result_from_raw(raw)
        record_kwargs = {
            "scene": request.scene,
            "message": record_message if record_message is not None else request.message,
            "message_id": result.message_id or "",
            "source_message_id": source_message_id,
            "raw_result": raw,
        }
        record_kwargs["user_id" if private else "group_id"] = request.target_id
        record_send_message(bot, **record_kwargs)
        return result

    async def send_to_channel(
        self,
        bot: Any,
        channel_id: Any,
        message: Any,
        **kwargs: Any,
    ) -> SendResult:
        return await self.send(
            bot,
            SendRequest("channel_group", str(channel_id), message),
            **kwargs,
        )

    async def send_to_channel_user(
        self,
        bot: Any,
        guild_id: Any,
        message: Any,
        **kwargs: Any,
    ) -> SendResult:
        return await self.send(
            bot,
            SendRequest("channel_private", str(guild_id), message),
            **kwargs,
        )

    async def send_to_group(
        self,
        bot: Any,
        group_id: Any,
        message: Any,
        **kwargs: Any,
    ) -> SendResult:
        return await self.send(
            bot,
            SendRequest("group", str(group_id), message),
            **kwargs,
        )

    async def send_to_user(
        self,
        bot: Any,
        user_id: Any,
        message: Any,
        **kwargs: Any,
    ) -> SendResult:
        return await self.send(
            bot,
            SendRequest("private", str(user_id), message),
            **kwargs,
        )

    async def reply(
        self,
        bot: Any,
        event: Any,
        message: Any,
        *,
        include_reference: bool = True,
        **kwargs: Any,
    ) -> SendResult:
        scene = get_chat_scene(event)
        source_message_id = str(
            getattr(event, "message_id", "") or getattr(event, "id", "") or ""
        )
        # lifecycle notice（入群/退群）需要 event_id 走被动消息，否则主动发送 40034105
        event_id = getattr(event, "event_id", None) or None
        if event_id and "event_id" not in kwargs:
            kwargs["event_id"] = str(event_id)
        reference_id = get_message_reference_id(event) if include_reference else None
        if scene in {"group", "channel_group"}:
            request = SendRequest(
                scene,
                str(get_group_id(event)),
                message,
                reference_id=reference_id,
                source_message_id=source_message_id,
            )
        elif scene in {"private", "channel_private"}:
            target_id = (
                getattr(event, "guild_id", None)
                if scene == "channel_private"
                else get_user_id(event)
            )
            request = SendRequest(
                scene,
                str(target_id),
                message,
                reference_id=reference_id,
                source_message_id=source_message_id,
            )
        else:
            raw = await bot.send(event=event, message=message, **kwargs)
            return _send_result_from_raw(raw)
        return await self.send(bot, request, **kwargs)

    async def reply_enhanced(
        self,
        bot: Any,
        event: Any,
        *,
        markdown: str,
        fallback_text: str,
        keyboard_rows: list[list[tuple[str, str]]] | None = None,
        button_id: str = "",
        allow_plain_fallback: bool = True,
        **kwargs: Any,
    ) -> SendResult:
        """按 Bot 能力发送 Markdown/keyboard。

        allow_plain_fallback=False 时：MD 发送失败直接抛错，不剥 [] 降级纯文本。
        图集等依赖「MD 真发出去」的路径应传 False，避免变成无括号纯文本。
        """
        capabilities = self._capabilities.get(bot)
        if not is_qq_bot(bot) or not capabilities.markdown:
            if not allow_plain_fallback:
                raise RuntimeError("当前 Bot 不支持 Markdown 或非 QQ Bot")
            return await self.reply(
                bot,
                event,
                fallback_text,
                include_reference=False,
                **kwargs,
            )

        try:
            from ...adapters.nonebot.event_bridge import MessageSegment

            rows = keyboard_rows or []
            markdown, rows = _deduplicate_message_actions(
                markdown or " ", rows if capabilities.keyboard else []
            )
            if rows:
                message = MessageSegment.markdown_keyboard(bot, markdown, rows)
            else:
                message = MessageSegment.markdown(
                    bot,
                    markdown or " ",
                    button_id if capabilities.keyboard else "",
                )
            return await self.reply(
                bot,
                event,
                message,
                include_reference=False,
                **kwargs,
            )
        except Exception as e:
            try:
                from ...compatibility.framework import logger

                logger.warning(f"reply_enhanced Markdown 失败: {e}")
            except Exception:
                pass
            if not allow_plain_fallback:
                raise
            return await self.reply(
                bot,
                event,
                fallback_text,
                include_reference=False,
                **kwargs,
            )

    async def reply_media(
        self,
        bot: Any,
        event: Any,
        media: MediaInput,
        *,
        include_reference: bool = False,
        **kwargs: Any,
    ) -> SendResult:
        segment = await self._media.build_segment(bot, media)
        return await self.reply(
            bot,
            event,
            segment,
            include_reference=include_reference,
            **kwargs,
        )

    async def recall(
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


_delivery_service_instance: MessageDeliveryService | None = None


def _delivery_service() -> MessageDeliveryService:
    global _delivery_service_instance
    if _delivery_service_instance is None:
        _delivery_service_instance = MessageDeliveryService(
            capabilities=QQCapabilityRegistry.from_config(
                type("CapabilityConfig", (), {
                    "xiuxian_qq_capabilities": settings.get(
                        "xiuxian_qq_capabilities", None
                    )
                })()
            )
        )
    return _delivery_service_instance


class _LazyDeliveryService:
    def __getattr__(self, name: str) -> Any:
        return getattr(_delivery_service(), name)


delivery_service = _LazyDeliveryService()


__all__ = ["MessageDeliveryService", "delivery_service"]
