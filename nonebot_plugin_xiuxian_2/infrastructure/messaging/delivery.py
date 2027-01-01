from __future__ import annotations

import asyncio
from collections.abc import Callable
from contextlib import contextmanager
from time import monotonic
from typing import Any

from ...core.messaging import SendRequest, SendResult
from ...core.ports.contracts import MessageTransport
from ..observability import battle_metrics
from ..runtime_services import RuntimeMetrics, runtime_metrics
from .media import MediaInput, MediaResolver, media_resolver
from .reliability import (
    DeliveryError,
)


def _send_result_from_raw(raw: Any, transport: MessageTransport) -> SendResult:
    return SendResult(
        message_id=transport.extract_result_message_id(raw) or None,
        reference_id=transport.extract_result_reference_id(raw) or None,
        raw=raw,
    )


def _control_flow(exc: BaseException) -> bool:
    # 仅异常路径需要判断，正常投递不加载宿主框架。
    from ...compatibility.framework import MatcherException, ProcessException

    return isinstance(exc, (MatcherException, ProcessException))


@contextmanager
def _observe_send(transport: MessageTransport, bot: Any):
    """一次投递计一条，含内部序号重试。降级另发的消息另计。"""
    started = monotonic()
    error = ""
    try:
        yield
    except asyncio.CancelledError:
        error = "cancelled"
        raise
    except Exception as exc:
        if _control_flow(exc):
            raise
        error = "exception"
        cause = exc.cause if isinstance(exc, DeliveryError) else exc
        if isinstance(cause, TimeoutError):
            error = "timeout"
        elif isinstance(cause, ConnectionError):
            error = "network"
        else:
            kind = exc.kind if isinstance(exc, DeliveryError) else transport.classify_error(exc)[0]
            if kind == "rate_limited":
                error = "rate_limited"
                is_qq = getattr(transport, "is_qq_bot", None)
                if is_qq and is_qq(bot):
                    battle_metrics.observe("qq_rate_limit", monotonic() - started, error)
        raise
    finally:
        battle_metrics.observe("send", monotonic() - started, error)


class MessageDeliveryService:
    """Transport-neutral send workflow; host behavior is supplied by an adapter."""

    def __init__(
        self,
        *,
        max_msg_seq_retries: int = 3,
        transport: MessageTransport | None = None,
        metrics: RuntimeMetrics | None = None,
        media: MediaResolver | None = None,
    ) -> None:
        self._max_msg_seq_retries = max(0, int(max_msg_seq_retries))
        self._transport_instance = transport
        self._metrics = metrics or runtime_metrics
        self._media = media or media_resolver

    def _transport(self) -> MessageTransport:
        return self._transport_instance or _configured_delivery_transport()

    def supports(self, bot: Any, capability: str) -> bool:
        return self._transport().supports(bot, capability)

    async def _send_with_policy(
        self,
        bot: Any,
        request: SendRequest,
        kwargs: dict[str, Any],
    ) -> Any:
        transport = self._transport()
        generated_sequence = (
            transport.supports(bot, "message_sequence")
            and request.scene in {"group", "private"}
            and "msg_seq" not in kwargs
        )
        attempts = self._max_msg_seq_retries + 1 if generated_sequence else 1
        for attempt in range(attempts):
            call_kwargs = dict(kwargs)
            if generated_sequence:
                call_kwargs["msg_seq"] = transport.next_message_sequence(
                    bot, request.scene, request.target_id
                )
            try:
                if request.scene == "group":
                    return await transport.send_group_message(
                        bot,
                        group_id=request.target_id,
                        message=request.message,
                        **call_kwargs,
                    )
                return await transport.send_private_message(
                    bot,
                    user_id=request.target_id,
                    message=request.message,
                    **call_kwargs,
                )
            except Exception as exc:
                if (
                    generated_sequence
                    and transport.is_sequence_conflict(exc)
                    and attempt + 1 < attempts
                ):
                    self._metrics.increment("delivery.retry.msg_seq_conflict")
                    await asyncio.sleep(0)
                    continue
                raise
        raise RuntimeError("消息投递重试流程异常结束")

    async def _audit_result(self, exc: BaseException, timeout: float) -> SendResult:
        transport = self._transport()
        audit_id = transport.get_audit_id(exc)
        try:
            resolved, raw = await transport.resolve_audit_result(exc, timeout)
        except Exception as audit_exc:
            if _control_flow(audit_exc):
                raise
            if isinstance(audit_exc, (asyncio.TimeoutError, TimeoutError)):
                self._metrics.increment("delivery.audit.timeout")
            kind, retryable = self._transport().classify_error(audit_exc)
            raise DeliveryError(kind, retryable, audit_exc) from audit_exc
        if not resolved:
            self._metrics.increment("delivery.audit.pending")
            return SendResult(None, None, exc, status="pending_audit", audit_id=audit_id)
        if not transport.is_audit_passed(raw):
            self._metrics.increment("delivery.audit.rejected")
            rejected = RuntimeError(
                f"消息审核未通过: {transport.audit_failure_detail(raw) or 'unknown'}"
            )
            raise DeliveryError("audit_rejected", False, rejected)
        return _send_result_from_raw(raw, transport)

    async def send(self, bot: Any, request: SendRequest, **kwargs: Any) -> SendResult:
        with _observe_send(self._transport(), bot):
            return await self._send_request(bot, request, kwargs)

    async def _send_request(self, bot: Any, request: SendRequest, kwargs: dict[str, Any]) -> SendResult:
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
            if _control_flow(exc):
                raise
            if self._transport().is_audit_exception(exc):
                return await self._audit_result(exc, request.audit_timeout)
            if isinstance(exc, DeliveryError):
                raise
            kind, retryable = self._transport().classify_error(exc)
            raise DeliveryError(kind, retryable, exc) from exc
        return _send_result_from_raw(raw, self._transport())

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
        transport = self._transport()
        if private:
            raw = await transport.send_channel_private_message(
                bot,
                guild_id=request.target_id,
                message=request.message,
                **kwargs,
            )
        else:
            raw = await transport.send_channel_message(
                bot,
                channel_id=request.target_id,
                message=request.message,
                **kwargs,
            )
        result = _send_result_from_raw(raw, transport)
        record_kwargs = {
            "scene": request.scene,
            "message": record_message if record_message is not None else request.message,
            "message_id": result.message_id or "",
            "source_message_id": source_message_id,
            "raw_result": raw,
        }
        record_kwargs["user_id" if private else "group_id"] = request.target_id
        transport.record_send_message(bot, **record_kwargs)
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
        transport = self._transport()
        scene = transport.get_chat_scene(event)
        source_message_id = transport.get_source_message_id(event)
        # Lifecycle events require their event ID to remain a passive reply.
        event_id = transport.get_event_id(event)
        if event_id and "event_id" not in kwargs:
            kwargs["event_id"] = event_id
        reference_id = transport.get_message_reference_id(event) if include_reference else None
        if scene in {"group", "channel_group"}:
            request = SendRequest(
                scene,
                str(transport.get_group_id(event)),
                message,
                reference_id=reference_id,
                source_message_id=source_message_id,
            )
        elif scene in {"private", "channel_private"}:
            target_id = (
                transport.get_guild_id(event)
                if scene == "channel_private"
                else transport.get_user_id(event)
            )
            request = SendRequest(
                scene,
                str(target_id),
                message,
                reference_id=reference_id,
                source_message_id=source_message_id,
            )
        else:
            with _observe_send(transport, bot):
                raw = await transport.send_event_message(
                    bot, event=event, message=message, **kwargs
                )
                return _send_result_from_raw(raw, transport)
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
        transport = self._transport()
        markdown_supported = self.supports(bot, "markdown")
        keyboard_supported = self.supports(bot, "keyboard")
        if not markdown_supported:
            if not allow_plain_fallback:
                raise RuntimeError("当前宿主不支持 Markdown")
            return await self.reply(
                bot,
                event,
                fallback_text,
                include_reference=False,
                **kwargs,
            )

        try:
            markdown, rows = transport.prepare_markdown(
                markdown or " ", (keyboard_rows or []) if keyboard_supported else []
            )
            if rows:
                message = transport.build_markdown_keyboard(bot, markdown, rows)
            else:
                message = transport.build_markdown(
                    bot,
                    markdown or " ",
                    button_id if keyboard_supported else "",
                )
            return await self.reply(
                bot,
                event,
                message,
                include_reference=False,
                **kwargs,
            )
        except Exception as e:
            if _control_flow(e) or (isinstance(e, DeliveryError) and e.kind == "rate_limited"):
                raise
            try:
                from ...compatibility.framework import logger

                logger.warning(f"reply_enhanced Markdown 失败: {type(e).__name__}")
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
        resolved = await self._media.resolve(media)
        segment = self._transport().build_media_segment(bot, resolved)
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
        return await self._transport().delete_message(
            bot,
            scene=scene,
            message_id=message_id,
            group_id=group_id,
            user_id=user_id,
        )


_delivery_service_instance: MessageDeliveryService | None = None
_delivery_transport_factory: Callable[[], MessageTransport] | None = None
_delivery_transport_instance: MessageTransport | None = None


def configure_delivery_transport(factory: Callable[[], MessageTransport]) -> None:
    global _delivery_transport_factory, _delivery_transport_instance
    _delivery_transport_factory = factory
    _delivery_transport_instance = None


def _configured_delivery_transport() -> MessageTransport:
    global _delivery_transport_instance
    if _delivery_transport_instance is None:
        if _delivery_transport_factory is None:
            raise RuntimeError("消息投递适配器尚未配置")
        _delivery_transport_instance = _delivery_transport_factory()
    return _delivery_transport_instance


def _delivery_service() -> MessageDeliveryService:
    global _delivery_service_instance
    if _delivery_service_instance is None:
        _delivery_service_instance = MessageDeliveryService()
    return _delivery_service_instance


class _LazyDeliveryService:
    def __getattr__(self, name: str) -> Any:
        return getattr(_delivery_service(), name)


delivery_service = _LazyDeliveryService()


__all__ = [
    "MessageDeliveryService",
    "configure_delivery_transport",
    "delivery_service",
]
