from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from ...core.ports import CommandContext as PlatformCommandContext
from ...core.result import ReplyPlan


@dataclass(frozen=True)
class NoneBotCommandContext:
    platform: str
    scene: str
    group_id: str | None
    user_id: str
    message_id: str | None
    raw_event: Any = None
    bot: Any = None

    def to_command_context(self) -> PlatformCommandContext:
        """Drop framework objects before passing the request into core code."""

        raw_event = self.raw_event
        normalized_scene = self.scene
        group_id = self.group_id
        channel_id = None
        user_id = self.user_id
        reply_to_message_id = None
        event_id = None
        account_id = getattr(self.bot, "self_id", None)
        if raw_event is not None:
            from .event_bridge import (
                get_chat_scene,
                get_group_id,
                get_message_reference_id,
                get_user_id,
            )

            detected_scene = get_chat_scene(raw_event)
            if detected_scene != "unknown":
                normalized_scene = detected_scene
            elif normalized_scene == "channel" and _value(raw_event, "channel_id"):
                normalized_scene = (
                    "channel_group"
                    if _value(raw_event, "guild_id", "group_id")
                    else "channel_private"
                )
            user_id = get_user_id(raw_event) or user_id
            reply_to_message_id = get_message_reference_id(raw_event)
            event_id = _value(raw_event, "event_id")
            if normalized_scene.startswith("channel"):
                channel_id = _value(raw_event, "channel_id")
                group_id = None
            else:
                group_id = get_group_id(raw_event) or group_id

        return PlatformCommandContext(
            platform=self.platform,
            scene=normalized_scene,
            user_id=user_id or None,
            group_id=group_id,
            channel_id=str(channel_id) if channel_id is not None else None,
            account_id=str(account_id) if account_id not in (None, "") else None,
            message_id=self.message_id,
            reply_to_message_id=reply_to_message_id,
            event_id=str(event_id) if event_id not in (None, "") else None,
        )

    def to_platform_context(self) -> PlatformCommandContext:
        """Compatibility name retained for callers from the first migration pass."""

        return self.to_command_context()


def _value(obj: Any, *names: str) -> Any:
    for name in names:
        value = getattr(obj, name, None)
        if value not in (None, ""):
            return value
        if isinstance(obj, dict) and obj.get(name) not in (None, ""):
            return obj[name]
    return None


def context_from_event(
    event: Any, *, platform: str | None = None, bot: Any = None
) -> NoneBotCommandContext:
    module_parts = str(getattr(event.__class__, "__module__", "")).split(".")
    detected = platform
    if not detected:
        if "qq" in module_parts:
            detected = "qq"
        elif "onebot" in module_parts:
            detected = "onebot"
        else:
            detected = module_parts[-2] if len(module_parts) > 1 else "unknown"
    detected = detected if detected not in {"", "event"} else "unknown"
    group_id = _value(event, "group_id", "group_openid")
    guild_id = _value(event, "guild_id")
    user_id = _value(event, "user_id", "user_openid", "author_id", "sender_id")
    author = _value(event, "author", "sender")
    if not user_id and author is not None:
        user_id = _value(author, "id", "user_id", "member_openid", "user_openid")
    scene = "group" if group_id else "private"
    if guild_id and not group_id:
        group_id = guild_id
        scene = "channel"
    return NoneBotCommandContext(
        platform=detected,
        scene=scene,
        group_id=str(group_id) if group_id is not None else None,
        user_id=str(user_id or ""),
        message_id=str(_value(event, "message_id", "id", "event_id") or "") or None,
        raw_event=event,
        bot=bot,
    )


# The previous public name referred to this adapter-owned event wrapper.
CommandContext = NoneBotCommandContext


class ReplyGateway:
    """Adapter boundary; concrete NoneBot delivery is injected by composition."""

    def __init__(self, sender) -> None:
        self._sender = sender

    async def send(self, context: NoneBotCommandContext, reply: ReplyPlan) -> Any:
        return await self._sender(context, reply)


__all__ = ["CommandContext", "NoneBotCommandContext", "ReplyGateway", "context_from_event"]
