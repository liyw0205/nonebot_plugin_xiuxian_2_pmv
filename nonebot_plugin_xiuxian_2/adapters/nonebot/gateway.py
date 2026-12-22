from __future__ import annotations

from typing import Any

from ...core.messaging import TextReply
from ...core.result import ReplyPlan, is_markdown_intent
from ...infrastructure.messaging import MessageGatewayAdapter


def plain_text_fallback(content: str) -> str:
    """Downgrade a Markdown plan to the text a non-Markdown Bot can show.

    Reuses the shared downgrade so the fallback keeps the same wording as the
    rest of the plugin instead of inventing a second stripper.
    """

    from .markdown import strip_md_command_links

    return strip_md_command_links(content)


class NoneBotMessageGateway(MessageGatewayAdapter):
    """Adapter around a configured ``MessageDeliveryService.reply``.

    Delivery follows the plan's explicit ``intent``:

    * ``intent="markdown"`` with string or semantic ``TextReply`` content ->
      ``reply_enhanced`` (native QQ Markdown, capability-gated fallback when the Bot is not a
      QQ Bot, lacks the capability or the send raises);
    * anything else (default ``plain``, non-string content such as media
      segments) -> ``reply`` exactly as before.
    """

    def __init__(self, delivery_service: Any) -> None:
        async def send(context: Any, reply: ReplyPlan):
            event = getattr(context, "raw_event", context)
            bot = getattr(context, "bot", None)
            content = reply.content
            if isinstance(content, TextReply):
                from .text_replies import render_text_reply

                enhanced = getattr(delivery_service, "reply_enhanced", None)
                if is_markdown_intent(reply.intent) and callable(enhanced):
                    return await enhanced(
                        bot,
                        event,
                        markdown=render_text_reply(content),
                        fallback_text=content.plain,
                        keyboard_rows=[list(content.buttons)] if content.buttons else None,
                        allow_plain_fallback=True,
                    )
                return await delivery_service.reply(
                    bot, event, content.plain, include_reference=reply.reference
                )
            if is_markdown_intent(getattr(reply, "intent", "")) and isinstance(
                content, str
            ) and content.strip():
                enhanced = getattr(delivery_service, "reply_enhanced", None)
                if callable(enhanced):
                    fallback = plain_text_fallback(content)
                    actions = getattr(reply, "buttons", ())
                    options = {}
                    if actions:
                        options["keyboard_rows"] = [list(actions)]
                        fallback += "\n操作：" + "；".join(command for _, command in actions)
                    return await enhanced(
                        bot,
                        event,
                        markdown=content,
                        fallback_text=fallback,
                        allow_plain_fallback=True,
                        **options,
                    )
            if isinstance(content, str) and getattr(reply, "buttons", ()):
                content += "\n操作：" + "；".join(command for _, command in reply.buttons)
            return await delivery_service.reply(bot, event, content)

        super().__init__(send)


__all__ = ["NoneBotMessageGateway", "plain_text_fallback"]
