from ....compatibility.framework import Event as BaseEvent
from ....compatibility.framework import Matcher
from ....compatibility.framework import EventPlainText
from ....compatibility.framework import Rule

from ....adapters.nonebot.event_bridge import Bot, GroupMessageEvent, PrivateMessageEvent
from ....adapters.nonebot.matchers import on_message
from ....adapters.nonebot.cooldown import Cooldown
from ...fallback.application import empty_fallback_application


def _fallback_rule() -> Rule:
    async def _checker(event: BaseEvent, text: str = EventPlainText()) -> bool:
        return empty_fallback_application.should_respond(event, text)

    return Rule(_checker)


empty_fallback = on_message(priority=999, block=False, rule=_fallback_rule())


@empty_fallback.handle(parameterless=[Cooldown(cd_time=0)])
async def handle_empty_fallback(
    bot: Bot,
    event: GroupMessageEvent | PrivateMessageEvent,
    matcher: Matcher,
):
    await empty_fallback_application.respond(bot, event)
    await matcher.finish()
