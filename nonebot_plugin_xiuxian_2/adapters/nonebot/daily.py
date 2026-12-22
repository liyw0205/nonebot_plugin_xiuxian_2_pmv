import logging
from dataclasses import replace

from ...compatibility.framework import CommandArg
from ...core.result import INTENT_MARKDOWN, ReplyPlan
from ...features.daily.arguments import DailyArgumentError
from ...features.daily.command_service import DailyCommandService, daily_help_reply, parse_daily_command
from ...features.daily.messages import message
from ...features.daily.presentation.binding import daily_application
from .command_guard import guard_command
from .context import context_from_event
from .cooldown import Cooldown, assign_bot
from .event_bridge import Bot, GroupMessageEvent, Message, PrivateMessageEvent
from .matchers import on_command
from .message_helpers import handle_send
from .player_checks import check_user
from .text_replies import render_text_reply


logger = logging.getLogger(__name__)
overview = on_command("今日修行", priority=6, block=True)
claim = on_command("修行领取", priority=6, block=True)
recovery = on_command("修行追回", priority=6, block=True)
confirmation = on_command("确认修行追回", priority=6, block=True)
cancellation = on_command("取消修行追回", priority=6, block=True)
history = on_command("修行领取记录", priority=6, block=True)
help_command = on_command("修行帮助", priority=6, block=True)


async def send(bot, event, reply):
    content = reply.content if isinstance(reply, ReplyPlan) else reply
    try:
        return await handle_send(
            bot,
            event,
            render_text_reply(content),
            native_markdown=True,
            fallback_msg=content.plain,
            keyboard_rows=[list(content.buttons)] if content.buttons else None,
        )
    except Exception:
        logger.exception("Daily reply delivery failed; the business receipt is unchanged")
        raise


def _command_context(event, bot, adapter, user_id):
    context = context_from_event(event, platform=adapter, bot=bot).to_command_context()
    message_id = getattr(event, "message_id", None) or getattr(event, "id", None)
    return replace(
        context,
        user_id=str(user_id),
        message_id=str(message_id) if message_id not in (None, "") else None,
    )


async def execute(bot, event, args, action):
    try:
        command = parse_daily_command(action, args.extract_plain_text())
    except DailyArgumentError as exc:
        await send(bot, event, ReplyPlan(message((str(exc),), reason=exc.reason, subject="argument"), intent=INTENT_MARKDOWN))
        return

    if action == "help":
        await send(bot, event, daily_help_reply(command.arguments))
        return

    bot, _ = await assign_bot(bot=bot, event=event)
    is_user, profile, hint = check_user(event, raise_profile_errors=True)
    if not is_user:
        await send(bot, event, ReplyPlan(message((hint,), buttons=(("入门", "我要修仙"),)), intent=INTENT_MARKDOWN))
        return

    adapter = bot.adapter.get_name() if getattr(bot, "adapter", None) is not None else "nonebot"
    context = _command_context(event, bot, adapter, profile["user_id"])
    reply = DailyCommandService(daily_application()).execute(context, command, profile=profile)
    if reply.content.reason:
        logger.warning(
            "Daily command rejected: action=%s reason=%s subject=%s",
            action,
            reply.content.reason,
            reply.content.subject,
        )
    await send(bot, event, reply)


@overview.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("今日修行")
async def overview_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    await execute(bot, event, args, "overview")
    await overview.finish()


@claim.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("修行领取")
async def claim_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    await execute(bot, event, args, "claim")
    await claim.finish()


@recovery.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("修行追回")
async def recovery_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    await execute(bot, event, args, "preview")
    await recovery.finish()


@confirmation.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("确认修行追回")
async def confirmation_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    await execute(bot, event, args, "confirm")
    await confirmation.finish()


@cancellation.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("取消修行追回")
async def cancellation_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    await execute(bot, event, args, "cancel")
    await cancellation.finish()


@history.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("修行领取记录")
async def history_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    await execute(bot, event, args, "history")
    await history.finish()


@help_command.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("修行帮助")
async def help_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    await send(bot, event, daily_help_reply(args.extract_plain_text().strip()))
    await help_command.finish()


__all__ = [
    "cancellation", "cancellation_", "claim", "claim_", "confirmation", "confirmation_",
    "execute", "help_", "help_command", "history", "history_", "overview", "overview_",
    "recovery", "recovery_", "send",
]
