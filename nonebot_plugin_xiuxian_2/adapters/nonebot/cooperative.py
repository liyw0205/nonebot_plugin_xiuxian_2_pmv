import logging
from dataclasses import replace
from uuid import uuid4

from ...compatibility.framework import CommandArg, MatcherException, ProcessException
from ...core.errors import DomainError
from ...core.result import ReplyPlan
from ...features.dungeon.cooperative_binding import cooperative_application
from ...features.dungeon.cooperative_command_service import CooperativeCommandService, cooperative_help, parse as parse_command
from ...features.dungeon.cooperative_messages import failure, reply
from .command_guard import GENERIC_FAILURE_TEXT, guard_command
from .context import context_from_event
from .cooldown import Cooldown, assign_bot
from .event_bridge import Bot, GroupMessageEvent, Message, PrivateMessageEvent
from .matchers import on_command
from .message_helpers import handle_send
from .player_checks import check_user
from .text_replies import render_text_reply


logger = logging.getLogger(__name__)
trial_command = on_command("仙途共闯", aliases={"协作试炼"}, priority=6, block=True)
withdraw_command = on_command("退出共闯", aliases={"退出协作"}, priority=6, block=True)
help_command = on_command("仙途共闯帮助", aliases={"协作试炼帮助"}, priority=6, block=True)


def parse(text, withdraw=False):
    command = parse_command(text, withdraw)
    return command.action, dict(command.options)


def scene_for(event):
    group = getattr(event, "group_id", None) or getattr(event, "group_openid", None)
    return f"group:{group}" if group else "private"


def _command_context(event, bot, user_id):
    context = context_from_event(event, platform=bot.adapter.get_name(), bot=bot).to_command_context()
    group = getattr(event, "group_id", None) or getattr(event, "group_openid", None)
    message_id = getattr(event, "message_id", None) or getattr(event, "id", None)
    # Preserve cooperative group precedence and the historical channel/private scene.
    return replace(
        context,
        user_id=str(user_id),
        scene="group" if group else "private",
        group_id=str(group) if group else None,
        message_id=str(message_id) if message_id not in (None, "") else None,
    )


async def send(bot, event, value):
    content = value.content if isinstance(value, ReplyPlan) else value
    return await handle_send(bot, event, render_text_reply(content), native_markdown=True, fallback_msg=content.plain,
                             keyboard_rows=[list(content.buttons)] if content.buttons else None)


async def execute(bot, event, args, withdraw=False):
    try:
        command = parse_command(args.extract_plain_text(), withdraw)
        bot, _ = await assign_bot(bot=bot, event=event)
        valid, profile, hint = check_user(event, raise_profile_errors=True)
        if not valid:
            await send(bot, event, reply((hint,), buttons=(("入门", "我要修仙"),)))
            return
        context = _command_context(event, bot, profile["user_id"])
        value = await CooperativeCommandService(cooperative_application()).execute(context, command)
        if value.content.reason:
            logger.warning("Cooperative command rejected: reason=%s subject=%s", value.content.reason, value.content.subject)
    except DomainError as exc:
        reason = "operation_conflict" if "operation_id" in exc.details else exc.details.get("reason", exc.code)
        logger.warning("Cooperative command rejected: reason=%s subject=%s", reason, exc.details.get("subject", ""))
        value = failure(reason, exc.details.get("subject", ""))
    except (MatcherException, ProcessException):
        raise
    except Exception:
        reference = uuid4().hex[:12]
        logger.exception("Cooperative command failed: reference=%s", reference)
        value = reply((f"仙途共闯：{GENERIC_FAILURE_TEXT}（定位号：{reference}）",),
                      buttons=(("闯关近况", "仙途共闯"),), reason="internal_error")
    await send(bot, event, value)


@trial_command.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("仙途共闯")
async def trial_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    await execute(bot, event, args)
    await trial_command.finish()


@withdraw_command.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("退出共闯")
async def withdraw_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    await execute(bot, event, args, True)
    await withdraw_command.finish()


@help_command.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("仙途共闯帮助")
async def help_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    await send(bot, event, cooperative_help(args.extract_plain_text()))
    await help_command.finish()


__all__ = ["execute", "help_", "help_command", "parse", "scene_for", "send", "trial_", "trial_command", "withdraw_", "withdraw_command"]
