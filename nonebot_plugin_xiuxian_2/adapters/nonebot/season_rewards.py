import logging
from dataclasses import replace
from uuid import uuid4

from ...compatibility.framework import CommandArg, MatcherException, ProcessException
from ...core.errors import DomainError
from ...core.messaging import TextReply
from ...core.result import ReplyPlan
from ...features.base.season_reward_binding import season_reward_application
from ...features.base.season_reward_command_service import SeasonRewardCommandService, parse as parse_command
from ...features.base.season_reward_messages import failure
from .command_guard import guard_command
from .context import context_from_event
from .cooldown import Cooldown, assign_bot
from .event_bridge import Bot, GroupMessageEvent, Message, PrivateMessageEvent
from .matchers import on_command
from .message_helpers import handle_send
from .player_checks import check_user
from .text_replies import render_text_reply


logger = logging.getLogger(__name__)
status = on_command("赛季奖励", priority=6, block=True)
claim = on_command("领取赛季奖励", priority=6, block=True)
history = on_command("赛季记录", priority=6, block=True)
snapshot = on_command("赛季历史", priority=6, block=True)


def parse(action, text):
    return parse_command(action, text).arguments


async def send(bot, event, reply):
    content = reply.content if isinstance(reply, ReplyPlan) else reply
    return await handle_send(
        bot,
        event,
        render_text_reply(content),
        native_markdown=True,
        fallback_msg=content.plain,
        keyboard_rows=[list(content.buttons)] if content.buttons else None,
    )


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
        command = parse_command(action, args.extract_plain_text())
    except DomainError as exc:
        await send(bot, event, failure(exc.code, exc.details.get("subject", "")))
        return

    try:
        bot, _ = await assign_bot(bot=bot, event=event)
        valid, profile, hint = check_user(event, raise_profile_errors=True)
        if not valid:
            await send(bot, event, TextReply((hint,), buttons=(("入门", "我要修仙"),)))
            return
        adapter = bot.adapter.get_name() if getattr(bot, "adapter", None) is not None else "nonebot"
        context = _command_context(event, bot, adapter, profile["user_id"])
        reply = await SeasonRewardCommandService(season_reward_application()).execute(context, command)
        if reply.content.reason:
            logger.warning(
                "Season command rejected: reason=%s subject=%s",
                reply.content.reason,
                reply.content.subject,
            )
    except DomainError as exc:
        reason = "operation_conflict" if "operation_id" in exc.details and exc.code == "conflict" else str(
            exc.details.get("reason") or exc.code
        )
        logger.warning("Season command rejected: reason=%s subject=%s", reason, exc.details.get("subject", ""))
        reply = failure(reason, exc.details.get("subject", ""))
    except (ProcessException, MatcherException):
        raise
    except Exception:
        reference = uuid4().hex[:12]
        logger.exception("Season command failed: action=%s reference=%s", action, reference)
        reply = TextReply(
            (f"赛季{'领奖' if action == 'claim' else '查询'}结果需要核对，请稍后查看记录（定位号：{reference}）。",),
            buttons=(("记录", "赛季记录"),),
            reason="internal_error",
            subject=action,
        )
    await send(bot, event, reply)


@status.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("赛季奖励")
async def status_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    await execute(bot, event, args, "status")
    await status.finish()


@claim.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("领取赛季奖励")
async def claim_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    await execute(bot, event, args, "claim")
    await claim.finish()


@history.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("赛季记录")
async def history_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    await execute(bot, event, args, "history")
    await history.finish()


@snapshot.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("赛季历史")
async def snapshot_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    await execute(bot, event, args, "snapshot")
    await snapshot.finish()


__all__ = ["claim", "claim_", "execute", "history", "history_", "parse", "send", "snapshot", "snapshot_", "status", "status_"]
