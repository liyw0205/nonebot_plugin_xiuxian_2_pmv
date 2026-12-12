import asyncio
import logging
import re
from uuid import uuid4

from ....compatibility.framework import MatcherException, ProcessException
from ....compatibility.framework import CommandArg

from ....adapters.nonebot.command_guard import guard_command
from ....adapters.nonebot.cooldown import Cooldown, assign_bot
from ....adapters.nonebot.event_bridge import Bot, GroupMessageEvent, Message, PrivateMessageEvent
from ....adapters.nonebot.matchers import on_command
from ....adapters.nonebot.message_helpers import handle_send
from ....adapters.nonebot.player_checks import check_user
from ....adapters.nonebot.text_replies import render_text_reply
from ....core.errors import DomainError
from ...daily.domain import DailyActor
from ...daily.messages import message
from ..season_reward_binding import season_reward_application
from ..season_reward_domain import period, rank_type, reject
from ..season_reward_messages import claim_message, failure, history_message, snapshot_message, status_message


logger = logging.getLogger(__name__)
status = on_command("赛季奖励", priority=6, block=True)
claim = on_command("领取赛季奖励", priority=6, block=True)
history = on_command("赛季记录", priority=6, block=True)
snapshot = on_command("赛季历史", priority=6, block=True)


def parse(action, text):
    parts = text.split()
    if action == "status" and len(parts) <= 1:
        return (period(parts[0]) if parts else None,)
    if action == "claim" and 1 <= len(parts) <= 2:
        return rank_type(parts[0]), period(parts[1]) if len(parts) == 2 else None
    if action == "history" and len(parts) <= 1:
        if parts and (not re.fullmatch(r"[1-9][0-9]{0,4}", parts[0]) or int(parts[0]) > 10000):
            reject("season_invalid_page")
        return (int(parts[0]) if parts else 1,)
    if action == "snapshot" and 1 <= len(parts) <= 2:
        return period(parts[0]), rank_type(parts[1]) if len(parts) == 2 else "讨伐"
    reject("season_invalid_arguments")


async def send(bot, event, reply):
    return await handle_send(bot, event, render_text_reply(reply), native_markdown=True, fallback_msg=reply.plain,
                             keyboard_rows=[list(reply.buttons)] if reply.buttons else None)


async def execute(bot, event, args, action):
    try:
        options = parse(action, args.extract_plain_text())
    except DomainError as exc:
        await send(bot, event, failure(exc.code, exc.details.get("subject", "")))
        return
    try:
        bot, _ = await assign_bot(bot=bot, event=event)
        valid, profile, hint = check_user(event, raise_profile_errors=True)
        if not valid:
            await send(bot, event, message((hint,), buttons=(("入门", "我要修仙"),)))
            return
        app = season_reward_application()
        actor = DailyActor(f"{bot.adapter.get_name()}:{bot.self_id}", str(profile["user_id"]))
        if action == "claim":
            event_id = str(getattr(event, "message_id", "") or getattr(event, "id", ""))
            if not event_id:
                await send(bot, event, failure("season_request_missing"))
                return
            operation_id = f"season:{actor.namespace}:{actor.user_id}:{event_id}"
            result = await asyncio.to_thread(app.claim, actor, operation_id, *options)
            reply = claim_message(result)
        else:
            result = await asyncio.to_thread(getattr(app, action), actor, *options)
            reply = {"status": status_message, "history": history_message, "snapshot": snapshot_message}[action](result)
    except DomainError as exc:
        reason = "operation_conflict" if "operation_id" in exc.details and exc.code == "conflict" else exc.details.get("reason", exc.code)
        logger.warning("Season command rejected: reason=%s subject=%s", reason, exc.details.get("subject", ""))
        reply = failure(reason, exc.details.get("subject", ""))
    except (ProcessException, MatcherException):
        raise
    except Exception:
        reference = uuid4().hex[:12]
        logger.exception("Season command failed: action=%s reference=%s", action, reference)
        reply = message((f"赛季{ '领奖' if action == 'claim' else '查询' }结果需要核对，请稍后查看记录（定位号：{reference}）。",),
                        buttons=(("记录", "赛季记录"),))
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
