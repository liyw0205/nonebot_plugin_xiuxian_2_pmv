import logging
import uuid

from ....compatibility.framework import CommandArg

from ....adapters.nonebot.command_guard import guard_command
from ....adapters.nonebot.cooldown import Cooldown, assign_bot
from ....adapters.nonebot.event_bridge import Bot, GroupMessageEvent, Message, PrivateMessageEvent
from ....adapters.nonebot.matchers import on_command
from ....adapters.nonebot.message_helpers import handle_send
from ....adapters.nonebot.player_checks import check_user
from ....core.errors import DomainError
from ..arguments import (DailyArgumentError, cancellation_arguments, claim_arguments, confirmation_arguments,
                         history_arguments, overview_arguments, recovery_arguments)
from ..domain import DailyActor
from ..messages import explanation, message
from .binding import daily_application


logger = logging.getLogger(__name__)
overview = on_command("今日修行", priority=6, block=True)
claim = on_command("修行领取", priority=6, block=True)
recovery = on_command("修行追回", priority=6, block=True)
confirmation = on_command("确认修行追回", priority=6, block=True)
cancellation = on_command("取消修行追回", priority=6, block=True)
history = on_command("修行领取记录", priority=6, block=True)
help_command = on_command("修行帮助", priority=6, block=True)


async def send(bot, event, reply):
    try:
        return await handle_send(bot, event, reply.markdown, native_markdown=True, fallback_msg=reply.plain,
                                 keyboard_rows=[list(reply.buttons)] if reply.buttons else None)
    except Exception:
        logger.exception("Daily reply delivery failed; the business receipt is unchanged")
        raise


async def execute(bot, event, args, parser, action):
    try:
        parsed = parser(args.extract_plain_text())
    except DailyArgumentError as exc:
        await send(bot, event, message((str(exc),)))
        return
    bot, _ = await assign_bot(bot=bot, event=event)
    is_user, profile, hint = check_user(event, raise_profile_errors=True)
    if not is_user:
        await send(bot, event, message((hint,), buttons=(("入门", "我要修仙"),)))
        return
    adapter = bot.adapter.get_name() if getattr(bot, "adapter", None) is not None else "nonebot"
    actor = DailyActor(f"{adapter}:{bot.self_id}", str(profile["user_id"]))
    event_id = str(getattr(event, "message_id", "") or getattr(event, "id", "") or uuid.uuid4().hex)
    operation_id = f"daily:{action}:{actor.namespace}:{actor.user_id}:{event_id}"
    app = daily_application()
    try:
        if action == "overview":
            reply = app.read(actor, *parsed, profile=profile)
        elif action == "claim":
            reply = app.claim(actor, operation_id, parsed)
        elif action == "preview":
            reply = app.preview(actor, parsed)
        elif action == "confirm":
            reply = app.confirm(actor, operation_id, parsed)
        elif action == "cancel":
            reply = app.cancel(actor)
        else:
            reply = app.history(actor, parsed)
    except DomainError as exc:
        logger.warning("Daily command rejected: action=%s reason=%s subject=%s", action,
                       exc.details.get("reason", exc.code), exc.details.get("subject", ""))
        reply = message((explanation(exc.details.get("reason", exc.code)),), buttons=(("记录", "修行领取记录"), ("今日", "今日修行")))
    await send(bot, event, reply)


@overview.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("今日修行")
async def overview_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    await execute(bot, event, args, overview_arguments, "overview")
    await overview.finish()


@claim.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("修行领取")
async def claim_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    await execute(bot, event, args, claim_arguments, "claim")
    await claim.finish()


@recovery.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("修行追回")
async def recovery_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    await execute(bot, event, args, recovery_arguments, "preview")
    await recovery.finish()


@confirmation.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("确认修行追回")
async def confirmation_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    await execute(bot, event, args, confirmation_arguments, "confirm")
    await confirmation.finish()


@cancellation.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("取消修行追回")
async def cancellation_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    await execute(bot, event, args, cancellation_arguments, "cancel")
    await cancellation.finish()


@history.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("修行领取记录")
async def history_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    await execute(bot, event, args, history_arguments, "history")
    await history.finish()


@help_command.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("修行帮助")
async def help_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    category = args.extract_plain_text().strip()
    sections = {
        "总览": ("今日修行：查看任务、宗门、宠物、活动、世界事件、悬赏、地图和洞府。", "分类后可附页码，例如：今日修行 活动 2。"),
        "领取": ("修行领取：领取任务、宗门、宠物、活动、魔修的已完成奖励。", "可指定来源，例如：修行领取 活动。悬赏、地图和洞府仍使用各自指令。", "修行领取记录：查询领取与追回结果，可附页码。"),
        "追回": ("修行追回：预览昨日未完成的悬赏、宗门和委托奖励。", "预览会列明费用和奖励；确认修行追回后结算，取消修行追回可取消尚未确认的预览。", "昨日没有保存资格记录的项目不能追回。"),
    }
    if category and category not in sections:
        reply = message(("修行帮助分类可选：总览、领取、追回。",))
    elif category:
        reply = message((f"修行帮助·{category}", *sections[category]), buttons=(("今日", "今日修行"), ("帮助", "修行帮助")))
    else:
        reply = message(("修行帮助", "今日修行汇总可参加、进行中和可领取的事项。"),
                        links=tuple((key, f"修行帮助 {key}") for key in sections), buttons=(("今日", "今日修行"),))
    await send(bot, event, reply)
    await help_command.finish()
