import logging
from uuid import uuid4

from ....compatibility.framework import CommandArg
from ....compatibility.framework import MatcherException, ProcessException

from ....adapters.nonebot.command_guard import guard_command
from ....adapters.nonebot.cooldown import Cooldown, assign_bot
from ....adapters.nonebot.event_bridge import Bot, GroupMessageEvent, Message, PrivateMessageEvent
from ....adapters.nonebot.matchers import on_command
from ....adapters.nonebot.message_helpers import handle_send
from ....adapters.nonebot.player_checks import check_user
from ....core.errors import DomainError
from ...daily.domain import DailyActor
from ...daily.messages import message
from ..domain import goal_key
from ..messages import claim_message, failure, history_message, status_message
from .binding import growth_application


logger = logging.getLogger(__name__)
status = on_command("修行目标", aliases={"新手引导"}, priority=6, block=True)
claim = on_command("领取成长奖励", priority=6, block=True)
help_command = on_command("修行目标帮助", priority=6, block=True)


def parse(value, *, claiming=False):
    value = value.strip()
    if claiming:
        return goal_key(value)
    options = {"": None, "开启": "initialize", "基础": "basic", "自选": "optional", "记录": "records"}
    return options[value] if value in options else goal_key(value)


async def send(bot, event, reply):
    return await handle_send(bot, event, reply.markdown, native_markdown=True, fallback_msg=reply.plain,
                             keyboard_rows=[list(reply.buttons)] if reply.buttons else None)


async def execute(bot, event, args, *, claiming=False):
    try:
        parsed = parse(args.extract_plain_text(), claiming=claiming)
    except DomainError as exc:
        await send(bot, event, failure(exc.code))
        return
    try:
        bot, _ = await assign_bot(bot=bot, event=event)
        is_user, profile, hint = check_user(event, raise_profile_errors=True)
        if not is_user:
            await send(bot, event, message((hint,), buttons=(("入门", "我要修仙"),)))
            return
        app = growth_application()
        actor = DailyActor(f"{bot.adapter.get_name()}:{bot.self_id}", str(profile["user_id"]))
        event_id = str(getattr(event, "message_id", "") or getattr(event, "id", ""))
        if (claiming or parsed == "initialize") and not event_id:
            await send(bot, event, message(("无法识别这条请求，请重新发送指令。",)))
            return
        operation_id = f"growth:{actor.namespace}:{actor.user_id}:{event_id}"
        if claiming:
            reply = claim_message(app.claim(actor, operation_id, parsed))
        elif parsed == "records":
            reply = history_message(app.repository.claims(actor.user_id))
        else:
            if parsed == "initialize":
                app.initialize(actor, operation_id)
                parsed = None
            reply = status_message(app.status(actor, parsed), step_reward=app.step_reward(), graduation_reward=app.graduation_reward())
    except DomainError as exc:
        logger.warning("Growth command rejected: reason=%s subject=%s", exc.code, exc.details.get("subject", ""))
        reason = "operation_conflict" if "operation_id" in exc.details and exc.code == "conflict" else exc.details.get("reason", exc.code)
        reply = failure(reason, exc.details.get("subject", ""))
    except (ProcessException, MatcherException):
        raise
    except Exception:
        reference = uuid4().hex[:12]
        logger.exception("Growth command failed: reference=%s", reference)
        reply = message((f"修行目标处理失败，请联系管理员核对（定位号：{reference}）。",), buttons=(("记录", "修行目标 记录"),))
    await send(bot, event, reply)


@status.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("修行目标")
async def status_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    await execute(bot, event, args)
    await status.finish()


@claim.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("领取成长奖励")
async def claim_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    await execute(bot, event, args, claiming=True)
    await claim.finish()


@help_command.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("修行目标帮助")
async def help_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    if args.extract_plain_text().strip():
        reply = message(("修行目标帮助不需要参数。",))
    else:
        reply = message(("修行目标", "开启后记录实际修行，四项基础依次领奖，自选奖励最多两项。", "领取六项奖励后可领取结业奖；成长奖励每个角色只领取一次。"),
                        links=(("基础", "修行目标 基础"), ("自选", "修行目标 自选")), buttons=(("目标", "修行目标"),))
    await send(bot, event, reply)
    await help_command.finish()
