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
from ..cooperative_binding import cooperative_application
from ..cooperative_domain import reject
from ..cooperative_messages import failure, help_message, reply, report_message, status_message, withdrawal_message


logger = logging.getLogger(__name__)
trial_command = on_command("仙途共闯", aliases={"协作试炼"}, priority=6, block=True)
withdraw_command = on_command("退出共闯", aliases={"退出协作"}, priority=6, block=True)
help_command = on_command("仙途共闯帮助", aliases={"协作试炼帮助"}, priority=6, block=True)


def parse(text, withdraw=False):
    parts = text.split()
    options = {}
    if "凭证" in parts:
        index = parts.index("凭证")
        values = parts[index + 1:]
        if len(values) != 3 or not re.fullmatch(r"[a-f0-9]{32}", values[0]) or not all(re.fullmatch(r"[0-9]{1,9}", v) for v in values[1:]):
            reject("arguments_invalid")
        options = {"trial_id": values[0], "version": int(values[1]), "stage": int(values[2])}
        parts = parts[:index]
    if withdraw:
        if not parts:
            return "withdraw_preview", {}
        if parts == ["确认"]:
            return "withdraw", options
        reject("arguments_invalid")
    if not parts:
        return "status", {}
    actions = {"发起": "prepare", "准备": "ready", "取消准备": "unready", "入场": "enter"}
    if len(parts) == 1 and parts[0] in actions:
        return actions[parts[0]], options
    if len(parts) == 2 and parts[0] in ("职责", "选择"):
        return ("role" if parts[0] == "职责" else "vote"), dict(options, value=parts[1])
    if parts[0] == "战报" and len(parts) <= 3 and not options:
        if not all(re.fullmatch(r"[1-9][0-9]{0,2}", p) for p in parts[1:]):
            reject("arguments_invalid")
        return "report", {"stage": int(parts[1]) if len(parts) > 1 else None, "page": int(parts[2]) if len(parts) > 2 else 1}
    reject("arguments_invalid")


def scene_for(event):
    group = getattr(event, "group_id", None) or getattr(event, "group_openid", None)
    return f"group:{group}" if group else "private"


async def send(bot, event, value):
    return await handle_send(bot, event, render_text_reply(value), native_markdown=True, fallback_msg=value.plain,
                             keyboard_rows=[list(value.buttons)] if value.buttons else None)


async def execute(bot, event, args, withdraw=False):
    try:
        action, options = parse(args.extract_plain_text(), withdraw)
        bot, _ = await assign_bot(bot=bot, event=event)
        valid, profile, hint = check_user(event, raise_profile_errors=True)
        if not valid:
            await send(bot, event, reply((hint,), buttons=(("入门", "我要修仙"),)))
            return
        app = cooperative_application()
        actor = DailyActor(f"{bot.adapter.get_name()}:{bot.self_id}", str(profile["user_id"]))
        scene = scene_for(event)
        if action == "report":
            page = options.pop("page")
            result = await asyncio.to_thread(app.report, actor, scene, **options)
            value = report_message(result, page)
        elif action == "withdraw_preview":
            view = await asyncio.to_thread(app.status, actor, scene)
            if view["status"] == "entry":
                reject("trial_missing")
            value = withdrawal_message(view)
        else:
            if action == "status":
                view = await asyncio.to_thread(app.status, actor, scene)
            else:
                event_id = str(getattr(event, "message_id", "") or getattr(event, "id", ""))
                if not event_id:
                    reject("request_missing")
                result = await asyncio.to_thread(app.mutate, actor, scene, f"cooperative:{actor.namespace}:{actor.user_id}:{event_id}", action, **options)
                view = await asyncio.to_thread(app.status, actor, scene, result["trial_id"])
            if view["status"] in ("voting", "battling", "settling", "preparing", "ready") and view.get("deadline", float("inf")) <= app.now():
                await asyncio.to_thread(app.advance, view["trial_id"])
                view = await asyncio.to_thread(app.status, actor, scene, view["trial_id"])
                if view["status"] == "settling":
                    await asyncio.to_thread(app.advance, view["trial_id"])
                    view = await asyncio.to_thread(app.status, actor, scene, view["trial_id"])
            value = status_message(view, actor.user_id)
    except DomainError as exc:
        reason = "operation_conflict" if "operation_id" in exc.details else exc.details.get("reason", exc.code)
        logger.warning("Cooperative command rejected: reason=%s subject=%s", reason, exc.details.get("subject", ""))
        value = failure(reason, exc.details.get("subject", ""))
    except (MatcherException, ProcessException):
        raise
    except Exception:
        reference = uuid4().hex[:12]
        logger.exception("Cooperative command failed: reference=%s", reference)
        value = reply((f"闯关处理发生异常，请查看仙途共闯并联系管理员（定位号：{reference}）。",), buttons=(("闯关近况", "仙途共闯"),))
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
    await send(bot, event, failure("arguments_invalid") if args.extract_plain_text().strip() else help_message())
    await help_command.finish()
