import logging
from dataclasses import replace
from uuid import uuid4

from ...compatibility.framework import CommandArg, MatcherException, ProcessException
from ...core.errors import DomainError
from ...core.result import ReplyPlan
from ...features.growth.command_service import (
    GrowthCommandService,
    growth_help,
    parse_growth_command,
)
from ...features.growth.messages import failure, message
from ...features.growth.presentation.binding import growth_application
from .command_guard import GENERIC_FAILURE_TEXT, guard_command
from .cooldown import Cooldown, assign_bot
from .event_bridge import Bot, GroupMessageEvent, Message, PrivateMessageEvent
from .matchers import on_command
from .message_helpers import handle_send
from .player_checks import check_user
from .context import context_from_event
from .text_replies import render_text_reply


from ...features.daily.domain import DailyActor


def actor_namespace(context) -> str:
    return f"{context.platform}:{context.account_id or ''}"


def _auto_open_operation_id(ns: str, user_id: str, message_id: str) -> str:
    return f"growth-auto-open:{ns}:{user_id}:{message_id}"


logger = logging.getLogger(__name__)
status = on_command("修行目标", aliases={"新手引导", "修仙目标", "成长目标"}, priority=6, block=True)
claim = on_command("领取成长奖励", aliases={"领取新手奖励", "领取修仙目标奖励"}, priority=6, block=True)
help_command = on_command("修行目标帮助", aliases={"新手引导帮助", "修仙目标帮助"}, priority=6, block=True)


async def send(bot, event, reply):
    content = reply.content if isinstance(reply, ReplyPlan) else reply
    return await handle_send(
        bot, event, render_text_reply(content), native_markdown=True,
        fallback_msg=content.plain,
        keyboard_rows=[list(content.buttons)] if content.buttons else None,
    )


async def execute(bot, event, args, *, claiming=False):
    try:
        command = parse_growth_command(args.extract_plain_text(), claiming=claiming)
    except DomainError as exc:
        await send(bot, event, failure(exc.details.get("reason", exc.code), exc.details.get("subject", "")))
        return
    try:
        bot, _ = await assign_bot(bot=bot, event=event)
        is_user, profile, hint = check_user(event, raise_profile_errors=True)
        if not is_user:
            await send(bot, event, message((hint,), buttons=(("入门", "我要修仙"),)))
            return
        adapter = bot.adapter.get_name() if getattr(bot, "adapter", None) is not None else "nonebot"
        context = context_from_event(event, platform=adapter, bot=bot).to_command_context()
        context = replace(
            context,
            user_id=str(profile["user_id"]),
            message_id=str(getattr(event, "message_id", "") or getattr(event, "id", "")) or None,
        )
        app = growth_application()
        # Auto-open the newbie guide on first visit so players see "what to do now" right away
        # instead of an empty prompt asking them to click an '开启' button first.
        raw_text = args.extract_plain_text().strip() if args is not None else ""
        is_guide_alias = raw_text in ("新手引导", "修仙目标", "成长目标", "修仙目标引导") or (
            str(event.get_message()) if hasattr(event, "get_message") else ""
        ).strip() in ("新手引导", "修仙目标", "成长目标")
        # Explicit '新手引导' / '修仙目标' auto-opens so newcomers see their first step immediately;
        # bare '修行目标' keeps explicit opt-in button if desired.
        if not is_guide_alias and raw_text and raw_text in ("", "基础", "自选"):
            # Check raw command word from matcher result / command_start
            raw_full = str(getattr(event, "get_plaintext", lambda: "")() or "")
            is_guide_alias = raw_full.startswith(("新手引导", "修仙目标", "成长目标"))
        if command.kind == "status" and command.category is None and context.message_id and context.account_id and app.enabled() and is_guide_alias:
            try:
                app.initialize(DailyActor(f"{context.platform}:{context.account_id or ''}", context.user_id), _auto_open_operation_id(actor_namespace(context), context.user_id or "", context.message_id))
            except Exception:
                pass
        reply = GrowthCommandService(app).execute(context, command)
        if reply.content.reason:
            logger.warning(
                "Growth command rejected: reason=%s subject=%s",
                reply.content.reason, reply.content.subject,
            )
    except DomainError as exc:
        reason = "operation_conflict" if "operation_id" in exc.details and exc.code == "conflict" else exc.details.get("reason", exc.code)
        logger.warning("Growth command rejected: reason=%s subject=%s", reason, exc.details.get("subject", ""))
        reply = failure(reason, exc.details.get("subject", ""))
    except (ProcessException, MatcherException):
        raise
    except Exception:
        reference = uuid4().hex[:12]
        logger.exception("Growth command failed: reference=%s", reference)
        reply = message((f"修行目标：{GENERIC_FAILURE_TEXT}（定位号：{reference}）",), buttons=(("记录", "修行目标 记录"),))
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
    reply = growth_help(args.extract_plain_text())
    await send(bot, event, reply)
    await help_command.finish()
