"""NoneBot ingress and delivery for activity mutation commands."""

from __future__ import annotations

import logging
from dataclasses import replace

from nonebot.params import CommandArg
from nonebot.permission import SUPERUSER

from ...features.activity.application import ActivityApplication
from ...features.activity.mutation_command_service import ActivityMutationCommandService
from ...core.player_reasons import reason_text
from ...paths import get_paths
from .command_guard import guard_command, result_failure
from .context import context_from_event
from .cooldown import Cooldown, assign_bot
from .event_bridge import (
    Bot,
    GroupMessageEvent,
    Message,
    MessageEvent,
    PrivateMessageEvent,
    command_message_id,
)
from .matchers import on_command
from .message_helpers import handle_send
from .player_checks import check_user


logger = logging.getLogger(__name__)
activity_application = ActivityApplication(get_paths().game_db)

activity_claim_cmd = on_command("活动领取", aliases={"活动一键领取", "领取活动奖励", "活动领奖"}, priority=10, block=True)
activity_task_claim_cmd = on_command("活动任务领取", aliases={"领取活动任务"}, priority=10, block=True)
activity_pass_claim_cmd = on_command("活动战令领取", aliases={"领取活动战令", "领取活动通行证"}, priority=10, block=True)
activity_sign_cmd = on_command("活动签到", aliases={"节日签到"}, priority=10, block=True)
activity_rank_claim_cmd = on_command("活动排行领取", aliases={"领取排行奖励"}, priority=10, block=True)
activity_exchange_cmd = on_command("活动兑换", aliases={"集字兑换"}, priority=10, block=True)
activity_synthesis_cmd = on_command("活动换字", aliases={"集字换字"}, priority=10, block=True)
activity_buy_cmd = on_command("活动购买", aliases={"活动兑换商品", "活动商城兑换"}, priority=10, block=True)
activity_boss_atk_cmd = on_command("活动讨伐", aliases={"活动首领攻击", "使用爆竹", "使用烟花"}, priority=10, block=True)
activity_boss_claim_cmd = on_command("活动首领领奖", aliases={"领取首领奖励", "首领领奖"}, priority=10, block=True)
activity_stage_claim_cmd = on_command("活动阶段领取", aliases={"领取阶段奖励"}, priority=10, block=True)
activity_lottery_cmd = on_command("活动抽奖", priority=10, block=True)
activity_community_claim_cmd = on_command("共建领奖", priority=10, block=True)
activity_open_cmd = on_command("开启活动", permission=SUPERUSER, priority=5, block=True)
activity_close_cmd = on_command("关闭活动", permission=SUPERUSER, priority=5, block=True)

_ACTION_LABELS = {
    "lottery": "活动抽奖失败",
    "community": "共建领奖失败",
    "stage_claim": "活动阶段领取失败",
    "claim_all": "活动领取失败",
    "task_claim": "活动任务领取失败",
    "pass_claim": "活动战令领取失败",
    "sign": "活动签到失败",
    "rank_claim": "活动排行领取失败",
    "collect_exchange": "活动兑换失败",
    "collect_synthesis": "活动换字失败",
    "point_shop": "活动购买失败",
    "boss_attack": "活动讨伐失败",
    "boss_claim": "活动首领领奖失败",
}


def _command_context(event, bot, user_id: str | None = None):
    adapter = bot.adapter.get_name() if getattr(bot, "adapter", None) is not None else "nonebot"
    context = context_from_event(event, platform=adapter, bot=bot).to_command_context()
    return replace(
        context,
        user_id=str(user_id) if user_id is not None else context.user_id,
        message_id=command_message_id(event) or None,
    )


def _mutation_service() -> ActivityMutationCommandService:
    return ActivityMutationCommandService(activity_application)


async def _ensure_user(event) -> tuple[bool, dict | None, str]:
    valid, profile, hint = check_user(event, raise_profile_errors=True)
    return valid, profile, hint


async def send(bot, event, reply, action: str):
    content = reply.content
    text = content.plain
    if content.reason:
        logger.warning(
            "Activity mutation rejected: action=%s reason=%s subject=%s",
            action,
            content.reason,
            content.subject,
        )
        if content.reason != "legacy_rejection" and action not in {"config_open", "config_close", "boss_attack", "boss_claim"}:
            label = _ACTION_LABELS.get(action, action)
            text = result_failure(
                label,
                {"reason": content.reason, "subject": content.subject},
                messages=({} if reason_text(content.reason) else {content.reason: "\n".join(content.lines)}),
            )
    if action == "collect_synthesis":
        return await handle_send(bot, event, text, k1="背包", v1="活动背包")
    return await handle_send(bot, event, text)


async def execute(bot, event, action: str, query: str = "", *, user_id: str | None = None):
    reply = _mutation_service().execute(_command_context(event, bot, user_id), action, query)
    await send(bot, event, reply, action)
    return reply


async def _execute_player(bot, event, action: str, query: str = ""):
    await assign_bot(bot=bot, event=event)
    valid, profile, hint = await _ensure_user(event)
    if not valid:
        await handle_send(bot, event, hint, md_type="我要修仙")
        return
    await execute(bot, event, action, query, user_id=profile["user_id"])


@activity_lottery_cmd.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("活动抽奖")
async def activity_lottery(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    await _execute_player(bot, event, "lottery", args.extract_plain_text())


@activity_community_claim_cmd.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("共建领奖")
async def activity_community_claim(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    await _execute_player(bot, event, "community", args.extract_plain_text())


@activity_stage_claim_cmd.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("活动阶段领取")
async def activity_stage_claim(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    await _execute_player(bot, event, "stage_claim", args.extract_plain_text())


@activity_claim_cmd.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("活动领取")
async def activity_claim(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    await _execute_player(bot, event, "claim_all")


@activity_task_claim_cmd.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("活动任务领取")
async def activity_task_claim(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    await _execute_player(bot, event, "task_claim", args.extract_plain_text())


@activity_pass_claim_cmd.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("活动战令领取")
async def activity_pass_claim(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    await _execute_player(bot, event, "pass_claim", args.extract_plain_text())


@activity_sign_cmd.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("活动签到")
async def activity_sign(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    await _execute_player(bot, event, "sign")


@activity_rank_claim_cmd.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("活动排行领取")
async def activity_rank_claim(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    await _execute_player(bot, event, "rank_claim", args.extract_plain_text())


@activity_exchange_cmd.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("活动兑换")
async def activity_exchange(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    await _execute_player(bot, event, "collect_exchange", args.extract_plain_text())


@activity_synthesis_cmd.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("活动换字")
async def activity_synthesis(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    await _execute_player(bot, event, "collect_synthesis", args.extract_plain_text())


@activity_buy_cmd.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("活动购买")
async def activity_buy(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    await _execute_player(bot, event, "point_shop", args.extract_plain_text())


@activity_boss_atk_cmd.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("活动讨伐")
async def activity_boss_attack(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    await _execute_player(bot, event, "boss_attack", args.extract_plain_text())


@activity_boss_claim_cmd.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("活动首领领奖")
async def activity_boss_claim(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    await _execute_player(bot, event, "boss_claim", args.extract_plain_text())


@activity_open_cmd.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("开启活动")
async def activity_open(bot: Bot, event: MessageEvent, args: Message = CommandArg()):
    await assign_bot(bot=bot, event=event)
    await execute(bot, event, "config_open", args.extract_plain_text(), user_id=event.get_user_id())


@activity_close_cmd.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("关闭活动")
async def activity_close(bot: Bot, event: MessageEvent, args: Message = CommandArg()):
    await assign_bot(bot=bot, event=event)
    await execute(bot, event, "config_close", args.extract_plain_text(), user_id=event.get_user_id())


__all__ = [
    "activity_application", "activity_boss_atk_cmd", "activity_boss_claim_cmd", "activity_buy_cmd",
    "activity_claim_cmd", "activity_close_cmd", "activity_community_claim_cmd", "activity_exchange_cmd",
    "activity_lottery_cmd", "activity_open_cmd", "activity_pass_claim_cmd", "activity_rank_claim_cmd",
    "activity_sign_cmd", "activity_stage_claim_cmd", "activity_synthesis_cmd", "activity_task_claim_cmd",
    "_ensure_user", "execute", "send",
]
