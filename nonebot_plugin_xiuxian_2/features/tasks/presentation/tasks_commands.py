from ....compatibility.framework import CommandArg

from ....adapters.nonebot.event_bridge import Bot, GroupMessageEvent, Message, PrivateMessageEvent
from ....adapters.nonebot.matchers import on_command
from ....adapters.nonebot.cooldown import Cooldown, assign_bot
from ....adapters.nonebot.player_checks import check_user
from ....adapters.nonebot.message_helpers import handle_send
from ....adapters.nonebot.command_guard import guard_command
from ..task_data import task_manager
from ....infrastructure.ids import UUIDGenerator

runtime_ids = UUIDGenerator()


task_info = on_command("我的任务", aliases={"修仙任务", "任务列表"}, priority=6, block=True)
daily_task = on_command("每日任务", aliases={"今日任务"}, priority=6, block=True)
weekly_task = on_command("周常任务", aliases={"每周任务"}, priority=6, block=True)
claim_task = on_command("领取任务奖励", aliases={"任务奖励", "领取每日任务奖励", "领取周常任务奖励"}, priority=6, block=True)


def _parse_cycle(text: str) -> str | None:
    text = (text or "").strip()
    if any(key in text for key in ("每日", "日常", "今日")):
        return "daily"
    if any(key in text for key in ("周常", "每周", "本周")):
        return "weekly"
    return None


@task_info.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("我的任务")
async def task_info_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    """我的任务（默认即每日任务视图，不再把每日与周常塞成一长屏）"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    is_user, user_info, msg = check_user(event, raise_profile_errors=True)
    if not is_user:
        await handle_send(bot, event, msg, md_type="我要修仙")
        await task_info.finish()

    msg = task_manager.build_status_message(user_info["user_id"], "daily")
    await handle_send(
        bot,
        event,
        msg,
        md_type="修仙",
        k1="领取",
        v1="领取任务奖励 每日",
        k2="周常",
        v2="周常任务",
        k3="签到",
        v3="修仙签到",
    )
    await task_info.finish()


@daily_task.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("每日任务")
async def daily_task_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    is_user, user_info, msg = check_user(event, raise_profile_errors=True)
    if not is_user:
        await handle_send(bot, event, msg, md_type="我要修仙")
        await daily_task.finish()

    msg = task_manager.build_status_message(user_info["user_id"], "daily")
    await handle_send(
        bot,
        event,
        msg,
        md_type="修仙",
        k1="领取",
        v1="领取任务奖励 每日",
        k2="周常",
        v2="周常任务",
        k3="签到",
        v3="修仙签到",
    )
    await daily_task.finish()


@weekly_task.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("周常任务")
async def weekly_task_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    is_user, user_info, msg = check_user(event, raise_profile_errors=True)
    if not is_user:
        await handle_send(bot, event, msg, md_type="我要修仙")
        await weekly_task.finish()

    msg = task_manager.build_status_message(user_info["user_id"], "weekly")
    await handle_send(
        bot,
        event,
        msg,
        md_type="修仙",
        k1="领取",
        v1="领取任务奖励 周常",
        k2="每日",
        v2="每日任务",
        k3="BOSS",
        v3="查询世界BOSS",
    )
    await weekly_task.finish()


@claim_task.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("任务奖励领取失败", known_rejections=(
    "task_claim_inventory_write_rejected", "task_claim_progress_write_rejected",
    "task_claim_reservation_write_rejected", "task_claim_receipt_write_rejected",
))
async def claim_task_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    is_user, user_info, msg = check_user(event, raise_profile_errors=True)
    if not is_user:
        await handle_send(bot, event, msg, md_type="我要修仙")
        await claim_task.finish()

    arg_text = args.extract_plain_text()
    cycle = _parse_cycle(arg_text) or _parse_cycle(str(event.message))
    user_id = str(user_info["user_id"])
    event_id = str(getattr(event, "message_id", "") or getattr(event, "id", "") or "").strip()
    operation_id = f"task-reward-claim:{user_id}:{event_id or runtime_ids.new_id()}"
    msg = task_manager.claim_rewards(operation_id, user_id, cycle)
    await handle_send(
        bot,
        event,
        msg,
        md_type="修仙",
        k1="任务",
        v1="我的任务",
        k2="每日",
        v2="每日任务",
        k3="周常",
        v3="周常任务",
    )
    await claim_task.finish()
