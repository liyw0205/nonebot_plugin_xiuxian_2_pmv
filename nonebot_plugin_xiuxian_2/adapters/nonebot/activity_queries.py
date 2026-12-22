import logging
from dataclasses import replace

from nonebot.params import CommandArg
from nonebot.permission import SUPERUSER

from ...core.messaging import TextReply
from ...features.activity.messages import ActivityMessage
from ...features.activity.query_command_service import ActivityQueryCommandService
from .command_guard import guard_command
from .context import context_from_event
from .cooldown import Cooldown, assign_bot
from .event_bridge import Bot, GroupMessageEvent, Message, MessageEvent, PrivateMessageEvent, command_message_id
from .activity_messages import render_activity_message
from .markdown import strip_md_command_links
from .matchers import on_command
from .message_helpers import handle_send, send_help_message
from .player_checks import check_user


logger = logging.getLogger(__name__)
activity_help_cmd = on_command("活动帮助", priority=7, block=True)
activity_manage_cmd = on_command("活动管理", permission=SUPERUSER, priority=5, block=True)
activity_info_cmd = on_command("活动", aliases={"活动信息", "活动进度", "活动日程"}, priority=10, block=True)
activity_center_cmd = on_command("活动中心", aliases={"活动大厅"}, priority=10, block=True)
activity_rewards_cmd = on_command("活动奖励", priority=10, block=True)
activity_tasks_cmd = on_command("活动任务", aliases={"活动目标", "活动日常"}, priority=10, block=True)
activity_pass_cmd = on_command("活动战令", aliases={"活动通行证", "活动活跃"}, priority=10, block=True)
activity_gameplay_cmd = on_command("活动玩法", priority=10, block=True)
activity_rank_cmd = on_command("活动排行", priority=10, block=True)
activity_bag_cmd = on_command("活动背包", aliases={"活动字牌", "集字背包"}, priority=10, block=True)
activity_points_cmd = on_command("活动积分", aliases={"积分活动"}, priority=10, block=True)
activity_shop_cmd = on_command("活动商店", aliases={"积分商店"}, priority=10, block=True)
activity_boss_cmd = on_command("活动首领", aliases={"活动BOSS", "活动Boss"}, priority=10, block=True)
activity_boss_rank_cmd = on_command("活动首领排行", aliases={"活动BOSS排行", "首领伤害榜"}, priority=10, block=True)
activity_stage_cmd = on_command("活动阶段", priority=10, block=True)
activity_community_cmd = on_command("活动共建", priority=10, block=True)


def query_service():
    from ...features.activity.presentation import activity_commands as legacy

    return ActivityQueryCommandService(legacy.activity_application.read_model,
                                       help_text=legacy.ACTIVITY_HELP, manage_text=legacy.ACTIVITY_MANAGE_HELP)


def render_message(content):
    if isinstance(content, ActivityMessage):
        return render_activity_message(content)
    return "\n".join(content.lines)


async def send(bot, event, reply, action):
    content = reply.content
    text = render_message(content)
    if isinstance(content, TextReply) and content.reason:
        logger.warning("Activity query rejected: reason=%s subject=%s", content.reason, content.subject)
        return await handle_send(bot, event, text, md_type="我要修仙")
    if action in {"help", "manage"}:
        options = {}
        for index, (label, command) in enumerate(content.buttons, 1):
            options[f"k{index}"], options[f"v{index}"] = label, command
        return await send_help_message(bot, event, text, **options)
    if action in {"pass", "points"}:
        return await handle_send(bot, event, text)
    fallback = text if action in {"info", "tasks"} else strip_md_command_links(text)
    return await handle_send(bot, event, text, native_markdown=True, fallback_msg=fallback)


async def execute(bot, event, action, text="", *, user_id=None):
    context = context_from_event(event, platform=bot.adapter.get_name(), bot=bot).to_command_context()
    context = replace(context, user_id=str(user_id) if user_id is not None else None,
                      message_id=command_message_id(event) or None)
    reply = query_service().execute(context, action, text)
    await send(bot, event, reply, action)
    return reply


@activity_help_cmd.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("活动帮助")
async def help_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    await assign_bot(bot=bot, event=event)
    await execute(bot, event, "help")


@activity_manage_cmd.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("活动管理")
async def manage_(bot: Bot, event: MessageEvent):
    await assign_bot(bot=bot, event=event)
    await execute(bot, event, "manage")


@activity_info_cmd.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("活动")
async def info_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    await assign_bot(bot=bot, event=event)
    valid, profile, hint = check_user(event)
    if not valid:
        await handle_send(bot, event, hint, md_type="我要修仙")
        return
    await execute(bot, event, "info", user_id=profile["user_id"])


@activity_center_cmd.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("活动中心")
async def center_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    await assign_bot(bot=bot, event=event)
    valid, profile, _ = check_user(event)
    await execute(bot, event, "center", user_id=profile["user_id"] if valid else None)


@activity_stage_cmd.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("活动阶段")
async def stage_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    await assign_bot(bot=bot, event=event)
    valid, profile, _ = check_user(event)
    await execute(bot, event, "stage", user_id=profile["user_id"] if valid else None)


@activity_rewards_cmd.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("活动奖励")
async def rewards_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    await assign_bot(bot=bot, event=event)
    valid, profile, _ = check_user(event)
    await execute(bot, event, "rewards", user_id=profile["user_id"] if valid else None)


@activity_tasks_cmd.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("活动任务")
async def tasks_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    await assign_bot(bot=bot, event=event)
    valid, profile, _ = check_user(event)
    await execute(bot, event, "tasks", user_id=profile["user_id"] if valid else None)


@activity_pass_cmd.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("活动战令")
async def pass_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    await assign_bot(bot=bot, event=event)
    valid, profile, hint = check_user(event)
    if not valid:
        await handle_send(bot, event, hint, md_type="我要修仙")
        return
    await execute(bot, event, "pass", user_id=profile["user_id"])


@activity_gameplay_cmd.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("活动玩法")
async def gameplay_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    await assign_bot(bot=bot, event=event)
    valid, profile, _ = check_user(event)
    await execute(bot, event, "gameplay", user_id=profile["user_id"] if valid else None)


@activity_rank_cmd.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("活动排行")
async def rank_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    await assign_bot(bot=bot, event=event)
    valid, profile, _ = check_user(event)
    await execute(bot, event, "rank", args.extract_plain_text(), user_id=profile["user_id"] if valid else None)


@activity_bag_cmd.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("活动背包")
async def bag_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    await assign_bot(bot=bot, event=event)
    valid, profile, hint = check_user(event)
    if not valid:
        await handle_send(bot, event, hint, md_type="我要修仙")
        return
    await execute(bot, event, "bag", user_id=profile["user_id"])


@activity_points_cmd.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("活动积分")
async def points_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    await assign_bot(bot=bot, event=event)
    valid, profile, hint = check_user(event)
    if not valid:
        await handle_send(bot, event, hint, md_type="我要修仙")
        return
    await execute(bot, event, "points", user_id=profile["user_id"])


@activity_shop_cmd.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("活动商店")
async def shop_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    await assign_bot(bot=bot, event=event)
    valid, profile, hint = check_user(event)
    if not valid:
        await handle_send(bot, event, hint, md_type="我要修仙")
        return
    await execute(bot, event, "shop", user_id=profile["user_id"])


@activity_boss_cmd.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("活动首领")
async def boss_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    await assign_bot(bot=bot, event=event)
    await execute(bot, event, "boss", user_id=event.get_user_id())


@activity_boss_rank_cmd.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("活动首领排行")
async def boss_rank_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    await assign_bot(bot=bot, event=event)
    await execute(bot, event, "boss_rank")


@activity_community_cmd.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("活动共建")
async def community_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    await assign_bot(bot=bot, event=event)
    valid, profile, _ = check_user(event)
    await execute(bot, event, "community", args.extract_plain_text(), user_id=profile["user_id"] if valid else None)
