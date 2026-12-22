"""NoneBot registration and delivery for dungeon team mutations."""

import logging
from dataclasses import replace

from nonebot.params import CommandArg

from ...features.dungeon.team_mutation_command_service import DungeonTeamMutationCommandService
from .command_guard import guard_command
from .context import context_from_event
from .cooldown import Cooldown, assign_bot
from .dungeon_team_delivery import notify_invitee
from .event_bridge import (
    Bot, GroupMessageEvent, PrivateMessageEvent, Message,
    command_message_id, get_at_user_id, get_chat_scene,
)
from .matchers import on_command
from .message_helpers import handle_send
from .player_checks import check_user


logger = logging.getLogger(__name__)
create_team_cmd = on_command("创建队伍", aliases={"新建队伍"}, priority=5, block=True)
invite_team_cmd = on_command("邀请组队", aliases={"邀请入队", "组队邀请"}, priority=5, block=True)
agree_team_cmd = on_command("同意组队", aliases={"加入队伍", "接受组队", "组队同意"}, priority=5, block=True)
reject_team_cmd = on_command("拒绝组队", aliases={"拒绝入队"}, priority=5, block=True)
leave_team_cmd = on_command("离开队伍", aliases={"退出队伍"}, priority=5, block=True)
kick_team_cmd = on_command("踢出队伍", aliases={"移除队员"}, priority=5, block=True)
disband_team_cmd = on_command("解散队伍", aliases={"解散组队"}, priority=5, block=True)
transfer_team_cmd = on_command("转移队长", aliases={"队长转让", "转让队长"}, priority=5, block=True)


def mutation_service():
    from ...features.dungeon.presentation import dungeon_commands as legacy

    class Profiles:
        def get_user_info_with_id(self, user_id):
            return legacy._sql_message().get_user_info_with_id(user_id)

        def get_user_info_with_name(self, name):
            return legacy._sql_message().get_user_info_with_name(name)

    return DungeonTeamMutationCommandService(
        legacy.dungeon_team_application, legacy.runtime_clock, Profiles(),
    )


def _context(bot, event, user_id):
    adapter = getattr(bot, "adapter", None)
    platform = adapter.get_name() if adapter is not None else "nonebot"
    context = context_from_event(event, platform=platform, bot=bot).to_command_context()
    return replace(
        context,
        user_id=str(user_id),
        group_id=str(getattr(event, "group_id", "") or "") or None,
        message_id=command_message_id(event) or None,
    )


async def send(bot, event, value):
    content = value.reply.content
    if content.reason:
        logger.warning("Dungeon team mutation rejected: reason=%s subject=%s", content.reason, content.subject)
    options = {}
    for index, (label, command) in enumerate(content.buttons, 1):
        options[f"k{index}"], options[f"v{index}"] = label, command
    return await handle_send(bot, event, "\n".join(content.lines), md_type="team", **options)


async def execute_player(bot, event, action, args=None):
    # Expiry notifications must use the account and scene that received the command.
    origin_bot_id = str(bot.self_id) if action == "invite" else ""
    origin_scene = get_chat_scene(event) if action == "invite" else None
    source_message_id = command_message_id(event)
    bot, _ = await assign_bot(bot=bot, event=event)
    valid, profile, hint = check_user(event)
    if not valid:
        await handle_send(bot, event, hint, md_type="我要修仙")
        return
    context = replace(_context(bot, event, profile["user_id"]), message_id=source_message_id or None)
    value = mutation_service().execute(
        context, action, args.extract_plain_text() if args is not None else "",
        target_id=get_at_user_id(args) if args is not None and action in {"invite", "kick", "transfer"} else "",
        actor_name=profile.get("user_name", ""), notification_bot_id=origin_bot_id,
        notification_scene=origin_scene,
    )
    await send(bot, event, value)
    if value.notify_target_id and isinstance(event, GroupMessageEvent):
        await notify_invitee(bot, value.notify_target_id, value.notify_message)
    return value


@create_team_cmd.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("创建队伍")
async def create_team_handler(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    await execute_player(bot, event, "create", args)
    await create_team_cmd.finish()


@invite_team_cmd.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("邀请组队")
async def invite_team_handler(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    await execute_player(bot, event, "invite", args)
    await invite_team_cmd.finish()


@agree_team_cmd.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("同意组队")
async def agree_team_handler(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    await execute_player(bot, event, "join")
    await agree_team_cmd.finish()


@reject_team_cmd.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("拒绝组队")
async def reject_team_handler(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    await execute_player(bot, event, "reject")
    await reject_team_cmd.finish()


@leave_team_cmd.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("离开队伍")
async def leave_team_handler(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    await execute_player(bot, event, "leave")
    await leave_team_cmd.finish()


@kick_team_cmd.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("踢出队伍")
async def kick_team_handler(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    await execute_player(bot, event, "kick", args)
    await kick_team_cmd.finish()


@disband_team_cmd.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("解散队伍")
async def disband_team_handler(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    await execute_player(bot, event, "disband")
    await disband_team_cmd.finish()


@transfer_team_cmd.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("转移队长")
async def transfer_team_handler(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    await execute_player(bot, event, "transfer", args)
    await transfer_team_cmd.finish()


__all__ = [
    "create_team_cmd", "invite_team_cmd", "agree_team_cmd", "reject_team_cmd",
    "leave_team_cmd", "kick_team_cmd", "disband_team_cmd", "transfer_team_cmd",
    "create_team_handler", "invite_team_handler", "agree_team_handler", "reject_team_handler",
    "leave_team_handler", "kick_team_handler", "disband_team_handler", "transfer_team_handler",
]
