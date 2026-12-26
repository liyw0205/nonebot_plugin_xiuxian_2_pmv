import logging
from dataclasses import replace

from ...features.dungeon.query_command_service import DungeonNavigationReply, DungeonQueryCommandService, STATUS_REJECTIONS
from .activity_messages import render_activity_message
from .command_guard import guard_command
from .context import context_from_event
from .cooldown import Cooldown, assign_bot
from .event_bridge import Bot, GroupMessageEvent, PrivateMessageEvent, command_message_id
from .matchers import on_command
from .message_helpers import handle_send, send_help_message
from .player_checks import check_user


logger = logging.getLogger(__name__)
view_team_cmd = on_command("查看队伍", aliases={"队伍信息", "我的队伍"}, priority=5, block=True)
help_team_cmd = on_command("队伍帮助", aliases={"组队帮助", "组队指令"}, priority=5, block=True)
dungeon_info = on_command("副本信息", aliases={"今日副本"}, priority=5, block=True)
dungeon_shop = on_command("副本商店", priority=5, block=True)
dungeon_status = on_command("我的副本状态", aliases={"副本状态", "我的副本信息"}, priority=5, block=True)
dungeon_explore_history = on_command(
    "我的副本记录", aliases={"副本记录", "副本探索记录"}, priority=5, block=True
)
help_dungeon_cmd = on_command("副本帮助", aliases={"副本指令"}, priority=5, block=True)


def query_service(action):
    if action in {"team_help", "dungeon_help"}:
        return DungeonQueryCommandService()
    # Effectful commands still own these bindings; do not create parallel managers or clocks.
    from ...features.dungeon.presentation import dungeon_commands as legacy

    return DungeonQueryCommandService(
        manager=legacy.dungeon_manager, team=legacy.dungeon_team_application,
        history=legacy.dungeon_explore_history_application,
        profile_lookup=lambda user_id: legacy._sql_message().get_user_info_with_id(user_id),
        timestamp=legacy.time.time, shop=legacy.DUNGEON_SHOP,
    )


def _context(bot, event, user_id=None):
    context = context_from_event(event, platform=bot.adapter.get_name(), bot=bot).to_command_context()
    return replace(
        context,
        user_id=str(user_id) if user_id is not None else context.user_id,
        message_id=command_message_id(event) or None,
    )


async def send(bot, event, value, action):
    content = value.content
    text = "\n".join(content.lines)
    if content.reason:
        logger.warning("Dungeon query rejected: reason=%s subject=%s", content.reason, content.subject)
        return await handle_send(bot, event, text)
    if isinstance(content, DungeonNavigationReply) and content.navigation:
        return await handle_send(
            bot, event, render_activity_message(content.navigation), native_markdown=True,
            fallback_msg=text, keyboard_rows=[list(content.buttons)],
        )
    options = {}
    for index, (label, command) in enumerate(content.buttons, 1):
        options[f"k{index}"], options[f"v{index}"] = label, command
    if action in {"team_help", "dungeon_help"}:
        return await send_help_message(bot, event, text, **options)
    return await handle_send(bot, event, text, md_type="team" if action == "team" else "副本", **options)


async def execute_player(bot, event, action):
    bot, _ = await assign_bot(bot=bot, event=event)
    valid, profile, hint = check_user(event)
    if not valid:
        await handle_send(bot, event, hint, md_type="我要修仙")
        return
    value = query_service(action).execute(_context(bot, event, profile["user_id"]), action)
    await send(bot, event, value, action)
    return value


async def execute_public(bot, event, action):
    bot, _ = await assign_bot(bot=bot, event=event)
    value = query_service(action).execute(_context(bot, event), action)
    await send(bot, event, value, action)


@view_team_cmd.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("查看队伍")
async def view_team_handler(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    await execute_player(bot, event, "team")
    await view_team_cmd.finish()


@help_team_cmd.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("队伍帮助")
async def help_team_cmd_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    await execute_public(bot, event, "team_help")
    await help_team_cmd.finish()


@help_dungeon_cmd.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("副本帮助")
async def help_dungeon_cmd_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    await execute_public(bot, event, "dungeon_help")
    await help_dungeon_cmd.finish()


@dungeon_info.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("副本信息")
async def handle_dungeon_info(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    await execute_public(bot, event, "info")
    await dungeon_info.finish()


@dungeon_shop.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("副本商店")
async def handle_dungeon_shop(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    await execute_public(bot, event, "shop")
    await dungeon_shop.finish()


@dungeon_status.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("我的副本状态", known_rejections=STATUS_REJECTIONS)
async def handle_dungeon_status(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    value = await execute_player(bot, event, "status")
    if value is not None and value.content.reason:
        return
    await dungeon_status.finish()


@dungeon_explore_history.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("我的副本记录")
async def dungeon_explore_history_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    await execute_player(bot, event, "history")
    await dungeon_explore_history.finish()


__all__ = [
    "view_team_cmd", "help_team_cmd", "help_dungeon_cmd", "dungeon_info", "dungeon_shop", "dungeon_status",
    "dungeon_explore_history", "view_team_handler", "help_team_cmd_", "help_dungeon_cmd_",
    "handle_dungeon_info", "handle_dungeon_shop", "handle_dungeon_status", "dungeon_explore_history_",
]
