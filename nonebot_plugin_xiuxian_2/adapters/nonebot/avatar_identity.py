from dataclasses import replace
import logging

from ...features.info.avatar_identity_service import AvatarIdentityCommandService
from .command_guard import guard_command
from .context import context_from_event
from .cooldown import Cooldown, assign_bot
from .event_bridge import (
    Bot, GroupMessageEvent, PrivateMessageEvent, Message, command_message_id, is_group_event,
)
from .matchers import on_command
from .message_helpers import handle_send
from ...features.admin.impersonation_state import get_impersonating_target
from ...compatibility.framework import CommandArg


logger = logging.getLogger(__name__)
avatar_switch_cmd = on_command("身外化身", priority=5, block=True)
my_id_cmd = on_command("我的ID", aliases={"我的id", "myid", "id"}, priority=5, block=True)


def identity_service() -> AvatarIdentityCommandService:
    # Preserve the established application, clock and initialization bindings.
    from ...features.info.presentation import avatar as legacy

    return AvatarIdentityCommandService(
        legacy._player_avatar_application(), profile_lookup=legacy.get_user_profile,
        initialize=legacy.init_avatar_if_needed, toggle=legacy.toggle_avatar,
    )


def _context(bot, event):
    context = context_from_event(event, platform=bot.adapter.get_name(), bot=bot).to_command_context()
    return replace(context, user_id=str(event.get_user_id()),
                   message_id=command_message_id(event) or None)


@avatar_switch_cmd.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("身外化身")
async def avatar_switch_cmd_(
    bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg(),
):
    bot, _ = await assign_bot(bot=bot, event=event)
    result = identity_service().switch(_context(bot, event), args.extract_plain_text().strip())
    if result.content.reason:
        logger.warning("Avatar switch rejected: reason=%s subject=%s",
                       result.content.reason, result.content.subject)
    await handle_send(bot, event, result.content.plain)
    await avatar_switch_cmd.finish()


@my_id_cmd.handle(parameterless=[Cooldown(cd_time=0)])
async def my_id_cmd_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    bot, _ = await assign_bot(bot=bot, event=event)
    real_user_id = str(event.get_user_id())
    group_label = str(event.group_id) if is_group_event(event) else "私聊无群号"
    impersonated_id = get_impersonating_target(real_user_id)
    result = identity_service().query(
        _context(bot, event),
        group_label=group_label,
        impersonated_id=impersonated_id,
    )
    await handle_send(bot, event, result.content.plain)
    await my_id_cmd.finish()


__all__ = ["identity_service", "avatar_switch_cmd", "avatar_switch_cmd_", "my_id_cmd", "my_id_cmd_"]
