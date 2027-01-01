"""修仙绑定QQ号 command matcher."""

from __future__ import annotations

import asyncio

from ...compatibility.framework import CommandArg
from .command_guard import guard_command
from .cooldown import Cooldown
from .event_bridge import Bot, GroupMessageEvent, Message, PrivateMessageEvent, get_user_id
from .matchers import on_command
from .message_helpers import handle_send


qq_identity_bind_cmd = on_command("修仙绑定QQ号", aliases={"绑定QQ号"}, priority=5, block=True)


def resolve_qq_appid(bot: Bot) -> str:
    """Return the official bot appid (QQ_BOTS id / bot.self_id)."""
    appid = str(getattr(bot, "self_id", "") or "").strip()
    try:
        from nonebot import get_driver
        qq_bots = getattr(get_driver().config, "qq_bots", None)
        if isinstance(qq_bots, str):
            import json
            try:
                qq_bots = json.loads(qq_bots)
            except Exception:
                qq_bots = []
        if isinstance(qq_bots, dict):
            qq_bots = [qq_bots]
        for item in qq_bots or []:
            value = item.get("id") if isinstance(item, dict) else getattr(item, "id", None)
            if value and str(value) == appid:
                return str(value)
        for item in qq_bots or []:
            value = item.get("id") if isinstance(item, dict) else getattr(item, "id", None)
            if value:
                return str(value)
    except Exception:
        pass
    return appid


def raw_openid_of_event(event: object) -> str:
    """Extract the official-bot openid (never the mapped QQ gameplay ID)."""
    if getattr(event, "xiuxian_bound_user_id", None):
        # Already mapped; read original author openid below.
        pass
    author = getattr(event, "author", None)
    for attr in ("member_openid", "user_openid"):
        value = getattr(author, attr, None)
        if value:
            return str(value)
    author_id = getattr(author, "id", None)
    if author_id:
        return str(author_id)
    user_openid = getattr(event, "user_openid", None)
    if user_openid and not str(user_openid).isdigit():
        return str(user_openid)
    return str(getattr(event, "openid", "") or get_user_id(event) or "").strip()


@qq_identity_bind_cmd.handle(parameterless=[Cooldown(cd_time=2)])
@guard_command("修仙绑定QQ号")
async def qq_identity_bind_cmd_(
    bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg(),
):
    from ...features.info.qq_identity_service import QqIdentityService

    raw_openid = raw_openid_of_event(event)
    appid = resolve_qq_appid(bot)
    argument = args.extract_plain_text().strip()
    service = QqIdentityService()
    ok, text = await asyncio.to_thread(
        service.handle, raw_openid=raw_openid, appid=appid, argument=argument
    )
    await handle_send(bot, event, text)
    await qq_identity_bind_cmd.finish()


__all__ = ["qq_identity_bind_cmd", "qq_identity_bind_cmd_", "raw_openid_of_event", "resolve_qq_appid"]
