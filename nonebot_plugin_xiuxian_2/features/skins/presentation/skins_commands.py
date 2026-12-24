"""皮肤系统玩家指令。

- 皮肤背包 / 皮肤列表 / 使用皮肤 / 使用默认皮肤
- 皮肤兑换（世界BOSS积分、通天塔积分）
- 赠送皮肤（仅超级用户，用于活动奖励发放）
- 皮肤帮助
"""
from __future__ import annotations

from typing import Any

from ....adapters.nonebot.matchers import on_command
from ....adapters.nonebot.cooldown import assign_bot, Cooldown
from ....adapters.nonebot.event_bridge import (
    Bot,
    GroupMessageEvent,
    Message,
    PrivateMessageEvent,
    get_at_user_id,
)
from ....adapters.nonebot.message_helpers import handle_send
from ....adapters.nonebot.player_checks import check_user
from ....adapters.nonebot.command_guard import guard_command
from ....compatibility.framework import CommandArg, SUPERUSER
from ....core.errors import DomainError
from ....core.player_reasons import reason_text
from ....infrastructure.database.game_storage import XiuxianDateManage
from ....paths import get_paths
from ..application import SkinApplication
from ..data import (
    CATEGORY_LABELS,
    CATEGORY_NAMES,
    find_skin,
    resolve_category,
)
from ..activity_rewards import sync_activity_rewards
from .skins_messages import (
    default_skin_result_message,
    equip_result_message,
    exchange_result_message,
    grant_result_message,
    render_bag,
    render_catalog,
    render_exchange_list,
)

_sql_message_instance: XiuxianDateManage | None = None
skin_application = SkinApplication(get_paths().player_db)
_skin_game_database = get_paths().game_db


def configure_skin_game_database(database: str | Any) -> None:
    global _skin_game_database
    _skin_game_database = database


def _inventory(user_id: str) -> dict[str, Any]:
    sync_activity_rewards(skin_application, str(user_id), game_database=_skin_game_database)
    return skin_application.inventory(str(user_id))


async def _skin_action_error(bot: Bot, event: Any, exc: DomainError) -> None:
    reason = str(exc.details.get("reason") or exc.code or "")
    message = (
        {
            "operation_payload_conflict": "这条指令已经用于另一项皮肤操作，请重新发送新的指令。",
            "skin_unlock_write_rejected": "皮肤记录未能保存，本次操作已撤销，请稍后重试。",
            "skin_operation_write_rejected": "皮肤操作记录未能保存，本次操作已撤销，请稍后重试。",
            "skin_equip_write_rejected": "皮肤装备状态未能保存，本次更换已取消，请稍后重试。",
        }.get(reason)
        or reason_text(reason)
        or "皮肤操作未完成，本次未扣除积分，请稍后重试。"
    )
    await handle_send(bot, event, message, md_type="皮肤")


def _sql_message() -> XiuxianDateManage:
    global _sql_message_instance
    if _sql_message_instance is None:
        _sql_message_instance = XiuxianDateManage()
    return _sql_message_instance


def configure_skin_application(application: SkinApplication) -> None:
    """Allow the composition root/tests to inject a skin application."""
    global skin_application
    skin_application = application


def _operation_id(event: Any, action: str, user_id: str, skin_id: int) -> str:
    message_id = str(
        getattr(event, "message_id", "") or getattr(event, "id", "") or ""
    ).strip()
    if not message_id:
        from ....infrastructure.ids import UUIDGenerator

        message_id = UUIDGenerator().new_id()
    return f"skin-{action}:{user_id}:{skin_id}:{message_id}"


SKIN_HELP = (
    "**🧥 皮肤帮助**\n"
    "---\n"
    "**指令**\n"
    "- 皮肤背包\n"
    "> 查看已拥有、已装备与未拥有的皮肤\n"
    "- 皮肤列表 [类别/页码]\n"
    "> 查看皮肤目录、来源与效果，可按类别筛选\n"
    "- 使用皮肤 名称/ID\n"
    "> 装备一款皮肤；主题会同时装备多个类别\n"
    "- 使用默认皮肤 [类别/名称/ID]\n"
    "> 取消对应类别；不带参数时取消全部\n"
    "- 皮肤兑换 名称/ID\n"
    "> 用世界BOSS积分或通天塔积分兑换皮肤\n"
    "- 赠送皮肤 名称/ID [用户/@用户]\n"
    "> 仅超级用户，用于活动奖励发放\n"
    "\n**皮肤类别**\n"
    "> " + "、".join(CATEGORY_LABELS[name] for name in CATEGORY_NAMES) + "\n"
    "\n**来源**\n"
    "> 称号奖励：解锁绑定称号后，打开皮肤背包会自动补发\n"
    "> 活动奖励：累计完成 7 次活动签到自动获得【桃花源记】，也可由管理员赠送\n"
    "> 玩法商店：使用世界BOSS或通天塔积分通过【皮肤兑换】获取\n"
)


skin_bag_cmd = on_command("皮肤背包", priority=5, block=True)
skin_list_cmd = on_command("皮肤列表", priority=5, block=True)
skin_equip_cmd = on_command("使用皮肤", priority=5, block=True)
skin_default_cmd = on_command("使用默认皮肤", priority=5, block=True)
skin_exchange_cmd = on_command("皮肤兑换", priority=5, block=True)
skin_grant_cmd = on_command("赠送皮肤", permission=SUPERUSER, priority=5, block=True)
skin_help_cmd = on_command("皮肤帮助", priority=15, block=True)


@skin_bag_cmd.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("皮肤背包")
async def skin_bag_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    bot, _ = await assign_bot(bot=bot, event=event)
    is_user, user_info, message = check_user(event)
    if not is_user:
        await handle_send(bot, event, message, md_type="我要修仙")
        await skin_bag_cmd.finish()
    state = _inventory(user_info["user_id"])
    await handle_send(
        bot,
        event,
        render_bag(state, skin_application.catalog()),
        md_type="皮肤",
        k1="列表",
        v1="皮肤列表",
        k2="兑换",
        v2="皮肤兑换",
        k3="帮助",
        v3="皮肤帮助",
    )
    await skin_bag_cmd.finish()


@skin_list_cmd.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("皮肤列表")
async def skin_list_(
    bot: Bot,
    event: GroupMessageEvent | PrivateMessageEvent,
    args: Message = CommandArg(),
):
    bot, _ = await assign_bot(bot=bot, event=event)
    is_user, user_info, message = check_user(event)
    if not is_user:
        await handle_send(bot, event, message, md_type="我要修仙")
        await skin_list_cmd.finish()
    plain = args.extract_plain_text().strip()
    category = None
    page = 1
    if plain:
        if plain.isdigit():
            page = int(plain)
        else:
            category = resolve_category(plain)
            if category is None:
                await handle_send(
                    bot,
                    event,
                    "未找到该皮肤类别。可用类别："
                    + "、".join(CATEGORY_LABELS[name] for name in CATEGORY_NAMES),
                )
                await skin_list_cmd.finish()
    state = _inventory(user_info["user_id"])
    text, _ = render_catalog(
        skin_application.catalog(),
        owned=state["owned"],
        equipped=state["equipped"],
        page=page,
        category=category,
    )
    await handle_send(
        bot,
        event,
        text,
        md_type="皮肤",
        k1="背包",
        v1="皮肤背包",
        k2="兑换",
        v2="皮肤兑换",
        k3="帮助",
        v3="皮肤帮助",
    )
    await skin_list_cmd.finish()


@skin_equip_cmd.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("使用皮肤")
async def skin_equip_(
    bot: Bot,
    event: GroupMessageEvent | PrivateMessageEvent,
    args: Message = CommandArg(),
):
    bot, _ = await assign_bot(bot=bot, event=event)
    is_user, user_info, message = check_user(event)
    if not is_user:
        await handle_send(bot, event, message, md_type="我要修仙")
        await skin_equip_cmd.finish()
    plain = args.extract_plain_text().strip()
    if not plain:
        await handle_send(bot, event, "用法：使用皮肤 名称/ID\n示例：使用皮肤 剑心通明")
        await skin_equip_cmd.finish()
    user_id = str(user_info["user_id"])
    skin = find_skin(plain)
    if skin is None:
        result = skin_application.equip_skin(user_id, plain)
    else:
        try:
            result = skin_application.equip_skin(
                user_id, plain, operation_id=_operation_id(event, "equip", user_id, skin.id)
            )
        except DomainError as exc:
            await _skin_action_error(bot, event, exc)
            await skin_equip_cmd.finish()
    await handle_send(
        bot,
        event,
        equip_result_message(result),
        md_type="皮肤",
        k1="列表",
        v1="皮肤列表",
        k2="默认",
        v2="使用默认皮肤",
        k3="帮助",
        v3="皮肤帮助",
    )
    await skin_equip_cmd.finish()


@skin_default_cmd.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("使用默认皮肤")
async def skin_default_(
    bot: Bot,
    event: GroupMessageEvent | PrivateMessageEvent,
    args: Message = CommandArg(),
):
    bot, _ = await assign_bot(bot=bot, event=event)
    is_user, user_info, message = check_user(event)
    if not is_user:
        await handle_send(bot, event, message, md_type="我要修仙")
        await skin_default_cmd.finish()
    plain = args.extract_plain_text().strip()
    user_id = str(user_info["user_id"])
    try:
        result = skin_application.use_default_skin(
            user_id,
            plain or None,
            operation_id=_operation_id(event, "default", user_id, 0),
        )
    except DomainError as exc:
        await _skin_action_error(bot, event, exc)
        await skin_default_cmd.finish()
    await handle_send(
        bot,
        event,
        default_skin_result_message(result),
        md_type="皮肤",
        k1="列表",
        v1="皮肤列表",
        k2="背包",
        v2="皮肤背包",
        k3="帮助",
        v3="皮肤帮助",
    )
    await skin_default_cmd.finish()


@skin_exchange_cmd.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("皮肤兑换")
async def skin_exchange_(
    bot: Bot,
    event: GroupMessageEvent | PrivateMessageEvent,
    args: Message = CommandArg(),
):
    bot, _ = await assign_bot(bot=bot, event=event)
    is_user, user_info, message = check_user(event)
    if not is_user:
        await handle_send(bot, event, message, md_type="我要修仙")
        await skin_exchange_cmd.finish()
    user_id = user_info["user_id"]
    plain = args.extract_plain_text().strip()
    if not plain:
        state = _inventory(user_id)
        await handle_send(
            bot,
            event,
            render_exchange_list(skin_application.catalog(), state["owned"]),
            md_type="皮肤",
            k1="背包",
            v1="皮肤背包",
            k2="列表",
            v2="皮肤列表",
            k3="帮助",
            v3="皮肤帮助",
        )
        await skin_exchange_cmd.finish()
    skin = find_skin(plain)
    if skin is None:
        await handle_send(bot, event, "未找到该皮肤，请用【皮肤列表】查看可用的 ID 与名称。")
        await skin_exchange_cmd.finish()
    if skin.exchange is None:
        await handle_send(
            bot,
            event,
            f"皮肤【{skin.name}】不支持积分兑换，可通过称号奖励或活动奖励获得。",
        )
        await skin_exchange_cmd.finish()
    try:
        result = skin_application.exchange_skin(
            operation_id=_operation_id(event, "exchange", user_id, skin.id),
            user_id=user_id,
            skin_ref=skin.id,
        )
    except DomainError as exc:
        await _skin_action_error(bot, event, exc)
        await skin_exchange_cmd.finish()
    await handle_send(
        bot,
        event,
        exchange_result_message(result),
        md_type="皮肤",
        k1="列表",
        v1="皮肤列表",
        k2="背包",
        v2="皮肤背包",
        k3="帮助",
        v3="皮肤帮助",
    )
    await skin_exchange_cmd.finish()


@skin_grant_cmd.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("赠送皮肤")
async def skin_grant_(
    bot: Bot,
    event: GroupMessageEvent | PrivateMessageEvent,
    args: Message = CommandArg(),
):
    bot, _ = await assign_bot(bot=bot, event=event)
    plain = args.extract_plain_text().strip()
    if not plain:
        await handle_send(
            bot,
            event,
            "用法：赠送皮肤 名称/ID [用户/@用户/用户ID]\n示例：赠送皮肤 桃花源记 @道友",
        )
        await skin_grant_cmd.finish()
    skin_match = next(
        (candidate for candidate in skin_application.catalog() if plain.startswith(f"{candidate.name} ") or plain == candidate.name),
        None,
    )
    parts = plain.split(maxsplit=1)
    skin = skin_match or find_skin(parts[0])
    if skin is None:
        await handle_send(bot, event, f"皮肤不存在：{parts[0]}")
        await skin_grant_cmd.finish()
    target_argument = plain[len(skin.name):].strip() if plain.startswith(skin.name) else (parts[1] if len(parts) > 1 else "")

    at_qq = get_at_user_id(args)
    target = target_argument or None
    target_user = None
    if at_qq:
        target_user = _sql_message().get_user_info_with_id(at_qq)
    elif target:
        target_user = _sql_message().get_user_info_with_id(target) or _sql_message().get_user_info_with_name(target)
    else:
        _, me, _ = check_user(event)
        target_user = me
    if not target_user:
        await handle_send(bot, event, "未找到目标用户（或对方未踏入修仙界）。")
        await skin_grant_cmd.finish()

    target_id = str(target_user["user_id"])
    target_label = str(target_user.get("user_name") or target_id)
    try:
        result = skin_application.grant_skin(
            operation_id=_operation_id(event, "grant", target_id, skin.id),
            user_id=target_id,
            skin_ref=skin.id,
            source="admin",
        )
    except DomainError as exc:
        await _skin_action_error(bot, event, exc)
        await skin_grant_cmd.finish()
    await handle_send(
        bot,
        event,
        grant_result_message(result, target_label=target_label),
        md_type="皮肤",
        k1="列表",
        v1="皮肤列表",
        k2="背包",
        v2="皮肤背包",
        k3="帮助",
        v3="皮肤帮助",
    )
    await skin_grant_cmd.finish()


@skin_help_cmd.handle(parameterless=[Cooldown(cd_time=0)])
async def skin_help_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    bot, _ = await assign_bot(bot=bot, event=event)
    await handle_send(bot, event, SKIN_HELP, md_type="皮肤")
    await skin_help_cmd.finish()


__all__ = [
    "SKIN_HELP",
    "configure_skin_application",
    "skin_application",
    "skin_bag_",
    "skin_bag_cmd",
    "skin_default_",
    "skin_default_cmd",
    "skin_equip_",
    "skin_equip_cmd",
    "skin_exchange_",
    "skin_exchange_cmd",
    "skin_grant_",
    "skin_grant_cmd",
    "skin_help_",
    "skin_help_cmd",
    "skin_list_",
    "skin_list_cmd",
]
