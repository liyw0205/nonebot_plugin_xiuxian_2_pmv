from ....compatibility.framework import logger
from ....core.errors import ConflictError
from ....adapters.nonebot.command_guard import guard_command
from ..command_application import BegCommandApplication
from ..command_replies import render_beg_reply
from ....infrastructure.ids import UUIDGenerator
from ....paths import get_paths
from ....adapters.nonebot.event_bridge import Bot, GroupMessageEvent, PrivateMessageEvent, get_chat_scene
from ....adapters.nonebot.markdown import build_md_command_link, strip_md_command_links
from ....adapters.nonebot.matchers import on_command
from ....infrastructure.config.main import XiuConfig
from ....infrastructure.config.game_catalog import jsondata
from ....infrastructure.config.item_catalog import Items
from ....adapters.nonebot.cooldown import assign_bot, Cooldown
from ....adapters.nonebot.player_checks import check_user
from ....adapters.nonebot.message_helpers import handle_send
from ....adapters.nonebot.message_helpers import send_help_message


beg_command_application = BegCommandApplication(
    get_paths().game_db,
    XiuConfig,
    jsondata.level_data,
    lambda: Items().get_data_by_item_id("18052"),
)
runtime_ids = UUIDGenerator()

beg_stone = on_command("仙途奇缘", priority=7, block=True)
beg_help = on_command("仙途奇缘帮助", priority=7, block=True)
novice = on_command("新手礼包", priority=7, block=True)


@beg_help.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("仙途奇缘帮助", send=handle_send)
async def beg_help_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    result = beg_command_application.execute(action="help")
    message = render_beg_reply(result)
    await send_help_message(
        bot, event, message,
        k1="奇缘", v1="仙途奇缘",
        k2="礼包", v2="新手礼包",
        k3="存档", v3="我的修仙信息",
    )
    await beg_help.finish()


@beg_stone.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("仙途奇缘", send=handle_send, known_rejections=("beg_daily_receipt_write_rejected",))
async def beg_stone_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    is_user, user_info, message = check_user(event)
    if not is_user:
        await handle_send(bot, event, message, md_type="我要修仙")
        await beg_stone.finish()
        return
    user_id = str(user_info["user_id"])
    event_id = str(getattr(event, "message_id", "") or getattr(event, "id", "") or "").strip()
    operation_id = f"beg-daily:{event_id}:{user_id}" if event_id else f"beg-daily:{runtime_ids.new_id()}:{user_id}"
    try:
        result = beg_command_application.execute(
            operation_id=operation_id, user_id=user_id, action="daily_settle",
        )
        message = render_beg_reply(result)
    except ConflictError:
        await handle_send(bot, event, "领取失败：请求冲突，请勿重复提交。")
        return
    await handle_send(bot, event, message)
    await beg_stone.finish()


def _novice_reward_name(reward):
    name = reward["name"]
    ordinary = {
        "技能", "装备", "功法", "辅修功法", "神通", "身法", "瞳术", "法器", "防具",
        "丹药", "合成丹药", "药材", "炼丹炉", "聚灵旗", "神物", "特殊物品", "特殊道具", "礼包",
    }
    if (
        type(reward.get("id")) is not int or reward["id"] <= 0 or reward.get("type") not in ordinary
        or name.startswith("未知") or name.isdigit()
        or name in {"无", "历史奖励", "灵石", "修为", "积分", "活动积分", "补偿"}
    ):
        return name
    # 与「查看效果」走同一名称解析，避免同名物品指向错误的 ID。
    try:
        item_id, item = Items().get_data_by_item_name(name)
        if (item_id != reward["id"] or item_id == 15053 or not item
                or item.get("name") != name or item.get("item_type") not in ordinary):
            return name
        return build_md_command_link(name, f"查看效果 {name}")
    except Exception as exc:
        logger.warning("新手礼包物品查询失败，保留原名：{}", type(exc).__name__)
        return name


@novice.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("新手礼包", send=handle_send,
               known_rejections=("novice_receipt_write_rejected", "novice_reward_write_rejected"))
async def novice_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    is_user, user_info, message = check_user(event)
    if not is_user:
        await handle_send(bot, event, message, md_type="我要修仙")
        await novice.finish()
        return
    user_id = str(user_info["user_id"])
    event_id = str(getattr(event, "message_id", "") or getattr(event, "id", "") or "").strip()
    operation_id = f"novice-gift:{event_id}:{user_id}" if event_id else f"novice-gift:{runtime_ids.new_id()}:{user_id}"
    try:
        result = beg_command_application.execute(
            operation_id=operation_id, user_id=user_id, action="novice_claim",
        )
        message = render_beg_reply(result)
    except ConflictError:
        await handle_send(bot, event, "领取失败：请求冲突，请勿重复提交。", md_type="修仙")
        return
    buttons = (("签到", "修仙签到"), ("日常", "日常"), ("悬赏", "悬赏令查看"), ("帮助", "修仙帮助"))
    markdown = message
    if result.get("rewards") and get_chat_scene(event) in ("group", "private"):
        markdown = render_beg_reply(result, reward_name=_novice_reward_name)
    if markdown != message:
        navigation = " | ".join(build_md_command_link(label, command) for label, command in buttons)
        await handle_send(
            bot, event, f"{markdown}\n\n---\n{navigation}",
            native_markdown=True, fallback_msg=strip_md_command_links(message),
        )
    else:
        options = {}
        for index, (label, command) in enumerate(buttons, 1):
            options[f"k{index}"], options[f"v{index}"] = label, command
        await handle_send(bot, event, message, md_type="修仙", **options)
    await novice.finish()
