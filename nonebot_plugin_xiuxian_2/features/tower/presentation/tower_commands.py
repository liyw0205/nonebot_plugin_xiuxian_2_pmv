import re
import asyncio
import json
import time
from datetime import datetime
from ....adapters.nonebot.matchers import on_command, on_regex
from ....adapters.nonebot.framework import CommandArg, RegexGroup
from ....adapters.nonebot.framework import logger
from ....adapters.nonebot.command_guard import result_failure
from ....adapters.nonebot.event_bridge import (
    Bot,
    Message,
    GroupMessageEvent,
    PrivateMessageEvent
)
from ....adapters.nonebot.framework import SUPERUSER
from ....adapters.nonebot.cooldown import assign_bot, Cooldown
from ....adapters.nonebot.player_checks import check_user
from ....adapters.nonebot.player_checks import check_user_type
from ....infrastructure.messaging.text_image import get_msg_pic
from ....infrastructure.observability.player_logs import log_message
from ....adapters.nonebot.message_helpers import handle_send
from ....core.number_format import number_to
from ....core.quantity import parse_quantity
from ....adapters.nonebot.message_helpers import send_msg_handler
from ....adapters.nonebot.message_helpers import send_help_message
from ....adapters.nonebot.player_checks import restore_player_stamina
from ....infrastructure.database.game_storage import XiuxianDateManage, leave_harm_time
from ....infrastructure.config.item_catalog import Items
from ..tower_data import tower_data
from .tower_battle import tower_battle
from ..tower_limit import tower_limit
from ..transaction_service import normalize_weekly_purchases
from ..transaction_service import TowerSettlementResult
from ..application import TowerApplication
from ..history import TowerHistoryApplication, format_tower_history
from ..repository import TowerPurchaseSqlRepository
from ...base.keyword_page import (
    empty_notice,
    matches_keyword,
    page_command,
    parse_page_arg,
)
from ...base.ranking_position import personal_rank_line
from ...base.public_display_snapshot import display_snapshot_freshness
from ...base.shop_limit import shop_limit_line
from ...player_state.application import PlayerStateApplication
from ....infrastructure.ids import UUIDGenerator
from ....infrastructure.clock import SystemClock
from ....paths import get_paths
from ....infrastructure.config.main import XiuConfig
from ...title.title_data import check_and_unlock_titles
_sql_message_instance = None
_items_instance = None
tower_application = TowerApplication(
    get_paths().game_db,
    get_paths().player_db,
    repository=TowerPurchaseSqlRepository(get_paths().game_db, get_paths().player_db),
)
tower_ids = UUIDGenerator()
tower_history_application = TowerHistoryApplication(
    get_paths().game_db, clock=SystemClock()
)
player_state_application = PlayerStateApplication(get_paths().player_db)


def _sql_message():
    global _sql_message_instance
    if _sql_message_instance is None:
        _sql_message_instance = XiuxianDateManage()
    return _sql_message_instance


def _items():
    """Load the shared item catalog only when the tower shop needs it."""
    global _items_instance
    if _items_instance is None:
        _items_instance = Items()
    return _items_instance


def _initialize_player_state(user_id: str, profile=None):
    # Compatibility fallback remains available as _sql_message().update_user_hp(user_id).
    result = player_state_application.initialize_if_empty(
        user_id,
        fallback=lambda value: _sql_message().update_user_hp(value),
    )
    if profile is not None and result.hp is not None:
        profile["hp"], profile["mp"], profile["atk"] = result.hp, result.mp, result.atk
    return result


# 定义命令
tower_challenge = on_command("爬塔", aliases={"挑战通天塔", "通天塔挑战"}, priority=5, block=True)
tower_continuous = on_command("连续爬塔", aliases={"通天塔速通", "速通通天塔"}, priority=5, block=True)
tower_info = on_command("通天塔信息", priority=5, block=True)
tower_history = on_command(
    "我的通天塔记录", aliases={"通天塔记录", "爬塔记录"}, priority=5, block=True
)
tower_rank = on_command("通天塔排行榜", priority=5, block=True)
tower_integral_rank = on_command("通天塔积分排行榜", priority=5, block=True)
tower_shop = on_command("通天塔商店", priority=5, block=True)
tower_buy = on_command("通天塔兑换", priority=5, block=True)
tower_help = on_command("通天塔帮助", priority=5, block=True)
tower_boss_info = on_command("查看通天塔BOSS", aliases={"通天塔BOSS", "查看通天塔boss", "通天塔boss"}, priority=5, block=True)

async def reset_tower_floors(
    operation_id: str | None = None,
    *,
    source: str = "admin",
    period_key: str | None = None,
):
    from datetime import date

    if period_key is None:
        current = date.today().isocalendar()
        period_key = f"{current.year}-W{current.week:02d}"
    if operation_id is None:
        operation_id = f"tower-reset:{source}:{tower_ids.new_id()}"
    result = await asyncio.to_thread(
        tower_limit.reset_all_floors,
        operation_id=operation_id,
        source=source,
        period_key=period_key,
    )
    if result.succeeded:
        logger.opt(colors=True).info(
            "<green>通天塔层数已重置: {}/{} 人</green>", result.changed, result.total
        )
    return result

@tower_boss_info.handle(parameterless=[Cooldown(cd_time=0)])
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    """查看当前要挑战层数的BOSS属性"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    isUser, user_info, msg = check_user(event)
    if not isUser:
        await handle_send(bot, event, msg, md_type="我要修仙")
        await tower_boss_info.finish()
    
    user_id = user_info["user_id"]
    tower_info_data = tower_limit.get_user_tower_info(user_id)
    current_floor = tower_info_data["current_floor"]
    next_floor = current_floor + 1
    
    # 生成BOSS信息
    boss_info = tower_battle.generate_tower_boss(next_floor)
    
    msg = (
        f"【通天塔预览】\n"
        f"下一层：{next_floor}\n"        
        f"境界：{boss_info['jj']}\n"
        f"气血：{number_to(boss_info['气血'])}\n"
        f"真元：{number_to(boss_info['真元'])}\n"
        f"攻击：{number_to(boss_info['攻击'])}\n"
        f"当前层数：{current_floor}\n"
        f"输入【挑战通天塔】开始挑战！"
    )
    
    await handle_send(bot, event, msg, md_type="通天塔", k1="挑战", v1="挑战通天塔", k2="状态", v2="我的状态", k3="帮助", v3="通天塔帮助")
    await tower_boss_info.finish()

@tower_help.handle(parameterless=[Cooldown(cd_time=0)])
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    """通天塔帮助信息"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    
    msg = (
        "**通天塔帮助**\n"
        "---\n"
        "**指令**\n"
        "- 挑战通天塔\n"
        "> 挑战通天塔下一层\n"
        "- 速通通天塔\n"
        "> 连续挑战10层，可指定层数\n"
        "- 通天塔信息\n"
        "> 查看当前进度\n"
        "- 我的通天塔记录\n"
        "> 查看近7天爬塔结果与奖励\n"
        "- 通天塔BOSS\n"
        "> 查看下层BOSS属性\n"
        "- 通天塔排行榜\n"
        "> 查看通天塔排行\n"
        "- 通天塔积分排行榜\n"
        "> 查看积分排行\n"
        "- 通天塔商店 [关键词|页码]\n"
        "> 查看商店商品，可按物品名筛选\n"
        "- 通天塔兑换+编号\n"
        "> 兑换商店商品\n"
        "\n"
        "**规则**\n"
        "> 每周一0点重置层数与商店限购。\n"
        "> 每10层有额外奖励。\n"
        "> 每通关1层+100积分；每通关10层额外+500积分。\n"
        "\n"
        "> 常用：挑战通天塔 / 通天塔信息 / 通天塔商店"
    )
    
    await send_help_message(bot, event, msg, k1="挑战", v1="挑战通天塔", k2="信息", v2="通天塔信息", k3="商店", v3="通天塔商店", k4="记录", v4="我的通天塔记录")
    await tower_help.finish()

@tower_challenge.handle(parameterless=[Cooldown()])
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    """单层爬塔"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    isUser, user_info, msg = check_user(event)
    if not isUser:
        await handle_send(bot, event, msg, md_type="我要修仙")
        await tower_challenge.finish()
    user_id = user_info["user_id"]
    event_id = str(getattr(event, "message_id", "") or getattr(event, "id", "") or "").strip()
    operation_id = f"tower-challenge:{event_id}:{user_id}" if event_id else ""
    if operation_id:
        prior_data = tower_application.settlement_result(operation_id=operation_id)
        prior = TowerSettlementResult(**prior_data) if isinstance(prior_data, dict) else prior_data
        if prior is not None and prior.succeeded:
            if prior.challenge_succeeded:
                msg = (
                    f"恭喜道友成功通关通天塔第{prior.floor}层！\n"
                    f"共获得积分：{prior.score}点，灵石：{number_to(prior.stone)}枚\n"
                    "该挑战请求已经处理，无需重复提交。"
                )
            else:
                msg = (
                    f"道友止步通天塔第{max(int(prior.floor or 1) - 1, 0)}层！\n"
                    "该挑战请求已经处理，无需重复提交。"
                )
            await handle_send(bot, event, msg, md_type="通天塔", k1="挑战", v1="挑战通天塔", k2="状态", v2="我的状态", k3="商店", v3="通天塔商店")
            await tower_challenge.finish()
    is_type, msg = check_user_type(user_id, 0)  # 需要无状态的用户
    if not is_type:
        await handle_send(bot, event, msg, md_type="0", k2="修仙帮助", v2="修仙帮助", k3="通天塔帮助", v3="通天塔帮助")
        await tower_challenge.finish()
    if user_info['hp'] is None or user_info['hp'] == 0:
        _initialize_player_state(user_id, user_info)

    if user_info['hp'] <= user_info['exp'] / 10:
        time = leave_harm_time(user_id)
        msg = f"重伤未愈，动弹不得！距离脱离危险还需要{time}分钟！\n"
        msg += f"请道友进行闭关，或者使用药品恢复气血，不要干等，没有自动回血！！！"
        await handle_send(bot, event, msg, md_type="通天塔", k1="闭关", v1="闭关", k2="丹药", v2="丹药背包", k3="状态", v3="我的状态")
        await tower_challenge.finish()
    success, msg = await challenge_floor(bot, event, user_id)
    try:
        check_and_unlock_titles(user_id)
    except Exception as e:
        log_message(user_id, f"[成就称号] 自动检查失败：{e}")
    
    await handle_send(bot, event, msg, md_type="通天塔", k1="挑战", v1="挑战通天塔", k2="状态", v2="我的状态", k3="商店", v3="通天塔商店")
    log_message(user_id, msg)
    await tower_challenge.finish()

@tower_continuous.handle(parameterless=[Cooldown(stamina_cost=tower_data.config["体力消耗"]["连续爬塔"])])
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    """连续爬塔，可指定层数"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    isUser, user_info, msg = check_user(event)
    if not isUser:
        await handle_send(bot, event, msg, md_type="我要修仙")
        await tower_continuous.finish()
    
    user_id = user_info["user_id"]
    # 解析层数参数（请求身份的一部分）
    floor_input = args.extract_plain_text().strip()
    if floor_input:
        try:
            target_floors = int(floor_input)
            # 限制最大层数为100
            target_floors = min(max(target_floors, 1), 100)
        except ValueError:
            target_floors = 10
    else:
        target_floors = 10  # 默认10层

    event_id = str(getattr(event, "message_id", "") or getattr(event, "id", "") or "").strip()
    operation_id = f"tower-continuous:{event_id}:{user_id}:{target_floors}" if event_id else ""
    if operation_id:
        prior_data = tower_application.settlement_result(operation_id=operation_id)
        prior = TowerSettlementResult(**prior_data) if isinstance(prior_data, dict) else prior_data
        if prior is not None and prior.succeeded:
            msg = (
                f"连续挑战完成，成功通关第{prior.floor}层！共获得积分：{prior.score}点，"
                f"灵石：{number_to(prior.stone)}枚\n该挑战请求已经处理，无需重复提交。"
            )
            await handle_send(bot, event, msg, md_type="通天塔", k1="速通", v1="速通通天塔", k2="状态", v2="我的状态", k3="商店", v3="通天塔商店")
            await tower_continuous.finish()

    is_type, msg = check_user_type(user_id, 0)  # 需要无状态的用户
    if not is_type:
        await handle_send(bot, event, msg, md_type="0", k2="修仙帮助", v2="修仙帮助", k3="通天塔帮助", v3="通天塔帮助")
        await tower_continuous.finish()

    if user_info['hp'] is None or user_info['hp'] == 0:
        _initialize_player_state(user_id, user_info)

    if user_info['hp'] <= user_info['exp'] / 10:
        time = leave_harm_time(user_id)
        msg = f"重伤未愈，动弹不得！距离脱离危险还需要{time}分钟！\n"
        msg += f"请道友进行闭关，或者使用药品恢复气血，不要干等，没有自动回血！！！"
        restore_player_stamina(
            user_id,
            tower_data.config["体力消耗"]["连续爬塔"],
            XiuConfig().max_stamina,
        )
        await handle_send(bot, event, msg, md_type="通天塔", k1="闭关", v1="闭关", k2="丹药", v2="丹药背包", k3="状态", v3="我的状态")
        await tower_continuous.finish()
    
    success, msg = await challenge_floor(bot, event, user_id, continuous=True, target_floors=target_floors)
    try:
        check_and_unlock_titles(user_id)
    except Exception as e:
        log_message(user_id, f"[成就称号] 自动检查失败：{e}")
    
    await handle_send(bot, event, msg, md_type="通天塔", k1="速通", v1="速通通天塔", k2="状态", v2="我的状态", k3="商店", v3="通天塔商店")
    log_message(user_id, msg)
    await tower_continuous.finish()

@tower_info.handle(parameterless=[Cooldown(cd_time=0)])
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    """查看通天塔信息"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    isUser, user_info, msg = check_user(event)
    if not isUser:
        await handle_send(bot, event, msg, md_type="我要修仙")
        await tower_info.finish()
    
    user_id = user_info["user_id"]
    tower_info_data = tower_limit.get_user_tower_info(user_id)
    from ..progress_view import render_tower_progress
    progress = render_tower_progress(
        current_floor=tower_info_data.get("current_floor"),
        max_floor=tower_info_data.get("max_floor"),
        score=tower_info_data.get("score"),
        weekly_purchases=tower_info_data.get("weekly_purchases"),
        shop_items=tower_data.config.get("商店商品", {}),
        config=tower_data.config,
    )
    
    msg = (
        f"【通天塔信息】\n"
        f"当前层数：{tower_info_data['current_floor']}\n"
        f"历史最高：{tower_info_data['max_floor']}\n"
        f"累计积分：{tower_info_data['score']}\n"
        f"{progress}\n"
        f"输入【挑战通天塔】挑战下一层\n"
        f"输入【速通通天塔】连续挑战10层"
    )
    
    await handle_send(bot, event, msg, md_type="通天塔", k1="挑战", v1="挑战通天塔", k2="状态", v2="我的状态", k3="商店", v3="通天塔商店")
    await tower_info.finish()

@tower_history.handle(parameterless=[Cooldown(cd_time=0)])
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    """我的通天塔记录：近7天爬塔结果与奖励（只读）"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    isUser, user_info, msg = check_user(event)
    if not isUser:
        await handle_send(bot, event, msg, md_type="我要修仙")
        await tower_history.finish()

    summary = tower_history_application.summary(str(user_info["user_id"]))
    await handle_send(bot, event, format_tower_history(summary))
    await tower_history.finish()

@tower_shop.handle(parameterless=[Cooldown(cd_time=0)])
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    """查看通天塔商店"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    isUser, user_info, msg = check_user(event)
    if not isUser:
        await handle_send(bot, event, msg, md_type="我要修仙")
        await tower_shop.finish()
    
    user_id = user_info["user_id"]
    tower_info = tower_limit.read_user_tower_info(user_id)
    shop_items = tower_data.config["商店商品"]
    
    if not shop_items:
        msg = "通天塔商店暂无商品！"
        await handle_send(bot, event, msg)
        await tower_shop.finish()
    
    # 获取页码参数
    page_input = args.extract_plain_text().strip()
    parsed = parse_page_arg(page_input)
    keyword = parsed["keyword"]
    page = parsed["page"]
    shop_rows = []
    for item_id, item_data in shop_items.items():
        item_info = _items().get_data_by_item_id(item_id) or {}
        if matches_keyword(
            [item_id, item_info.get("name"), item_info.get("desc")], keyword
        ):
            shop_rows.append((item_id, item_data))
    if keyword and not shop_rows:
        await handle_send(bot, event, empty_notice(keyword, "通天塔商店"))
        await tower_shop.finish()
    
    # 分页设置
    items_per_page = 10
    total_pages = (len(shop_rows) + items_per_page - 1) // items_per_page
    page = max(1, min(page, total_pages))
    
    # 获取当前页的商品
    start_idx = (page - 1) * items_per_page
    end_idx = start_idx + items_per_page
    current_page_items = shop_rows[start_idx:end_idx]
    title = f"道友目前拥有的通天塔积分：{tower_info['score']}点"
    msg_list = [title]
    msg_list.append(f"════════════\n【通天塔商店】第{page}/{total_pages}页")
    weekly_purchases = tower_info["weekly_purchases"]
    
    for item_id, item_data in current_page_items:
        item_info = _items().get_data_by_item_id(item_id)
        already_purchased = int(weekly_purchases.get(str(item_id), 0))
        if item_info:  # 确保物品存在
            msg_list.append(
                f"编号：{item_id}\n"
                f"名称：{item_info['name']}\n"
                f"描述：{item_info.get('desc', '暂无描述')}\n"
                f"价格：{item_data['cost']}积分\n"
                f"{shop_limit_line(item_data['weekly_limit'], already_purchased)}"
            )
    
    next_cmd = page_command("通天塔商店", keyword, min(page + 1, total_pages))
    page_label = f"{page}/{total_pages}"
    msg_list.append(f"提示：发送 {next_cmd} 查看其他页（共{total_pages}页）")
    page = ["翻页", next_cmd, "信息", "通天塔信息", "兑换", "通天塔兑换", page_label]
    await send_msg_handler(bot, event, "通天塔商店", bot.self_id, msg_list, page=page)
    await tower_shop.finish()

@tower_buy.handle(parameterless=[Cooldown(cd_time=0)])
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    """兑换通天塔商店物品"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    isUser, user_info, msg = check_user(event)
    if not isUser:
        await handle_send(bot, event, msg, md_type="我要修仙")
        await tower_buy.finish()
    
    user_id = user_info["user_id"]
    msg = args.extract_plain_text().strip()
    parts = msg.split()
    if len(parts) not in (1, 2) or not parts[0].isdecimal():
        msg = "格式：通天塔兑换 物品ID [数量]"
        await handle_send(bot, event, msg, md_type="通天塔", k1="兑换", v1="通天塔兑换", k2="商店", v2="通天塔帮助", k3="信息", v3="通天塔信息")
        await tower_buy.finish()

    item_id = parts[0]
    maximum = XiuConfig().max_goods_num
    quantity = parse_quantity(parts[1], maximum) if len(parts) == 2 else 1
    if quantity is None:
        await handle_send(bot, event, f"兑换数量必须为1至{maximum}的整数。", md_type="通天塔")
        return
    
    shop_items = tower_data.config["商店商品"]
    if item_id not in shop_items:
        msg = "没有这个物品ID！"
        await handle_send(bot, event, msg, md_type="通天塔", k1="兑换", v1="通天塔兑换", k2="商店", v2="通天塔帮助", k3="信息", v3="通天塔信息")
        await tower_buy.finish()
    
    item_data = shop_items[item_id]
    # 检查物品是否存在
    item_info = _items().get_data_by_item_id(item_id)
    if not item_info:
        msg = "该物品不存在！"
        await handle_send(bot, event, msg, md_type="通天塔", k1="兑换", v1="通天塔兑换", k2="商店", v2="通天塔帮助", k3="信息", v3="通天塔信息")
        await tower_buy.finish()

    # 先走 purchase operation，避免成功后限购/积分变化挡住同事件重放。
    tower_info = tower_limit.get_user_tower_info(user_id)
    tower_info["weekly_purchases"] = normalize_weekly_purchases(tower_info.get("weekly_purchases", {}))
    event_id = str(getattr(event, "message_id", "") or getattr(event, "id", "") or "").strip()
    operation_id = (
        f"tower-purchase:{event_id}:{user_id}"
        if event_id
        else f"tower-purchase:{tower_ids.new_id()}:{user_id}"
    )
    # Legacy facade call: tower_purchase_service.purchase(...)
    purchase_outcome = tower_application.purchase(
        operation_id=operation_id,
        user_id=user_id,
        item_id=int(item_id),
        item_name=item_info["name"],
        item_type=item_info["type"],
        quantity=quantity,
        unit_cost=item_data["cost"],
        weekly_limit=item_data["weekly_limit"],
        expected_score=tower_info["score"],
        expected_weekly_purchases=tower_info["weekly_purchases"],
        max_goods_num=maximum,
        bind_flag=1,
    )
    purchase_data = purchase_outcome.data or {}
    purchase_status = str(purchase_data.get("status", "failed"))
    purchase_quantity = int(purchase_data.get("quantity", 0) or 0)
    purchase_cost = int(purchase_data.get("cost", 0) or 0)
    if purchase_status == "duplicate":
        msg = (
            f"成功兑换{item_info['name']}×{purchase_quantity}，"
            f"消耗{purchase_cost}积分！\n该兑换请求已经处理，无需重复提交。"
        )
        await handle_send(bot, event, msg, md_type="通天塔", k1="兑换", v1="通天塔兑换", k2="商店", v2="通天塔帮助", k3="信息", v3="通天塔信息")
        await tower_buy.finish()
    if purchase_status == "score_insufficient":
        total_cost = item_data["cost"] * quantity
        msg = f"积分不足！需要{total_cost}点，当前拥有{tower_info['score']}点"
        await handle_send(bot, event, msg, md_type="通天塔", k1="兑换", v1="通天塔兑换", k2="商店", v2="通天塔帮助", k3="信息", v3="通天塔信息")
        await tower_buy.finish()
    if purchase_status == "limit_reached":
        await handle_send(bot, event, f"{item_info['name']}已到限购无法再购买！")
        await tower_buy.finish()
    if purchase_status == "inventory_full":
        await handle_send(bot, event, f"{item_info['name']}持有数量已达上限！")
        await tower_buy.finish()
    if purchase_status == "state_changed":
        await handle_send(bot, event, result_failure("通天塔兑换", purchase_data))
        await tower_buy.finish()
    if purchase_status == "user_missing":
        await handle_send(bot, event, "未找到道友数据，通天塔兑换失败！")
        await tower_buy.finish()
    if not purchase_outcome.ok:
        await handle_send(bot, event, result_failure("通天塔兑换", purchase_data))
        await tower_buy.finish()

    msg = f"成功兑换{item_info['name']}×{purchase_quantity}，消耗{purchase_cost}积分！"
    await handle_send(bot, event, msg, md_type="通天塔", k1="兑换", v1="通天塔兑换", k2="商店", v2="通天塔帮助", k3="信息", v3="通天塔信息")
    await tower_buy.finish()

@tower_rank.handle(parameterless=[Cooldown(cd_time=0)])
async def tower_rank_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    """通天塔排行榜"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    isUser, user_info, msg = check_user(event)
    if not isUser:
        await handle_send(bot, event, msg, md_type="我要修仙")
        await tower_rank.finish()

    # 生成排行榜
    rank_msg = "【通天塔排行榜】\n"
    viewer_id = str(user_info["user_id"])
    snapshot, viewer_rank = tower_limit.ranking_snapshot_with_rank(
        viewer_id, "current_floor"
    )
    ranking = snapshot["rows"]
    user_names = _sql_message().get_user_names_by_ids([user_id for user_id, _ in ranking])
    for i, (user_id, integral) in enumerate(ranking, start=1):
        rank_msg += f"第{i}位 | {user_names[str(user_id)]} | {number_to(integral)}\n"
    rank_msg += personal_rank_line(
        viewer_rank,
        label="通天塔层数",
        unit="层",
        number=number_to,
    )
    rank_msg += "\n" + display_snapshot_freshness(snapshot)
    
    await handle_send(bot, event, rank_msg)
    await tower_rank.finish()

@tower_integral_rank.handle(parameterless=[Cooldown(cd_time=0)])
async def tower_integral_rank_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    """通天塔积分排行榜"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    isUser, user_info, msg = check_user(event)
    if not isUser:
        await handle_send(bot, event, msg, md_type="我要修仙")
        await tower_integral_rank.finish()

    # 生成排行榜
    rank_msg = "【通天塔积分排行榜】\n"
    viewer_id = str(user_info["user_id"])
    snapshot, viewer_rank = tower_limit.ranking_snapshot_with_rank(viewer_id, "score")
    ranking = snapshot["rows"]
    user_names = _sql_message().get_user_names_by_ids([user_id for user_id, _ in ranking])
    for i, (user_id, integral) in enumerate(ranking, start=1):
        rank_msg += f"第{i}位 | {user_names[str(user_id)]} | {number_to(integral)}\n"
    rank_msg += personal_rank_line(
        viewer_rank,
        label="通天塔积分",
        unit="点",
        number=number_to,
    )
    rank_msg += "\n" + display_snapshot_freshness(snapshot)
    
    await handle_send(bot, event, rank_msg)
    await tower_integral_rank.finish()

async def challenge_floor(bot, event, user_id, floor=None, continuous=False, target_floors=10):
    """挑战通天塔"""
    isUser, user_info, msg = check_user(event)
    if not isUser:
        return False, msg
    
    # 检查用户状态
    is_type, msg = check_user_type(user_id, 0)
    if not is_type:
        return False, msg

    # 获取用户当前层数
    tower_info = tower_limit.get_user_tower_info(user_id)
    current_floor = tower_info["current_floor"]
    
    # 如果是首次挑战或指定层数
    if floor is None:
        floor = current_floor + 1
    else:
        if floor != current_floor + 1:
            return False, f"只能挑战下一层({current_floor + 1})！"
    
    # 生成BOSS
    boss_info = tower_battle.generate_tower_boss(floor)
    
    # 执行战斗
    if continuous:
        # 连续爬塔模式
        return await tower_battle._continuous_challenge(bot, event, user_info, floor, target_floors)
    else:
        # 单层挑战模式
        return await tower_battle._single_challenge(bot, event, user_info, boss_info)
