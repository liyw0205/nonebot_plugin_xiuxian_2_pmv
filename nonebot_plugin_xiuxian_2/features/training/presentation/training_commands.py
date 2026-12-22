import time
import json
from pathlib import Path
from datetime import datetime, timedelta
from ....adapters.nonebot.matchers import on_command, on_regex
from ....compatibility.framework import logger
from ....compatibility.framework import CommandArg, RegexGroup
from ....compatibility.framework import MatcherException, ProcessException
from ....adapters.nonebot.command_guard import guard_command, report_exception, result_failure
from ....adapters.nonebot.event_bridge import Bot, Message, GroupMessageEvent, PrivateMessageEvent
from ....compatibility.framework import SUPERUSER
from ....adapters.nonebot.cooldown import assign_bot, Cooldown
from ....adapters.nonebot.player_checks import check_user
from ....adapters.nonebot.player_checks import check_user_type
from ....infrastructure.messaging.text_image import get_msg_pic
from ....infrastructure.observability.player_logs import log_message
from ....adapters.nonebot.message_helpers import handle_send
from ....adapters.nonebot.message_helpers import send_msg_handler
from ...info.statistics_service import update_statistics_value
from ....adapters.nonebot.message_helpers import send_help_message
from ....infrastructure.database.game_storage import XiuxianDateManage, leave_harm_time
from ....infrastructure.config.item_catalog import Items
from ..training_data import training_data
from ..training_limit import training_limit
from ....paths import get_paths
from ..application import TrainingApplication
from ..hourly_window import training_hour_window
from ..event_history import (
    TrainingEventHistoryApplication,
    format_training_event_history,
)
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
from ....infrastructure.clock import SystemClock
from ....infrastructure.ids import UUIDGenerator
from ....infrastructure.config.main import XiuConfig
from ....infrastructure.config.item_catalog import Items
from ....core.number_format import number_to

_player_data_manager_instance = None
_sql_message_instance = None
_items_instance = None
training_application = TrainingApplication(get_paths().game_db, get_paths().player_db)
training_event_history_application = TrainingEventHistoryApplication(
    get_paths().game_db, clock=SystemClock()
)
player_state_application = PlayerStateApplication(get_paths().player_db)
runtime_clock = SystemClock()
runtime_ids = UUIDGenerator()


def configure_training_application(application: TrainingApplication) -> None:
    """Inject the composition-root application used by command handlers."""
    global training_application
    training_application = application
    if application.state_application is not None:
        training_limit.configure(application.state_application)


def _sql_message():
    global _sql_message_instance
    if _sql_message_instance is None:
        _sql_message_instance = XiuxianDateManage()
    return _sql_message_instance


def _items():
    """Load the shared item catalog only when training needs item metadata."""
    global _items_instance
    if _items_instance is None:
        _items_instance = Items()
    return _items_instance


def _run_training_action(
    action: str,
    operation_id: str,
    user_id: str,
    *,
    ledger_payload=None,
    **payload,
):
    outcome = training_application.execute(
        operation_id=operation_id,
        user_id=str(user_id),
        payload={"action": action, **payload},
        ledger_payload=ledger_payload,
    )
    data = dict(outcome.data or {})
    data.setdefault("status", outcome.status)
    if outcome.replayed and outcome.ok:
        data["status"] = "duplicate"
        data["replayed"] = True
    data["succeeded"] = outcome.ok
    from types import SimpleNamespace
    return SimpleNamespace(**data)


def _initialize_player_state(user_id: str, profile=None):
    # Compatibility fallback remains available as _sql_message().update_user_hp(user_id).
    result = player_state_application.initialize_if_empty(
        user_id,
        fallback=lambda value: _sql_message().update_user_hp(value),
    )
    if profile is not None and result.hp is not None:
        profile["hp"], profile["mp"], profile["atk"] = result.hp, result.mp, result.atk
    return result


def _event_reply(outcome):
    if outcome.get("status") in {"applied", "duplicate"}:
        return str(outcome.get("message", ""))
    return result_failure("历练事件结算失败", outcome)


_EVENT_REJECTIONS = (
    "training_event_write_rejected", "training_player_write_rejected",
    "training_event_projection_mismatch", "training_event_player_projection_mismatch",
    "training_event_inventory_write_rejected", "training_event_statistics_write_rejected",
    "training_event_receipt_write_rejected", "training_event_plan_cleanup_rejected",
    "training_event_plan_write_rejected",
)
# 定义命令
training_start = on_command("开始历练", aliases={"历练开始"}, priority=5, block=True)
training_status = on_command("历练状态", priority=5, block=True)
training_event_history = on_command(
    "我的历练记录", aliases={"历练记录"}, priority=5, block=True
)
training_shop = on_command("历练商店", priority=5, block=True)
training_buy = on_command("历练兑换", priority=5, block=True)
training_help = on_command("历练帮助", priority=5, block=True)
training_rank = on_command("历练排行榜", priority=5, block=True)
training_integral_rank = on_command("历练积分排行榜", priority=5, block=True)

@training_help.handle(parameterless=[Cooldown(cd_time=0)])
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    """历练帮助信息"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)

    msg = (
        "**历练帮助**\n"
        "---\n"
        "**指令**\n"
        "- 开始历练\n"
        "> 开始新的历练\n"
        "- 历练状态\n"
        "> 查看当前历练进度\n"
        "- 我的历练记录\n"
        "> 查看近7天事件、资源变化与奖励\n"
        "- 历练商店 [关键词|页码]\n"
        "> 查看历练商店，可按物品名筛选\n"
        "- 历练兑换+编号\n"
        "> 兑换商店商品\n"
        "- 历练排行榜\n"
        "> 查看历练排行\n"
        "- 历练积分排行榜\n"
        "> 查看历练积分排行\n"
        "\n"
        "**规则**\n"
        "> 每小时可历练一次（整点刷新）。\n"
        "> 每周一0点重置商店限购。\n"
        "> 每完成一个历练进程（12步）可获得奖励。\n"
        "\n"
        "> 常用：开始历练 / 历练状态 / 历练商店"
    )
    
    await send_help_message(bot, event, msg, k1="开始历练", v1="开始历练", k2="历练状态", v2="历练状态", k3="商店", v3="历练商店")
    await training_help.finish()

@training_start.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("历练事件结算失败", known_rejections=_EVENT_REJECTIONS)
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    """开始历练"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    isUser, user_info, msg = check_user(event, raise_profile_errors=True)
    if not isUser:
        await handle_send(bot, event, msg, md_type="我要修仙")
        await training_start.finish()
    
    user_id = user_info["user_id"]
    event_id = getattr(event, "message_id", None)
    operation_id = f"training-completion:{event_id}:{user_id}" if event_id else f"training-completion:{runtime_ids.new_id()}:{user_id}"

    resumed = training_application.resume_event(operation_id=operation_id, user_id=user_id)
    if resumed is not None:
        result = _event_reply(resumed)
        await handle_send(bot, event, result, md_type="历练", k1="开始历练", v1="开始历练", k2="历练状态", v2="历练状态", k3="商店", v3="历练商店")
        if resumed.get("status") in {"applied", "duplicate"}:
            log_message(user_id, result)
        await training_start.finish()
    
    # 检查气血
    if user_info['hp'] is None or user_info['hp'] == 0:
        _initialize_player_state(user_id, user_info)
    
    if user_info['hp'] <= user_info['exp'] / 10:
        time = leave_harm_time(user_id)
        msg = f"重伤未愈，动弹不得！距离脱离危险还需要{time}分钟！"
        await handle_send(bot, event, msg, md_type="历练", k1="再次", v1="开始历练", k2="丹药", v2="丹药背包", k3="状态", v3="我的状态")
        await training_start.finish()
    
    # 检查历练时间 - 同小时内不可重复历练
    training_info = training_application.get_state(user_id)
    now = runtime_clock.now()
    window = training_hour_window(last_time=training_info["last_time"], now=now)

    if window["in_same_hour"]:
        msg = f"本小时内已历练过，下次可历练时间: {window['next_time_local']} (还需等待{window['wait_minutes']}分钟)"
        await handle_send(bot, event, msg, md_type="历练", k1="开始历练", v1="开始历练", k2="历练状态", v2="历练状态", k3="商店", v3="历练商店")
        await training_start.finish()
    
    # 开始历练 - 随机选择事件类型
    outcome = make_choice(user_id, operation_id)
    result = _event_reply(outcome)
    
    msg = f"{result}"
    await handle_send(bot, event, msg, md_type="历练", k1="开始历练", v1="开始历练", k2="历练状态", v2="历练状态", k3="商店", v3="历练商店")
    log_message(user_id, result)
    await training_start.finish()

@training_status.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("历练状态")
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    """查看历练状态"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    isUser, user_info, msg = check_user(event, raise_profile_errors=True)
    if not isUser:
        await handle_send(bot, event, msg, md_type="我要修仙")
        await training_status.finish()
    
    user_id = user_info["user_id"]
    training_info = training_application.get_state(user_id)
    now = runtime_clock.now()
    
    # 计算下次可历练时间
    window = training_hour_window(last_time=training_info["last_time"], now=now)
    if window["in_same_hour"]:
        status_msg = f"本小时内已历练过，还需等待{window['wait_minutes']}分钟"
        next_time_str = window["next_time_local"]
    else:
        status_msg = "可立即开始历练"
        next_time_str = "现在"
    
    msg = (
        f"【历练状态】\n"
        f"当前状态：{status_msg}\n"
        f"下次可历练时间：{next_time_str}\n"
        f"当前进度：{training_info['progress']}/12\n"
        f"累计完成次数：{training_info['completed']}\n"
    )
    
    if training_info.get("last_event"):
        msg += f"上次历练事件：\n{training_info['last_event']}"
    else:
        msg += f"道友可以【开始历练】了"
    
    await handle_send(bot, event, msg, md_type="历练", k1="开始历练", v1="开始历练", k2="排行榜", v2="历练排行榜", k3="商店", v3="历练商店")
    await training_status.finish()

@training_event_history.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("我的历练记录")
async def training_event_history_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    """我的历练记录：近7天事件、资源变化与奖励（只读）"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    isUser, user_info, msg = check_user(event, raise_profile_errors=True)
    if not isUser:
        await handle_send(bot, event, msg, md_type="我要修仙")
        await training_event_history.finish()

    summary = training_event_history_application.summary(str(user_info["user_id"]), raise_errors=True)
    await handle_send(bot, event, format_training_event_history(summary), md_type="历练")
    await training_event_history.finish()

@training_shop.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("历练商店")
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    """查看历练商店"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    shop_items = training_data.config["商店商品"]
    isUser, user_info, msg = check_user(event, raise_profile_errors=True)
    if not isUser:
        await handle_send(bot, event, msg, md_type="我要修仙")
        await training_shop.finish()
    
    user_id = user_info["user_id"]
    training_info = training_application.read_state(user_id)
    weekly_purchases = training_info["weekly_purchases"]
    
    if not shop_items:
        msg = "历练商店暂无商品！"
        await handle_send(bot, event, msg)
        await training_shop.finish()
    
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
        await handle_send(bot, event, empty_notice(keyword, "历练商店"))
        await training_shop.finish()
    
    # 分页设置
    items_per_page = 10
    total_pages = (len(shop_rows) + items_per_page - 1) // items_per_page
    page = max(1, min(page, total_pages))
    
    # 获取当前页的商品
    sorted_items = sorted(shop_rows, key=lambda x: int(x[0]))
    start_idx = (page - 1) * items_per_page
    end_idx = start_idx + items_per_page
    current_page_items = sorted_items[start_idx:end_idx]
    
    title = f"道友目前拥有的历练成就点：{training_info['points']}点"
    msg_list = [title]
    msg_list.append(f"【历练商店】第{page}/{total_pages}页")
    
    for item_id, item_data in current_page_items:
        # 动态获取物品信息
        item_info = _items().get_data_by_item_id(item_id)
        already_purchased = int(weekly_purchases.get(str(item_id), 0))
        if not item_info:
            continue
            
        msg_list.append(
            f"编号：{item_id}\n"
            f"名称：{item_info['name']}\n"
            f"描述：{item_info.get('desc', '暂无描述')}\n"
            f"价格：{item_data['cost']}成就点\n"
            f"{shop_limit_line(item_data['weekly_limit'], already_purchased)}"
        )
    
    next_cmd = page_command("历练商店", keyword, min(page + 1, total_pages))
    page_label = f"{page}/{total_pages}"
    msg_list.append(f"提示：发送 {next_cmd} 查看其他页（共{total_pages}页）")
    page = ["翻页", next_cmd, "状态", "历练状态", "兑换", "历练兑换", page_label]
    await send_msg_handler(bot, event, "历练商店", bot.self_id, msg_list, page=page)
    await training_shop.finish()

@training_buy.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command(
    "历练兑换",
    known_rejections=(
        "currency_precision_unavailable",
        "training_purchase_state_write_rejected",
        "training_points_projection_mismatch",
        "training_weekly_purchases_projection_mismatch",
        "training_inventory_write_rejected",
        "training_inventory_projection_mismatch",
        "training_purchase_receipt_write_rejected",
        "training_purchase_receipt_projection_mismatch",
    ),
)
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    """兑换历练商店物品"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    isUser, user_info, msg = check_user(event, raise_profile_errors=True)
    if not isUser:
        await handle_send(bot, event, msg, md_type="我要修仙")
        await training_buy.finish()
    
    user_id = user_info["user_id"]
    msg = args.extract_plain_text().strip()
    parts = msg.split()
    if (
        len(parts) not in (1, 2)
        or not parts[0].isascii()
        or not parts[0].isdigit()
        or (len(parts) == 2 and (not parts[1].isascii() or not parts[1].isdigit() or int(parts[1]) <= 0))
    ):
        msg = "请输入正确的商品编号！"
        await handle_send(bot, event, msg, md_type="历练", k1="兑换", v1="历练兑换", k2="商店", v2="历练商店", k3="历练状态", v3="历练状态")
        await training_buy.finish()

    shop_id = parts[0]
    quantity = int(parts[1]) if len(parts) == 2 else 1
    
    shop_items = training_data.config["商店商品"]
    if shop_id not in shop_items:
        msg = "没有这个商品编号！"
        await handle_send(bot, event, msg, md_type="历练", k1="兑换", v1="历练兑换", k2="商店", v2="历练商店", k3="历练状态", v3="历练状态")
        await training_buy.finish()
    
    item_data = shop_items[shop_id]
    item_info = _items().get_data_by_item_id(shop_id)
    event_id = str(getattr(event, "message_id", "") or getattr(event, "id", "") or "").strip()
    operation_id = f"training-purchase:{event_id}:{user_id}" if event_id else f"training-purchase:{runtime_ids.new_id()}:{user_id}"
    ledger_payload = {
        "item_id": shop_id, "item_name": item_info["name"], "item_type": item_info["type"],
        "quantity": quantity, "unit_cost": item_data["cost"], "weekly_limit": item_data["weekly_limit"],
        "max_goods_num": XiuConfig().max_goods_num, "bind_flag": 1,
    }
    resumed = training_application.resume_purchase(operation_id=operation_id, user_id=user_id, identity=ledger_payload)
    if resumed is not None:
        reply = "该历练兑换请求已处理，无需重复提交。" if resumed.ok else result_failure("历练兑换", resumed, messages={
            "points_insufficient": "成就点不足。", "limit_reached": "该商品已到本周限购。",
        })
        await handle_send(bot, event, reply, md_type="历练")
        await training_buy.finish()
    training_info = training_application.get_state(user_id)
    # 检查限购
    already_purchased = int(training_info["weekly_purchases"].get(str(shop_id), 0))
    max_quantity = item_data['weekly_limit'] - already_purchased
    if quantity > max_quantity:
        quantity = max_quantity
    if quantity <= 0:
        msg = f"{item_info['name']}已到限购无法再购买！"
        await handle_send(bot, event, msg, md_type="历练", k1="兑换", v1="历练兑换", k2="商店", v2="历练商店", k3="历练状态", v3="历练状态")
        await training_buy.finish()
                
    # 检查积分是否足够
    total_cost = item_data["cost"] * quantity
    if training_info["points"] < total_cost:
        msg = f"成就点不足！需要{total_cost}点，当前拥有{training_info['points']}点"
        await handle_send(bot, event, msg, md_type="历练", k1="兑换", v1="历练兑换", k2="商店", v2="历练商店", k3="历练状态", v3="历练状态")
        await training_buy.finish()
    
    try:
        purchase_result = _run_training_action(
            "purchase", operation_id, user_id,
            item_id=shop_id,
            item_name=item_info["name"],
            item_type=item_info["type"],
            quantity=quantity,
            unit_cost=item_data["cost"],
            weekly_limit=item_data["weekly_limit"],
            expected_points=training_info["points"],
            expected_weekly_purchases=training_info["weekly_purchases"],
            max_goods_num=XiuConfig().max_goods_num,
            bind_flag=1,
            ledger_payload=ledger_payload,
        )
    except (MatcherException, ProcessException):
        raise
    except Exception as exc:
        await handle_send(bot, event, report_exception("历练兑换", exc, event=event), md_type="历练")
        await training_buy.finish()
    if purchase_result.status == "points_insufficient":
        await handle_send(bot, event, "兑换失败：成就点不足。", md_type="历练")
        await training_buy.finish()
    if purchase_result.status == "limit_reached":
        await handle_send(bot, event, f"{item_info['name']}已到限购无法再购买！", md_type="历练")
        await training_buy.finish()
    if purchase_result.status == "inventory_full":
        await handle_send(bot, event, f"{item_info['name']}持有数量已达上限！", md_type="历练")
        await training_buy.finish()
    if purchase_result.status in {"state_changed", "user_missing"}:
        await handle_send(bot, event, result_failure("历练兑换", purchase_result), md_type="历练")
        await training_buy.finish()
    if purchase_result.status == "duplicate":
        await handle_send(bot, event, "该历练兑换请求已处理，无需重复提交。", md_type="历练")
        await training_buy.finish()
    if not purchase_result.succeeded:
        await handle_send(bot, event, result_failure("历练兑换", purchase_result), md_type="历练")
        await training_buy.finish()
    
    msg = f"成功兑换{item_info['name']}×{quantity}，消耗{total_cost}成就点！"
    await handle_send(bot, event, msg, md_type="历练", k1="兑换", v1="历练兑换", k2="商店", v2="历练商店", k3="历练状态", v3="历练状态")
    await training_buy.finish()

@training_rank.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("历练排行榜")
async def training_rank_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    """历练排行榜"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    isUser, user_info, msg = check_user(event, raise_profile_errors=True)
    if not isUser:
        await handle_send(bot, event, msg, md_type="我要修仙")
        await training_rank.finish()

    rank_msg = _training_rank_message(
        "completed", "历练排行榜", viewer_id=str(user_info["user_id"])
    )
    await handle_send(bot, event, rank_msg)
    await training_rank.finish()

@training_integral_rank.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("历练积分排行榜")
async def training_integral_rank_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    """历练积分排行榜"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    isUser, user_info, msg = check_user(event, raise_profile_errors=True)
    if not isUser:
        await handle_send(bot, event, msg, md_type="我要修仙")
        await training_integral_rank.finish()

    rank_msg = _training_rank_message(
        "points", "历练积分排行榜", viewer_id=str(user_info["user_id"])
    )
    await handle_send(bot, event, rank_msg)
    await training_integral_rank.finish()


def _training_rank_message(field: str, title: str, *, viewer_id: str = "") -> str:
    if viewer_id:
        snapshot, viewer_rank = training_application.leaderboard_snapshot_with_rank(
            field, viewer_id, limit=50
        )
    else:
        snapshot = training_application.leaderboard_snapshot(field, limit=50)
        viewer_rank = None
    rows = snapshot["rows"]
    message = f"【{title}】\n" + "".join(
        f"第{index}位 | {row['user_name']} | {number_to(row['value'])}\n"
        for index, row in enumerate(rows, start=1)
    )
    message += display_snapshot_freshness(snapshot) + "\n"
    if viewer_rank is not None:
        message += personal_rank_line(
            viewer_rank,
            label="历练完成次数" if field == "completed" else "历练积分",
            unit="次" if field == "completed" else "点",
            number=number_to,
        )
    return message


def make_choice(user_id, operation_id):
    """Compatibility entry point for the feature-owned event application."""
    return training_application.run_event(
        operation_id=operation_id,
        user_id=str(user_id),
        items=_items(),
        max_goods_num=XiuConfig().max_goods_num,
    )

def training_reset_limits(operation_id, operator_id, *, chunk_size=500):
    return training_application.reset_limits(
        operation_id=operation_id,
        operator_id=operator_id,
        chunk_size=chunk_size,
    )


__all__ = ["configure_training_application", "make_choice", "training_reset_limits"]
    
