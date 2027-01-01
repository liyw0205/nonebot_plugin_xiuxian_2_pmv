import os
import random
from collections import Counter
from ....adapters.nonebot.matchers import on_command
from ....adapters.nonebot.event_bridge import (
    GROUP,
    Bot,
    GroupMessageEvent,
    PrivateMessageEvent,
    Message,
    MessageSegment,
)
from ....adapters.nonebot.framework import CommandArg
from ....adapters.nonebot.framework import logger

from ....adapters.nonebot.events import NICKNAME
from ..application import ImpartApplication
from ....adapters.nonebot.command_guard import guard_command, result_failure
from ....infrastructure.ids import UUIDGenerator
from ....infrastructure.config.main import XiuConfig
from ....core.quantity import parse_quantity
from ....adapters.nonebot.cooldown import Cooldown, assign_bot
from ....core.number_format import number_to
from ....adapters.nonebot.message_helpers import append_draw_card_node
from ....adapters.nonebot.player_checks import check_user
from ....infrastructure.messaging.text_image import get_msg_pic
from ....adapters.nonebot.message_helpers import handle_send
from ....adapters.nonebot.message_helpers import send_msg_handler
from ....adapters.nonebot.message_helpers import handle_pic_send
from ...admin.impersonation_state import get_impersonating_target
from ....infrastructure.database.player_data_access import invalidate_player_data_cache
from ....adapters.nonebot.message_helpers import send_help_message
from ....infrastructure.observability.player_logs import log_message
from ..impart_uitls import (
    format_impart_percent,
    get_image_representation,
    get_impart_card_description,
    get_star_rating,
    img_path,
)
from ....paths import get_paths
from ...base.keyword_page import (
    empty_notice,
    matches_keyword,
    page_command,
    parse_page_arg,
)
from ....core.numeric import as_int_like
impart_application = ImpartApplication(
    get_paths().game_db,
    impart_database=get_paths().impart_db,
    player_database=get_paths().player_db,
)
runtime_ids = UUIDGenerator()

def _impart_state(
    user_id: str,
    *,
    ensure: bool = False,
    validate_crystal_consistency: bool = False,
):
    return impart_application.state(
        str(user_id),
        ensure=True,
        validate_crystal_consistency=validate_crystal_consistency,
    )


def _rank_success(state: dict) -> bool:
    """Preserve the legacy pity probability without touching the old manager."""
    count = int(state.get("wish", 0))
    value = random.randrange(10000)
    for current in range(count, count + 10):
        threshold = 60 if current + 1 <= 73 else 60 + 600 * (current + 1 - 73)
        if value <= threshold or current >= 89:
            return True
    return False


cache_help = {}

time_img = [
    "花园百花",
    "花园温室",
    "画屏春-倒影",
    "画屏春-繁月",
    "画屏春-花临",
    "画屏春-皇女",
    "画屏春-满桂",
    "画屏春-迷花",
    "画屏春-霎那",
    "画屏春-邀舞",
]

impart_draw = on_command("传承祈愿", priority=16, block=True)
impart_draw2 = on_command("传承抽卡", priority=16, block=True)
impart_back = on_command(
    "传承背包", priority=15, block=True
)
impart_info = on_command(
    "传承信息",    
    priority=10,    
    block=True,
)
impart_help = on_command("传承帮助", priority=8, block=True)
impart_pk_help = on_command("虚神界帮助", priority=8, block=True)
impart_compose = on_command("传承合成", priority=15, block=True)
impart_disassemble = on_command("传承分解", priority=15, block=True)
re_impart_load = on_command("加载传承数据", priority=45, block=True)
impart_img = on_command(
    "传承卡图", aliases={"传承卡片"}, priority=50, block=True
)

__impart_help__ = """
**传承帮助**
---
**祈愿**
- 传承祈愿 [次数] [灵石]
> 默认消耗思恋结晶（10颗/次），加参数「灵石」则用灵石（1000万灵石/次）；每日合计最多1000次

**管理**
- 传承信息
> 查看传承说明
- 传承背包 [关键词|页码]
> 查看已获得的传承卡片，可按卡名筛选
- 加载传承数据
> 重新加载传承属性（显示异常时用）
- 传承卡图+名字
> 查看传承卡牌原画
- 传承合成 [重复卡] [目标卡]
> 消耗5张重复卡合成目标卡
- 传承分解 [卡名] [数量]
> 保留1张，其余分解为思恋结晶
""".strip()

__impart_pk_help__ = f"""
**虚神界帮助**
---
**功能**
- 投影虚神界
> 创建可被全服挑战的分身
- 虚神界列表
> 查看所有虚神界投影
- 虚神界对决 [编号]
> 挑战指定投影（不填则挑战{NICKNAME}）
- 虚神界修炼 [时间]
> 在虚神界中修炼
- 探索虚神界
> 获取随机虚神界祝福
- 虚神界信息
> 查看个人虚神界状态

**神魂承载**
> 每次虚神界修炼增加5%承载；今日累计修炼每满150分钟再增加5%。
> 今日承载达到100%后，虚神界修炼获得修为固定为1。

**思恋结晶**
- 获取方式
> 虚神界对决
- 双方共6次机会，其中必有一次暴毙
- 胜利
> 20结晶（不消耗次数）
- 失败
> 10结晶（消耗1次次数）
- 每日对决次数：5次
""".strip()

@impart_help.handle(parameterless=[Cooldown(cd_time=0)])
async def impart_help_(
    bot: Bot, event: GroupMessageEvent | PrivateMessageEvent
):
    """传承帮助"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    msg = __impart_help__
    await send_help_message(bot, event, msg, k1="祈愿", v1="传承祈愿", k2="信息", v2="传承信息", k3="背包", v3="传承背包")
    await impart_help.finish()

@impart_pk_help.handle(parameterless=[Cooldown(cd_time=0)])
async def impart_pk_help_(
    bot: Bot, event: GroupMessageEvent | PrivateMessageEvent
):
    """虚神界帮助"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    msg = __impart_pk_help__
    await send_help_message(bot, event, msg, k1="对决", v1="虚神界对决", k2="信息", v2="虚神界信息", k3="探索", v3="虚神界探索")
    await impart_pk_help.finish()

DAILY_DRAW_LIMIT = 1000


def _parse_impart_draw_args(args) -> tuple[int, bool, str | None]:
    """Parse '2', '2 灵石', '灵石 2', '结晶 3' -> (times, use_stone, error_text)."""
    plain = args.extract_plain_text().strip() if args is not None else ""
    use_stone = ("灵石" in plain) or ("stone" in plain.lower())
    cleaned = (
        plain.replace("思恋结晶", " ").replace("结晶", " ")
        .replace("灵石", " ").replace("stone", " ").replace("Stone", " ").strip()
    )
    parts = [x for x in cleaned.split() if x]
    if len(parts) > 1:
        return 0, use_stone, "祈愿次数必须为正整数，例如：传承祈愿 2 或 传承祈愿 2 灵石。"
    times = 1
    if parts:
        if not parts[0].isascii() or not parts[0].isdigit() or not parts[0].strip("0"):
            return 0, use_stone, "祈愿次数必须为正整数，例如：传承祈愿 2 或 传承祈愿 2 灵石。"
        times = parse_quantity(parts[0], DAILY_DRAW_LIMIT)
        if times is None:
            return 0, use_stone, f"传承祈愿和抽卡每日共用上限{DAILY_DRAW_LIMIT}次，请减少次数。"
    return times, use_stone, None


@impart_draw.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("传承祈愿", known_rejections=("impart_rows_inconsistent", "impart_write_rejected", "impart_crystal_precision_unavailable"))
async def impart_draw_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    """传承祈愿：默认思恋结晶（10颗=1次祈愿），参数加「灵石」则用灵石（1000万灵石=1次祈愿）；每日合计上限1000次。"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    isUser, user_info, msg = check_user(event)
    if not isUser:
        await handle_send(bot, event, msg, md_type="我要修仙")
        return
    times, use_stone, err = _parse_impart_draw_args(args)
    if err:
        await handle_send(bot, event, err)
        await impart_draw.finish()
        return
    user_id = str(user_info["user_id"])
    daily_limit = DAILY_DRAW_LIMIT
    if use_stone:
        await _run_stone_draw(bot, event, user_id, user_info, times, action_label="传承祈愿")
        await impart_draw.finish()
        return

    required_crystals = times * 10
    event_id = str(getattr(event, "message_id", "") or getattr(event, "id", "") or "").strip()
    operation_id = f"impart-crystal-draw:{event_id}:{user_id}" if event_id else f"impart-crystal-draw:{user_id}:{runtime_ids.new_id()}"
    prior = impart_application.crystal_draw_result(operation_id, user_id, required_crystals, times)
    if prior is not None:
        if prior.status == "duplicate":
            await handle_send(bot, event, "道友的传承祈愿已完成，该请求已经处理，无需重复提交。")
        elif prior.status == "precision_unavailable":
            await handle_send(bot, event, result_failure("传承祈愿", prior))
        else:
            await handle_send(bot, event, "祈愿请求与已处理请求不一致，请重新发起。")
        await impart_draw.finish()
        return

    impart_data_draw = _impart_state(user_id, ensure=True)
    if impart_data_draw is None:
        await handle_send(bot, event, "传承角色资料初始化未完成，请联系管理员检查初始化记录。")
        return
    used = int(impart_data_draw.get("impart_num") or 0)
    if used >= daily_limit:
        await handle_send(bot, event, f"道友今日传承祈愿已达上限（{daily_limit}次），请明日再来！")
        await impart_draw.finish()
        return
    if as_int_like(impart_data_draw['stone_num']) < required_crystals:
        await handle_send(bot, event, f"思恋结晶数量不足，祈愿{times}次需要{required_crystals}颗（10颗/次）!")
        await impart_draw.finish()
        return
    times = min(times, daily_limit - used)
    required_crystals = times * 10

    card_definitions = impart_application.card_definitions()
    img_list = tuple(card_definitions)
    if not img_list:
        await handle_send(bot, event, "请检查卡图数据完整！")
        await impart_draw.finish()
        return

    current_wish = int(impart_data_draw["wish"])
    probability_wish = current_wish
    drawn_cards = []
    total_seclusion_time = 0
    guaranteed_pulls = 0
    for _ in range(times):
        current_wish += 10
        if current_wish >= 89:
            drawn_cards.append(random.choice(img_list))
            guaranteed_pulls += 1
            total_seclusion_time += 1200
            current_wish = 0
            probability_wish = 0
        else:
            if _rank_success({"wish": probability_wish}):
                drawn_cards.append(random.choice(img_list))
                total_seclusion_time += 1200
                current_wish = 0
                probability_wish = 0
            else:
                total_seclusion_time += 660
    total_seclusion_time = total_seclusion_time // 10

    result = impart_application.crystal_draw(
        operation_id=operation_id,
        user_id=user_id,
        expected_stone=as_int_like(impart_data_draw['stone_num']),
        expected_wish=int(impart_data_draw["wish"]),
        cost=required_crystals,
        new_wish=current_wish,
        exp_minutes=total_seclusion_time,
        cards=drawn_cards,
        card_definitions=card_definitions,
        requested_pulls=times,
        statistics_user_id=get_impersonating_target(user_id) or str(user_id),
        statistics={
            "传承祈愿": times,
            "传承祈愿次数": times,
            "思恋结晶消耗": required_crystals,
            "虚神界时间获取": total_seclusion_time,
            "传承保底次数": guaranteed_pulls,
        },
        count_pulls=times,
    )
    if result.status == "duplicate":
        await handle_send(bot, event, "道友的传承祈愿已完成，该请求已经处理，无需重复提交。")
        return
    if not result.succeeded:
        await handle_send(bot, event, result_failure("传承祈愿", result))
        return
    new_cards = list(result.new_cards)
    total_new_cards = len(new_cards)
    total_duplicates = len(drawn_cards) - total_new_cards
    duplicate_cards_info = [
        f"{card}x{drawn_cards.count(card)}" for card in dict.fromkeys(drawn_cards) if card in result.existing_cards
    ][:10]
    more_msg = f"\n(还有{total_duplicates - 10}张重复卡未显示)" if total_duplicates > 10 else ""
    invalidate_player_data_cache(
        "statistics",
        ("传承祈愿", "传承祈愿次数", "思恋结晶消耗", "虚神界时间获取", "传承新卡", "传承重复卡", "传承保底次数"),
    )
    log_message(user_id, f"[传承祈愿] 消耗思恋结晶{required_crystals}颗，获得闭关时间{total_seclusion_time}分钟，新卡{total_new_cards}张")
    summary_msg = (
        f"道友的传承祈愿（思恋结晶 × {times}次）\n"
        f"累计获得{total_seclusion_time}分钟闭关时间！\n"
        f"新获得卡片({total_new_cards}张)：{', '.join(new_cards) if new_cards else '无'}\n"
        f"重复卡片({total_duplicates}张)：{', '.join(duplicate_cards_info) if duplicate_cards_info else '无'}{more_msg}\n"
        f"触发保底次数：{guaranteed_pulls}次\n"
        f"当前抽卡概率：{current_wish % 90}/90\n"
        f"消耗思恋结晶：{required_crystals}颗\n"
        f"剩余思恋结晶：{result.stone_num}颗\n"
        f"今日已祈愿：{used + times}/{daily_limit}次（两种货币共用上限）"
    )
    await handle_send(bot, event, summary_msg, md_type="传承", k1="再抽1次", v1="传承祈愿 1", k2="灵石祈愿", v2=f"传承祈愿 {times} 灵石", k3="背包", v3="传承背包")


async def _run_stone_draw(bot, event, user_id: str, user_info: dict, requested_times: int, action_label: str = "传承祈愿"):
    """1000万灵石 = 1 次祈愿。先查回执重放（幂等），再判每日上限与余额。"""
    daily_limit = DAILY_DRAW_LIMIT
    user_stone_num = as_int_like(user_info['stone'])
    impart_data_draw = _impart_state(user_id, ensure=True)
    if impart_data_draw is None:
        await handle_send(bot, event, "传承角色资料初始化未完成，请联系管理员检查初始化记录。")
        return
    requested_pulls = int(requested_times)
    operation_id = _stone_op_id(event, user_id)
    prior = impart_application.draw_result(operation_id, str(user_id), requested_pulls)
    if prior is not None:
        if prior.status == "duplicate":
            await handle_send(bot, event, f"道友的{action_label}已完成，该请求已经处理，无需重复提交。")
        else:
            await handle_send(bot, event, "祈愿请求与已处理请求不一致，请重新发起。")
        return
    used = int(impart_data_draw['impart_num'] or 0)
    if used >= daily_limit:
        await handle_send(bot, event, f"道友今日传承祈愿已达上限（{daily_limit}次），请明日再来！")
        return
    times = min(requested_pulls, daily_limit - used)
    required_crystals = times * 10000000
    if user_stone_num < required_crystals:
        await handle_send(bot, event, f"灵石不足，祈愿{times}次需要{number_to(required_crystals)}灵石（1000万/次）!")
        return

    card_definitions = impart_application.card_definitions()
    img_list = tuple(card_definitions)
    if not img_list:
        await handle_send(bot, event, "请检查卡图数据完整！")
        return
    current_wish = int(impart_data_draw["wish"])
    probability_wish = current_wish
    drawn_cards = []
    guaranteed_pulls = 0
    for _ in range(times):
        current_wish += 10
        if current_wish >= 89:
            drawn_cards.append(random.choice(img_list))
            guaranteed_pulls += 1
            current_wish = 0
            probability_wish = 0
        else:
            if _rank_success({"wish": probability_wish}):
                drawn_cards.append(random.choice(img_list))
                current_wish = 0
                probability_wish = 0

    result = impart_application.draw(
        operation_id=_stone_op_id(event, user_id),
        user_id=str(user_id),
        expected_stone=user_stone_num,
        expected_wish=int(impart_data_draw["wish"]),
        expected_count=used,
        cost=required_crystals,
        new_wish=current_wish,
        pulls=times,
        cards=drawn_cards,
        card_definitions=card_definitions,
        statistics_user_id=get_impersonating_target(user_id) or str(user_id),
        requested_pulls=int(requested_times),
        statistics={
            "传承祈愿": times,
            "传承祈愿次数": times,
            "传承抽卡": times,
            "传承抽卡次数": times,
            "传承抽卡灵石消耗": required_crystals,
            "传承保底次数": guaranteed_pulls,
        },
    )
    if result.status == "duplicate":
        await handle_send(bot, event, f"道友的{action_label}已完成，该请求已经处理，无需重复提交。")
        return
    if not result.succeeded:
        await handle_send(bot, event, result_failure(action_label, result))
        return
    new_cards = list(result.new_cards)
    total_new_cards = len(new_cards)
    total_duplicates = len(drawn_cards) - total_new_cards
    duplicate_cards_info = [
        f"{card}x{drawn_cards.count(card)}" for card in dict.fromkeys(drawn_cards) if card in result.existing_cards
    ][:10]
    more_msg = f"\n(还有{total_duplicates - 10}张重复卡未显示)" if total_duplicates > 10 else ""
    invalidate_player_data_cache(
        "statistics",
        ("传承祈愿", "传承祈愿次数", "传承抽卡", "传承抽卡次数", "传承抽卡灵石消耗", "传承新卡", "传承重复卡", "传承保底次数"),
    )
    log_message(user_id, f"[传承祈愿] 消耗灵石{number_to(required_crystals)}，祈愿{times}次，新卡{total_new_cards}张")
    summary_msg = (
        f"道友的传承祈愿（灵石 × {times}次）\n"
        f"新获得卡片({total_new_cards}张)：{', '.join(new_cards) if new_cards else '无'}\n"
        f"重复卡片({total_duplicates}张)：{', '.join(duplicate_cards_info) if duplicate_cards_info else '无'}{more_msg}\n"
        f"触发保底次数：{guaranteed_pulls}次\n"
        f"当前抽卡概率：{current_wish % 90}/90\n"
        f"消耗灵石：{number_to(required_crystals)}\n"
        f"剩余灵石：{number_to(max(0, user_stone_num - required_crystals))}\n"
        f"今日已祈愿：{used + times}/{daily_limit}次（两种货币共用上限）"
    )
    await handle_send(bot, event, summary_msg, md_type="传承", k1="再抽1次", v1=f"传承祈愿 灵石 {times}", k2="结晶祈愿", v2=f"传承祈愿 {times}", k3="背包", v3="传承背包")


def _stone_op_id(event, user_id: str) -> str:
    event_id = str(getattr(event, "message_id", "") or getattr(event, "id", "") or "").strip()
    return f"impart-draw:{event_id}:{user_id}" if event_id else f"impart-draw:{user_id}:{runtime_ids.new_id()}"


@impart_draw2.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("传承抽卡", known_rejections=("impart_rows_inconsistent", "impart_write_rejected", "impart_crystal_precision_unavailable"))
async def impart_draw2_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    """传承抽卡（与传承祈愿同一套规则和上限：默认思恋结晶，加参数灵石则用灵石）"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    isUser, user_info, msg = check_user(event)
    if not isUser:
        await handle_send(bot, event, msg, md_type="我要修仙")
        return
    plain = args.extract_plain_text().strip() if args is not None else ""
    times, use_stone, err = _parse_impart_draw_args(args)
    if err:
        if plain and not use_stone and err.startswith("祈愿次数必须"):
            await handle_send(bot, event, "传承抽卡次数必须为正整数，例如：传承抽卡 2。")
        else:
            await handle_send(bot, event, err)
        await impart_draw2.finish()
        return
    # Direct draw call kept on this handler for AST boundary audit when 灵石 mode is chosen
    user_id = str(user_info["user_id"])
    if use_stone:
        await _run_stone_draw(bot, event, user_id, user_info, times, action_label="传承祈愿")
    else:
        await impart_draw_(bot, event, args)
        await impart_draw2.finish()
        return
    await impart_draw2.finish()


@guard_command("使用祈愿石", known_rejections=("impart_crystal_precision_unavailable",))
async def use_wishing_stone(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, item_id, quantity):
    """使用祈愿石"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    isUser, user_info, msg = check_user(event)
    if not isUser:
        await handle_send(bot, event, msg, md_type="我要修仙")
        return
    user_id = user_info["user_id"]

    impart_data_draw = _impart_state(user_id, ensure=True)
    if impart_data_draw is None:
        await handle_send(bot, event, "传承角色资料初始化未完成，请联系管理员检查初始化记录。")
        return
    card_definitions = impart_application.card_definitions()
    img_list = tuple(card_definitions)
    if not img_list:
        await handle_send(bot, event, "请检查卡图数据完整！")
        return

    event_id = str(getattr(event, "message_id", "") or getattr(event, "id", "") or runtime_ids.new_id())
    operation_id = f"impart-prayer:{event_id}:{user_id}:{item_id}"
    drawn_cards = [random.choice(img_list) for _ in range(quantity)]
    result = impart_application.prayer_settle(
        operation_id=operation_id,
        user_id=user_id,
        game_database=get_paths().game_db,
        player_database=get_paths().player_db,
        item_id=item_id,
        quantity=quantity,
        cards=drawn_cards,
        card_definitions=card_definitions,
    )
    if result.status == "item_missing":
        await handle_send(bot, event, "祈愿石数量不足，未进行祈愿。")
        return
    if not result.succeeded:
        await handle_send(bot, event, result_failure("使用祈愿石", result))
        return

    drawn_cards = list(result.cards)
    new_cards = list(result.new_cards)
    total_new_cards = len(new_cards)
    total_duplicates = len(drawn_cards) - total_new_cards

    # 计算重复卡片信息（只显示前10个，避免消息过长）
    duplicate_cards_info = []
    duplicate_display_limit = 10
    for card, count in Counter(drawn_cards).items():
        duplicate_count = count - int(card in new_cards)
        if duplicate_count > 0 and len(duplicate_cards_info) < duplicate_display_limit:
            duplicate_cards_info.append(f"{card}x{duplicate_count}")
    
    # 如果有更多重复卡未显示
    more_duplicates_msg = ""
    if total_duplicates > duplicate_display_limit:
        more_duplicates_msg = f"\n(还有{total_duplicates - duplicate_display_limit}张重复卡未显示)"

    if result.status == "applied":
        invalidate_player_data_cache("statistics", ("祈愿石使用", "传承新卡", "传承重复卡"))
        log_message(
            user_id,
            f"[祈愿石] 使用{quantity}颗，获得新卡{total_new_cards}张，重复{total_duplicates}张"
        )
    
    # 构建结果消息
    new_cards_msg = f"新卡片({total_new_cards}张)：{', '.join(new_cards) if new_cards else '无'}"
    duplicate_cards_msg = f"重复卡片({total_duplicates}张)：{', '.join(duplicate_cards_info) if duplicate_cards_info else '无'}{more_duplicates_msg}"
    
    final_msg = f"""**祈愿结果**
---
{new_cards_msg}
{duplicate_cards_msg}
"""
    if result.status == "duplicate":
        final_msg = final_msg.rstrip() + "\n该祈愿请求已经处理，无需重复提交。"
    await handle_send(bot, event, final_msg, md_type="传承", k1="再次", v1="道具使用 祈愿石", k2="背包", v2="传承背包", k3="卡图", v3="传承卡图")
    return

@guard_command("使用思恋流沙", known_rejections=("impart_crystal_precision_unavailable", "impart_rows_inconsistent", "impart_write_rejected"))
async def use_love_sand(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, item_id, quantity):
    """使用思恋流沙"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    isUser, user_info, msg = check_user(event)
    user_id = user_info["user_id"]
    if not isUser:
        await handle_send(bot, event, msg, md_type="我要修仙")
        return
        
    # 获取当前思恋结晶数量
    impart_data_draw = _impart_state(user_id, ensure=True)
    if impart_data_draw is None:
        await handle_send(bot, event, "传承角色资料初始化未完成，请联系管理员检查初始化记录。")
        return
    
    current_stones = impart_data_draw["stone_num"]
    
    item_count = impart_application.item_count(user_id, item_id)
    event_id = str(getattr(event, "message_id", "") or getattr(event, "id", "") or "").strip()
    operation_id = f"love-sand:{event_id}:{user_id}:{item_id}" if event_id else f"love-sand:{runtime_ids.new_id()}:{user_id}:{item_id}"
    total_gained = sum(random.choice([10, 20, 30]) for _ in range(quantity))
    result = impart_application.love_sand(
        operation_id=operation_id, user_id=str(user_id),
        game_database=get_paths().game_db, player_database=get_paths().player_db,
        item_id=item_id, quantity=quantity, gained=total_gained,
        expected_item_count=item_count, expected_stone_num=current_stones,
    )

    if result.status == "duplicate":
        final_msg = (
            f"获得思恋结晶 {result.gained} 颗\n当前思恋结晶：{result.stone_num}颗\n"
            f"该使用请求已经处理，无需重复提交。"
        )
        await handle_send(bot, event, final_msg)
        return
    if not result.succeeded:
        await handle_send(bot, event, result_failure("使用思恋流沙", result))
        return
    log_message(user_id, f"[思恋流沙] 使用{quantity}个，获得思恋结晶{result.gained}颗")
    final_msg = f"获得思恋结晶 {result.gained} 颗\n当前思恋结晶：{result.stone_num}颗"
    await handle_send(bot, event, final_msg)
    return

@impart_back.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("传承背包", known_rejections=("impart_crystal_precision_unavailable",))
async def impart_back_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    """传承背包"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    isUser, user_info, msg = check_user(event)
    if not isUser:
        await handle_send(bot, event, msg, md_type="我要修仙")
        return

    user_id = user_info["user_id"]
    impart_data_draw = _impart_state(user_id)
    if impart_data_draw is None:
        await handle_send(bot, event, "传承角色资料初始化未完成，请联系管理员检查初始化记录。")
        return

    card_dict = impart_application.cards(user_id)
    if not card_dict:
        await handle_send(bot, event, "暂无传承卡片")
        return
    
    # 解析页码/关键词参数
    parsed = parse_page_arg(args.extract_plain_text().strip())
    keyword = parsed["keyword"]
    page = parsed["page"]
    
    # 按数量从多到少排序，数量相同的按卡名排序（先按关键词筛选）
    sorted_cards = sorted(
        (
            (card_name, count)
            for card_name, count in card_dict.items()
            if matches_keyword([card_name], keyword)
        ),
        key=lambda x: (-x[1], x[0]),
    )
    if keyword and not sorted_cards:
        await handle_send(bot, event, empty_notice(keyword, "传承背包"))
        return
    
    # 分页设置
    cards_per_page = 30
    total_pages = (len(sorted_cards) + cards_per_page - 1) // cards_per_page
    page = max(1, min(page, total_pages))
    
    # 获取当前页的卡片
    start_idx = (page - 1) * cards_per_page
    end_idx = start_idx + cards_per_page
    current_page_cards = sorted_cards[start_idx:end_idx]
    
    # 生成卡片列表
    card_lines = []
    for card_name, count in current_page_cards:
        stars = get_star_rating(count)
        card_lines.append(f"{stars} {card_name} (x{count})")
    
    # 构建消息
    title = f"道友的传承卡片：\n"
    msg = "\n".join(card_lines)
    l_msg = []
    
    # 只在第一页显示总数和种类
    if page == 1:
        unique_cards = len(sorted_cards)
        total_cards = sum(count for _card, count in sorted_cards)
        msg += f"\n\n卡片种类：{unique_cards}/106"
        msg += f"\n总卡片数：{total_cards}"
        if keyword:
            msg += f"\n筛选：「{keyword}」"
    
    # 添加分页信息
    next_cmd = page_command("传承背包", keyword, min(page + 1, total_pages))
    page_label = f"{page}/{total_pages}"
    msg += f"\n\n第{page}/{total_pages}页"
    msg += f"\n输入【{next_cmd}】查看其他页"
    l_msg.append(msg)
    page = ["翻页", next_cmd, "信息", "传承信息", "卡图", "传承卡图", page_label]
    await send_msg_handler(bot, event, '传承背包', bot.self_id, l_msg, title=title, page=page)

@re_impart_load.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("加载传承数据", known_rejections=("impart_crystal_precision_unavailable",))
async def re_impart_load_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    """加载传承数据"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    isUser, user_info, msg = check_user(event)
    if not isUser:
        await handle_send(bot, event, msg, md_type="我要修仙")
        return

    user_id = user_info["user_id"]
    impart_data_draw = _impart_state(user_id)
    if impart_data_draw is None:
        await handle_send(
            bot, event, "传承角色资料初始化未完成，请联系管理员检查初始化记录。"
        )
        return
    # 更新传承数据
    info = bool(impart_application.refresh(user_id))
    if info:
        msg = "传承数据加载完成！"
    else:
        msg = "传承数据加载失败！"
    await handle_send(bot, event, msg)


@impart_info.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command(
    "传承信息",
    known_rejections=("impart_crystal_precision_unavailable", "impart_rows_inconsistent"),
)
async def impart_info_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    """传承信息"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    isUser, user_info, msg = check_user(event)
    if not isUser:
        await handle_send(bot, event, msg, md_type="我要修仙")
        return
    user_id = user_info["user_id"]
    impart_data_draw = _impart_state(user_id)
    if impart_data_draw is None:
        await handle_send(
            bot, event, "传承角色资料初始化未完成，请联系管理员检查初始化记录。"
        )
        return

    msg = f"""
**传承总属性**
---
> 攻击提升：{format_impart_percent(impart_data_draw["impart_atk_per"])}
> 气血提升：{format_impart_percent(impart_data_draw["impart_hp_per"])}
> 真元提升：{format_impart_percent(impart_data_draw["impart_mp_per"])}
> 会心提升：{format_impart_percent(impart_data_draw["impart_know_per"])}
> 会心伤害提升：{format_impart_percent(impart_data_draw["impart_burst_per"])}
> 闭关经验提升：{format_impart_percent(impart_data_draw["impart_exp_up"])}
> 炼丹收获数量提升：{impart_data_draw["impart_mix_per"]}颗
> 灵田收取数量提升：{impart_data_draw["impart_reap_per"]}颗
> 每日双修次数提升：{impart_data_draw["impart_two_exp"]}次
> boss战攻击提升：{format_impart_percent(impart_data_draw["boss_atk"])}

> 思恋结晶：{impart_data_draw["stone_num"]}颗"""
    await handle_send(bot, event, msg, md_type="传承", k1="祈愿", v1="传承祈愿", k2="背包", v2="传承背包", k3="帮助", v3="传承帮助")

@impart_img.handle(parameterless=[Cooldown(cd_time=0)])
async def impart_img_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    """传承卡图"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    img_list = tuple(impart_application.card_definitions())
    img_name = str(args.extract_plain_text().strip())
    if not img_name:
        msg = "请输入正确格式：传承卡图 卡图名"
        await handle_send(bot, event, msg, md_type="传承", k1="卡图", v1="传承卡图", k2="背包", v2="传承背包", k3="帮助", v3="传承帮助")
        await impart_img.finish()

    if img_name not in img_list:
        msg = "没有找到此卡图！"
        await handle_send(bot, event, msg, md_type="传承", k1="卡图", v1="传承卡图", k2="背包", v2="传承背包", k3="帮助", v3="传承帮助")
        await impart_img.finish()

    # 判断是否允许发送图片
    if getattr(XiuConfig(), 'impart_image', True):  # 默认True防止未定义时报错
        img = get_image_representation(img_name)
        try:
            await handle_pic_send(bot, event, img)
        except Exception as e:
            # 如果发送图片失败，降级为发送文本属性
            logger.opt(colors=True).warning(f"发送传承卡图失败，降级发送文本。错误：{e}")
            description = get_impart_card_description(img_name)
            await handle_send(bot, event, f"传承卡图：{img_name}\n{description}")
    else:
        # 不发送图片，只发送属性文本
        description = get_impart_card_description(img_name)
        await handle_send(bot, event, f"传承卡图：{img_name}\n{description}")


@impart_compose.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("传承合成")
async def impart_compose_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    bot, _ = await assign_bot(bot=bot, event=event)
    is_user, user_info, msg = check_user(event)
    if not is_user:
        await handle_send(bot, event, msg, md_type="我要修仙")
        return
    parts = args.extract_plain_text().strip().split()
    if len(parts) != 2:
        await handle_send(bot, event, "格式：传承合成 重复卡名 目标卡名")
        return
    source_card, target_card = parts
    card_definitions = impart_application.card_definitions()
    if source_card not in card_definitions or target_card not in card_definitions:
        await handle_send(bot, event, "传承卡名不存在，请检查后重试！")
        return
    user_id = str(user_info["user_id"])
    event_id = str(getattr(event, "message_id", "") or getattr(event, "id", "") or "").strip()
    operation_id = f"impart-compose:{event_id}:{user_id}" if event_id else f"impart-compose:{user_id}:{runtime_ids.new_id()}"
    cards = impart_application.cards(user_id)
    outcome = impart_application.compose(
        operation_id=operation_id,
        user_id=user_id,
        source_card=source_card,
        target_card=target_card,
        expected_source_quantity=cards.get(source_card, 0),
        expected_target_quantity=cards.get(target_card, 0),
        cost=5,
        card_definitions=card_definitions,
    )
    result = outcome

    if result.status == "duplicate":
        await handle_send(
            bot, event,
            f"合成成功：{source_card}剩余{result.source_quantity}张，{target_card}现有{result.target_quantity}张\n"
            f"该合成请求已经处理，无需重复提交。"
        )
        return
    if not result.succeeded:
        await handle_send(bot, event, result_failure("传承合成", result))
        return
    await handle_send(bot, event, f"合成成功：{source_card}剩余{result.source_quantity}张，{target_card}现有{result.target_quantity}张")


@impart_disassemble.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("传承分解", known_rejections=("impart_rows_inconsistent", "impart_write_rejected", "impart_crystal_precision_unavailable"))
async def impart_disassemble_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    bot, _ = await assign_bot(bot=bot, event=event)
    is_user, user_info, msg = check_user(event)
    if not is_user:
        await handle_send(bot, event, msg, md_type="我要修仙")
        return
    parts = args.extract_plain_text().strip().split()
    if not parts or len(parts) > 2 or (len(parts) == 2 and not parts[1].isdigit()):
        await handle_send(bot, event, "格式：传承分解 卡名 [数量]")
        return
    card_name = parts[0]
    maximum = XiuConfig().max_goods_num
    quantity = parse_quantity(parts[1], maximum) if len(parts) == 2 else 1
    if quantity is None:
        await handle_send(bot, event, f"传承卡名或数量无效！每次可分解1至{maximum}张。")
        return
    card_definitions = impart_application.card_definitions()
    if card_name not in card_definitions:
        await handle_send(bot, event, "传承卡名或数量无效！")
        return
    user_id = str(user_info["user_id"])
    event_id = str(getattr(event, "message_id", "") or getattr(event, "id", "") or "").strip()
    operation_id = f"impart-disassemble:{event_id}:{user_id}" if event_id else f"impart-disassemble:{user_id}:{runtime_ids.new_id()}"
    cards = impart_application.cards(user_id)
    impart_state = _impart_state(user_id)
    if impart_state is None:
        await handle_send(bot, event, "未找到传承数据！")
        return
    result = impart_application.disassemble(
        operation_id=operation_id,
        user_id=user_id,
        card_name=card_name,
        quantity=quantity,
        expected_card_quantity=cards.get(card_name, 0),
        expected_stone_quantity=impart_state["stone_num"],
        reward_per_card=2,
        card_definitions=card_definitions,
    )

    if result.status == "duplicate":
        await handle_send(
            bot, event,
            f"分解成功：{card_name}剩余{result.card_quantity}张，思恋结晶现有{result.stone_quantity}颗\n"
            f"该分解请求已经处理，无需重复提交。"
        )
        return
    if not result.succeeded:
        await handle_send(bot, event, result_failure("传承分解", result))
        return
    await handle_send(bot, event, f"分解成功：{card_name}剩余{result.card_quantity}张，思恋结晶现有{result.stone_quantity}颗")
