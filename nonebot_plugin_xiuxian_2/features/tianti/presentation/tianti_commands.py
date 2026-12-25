import random
import re
import time
from datetime import datetime
from ....compatibility.framework import logger
from ....adapters.nonebot.matchers import on_command
from ....adapters.nonebot.command_guard import guard_command, result_failure
from ....compatibility.framework import CommandArg
from ....adapters.nonebot.event_bridge import Bot, Message, GroupMessageEvent, PrivateMessageEvent
from ....adapters.nonebot.cooldown import assign_bot, Cooldown
from ....adapters.nonebot.player_checks import check_user
from ....adapters.nonebot.message_helpers import handle_send
from ....adapters.nonebot.message_helpers import send_msg_handler
from ....core.number_format import number_to
from ....adapters.nonebot.message_helpers import send_help_message
from ...sect.member_queries import get_user_sect_fairyland_level as _get_user_sect_fairyland_level

from ....infrastructure.config.item_catalog import Items
from ...world_events.presentation.world_events_commands import get_spirit_vein_tianti_bonus_msg, get_spirit_vein_tianti_multiplier
from ..tianti_data import (
    get_tianti_level_data,
    get_next_tianti_level_name,
    get_tianti_level_index,
    get_opened_qiaoxue_count,
    get_qiaoxue_pool,
    QiaoxueConfigurationError,
    read_qiaoxue_pool_strict,
)
from ...tianti_settlement.application import TiantiSettlementApplication
from ...tianti_training.application import TiantiTrainingApplication
from ...tianti_training.bath_history import (
    TiantiBathHistoryApplication,
    format_tianti_bath_history,
)
from ...tianti_training.progress_history import (
    TiantiProgressHistoryApplication,
    format_tianti_progress_history,
)
from ...tianti_training.presentation import (
    bath_remaining_text,
    bath_schedule,
    bath_status,
    breakthrough_progress,
    calc_qiaoxue_bonus,
    calculate_tianti_gain_rate,
    get_active_medicine_bath,
    get_sect_fairyland_bonus,
    qiaoxue_unlock_limit,
    render_bath_remaining_suffix,
    render_bath_schedule,
    render_bath_status,
    render_breakthrough_status,
)
from ....paths import get_paths
from ....infrastructure.ids import UUIDGenerator
from ....infrastructure.clock import SystemClock
from ....infrastructure.clock_parsing import business_now

tianti_settlement_application = TiantiSettlementApplication(
    get_paths().player_db,
    spirit_vein_multiplier=get_spirit_vein_tianti_multiplier,
)
tianti_training_application = TiantiTrainingApplication(
    get_paths().game_db,
    get_paths().player_db,
)
tianti_bath_history_application = TiantiBathHistoryApplication(
    get_paths().game_db,
    clock=SystemClock(),
)
tianti_progress_history_application = TiantiProgressHistoryApplication(
    get_paths().game_db,
    get_paths().player_db,
    clock=SystemClock(),
)
runtime_ids = UUIDGenerator()
runtime_clock = SystemClock()

def _tianti_choice_seed(operation_id: str) -> int:
    return int.from_bytes(str(operation_id).encode("utf-8"), "little") % (2**63)

items = Items()

tianti_help = on_command("炼体帮助", priority=10, block=True)
tianti_settle = on_command("炼体结算", priority=10, block=True)
tianti_stone = on_command("灵石炼体", priority=10, block=True)
tianti_break = on_command("炼体突破", priority=10, block=True)
tianti_info = on_command("我的炼体", aliases={"炼体状态"}, priority=10, block=True)
tianti_chongqiao = on_command("冲窍", priority=10, block=True)
tiqiao_info = on_command("我的体窍", priority=10, block=True)
tianti_level_help = on_command("炼体境界", priority=10, block=True)
tianti_medicine_bath = on_command("炼体药浴", aliases={"药浴"}, priority=10, block=True)
tianti_bath_history = on_command(
    "我的药浴记录", aliases={"药浴记录"}, priority=10, block=True
)
tianti_progress_history = on_command(
    "我的炼体记录", aliases={"炼体记录"}, priority=10, block=True
)

MEDICINE_BATH_DURATION_MINUTES = 360
MEDICINE_BATH_UNIT_EFFECT = 1 / 30
MEDICINE_BATH_FULL_EFFECT_UNITS = 15
MEDICINE_BATH_MAX_UNITS = 30
MEDICINE_BATH_MAX_EFFECT = 2.0
MEDICINE_BATH_TIME_CONFIG = [
    {
        "name": "子卯阴息",
        "start": 23,
        "end": 5,
        "range": (1.85, 2.00),
        "herbs": {"夜交藤", "鬼臼草", "腐骨灵花", "渊血冥花", "阴阳黄泉花", "厉魂血珀", "炼魂珠", "绝魂草", "冥胎骨", "鬼面花"},
    },
    {
        "name": "卯午生机",
        "start": 5,
        "end": 11,
        "range": (1.65, 1.85),
        "herbs": {"恒心草", "天青花", "九叶芝", "玉髓芝", "天蝉灵叶", "三叶青芝", "木灵三针花", "檀芒九叶花", "森檀木", "太清玄灵草"},
    },
    {
        "name": "午酉血火",
        "start": 11,
        "end": 17,
        "range": (1.75, 1.95),
        "herbs": {"血莲精", "鸡冠草", "地心火芝", "冰灵焰草", "地心淬灵乳", "离火梧桐芝", "火精枣", "血菩提", "重元换血草", "凤血果"},
    },
    {
        "name": "酉子玄凝",
        "start": 17,
        "end": 23,
        "range": (1.70, 1.90),
        "herbs": {"银精芝", "雪玉骨参", "八角玄冰草", "坎水玄冰果", "浩淼水藤", "玄冰花", "冰灵果", "冰精芝", "月灵花", "太乙碧莹花"},
    },
]


def _get_tianti_cap(data: dict) -> int:
    return tianti_training_application.profile_cap(data)


def _get_tianti_sect_fairyland_level(user_info: dict) -> int:
    sect_id = (user_info or {}).get("sect_id")
    if not sect_id:
        return 0
    from ...sect.presentation.sect_commands import sect_application

    sect_info = sect_application.get_sect_info(sect_id)
    if not sect_info:
        return 0
    try:
        return int(sect_info.get("sect_fairyland", 0) or 0)
    except (TypeError, ValueError, OverflowError):
        return 0


def _get_active_medicine_bath(data: dict, now_t: datetime):
    return get_active_medicine_bath(data, now_t)


def _medicine_bath_slot(hour: int):
    for conf in MEDICINE_BATH_TIME_CONFIG:
        start = conf["start"]
        end = conf["end"]
        if start <= end:
            if start <= hour < end:
                return conf
        else:
            if hour >= start or hour < end:
                return conf
    return MEDICINE_BATH_TIME_CONFIG[0]


def _parse_medicine_bath_items(text: str):
    tokens = [token for token in re.split(r"[\s,，、;；]+", text.strip()) if token]
    result = []
    idx = 0
    while idx < len(tokens):
        token = tokens[idx]
        amount = 1
        match = re.match(r"^(.+?)[xX*×](\d+)$", token)
        if match:
            herb_name = match.group(1).strip()
            amount = int(match.group(2))
        else:
            herb_name = token.strip()
            if idx + 1 < len(tokens) and tokens[idx + 1].isdigit():
                amount = int(tokens[idx + 1])
                idx += 1

        if herb_name and amount > 0:
            result.append((herb_name, amount))
        idx += 1
    return result


def _medicine_bath_effect(units: int):
    valid_units = max(0, min(int(units), MEDICINE_BATH_MAX_UNITS))
    return round(min(MEDICINE_BATH_MAX_EFFECT, 1 + valid_units * MEDICINE_BATH_UNIT_EFFECT), 4)


def _format_medicine_bath_plan(plan, limit: int = 6):
    names = [f"{item['name']}x{item['amount']}" for item in plan]
    if len(names) > limit:
        return "、".join(names[:limit]) + f"等{len(names)}种"
    return "、".join(names)


def _format_medicine_bath_percent(effect: float):
    return f"{effect * 100:.2f}".rstrip("0").rstrip(".")


def _format_sect_fairyland_msg(result: dict) -> str:
    sect_bonus = float(result.get("sect_bonus", 0) or 0)
    if sect_bonus <= 0:
        return ""
    return f"\n宗门炼体堂加成：{sect_bonus * 100:.0f}%"


def _format_spirit_vein_msg(result: dict) -> str:
    if float(result.get("spirit_vein_bonus", 0) or 0) <= 0:
        return ""
    return get_spirit_vein_tianti_bonus_msg()


def _get_qiaoxue_unlock_limit(data: dict) -> int:
    """
    冲窍额度规则（单一来源：presentation.qiaoxue_unlock_limit）：
    每个炼体小境界解锁 3 个可开窍数量，上限 108
    """
    return qiaoxue_unlock_limit(get_tianti_level_data(data["tianti_level"])["rank"])


@tianti_help.handle(parameterless=[Cooldown(cd_time=1.2)])
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    bot, _ = await assign_bot(bot=bot, event=event)
    msg = """**炼体帮助**
---
**指令**
- 炼体结算
> 按分钟结算炼体气血
- 灵石炼体 数量
> 消耗灵石换炼体气血（1灵石=0.1炼体气血）
- 炼体突破
> 满足修仙境界+炼体气血后突破
- 冲窍
> 消耗当前10%炼体气血，随机冲击一个未开的窍穴
- 炼体药浴 药材x数量 药材x数量
> 按当前时段消耗药材，获得360分钟炼体结算加成（不带参数查看全部时段）
- 我的药浴记录
> 查看本人近7天药浴开启、消耗与效果
- 我的炼体记录
> 查看本人近7天突破、冲窍与灵石炼体记录
- 使用炼体神物
> 按神物提供的分钟数获得炼体结算气血
- 我的体窍 [窍穴名/天罡/地煞]
> 查看体窍总览/分组/单个窍穴
- 我的炼体
> 查看当前炼体状态
- 炼体境界
> 查看炼体境界表

**冲窍说明**
> 每提升1个炼体小境界，累计解锁3个可开窍数量（上限108个）。
"""
    await send_help_message(
        bot, event, msg,
        k1="结算", v1="炼体结算",
        k2="突破", v2="炼体突破",
        k3="状态", v3="我的炼体"
    )


@tianti_settle.handle(parameterless=[Cooldown(cd_time=1.2)])
@guard_command(
    "炼体结算",
    known_rejections=(
        "tianti_settlement_profile_write_rejected",
        "tianti_settlement_profile_projection_mismatch",
        "tianti_settlement_receipt_write_rejected",
        "tianti_settlement_receipt_projection_mismatch",
    ),
)
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    bot, _ = await assign_bot(bot=bot, event=event)
    is_user, user_info, msg = check_user(event)
    if not is_user:
        await handle_send(bot, event, msg, md_type="我要修仙")
        return

    user_id = str(user_info["user_id"])
    now_t = runtime_clock.now()
    sect_fairyland_level = _get_user_sect_fairyland_level(user_info)
    event_id = str(getattr(event, "message_id", "") or getattr(event, "id", "") or "").strip()
    operation_id = (
        f"tianti-settle:{event_id}:{user_id}" if event_id
        else f"tianti-settle:{user_id}:{runtime_ids.new_id()}"
    )
    outcome = tianti_settlement_application.settle(
        operation_id=operation_id,
        user_id=user_id,
        settled_at=now_t,
        sect_fairyland_level=sect_fairyland_level,
    )
    data = outcome.data or {}
    raw_status = str(data.get("status", outcome.status))
    result = dict(data.get("detail") or {})
    if outcome.replayed or raw_status == "duplicate":
        if result.get("status") == "ok":
            await handle_send(
                bot, event,
                f"**炼体结算**\n"
                f"---\n"
                f"间隔\n"
                f"> {result.get('mins', 0)}分钟\n"
                f"本次获得炼体气血\n"
                f"> {number_to(result.get('real_gain', 0))}\n"
                f"当前炼体气血\n"
                f"> {number_to(result.get('new_hp', 0))}\n"
                f"该结算请求已经处理，无需重复提交。"
            )
            return
        await handle_send(bot, event, "该结算请求已经处理，无需重复提交。")
        return
    if not outcome.ok:
        raise RuntimeError(f"unexpected tianti settlement status: {raw_status}")
    if result["status"] == "init":
        await handle_send(bot, event, "已初始化炼体计时，请稍后再来结算。")
        return
    if result["status"] == "empty":
        await handle_send(bot, event, "时间太短，暂无可结算炼体收益。")
        return

    bath_msg = ""
    if result.get("bath"):
        bath = result["bath"]
        bath_msg = (
            f"\n药浴加成：{bath['name']}，本次按{_format_medicine_bath_percent(bath['effect'])}%结算"
            f"（有效至{bath['end_time'].strftime('%H:%M')}）"
        )
    elif result.get("bath_expired"):
        bath_msg = "\n药浴已超过360分钟，本次未获得药浴加成。"

    await handle_send(
        bot, event,
        f"**炼体结算**\n"
        f"---\n"
        f"间隔\n"
        f"> {result['mins']}分钟\n"
        f"本次获得炼体气血\n"
        f"> {number_to(result['real_gain'])}\n"
        f"当前炼体气血\n"
        f"> {number_to(result['new_hp'])}"
        f"{bath_msg}"
        f"{_format_sect_fairyland_msg(result)}"
        f"{_format_spirit_vein_msg(result)}"
    )


@tianti_stone.handle(parameterless=[Cooldown(cd_time=1.2)])
@guard_command(
    "灵石炼体",
    known_rejections=(
        "operation_conflict",
        "tianti_stone_wallet_write_rejected",
        "tianti_stone_wallet_projection_mismatch",
        "tianti_stone_profile_write_rejected",
        "tianti_stone_profile_projection_mismatch",
        "tianti_stone_receipt_write_rejected",
        "tianti_stone_receipt_projection_mismatch",
    ),
)
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    bot, _ = await assign_bot(bot=bot, event=event)
    is_user, user_info, msg = check_user(event)
    if not is_user:
        await handle_send(bot, event, msg, md_type="我要修仙")
        return

    user_id = str(user_info["user_id"])
    txt = args.extract_plain_text().strip()
    normalized = txt.lstrip("0") or "0"
    max_integer = "9223372036854775807"
    if (
        not txt.isascii()
        or not txt.isdigit()
        or len(normalized) > len(max_integer)
        or (len(normalized) == len(max_integer) and normalized > max_integer)
    ):
        await handle_send(bot, event, "用法：灵石炼体 灵石数量")
        return

    stone_cost = int(normalized)
    if stone_cost <= 9:
        await handle_send(bot, event, "灵石数量必须至少为10。")
        return
    event_id = str(getattr(event, "message_id", "") or getattr(event, "id", "") or "").strip()
    operation_id = (
        f"tianti-stone:{event_id}:{user_id}" if event_id
        else f"tianti-stone:{user_id}:{runtime_ids.new_id()}"
    )
    outcome = tianti_training_application.train(
        operation_id=operation_id,
        user_id=user_id,
        requested_stone=stone_cost,
    )
    result = dict(outcome.data or {})
    if outcome.replayed or result.get("status") == "duplicate":
        await handle_send(
            bot, event,
            f"灵石炼体完成：消耗灵石{number_to(result.get('stone_cost', 0))}，获得炼体气血{number_to(result.get('hp_gain', 0))}。\n"
            f"该炼体请求已经处理，无需重复提交。"
        )
        return
    status = str(result.get("status", outcome.status))
    if status == "at_cap":
        await handle_send(bot, event, "已达当前炼体境界上限，无法继续灵石炼体。")
        return
    if status == "stone_insufficient":
        await handle_send(bot, event, "灵石余额不足，本次未扣费。")
        return
    if status == "stone_changed":
        await handle_send(bot, event, "灵石余额已变化，本次未扣费，请重新查看后再炼体。")
        return
    if status == "user_missing":
        await handle_send(bot, event, "未找到修仙数据，本次未扣费。")
        return
    if not outcome.ok:
        raise RuntimeError(f"unexpected tianti stone training status: {status}")

    await handle_send(
        bot, event,
        f"灵石炼体完成：消耗灵石{number_to(result.get('stone_cost', 0))}，获得炼体气血{number_to(result.get('hp_gain', 0))}。"
    )


@tianti_medicine_bath.handle(parameterless=[Cooldown(cd_time=1.2)])
@guard_command(
    "炼体药浴",
    known_rejections=(
        "tianti_bath_item_write_rejected",
        "tianti_bath_item_projection_mismatch",
        "tianti_bath_profile_write_rejected",
        "tianti_bath_profile_projection_mismatch",
        "tianti_bath_receipt_write_rejected",
        "tianti_bath_receipt_projection_mismatch",
    ),
)
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    bot, _ = await assign_bot(bot=bot, event=event)
    is_user, user_info, msg = check_user(event)
    if not is_user:
        await handle_send(bot, event, msg, md_type="我要修仙")
        return

    user_id = str(user_info["user_id"])
    now_t = business_now(runtime_clock)
    raw_text = args.extract_plain_text().strip()
    slot = _medicine_bath_slot(now_t.hour)

    if not raw_text:
        lines = render_bath_schedule(bath_schedule(MEDICINE_BATH_TIME_CONFIG, now_t))
        schedule_block = "\n".join(lines) if lines else "（当前未配置任何药浴时段）"
        await handle_send(
            bot,
            event,
            f"【炼体药浴】\n"
            f"当前时段：{slot['name']}\n"
            f"药材效果：每1份有效药材+{MEDICINE_BATH_UNIT_EFFECT * 100:.2f}%结算效果，"
            f"{MEDICINE_BATH_FULL_EFFECT_UNITS}份达到150%，{MEDICINE_BATH_MAX_UNITS}份达到200%封顶\n"
            f"其他时段药材：无效果，不消耗\n"
            f"持续时间：{MEDICINE_BATH_DURATION_MINUTES}分钟\n"
            f"用法：炼体药浴 恒心草x20 天青花x20\n"
            f"\n【药浴时段】◇为当前时段\n"
            f"{schedule_block}"
        )
        return

    requested_items = _parse_medicine_bath_items(raw_text)
    if not requested_items:
        await handle_send(bot, event, "用法：炼体药浴 恒心草x20 天青花x20")
        return

    invalid_items = []
    no_effect_items = []
    valid_requests = []
    valid_requested_amount = 0
    for herb_name, amount in requested_items:
        item_id, item_info = items.get_data_by_item_name(herb_name)
        if not item_id or not item_info or item_info.get("item_type") != "药材":
            invalid_items.append(f"{herb_name}x{amount}")
            continue
        item_name = item_info["name"]
        if item_name not in slot["herbs"]:
            no_effect_items.append(f"{item_name}x{amount}")
            continue
        valid_requests.append({
            "item_id": item_id,
            "name": item_name,
            "amount": amount,
        })
        valid_requested_amount += amount

    if invalid_items:
        await handle_send(
            bot,
            event,
            f"药浴只能使用药材，以下物品不存在或不是药材：{'、'.join(invalid_items)}"
        )
        return

    if not valid_requests:
        herbs = "、".join(sorted(slot["herbs"])[:10])
        msg = (
            f"当前时段【{slot['name']}】只有这些药材有效：{herbs}\n"
            f"你放入的药材当前时段无效，未消耗。"
        )
        if no_effect_items:
            msg += f"\n无效药材：{'、'.join(no_effect_items)}"
        await handle_send(bot, event, msg)
        return

    consume_plan = []
    plan_by_id = {}
    remaining_units = MEDICINE_BATH_MAX_UNITS
    for request in valid_requests:
        if remaining_units <= 0:
            break
        amount = min(request["amount"], remaining_units)
        if amount <= 0:
            continue
        item_id = request["item_id"]
        if item_id not in plan_by_id:
            plan_by_id[item_id] = {
                "item_id": item_id,
                "name": request["name"],
                "amount": 0,
            }
            consume_plan.append(plan_by_id[item_id])
        plan_by_id[item_id]["amount"] += amount
        remaining_units -= amount

    consume_units = sum(item["amount"] for item in consume_plan)
    if consume_units <= 0:
        await handle_send(bot, event, "有效药材数量不足，无法开启药浴。")
        return

    sect_fairyland_level = _get_user_sect_fairyland_level(user_info)
    effect = _medicine_bath_effect(consume_units)
    event_id = str(getattr(event, "message_id", "") or getattr(event, "id", "") or "").strip()
    operation_id = (
        f"tianti-bath:{event_id}:{user_id}" if event_id
        else f"tianti-bath:{user_id}:{runtime_ids.new_id()}"
    )
    outcome = tianti_training_application.apply_bath(
        operation_id=operation_id,
        user_id=user_id,
        consume_plan=consume_plan,
        effect=effect,
        slot_name=slot["name"],
        started_at=now_t,
        duration_minutes=MEDICINE_BATH_DURATION_MINUTES,
        sect_fairyland_level=sect_fairyland_level,
    )
    result = dict(outcome.data or {})
    if outcome.replayed or result.get("status") == "duplicate":
        await handle_send(
            bot, event,
            f"炼体药浴开启成功：{result.get('bath_name', '')}，效果至{result.get('end_time', '')}。\n"
            f"该药浴请求已经处理，无需重复提交。"
        )
        return
    status = str(result.get("status", outcome.status))
    if status == "bath_active":
        active_suffix = render_bath_remaining_suffix(
            bath_status(tianti_training_application.read_profile(user_id), now_t)
        )
        await handle_send(bot, event, "当前药浴仍在生效，药浴结束后再使用新的药材。" + active_suffix)
        return
    if status in {"item_insufficient", "item_changed"}:
        detail = "\n".join(
            f"{item['name']}需要{item['amount']}份，现有{item['have']}份"
            for item in result.get("insufficient", ())
        )
        await handle_send(bot, event, "药材不足或库存已更新，请重新查看后再炼体。" + (f"\n{detail}" if detail else ""))
        return
    if not outcome.ok:
        raise RuntimeError(f"unexpected medicine bath status: {status}")

    pre_result = result.get("settlement", {})

    pre_msg = ""
    if pre_result["status"] in {"ok", "settle"} and pre_result.get("real_gain", 0) > 0:
        pre_msg = f"\n药浴前已自动结算炼体气血：{number_to(pre_result['real_gain'])}"
        pre_msg += _format_sect_fairyland_msg(pre_result)

    ignored_msgs = []
    ignored_amount = max(0, valid_requested_amount - consume_units)
    if ignored_amount:
        ignored_msgs.append(f"超过上限的有效药材未消耗：{ignored_amount}份")
    if no_effect_items:
        ignored_msgs.append(f"当前时段无效未消耗：{'、'.join(no_effect_items)}")
    ignored_msg = "\n" + "\n".join(ignored_msgs) if ignored_msgs else ""

    remainder = bath_remaining_text(result.get("end_time"), now_t)
    await handle_send(
        bot,
        event,
        f"药浴开启成功！\n"
        f"时段：{slot['name']}\n"
        f"消耗有效药材：{_format_medicine_bath_plan(consume_plan)}，共{consume_units}份\n"
        f"炼体结算效果：{_format_medicine_bath_percent(effect)}%\n"
        f"持续时间：{MEDICINE_BATH_DURATION_MINUTES}分钟\n"
        f"有效至：{result.get('end_time', '')}"
        f"{'（' + remainder + '）' if remainder else ''}"
        f"{ignored_msg}"
        f"{pre_msg}"
    )


@tianti_break.handle(parameterless=[Cooldown(cd_time=1.2)])
@guard_command(
    "炼体突破",
    known_rejections=(
        "operation_conflict",
        "tianti_breakthrough_profile_write_rejected",
        "tianti_breakthrough_profile_projection_mismatch",
        "tianti_breakthrough_receipt_write_rejected",
        "tianti_breakthrough_receipt_projection_mismatch",
    ),
)
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    bot, _ = await assign_bot(bot=bot, event=event)
    is_user, user_info, msg = check_user(event)
    if not is_user:
        await handle_send(bot, event, msg, md_type="我要修仙")
        return

    user_id = str(user_info["user_id"])
    event_id = str(getattr(event, "message_id", "") or getattr(event, "id", "") or "").strip()
    operation_id = (
        f"tianti-break:{event_id}:{user_id}" if event_id
        else f"tianti-break:{user_id}:{runtime_ids.new_id()}"
    )
    data = tianti_training_application.read_profile(user_id)
    next_name = get_next_tianti_level_name(data["tianti_level"])
    if not next_name:
        await handle_send(bot, event, "你的炼体已达最高境界。")
        return
    next_cfg = get_tianti_level_data(next_name)
    min_xx = next_cfg["min_xx_level"]
    user_xx_rank = get_tianti_level_index(user_info["level"], is_xiuxian=True)
    outcome = tianti_training_application.breakthrough(
        operation_id=operation_id,
        user_id=user_id,
        cultivation_rank=user_xx_rank,
        roll_success=(_tianti_choice_seed(operation_id) % 2) == 0,
    )
    result = dict(outcome.data or {})
    status = str(result.get("status", outcome.status))
    if status == "max_level":
        await handle_send(bot, event, "你的炼体已达最高境界。")
        return
    if status == "cultivation_insufficient":
        await handle_send(bot, event, f"突破失败：修仙境界不足，需达到【{min_xx}】。")
        return
    if status == "hp_insufficient":
        await handle_send(bot, event, f"突破失败：炼体气血不足，需{number_to(int(next_cfg['need_hp']))}。")
        return
    if status == "user_missing":
        await handle_send(bot, event, "炼体档案已变化，请重新执行。")
        return
    if outcome.replayed or status == "duplicate":
        if result.get("success"):
            await handle_send(
                bot, event,
                f"炼体突破成功！当前境界：{result.get('new_level', '')}\n"
                f"本次消耗炼体气血：{number_to(result.get('hp_cost', 0))}\n"
                f"该突破请求已经处理，无需重复提交。"
            )
        else:
            await handle_send(
                bot, event,
                f"炼体突破失败！\n"
                f"本次消耗炼体气血：{number_to(result.get('hp_cost', 0))}\n"
                f"该突破请求已经处理，无需重复提交。"
            )
        return
    if not outcome.ok:
        raise RuntimeError(f"unexpected tianti breakthrough status: {status}")
    if result.get("success"):
        await handle_send(
            bot, event,
            f"炼体突破成功！当前境界：{result.get('new_level', '')}\n"
            f"本次消耗炼体气血：{number_to(result.get('hp_cost', 0))}"
        )
    else:
        await handle_send(
            bot, event,
            f"炼体突破失败！\n"
            f"本次消耗炼体气血：{number_to(result.get('hp_cost', 0))}"
        )


@tianti_info.handle(parameterless=[Cooldown(cd_time=1.2)])
@guard_command("我的炼体")
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    bot, _ = await assign_bot(bot=bot, event=event)
    is_user, user_info, msg = check_user(event)
    if not is_user:
        await handle_send(bot, event, msg, md_type="我要修仙")
        return

    user_id = str(user_info["user_id"])
    data = tianti_training_application.read_profile(user_id)
    lvl = data["tianti_level"]
    hp = int(data["tianti_hp"])
    opened = get_opened_qiaoxue_count(data)
    unlock_limit = _get_qiaoxue_unlock_limit(data)

    next_name = get_next_tianti_level_name(lvl)
    next_cfg = get_tianti_level_data(next_name) if next_name else {}
    cap = _get_tianti_cap(data)
    user_xx_rank = get_tianti_level_index(user_info["level"], is_xiuxian=True)
    required_rank = (
        get_tianti_level_index(next_cfg["min_xx_level"], is_xiuxian=True) if next_cfg else 0
    )
    progress = breakthrough_progress(
        data,
        next_level=next_name,
        next_config=next_cfg,
        required_rank=required_rank,
        cultivation_rank=user_xx_rank,
    )
    if not progress.max_level:
        brk = (
            f"下一境界：{next_name}\n"
            f"突破需求：{number_to(progress.required_hp)}"
            f"（还需{number_to(progress.hp_shortfall)}）\n"
            f"当前境界气血上限：{number_to(cap)}"
        )
    else:
        brk = "已达炼体最高境界"
    next_step = render_breakthrough_status(progress)

    now_t = business_now(runtime_clock)
    bath_info = bath_status(data, now_t)
    sect_fairyland_level = _get_tianti_sect_fairyland_level(user_info)
    sect_bonus = get_sect_fairyland_bonus(sect_fairyland_level)
    rate_info = calculate_tianti_gain_rate(
        data,
        base_per_min=int(get_tianti_level_data(lvl)["hp_gain_per_min"]),
        now=now_t,
        sect_fairyland_level=sect_fairyland_level,
        spirit_vein_multiplier=get_spirit_vein_tianti_multiplier(),
    )
    efficiency_percent = int(rate_info["efficiency"] * 100)
    bath_msg = render_bath_status(bath_info, percent=_format_medicine_bath_percent)
    sect_msg = f"\n宗门炼体堂：{sect_fairyland_level}级（炼体气血+{sect_bonus * 100:.0f}%）" if sect_bonus > 0 else "\n宗门炼体堂：无加成"
    spirit_vein_msg = _format_spirit_vein_msg(rate_info)

    await handle_send(
        bot, event,
        f"【我的炼体】\n"
        f"境界：{lvl}\n"
        f"炼体气血：{number_to(hp)}\n"
        f"当前效率：{efficiency_percent}%\n"
        f"每分钟气血：{number_to(rate_info['per_min'])}\n"
        f"已开窍：{opened}/108\n"
        f"当前可开上限：{unlock_limit}/108\n"
        f"{brk}\n"
        f"{next_step}"
        f"{bath_msg}"
        f"{sect_msg}"
        f"{spirit_vein_msg}"
    )


@tianti_chongqiao.handle(parameterless=[Cooldown(cd_time=1.2)])
@guard_command(
    "冲窍",
    known_rejections=(
        "operation_conflict",
        "tianti_qiaoxue_profile_write_rejected",
        "tianti_qiaoxue_profile_projection_mismatch",
        "tianti_qiaoxue_receipt_write_rejected",
        "tianti_qiaoxue_receipt_projection_mismatch",
    ),
)
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    """
    冲窍
    修正逻辑：
    - 每个炼体小境界解锁 1 个可开窍数量
    - 解锁的是“累计可开启总数”
    - 不是“当前境界/当前大境界只能冲一次”
    """
    bot, _ = await assign_bot(bot=bot, event=event)
    is_user, user_info, msg = check_user(event)
    if not is_user:
        await handle_send(bot, event, msg, md_type="我要修仙")
        return

    user_id = str(user_info["user_id"])
    pool = get_qiaoxue_pool()
    event_id = str(getattr(event, "message_id", "") or getattr(event, "id", "") or "").strip()
    operation_id = (
        f"tianti-qiaoxue:{event_id}:{user_id}" if event_id
        else f"tianti-qiaoxue:{user_id}:{runtime_ids.new_id()}"
    )
    outcome = tianti_training_application.open_qiaoxue(
        operation_id=operation_id,
        user_id=user_id,
        roll=_tianti_choice_seed(operation_id) % max(1, len(pool)),
    )
    result = dict(outcome.data or {})
    status = str(result.get("status", outcome.status))
    if status == "limit_reached":
        await handle_send(
            bot,
            event,
            f"当前炼体境界累计最多可开 {result.get('unlock_limit', 0)} 个窍穴，"
            f"你已开启 {result.get('opened_count', 0)} 个。请继续突破炼体境界后再来冲窍。"
        )
        return
    if status == "hp_insufficient":
        await handle_send(bot, event, "炼体气血不足，无法冲窍。")
        return
    if status in {"user_missing", "state_changed"}:
        await handle_send(bot, event, result_failure(
            "冲窍", outcome,
            messages={"user_missing": "未找到炼体档案，暂时无法冲窍。"},
        ))
        return
    if outcome.replayed or status == "duplicate":
        qiaoxue = dict(result.get("qiaoxue") or {})
        await handle_send(
            bot,
            event,
            f"冲窍成功！开启【{qiaoxue.get('name', '?')}】\n"
            f"该冲窍请求已经处理，无需重复提交。",
        )
        return
    if not outcome.ok:
        raise RuntimeError(f"unexpected qiaoxue status: {status}")
    qiaoxue = dict(result.get("qiaoxue") or {})
    real_val = float(qiaoxue.get("effect_value", 0))
    effect_cn = _effect_type_cn(qiaoxue.get("effect_type", ""))

    await handle_send(
        bot, event,
        f"冲窍成功！\n"
        f"消耗炼体气血：{number_to(result.get('hp_cost', 0))}\n"
        f"新开窍穴：{qiaoxue.get('name', '?')}\n"
        f"效果：{effect_cn} +{real_val * 100:.2f}%\n"
        f"已开窍数：{result.get('opened_count', 0)}/108\n"
        f"当前境界可开上限：{result.get('unlock_limit', 0)}/108"
    )


def _effect_type_cn(effect_type: str) -> str:
    """
    将窍穴效果类型转为中文描述
    """
    mapping = {
        "base_per_min_ratio": "每分钟气血",
        "hp_gain_pct": "获得气血",
    }
    return mapping.get(effect_type, effect_type)


@tiqiao_info.handle(parameterless=[Cooldown(cd_time=1.2)])
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    bot, _ = await assign_bot(bot=bot, event=event)
    is_user, user_info, msg = check_user(event)
    if not is_user:
        await handle_send(bot, event, msg, md_type="我要修仙")
        return

    user_id = str(user_info["user_id"])
    try:
        qpool = read_qiaoxue_pool_strict()
    except QiaoxueConfigurationError as exc:
        logger.warning(
            f"我的体窍查询失败 reason={exc.reason} subject=炼体窍穴.json"
        )
        messages = {
            "qiaoxue_config_missing": "体窍配置缺失",
            "qiaoxue_config_invalid": "体窍配置无效",
            "qiaoxue_config_unreadable": "体窍配置不可读",
        }
        label = messages.get(exc.reason, "体窍配置无效")
        await handle_send(
            bot,
            event,
            f"{label}（reason={exc.reason}，subject=炼体窍穴.json），未执行查询。",
        )
        return

    data = tianti_training_application.read_profile(user_id)
    opened = set(data.get("opened_qiaoxue", []))
    qmap = {item["name"]: item for item in qpool}
    arg = args.extract_plain_text().strip()

    base_ratio, gain_pct = calc_qiaoxue_bonus(data)

    # 无参数：总览
    if not arg:
        opened_tg = len([q for q in qpool if q.get("group") == "天罡" and q.get("name") in opened])
        opened_ds = len([q for q in qpool if q.get("group") == "地煞" and q.get("name") in opened])
        unlock_limit = _get_qiaoxue_unlock_limit(data)

        await handle_send(
            bot, event,
            f"【我的体窍】\n"
            f"已开窍：{len(opened)}/108（当前可开上限：{unlock_limit}/108）\n"
            f"天罡：{opened_tg}/36\n"
            f"地煞：{opened_ds}/72\n"
            f"每分钟气血：{base_ratio * 100:.2f}%\n"
            f"获得气血：{gain_pct * 100:.2f}%"
        )
        return

    # 参数=天罡/地煞：列出该组窍穴
    if arg in ("天罡", "地煞"):
        group_list = [q for q in qpool if q.get("group") == arg]
        group_list.sort(key=lambda q: (q.get("name") not in opened, q.get("name", "")))

        lines = [f"【{arg}窍穴】"]
        opened_count = 0
        for q in group_list:
            name = q.get("name", "未知窍穴")
            is_open = name in opened
            if is_open:
                opened_count += 1
            mark = "✅" if is_open else "⬜"
            et_cn = _effect_type_cn(q.get("effect_type", ""))
            ev = float(q.get("effect_value", 0))
            lines.append(f"{mark} {name} | {et_cn} +{ev * 100:.2f}%")

        lines.append(f"\n进度：{opened_count}/{len(group_list)}")
        await send_msg_handler(bot, event, "我的体窍", bot.self_id, lines, title=f"【{arg}窍穴】")
        return

    # 参数=具体窍穴名：单个详情
    q = qmap.get(arg)
    if q:
        status = "已开启" if arg in opened else "未开启"
        et_cn = _effect_type_cn(q.get("effect_type", ""))
        ev = float(q.get("effect_value", 0))
        await handle_send(
            bot, event,
            f"【{arg}】\n"
            f"类型：{q.get('group', '未知')}\n"
            f"状态：{status}\n"
            f"效果：{et_cn} +{ev * 100:.2f}%"
        )
        return

    await handle_send(bot, event, "没有这个窍穴，请先查看：我的体窍 天罡 / 我的体窍 地煞")


@tianti_level_help.handle(parameterless=[Cooldown(cd_time=1.2)])
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    bot, _ = await assign_bot(bot=bot, event=event)
    msg = """
详情:
            --炼体境界帮助--
淬体境→金刚境→龙象境

神藏境→圣体境→玄黄境

太初境→鸿蒙境→永恒体
""".strip()
    await handle_send(bot, event, msg)


@tianti_bath_history.handle(parameterless=[Cooldown(cd_time=1.2)])
@guard_command("我的药浴记录")
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    bot, _ = await assign_bot(bot=bot, event=event)
    is_user, user_info, msg = check_user(event)
    if not is_user:
        await handle_send(bot, event, msg, md_type="我要修仙")
        return

    summary = tianti_bath_history_application.summary(str(user_info["user_id"]))
    await handle_send(bot, event, format_tianti_bath_history(summary))


@tianti_progress_history.handle(parameterless=[Cooldown(cd_time=1.2)])
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    bot, _ = await assign_bot(bot=bot, event=event)
    is_user, user_info, msg = check_user(event)
    if not is_user:
        await handle_send(bot, event, msg, md_type="我要修仙")
        return

    summary = tianti_progress_history_application.summary(str(user_info["user_id"]))
    await handle_send(bot, event, format_tianti_progress_history(summary))
