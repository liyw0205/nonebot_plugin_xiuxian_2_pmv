import asyncio
from datetime import timezone
from typing import Tuple, Any
from ....adapters.nonebot.matchers import on_regex
from ....compatibility.framework import RegexGroup
from ....compatibility.framework import MatcherException, ProcessException
from ....adapters.nonebot.cooldown import assign_bot, Cooldown
from . import refresh_count_line, settlement_exp_note
from ....adapters.nonebot.event_bridge import (
    Bot,
    GroupMessageEvent,
    PrivateMessageEvent,
)
from ....infrastructure.database.game_storage import XiuxianDateManage, OtherSet
from urllib.parse import quote
from ....adapters.nonebot.player_checks import check_user
from ....adapters.nonebot.player_checks import check_user_type
from ....adapters.nonebot.message_helpers import handle_send
from ....adapters.nonebot.command_guard import guard_command
from ....core.number_format import number_to
from ....adapters.nonebot.message_helpers import send_help_message
from ....adapters.nonebot.player_checks import update_last_check_info_time
from ...info.status_card import nav_kwargs, result_card
from ...skins.effects import apply_skin_text
from ....core.player_reasons import reason_text
from ....compatibility.framework import logger
from ....infrastructure.config.item_catalog import Items
from ....infrastructure.config.main import convert_rank, XiuConfig
from pathlib import Path
from ....paths import get_paths
from ....infrastructure.clock import SystemClock
from ....infrastructure.random_source import SystemRandom
from ....infrastructure.ids import UUIDGenerator
from ..application import WorkClaimApplication, WorkSettlementApplication
from ..eligibility import work_eligibility
from ..effects import WorkSettlementEffects
from ..reward_application import WorkRewardApplication
from ..abort_cleanup_application import WorkAbortCleanupApplication
from ..refresh_application import WorkRefreshApplication
from ..reminder_application import WorkReminderApplication
from ....core.errors import DomainError
from ..status_application import WorkStatusApplication
from ..work_item_use_application import WorkItemUseApplication
from ..maintenance_application import WorkDailyRefreshResetApplication
from ....compatibility.legacy_work_offer_json import LegacyWorkOfferJsonAdapter
from ....core.numeric import as_int_like

legacy_work_offer_json = LegacyWorkOfferJsonAdapter()
WORK_EXPIRE_MINUTES = 30  # 悬赏令过期时间(分钟)
runtime_clock = SystemClock()
runtime_random = SystemRandom()
runtime_ids = UUIDGenerator()
work_reward_application = WorkRewardApplication()
work_reminder_application = WorkReminderApplication(
    clock=runtime_clock,
    expire_minutes=WORK_EXPIRE_MINUTES,
    passthrough_exceptions=(MatcherException, ProcessException),
)
work_claim_application = WorkClaimApplication(
    get_paths().game_db,
    legacy_projection_writer=legacy_work_offer_json.project,
)
work_settlement_application = WorkSettlementApplication(
    get_paths().game_db,
    # The repository clears canonical SQL snapshots in its settlement UoW;
    # this callback only removes the historical JSON projection.
    legacy_projection_deleter=lambda user_id: legacy_work_offer_json.remove(
        user_id, delete_snapshot=False
    ),
    effects=WorkSettlementEffects(),
)
work_claim_application.settlement_application = work_settlement_application


def configure_work_settlement_application(application):
    global work_settlement_application
    work_settlement_application = application
    work_claim_application.settlement_application = application


work_refresh_application = WorkRefreshApplication(
    get_paths().game_db,
    legacy_projection_writer=legacy_work_offer_json.project,
)
work_status_application = WorkStatusApplication(
    get_paths().game_db,
    legacy_offer_reader=legacy_work_offer_json.read,
    legacy_projection_writer=legacy_work_offer_json.project,
)
work_abort_cleanup_application = WorkAbortCleanupApplication(
    get_paths().game_db,
    legacy_projection_deleter=legacy_work_offer_json.remove,
)
work_item_use_application = WorkItemUseApplication(
    get_paths().game_db,
    legacy_projection_writer=legacy_work_offer_json.project,
)
work_daily_refresh_application = WorkDailyRefreshResetApplication(
    get_paths().game_db,
    clock=runtime_clock,
)
_sql_message_instance = None
items = Items()
count = 5  # 每日刷新次数


def _sql_message():
    global _sql_message_instance
    if _sql_message_instance is None:
        _sql_message_instance = XiuxianDateManage()
    return _sql_message_instance


def format_reward_item(item_id: int) -> str:
    """格式化额外奖励物品，支持点击查看效果。"""
    if item_id == 0:
        return "无"
    item_info = items.get_data_by_item_id(item_id)
    if not item_info:
        return "未知物品"
    item_name = item_info["name"]
    item_level = item_info.get("level", item_info.get("type", "未知品阶"))
    view_cmd = quote(f"查看效果 {item_name}", safe="")
    return f"{item_level}:[{item_name}](mqqapi://aio/inlinecmd?command={view_cmd}&enter=false&reply=false)"


def strip_inline_links(msg: str) -> str:
    """原生 Markdown 不可用时降级为纯文本物品名。"""
    import re
    return re.sub(r"\[([^\]]+)\]\(mqqapi://aio/inlinecmd\?[^)]+\)", r"\1", msg)


def append_native_buttons(msg: str, **kwargs) -> str:
    buttons = []
    for i in range(1, 5):
        show = kwargs.get(f"k{i}")
        command = kwargs.get(f"v{i}")
        if show and command:
            command = quote(str(command), safe="")
            buttons.append(f"[{show}](mqqapi://aio/inlinecmd?command={command}&enter=false&reply=false)")
    if not buttons:
        return msg
    return f"{msg}\n\n---\n" + " | ".join(buttons)


async def send_work_message(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, msg: str, **kwargs):
    """发送悬赏消息：统一应用悬赏皮肤，保留物品与悬赏名称蓝字、按钮兜底。

    装备悬赏皮肤时强制走原生 Markdown（带按钮），不走 ``md_type`` 固定模板，
    避免模板忽略自定义文案导致皮肤看似未生效。
    """
    user_id = ""
    try:
        user_id = str(event.get_user_id() or "")
    except Exception:
        pass
    if user_id:
        msg = apply_skin_text(user_id, "悬赏令", msg)
    if "mqqapi://aio/inlinecmd" in msg:
        await handle_send(
            bot,
            event,
            append_native_buttons(msg, **kwargs),
            native_markdown=True,
            fallback_msg=strip_inline_links(msg),
            at_msg=False,
        )
        return
    # Always render work messages natively with keyboard buttons so md_type templates
    # cannot swallow custom skin labels/icons/poems.
    kwargs.pop("md_type", None)
    kwargs.pop("button_id", None)
    native_kb = append_native_buttons(msg, **kwargs)
    plain_only = strip_inline_links(msg)
    # append_native_buttons appended a '---' link block; for fallback keep clean plain text
    fallback_plain = plain_only
    await handle_send(
        bot,
        event,
        native_kb,
        native_markdown=True,
        fallback_msg=fallback_plain,
        at_msg=False,
    )

do_work = on_regex(
    r"^悬赏令(查看|刷新|终止|结算|接取|重置|帮助|确认刷新)?\s*(\d+)?",
    priority=10,
    block=True
)

def calculate_remaining_time(
    create_time: str,
    work_name: str = None,
    user_id: str = None,
    work_data: dict | None = None,
) -> Tuple[int, int, int]:
    """
    计算悬赏令剩余时间
    :param create_time: 创建时间字符串
    :param work_name: 悬赏名称（可选，用于获取总耗时）
    :param user_id: 用户ID（可选，用于获取总耗时）
    :return: (remaining_minutes, elapsed_minutes, total_minutes) 
             剩余分钟数、已过分钟数和总分钟数（如果是进行中悬赏）
    """
    from ....infrastructure.clock_parsing import elapsed_minutes_from_cd_time, is_blank_cd_time
    source_offer = work_data
    if source_offer is None and work_name and user_id:
        source_offer = work_status_application.get_offer(user_id)

    # 坏/空时间：视为已到期，允许结算，避免 type=2 卡死
    if is_blank_cd_time(create_time):
        total_minutes = None
        if work_name:
            total_minutes = int(
                ((source_offer or {}).get("tasks") or {})
                .get(work_name, {})
                .get("time", 0)
                or 0
            )
        return 0, int(total_minutes or 0), total_minutes

    try:
        elapsed_minutes = elapsed_minutes_from_cd_time(create_time, on_error=0)
        total_minutes = None
        if work_name:
            total_minutes = int(
                ((source_offer or {}).get("tasks") or {})
                .get(work_name, {})
                .get("time", 0)
                or 0
            )
            remaining_minutes = max(int(total_minutes) - elapsed_minutes, 0)
        else:
            remaining_minutes = max(WORK_EXPIRE_MINUTES - elapsed_minutes, 0)
        return remaining_minutes, elapsed_minutes, total_minutes
    except Exception as e:
        logger.error(f"计算悬赏令剩余时间失败: {e}, 时间: {create_time}")
        return 0, 0, None  # 如果解析失败，默认返回0

def get_user_work_status(user_id: str) -> Tuple[int, Any]:
    """
    获取用户悬赏令状态(包含自动更新过期状态)
    
    参数:
        user_id: 用户ID
    
    返回:
        (状态码, 悬赏数据)
        状态码说明:
        0 - 无悬赏
        1 - 进行中的悬赏
        2 - 可结算的悬赏
        3 - 未过期的悬赏令
        4 - 已过期的悬赏令
    """
    return work_status_application.get_user_work_status(user_id, now=runtime_clock.now())

async def get_work_status_message(user_id: str, work_data: dict, *, status_result=None, user_info=None) -> str:
    """获取悬赏令状态消息"""
    status, work_data = status_result if status_result is not None else get_user_work_status(user_id)
    
    if status == 1:  # 进行中的悬赏
        remaining_minutes, _, total_minutes = calculate_remaining_time(
            work_data['create_time'],
            work_data['scheduled_time'],
            user_id,
            work_data=work_data,
        )
        
        text = (
            f"进行中的悬赏令【{work_data['scheduled_time']}】\n"
            f"剩余时间：{remaining_minutes}分钟（总耗时：{total_minutes}分钟）\n"
            f"请继续努力完成悬赏！"
        )
        return apply_skin_text(user_id, "悬赏令", text)
    elif status == 2:  # 可结算的悬赏
        text = (
            f"悬赏令【{work_data['scheduled_time']}】已完成！\n"
            f"请输入【悬赏令结算】领取奖励！"
        )
        return apply_skin_text(user_id, "悬赏令", text)
    elif status == 3:  # 未过期的悬赏令
        remaining_minutes, _, _ = calculate_remaining_time(work_data["refresh_time"])
        if user_info is None:
            user_info = _sql_message().get_user_info_with_id(user_id) or {}
        work_list = []
        work_msg_f = f"【道友的悬赏令】\n剩余时间：{remaining_minutes}分钟\n"
        work_msg_f += refresh_count_line(user_info.get("work_num"), count) + "\n"
        tasks = _ordered_work_tasks(work_data)
        for n, (task_name, task_data) in enumerate(tasks, 1):
            item_msg = format_reward_item(task_data["item_id"])
            work_list.append([task_name, task_data["time"]])
            work_msg_f += (
                f"悬赏编号：{n}\n"
                f"悬赏名称：{format_work_name_link(task_name, n)}\n"
                f"完成概率：{task_data['rate']}%\n"
                f"基础报酬：{number_to(task_data['award'])}修为\n"
                f"预计耗时：{task_data['time']}分钟\n"
                f"额外奖励：{item_msg}\n\n"
            )
        work_msg_f += "请输入【悬赏令接取+编号】接取悬赏"
        return apply_skin_text(user_id, "悬赏令", work_msg_f)
    elif status == 4:  # 已过期的悬赏令
        return apply_skin_text(user_id, "悬赏令", "悬赏令已过期，请重新刷新获取新悬赏！")
    else:
        return apply_skin_text(user_id, "悬赏令", "没有查到您的悬赏令信息，请输入【悬赏令刷新】获取新悬赏！")
async def _send_settlement_replay(bot, event, user_id, outcome):
    data = outcome.data or {}
    if not outcome.ok:
        await handle_send(bot, event, outcome.message or "悬赏结算请求发生冲突。")
        return outcome.message
    success = {"big": "🎉 悬赏大成功！", "ok": "✅ 悬赏完成！", "half": "⚠️ 悬赏勉强完成"}.get(data.get("success_kind"), "✅ 悬赏完成！")
    exp = int(data.get("exp", 0) or 0)
    msg = (f"**悬赏结算**\n---\n{success}\n悬赏名称\n> {data.get('scheduled_time') or '历史悬赏'}\n"
           f"获得修为\n> {number_to(exp)}" + settlement_exp_note(exp, data.get("exp_requested", exp)))
    if data.get("item_awarded"):
        msg += f"\n额外奖励\n> {data.get('item_msg') or '历史奖励'}！"
    msg += "\n✅ 该结算请求已经处理，无需重复提交。"
    if outcome.message:
        msg += f"\n{outcome.message}"
    work_reminder_application.cancel(user_id)
    await handle_send(bot, event, msg, md_type="悬赏令", k1="刷新", v1="悬赏令刷新", k2="数据", v2="统计数据", k3="帮助", v3="悬赏令帮助")
    return msg


async def settle_work(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, user_id: str, work_data: dict):
    """结算悬赏令。随机结果先固定，再由事务服务一次提交。"""
    event_message_id = str(getattr(event, "message_id", "") or getattr(event, "id", "") or "").strip()
    operation_id = f"work-settlement:{user_id}:{event_message_id or runtime_ids.new_id()}"
    prior = work_settlement_application.replay(operation_id, user_id)
    if prior is not None:
        return await _send_settlement_replay(bot, event, user_id, prior)

    active_snapshot = work_claim_application.get_active_snapshot(user_id)
    settlement_offer = (
        active_snapshot
        if active_snapshot is not None
        else work_status_application.get_offer(user_id)
    )
    task_name = str(work_data.get("scheduled_time") or "")
    offer_tasks = settlement_offer.get("tasks") if isinstance(settlement_offer, dict) else None
    active_matches_cd = active_snapshot is None or (
        int(active_snapshot.get("status", 0) or 0) == 2
        and str(active_snapshot.get("scheduled_time") or "") == task_name
        and str(active_snapshot.get("create_time") or "") == str(work_data.get("create_time") or "")
    )
    if (
        not active_matches_cd
        or not isinstance(settlement_offer, dict)
        or int(settlement_offer.get("status", 0) or 0) != 2
        or not isinstance(offer_tasks, dict)
        or task_name not in offer_tasks
    ):
        msg = "悬赏结算未完成：悬赏状态与当前进度不一致，请重新查看。"
        await handle_send(bot, event, result_card("悬赏令", kind="warn", summary=msg), **nav_kwargs("work", md_type="悬赏令"))
        return msg

    user_info = _sql_message().get_user_info_with_id(user_id)
    decision = work_reward_application.resolve_settlement(
        offer_snapshot=settlement_offer,
        work_name=task_name,
        random_source=runtime_random,
    )
    max_exp = int(OtherSet().set_closing_type(user_info["level"])) * XiuConfig().closing_exp_upper_limit
    item_info = items.get_data_by_item_id(decision.item_id) if decision.item_id else None
    item_flag = bool(item_info) and decision.success
    item_msg = f"{item_info['level']}:{item_info['name']}" if item_flag else None

    if decision.big_success:
        success_msg = "🎉 悬赏大成功！"
    elif decision.success:
        success_msg = "✅ 悬赏完成！"
    else:
        success_msg = "⚠️ 悬赏勉强完成"

    outcome = work_settlement_application.settle(
        operation_id=operation_id,
        user_id=user_id,
        expected_work={"create_time": work_data["create_time"], "scheduled_time": work_data["scheduled_time"]},
        exp_gain=decision.exp_gain,
        item={"id": decision.item_id, "name": item_info["name"], "type": item_info["type"]} if item_flag else None,
        max_exp=max_exp,
        max_goods_num=XiuConfig().max_goods_num,
        success_kind=decision.success_kind,
        item_msg=item_msg or "",
    )
    result_data = outcome.data or {}
    result_status = str(result_data.get("status", outcome.status))
    result_exp = int(result_data.get("exp", 0) or 0)
    result_item_awarded = bool(result_data.get("item_awarded", False))
    if result_status == "duplicate" or outcome.replayed:
        return await _send_settlement_replay(bot, event, user_id, outcome)
    if not outcome.ok and result_status not in {"inventory_full", "user_missing", "state_changed"}:
        msg = outcome.message or reason_text(str(result_data.get("reason") or "")) or "悬赏结算未完成，请重新查看悬赏。"
        await handle_send(bot, event, msg, **nav_kwargs("work", md_type="悬赏令"))
        return msg
    if result_status == "inventory_full":
        msg = "**悬赏结算**\n---\n❌ 背包物品已达上限，悬赏奖励尚未结算。"
        await handle_send(bot, event, msg, md_type="悬赏令", k1="查看", v1="悬赏令查看", k2="背包", v2="我的背包", k3="帮助", v3="悬赏令帮助")
        return msg
    if result_status == "user_missing":
        msg = "**悬赏结算**\n---\n⚠️ 悬赏结算失败：未找到角色数据。"
        await handle_send(bot, event, msg, md_type="悬赏令", k1="查看", v1="悬赏令查看", k2="刷新", v2="悬赏令刷新", k3="帮助", v3="悬赏令帮助")
        return msg
    if result_status == "state_changed":
        known_reason = reason_text(str(result_data.get("reason") or ""))
        if known_reason:
            subject = str(result_data.get("subject") or "")
            detail = known_reason
            if subject:
                detail += f"（原因：{result_data.get('reason')}；主体：{subject}）"
            msg = f"**悬赏结算**\n---\n❌ {detail}"
            await handle_send(bot, event, msg, md_type="悬赏令", k1="查看", v1="悬赏令查看", k2="刷新", v2="悬赏令刷新", k3="帮助", v3="悬赏令帮助")
            return msg
        msg = "**悬赏结算**\n---\n⚠️ 悬赏结算未完成：悬赏进度已更新，请重新查看悬赏。"
        await handle_send(bot, event, msg, md_type="悬赏令", k1="查看", v1="悬赏令查看", k2="刷新", v2="悬赏令刷新", k3="帮助", v3="悬赏令帮助")
        return msg

    msg = (
        f"**悬赏结算**\n---\n{success_msg}\n"
        f"悬赏名称\n> {work_data['scheduled_time']}\n"
        f"获得修为\n> {number_to(result_exp)}"
        + settlement_exp_note(result_exp, result_data.get("exp_requested", result_exp))
    )
    if result_item_awarded:
        msg += f"\n额外奖励\n> {item_msg}！"
    if result_status == "applied":
        work_settlement_application.apply_effects(
            outcome,
            user_id=user_id,
            message=msg,
        )
        work_reminder_application.cancel(user_id)
    if outcome.message:
        msg += f"\n{outcome.message}"
    await handle_send(bot, event, msg, md_type="悬赏令", k1="刷新", v1="悬赏令刷新", k2="数据", v2="统计数据", k3="帮助", v3="悬赏令帮助")
    return msg

def generate_work_message(work_list: list, freenum: int) -> str:
    """生成悬赏令消息"""
    remaining_minutes, _, _ = calculate_remaining_time(runtime_clock.now().strftime("%Y-%m-%d %H:%M:%S"))
    
    work_msg_f = (
        f"【道友的悬赏令】\n"
        f"剩余刷新次数：{freenum}次\n"
        f"悬赏令剩余时间：{remaining_minutes}分钟\n"
    )
    
    for n, i in enumerate(work_list, 1):
        work_msg_f += f"悬赏编号：{n}\n{get_work_msg(i, n)}"
    
    work_msg_f += (
        f"请输入【悬赏令接取+编号】接取悬赏"
    )
    return work_msg_f


def _ordered_work_tasks(work_data: dict | None) -> list[tuple[str, dict]]:
    """
    按刷新时的固定顺序返回任务列表。
    原因：save 时 sort_keys=True 会把 tasks 字典按任务名重排，
    展示编号与接取编号会错位（例如显示第2条，接取却变成第3条）。
    """
    data = work_data or {}
    tasks = dict(data.get("tasks") or {})
    if not tasks:
        return []
    order = data.get("task_order")
    if isinstance(order, list) and order:
        ordered: list[tuple[str, dict]] = []
        seen: set[str] = set()
        for name in order:
            key = str(name)
            if key in tasks and key not in seen:
                ordered.append((key, tasks[key]))
                seen.add(key)
        for name, task in tasks.items():
            if name not in seen:
                ordered.append((name, task))
        return ordered
    return list(tasks.items())


def _work_operation_id(event, action: str, user_id: str) -> str:
    message_id = str(getattr(event, "message_id", "") or getattr(event, "id", "") or "").strip()
    return f"work-{action}:{user_id}:{message_id or runtime_ids.new_id()}"


def _work_cd_snapshot(user_id: str) -> dict:
    cd = _sql_message().get_user_cd(user_id) or {}
    return {
        "type": int(cd.get("type", 0)),
        "create_time": cd.get("create_time"),
        "scheduled_time": cd.get("scheduled_time"),
    }


def _prepare_work_offer(operation_id: str, user_id: str, user_level: str, exp: int):
    """Generate a stable offer for an operation without leaking RNG state."""
    return work_reward_application.generate_offer(
        user_id=user_id,
        user_level=user_level,
        exp=exp,
        random_source=runtime_random,
        clock=runtime_clock,
    )

def format_work_name_link(task_name: str, number: int | None = None) -> str:
    """悬赏名称做成可点击蓝字：点击填入『悬赏令接取 编号』（或接取）。"""
    from urllib.parse import quote
    if number is None:
        cmd = "悬赏令接取"
    else:
        cmd = f"悬赏令接取 {number}"
    return f"[{task_name}](mqqapi://aio/inlinecmd?command={quote(cmd, safe='')}&enter=false&reply=false)"


def get_work_msg(work_, number: int | None = None):
    item_msg = format_reward_item(work_[4])
    name_text = format_work_name_link(work_[0], number) if number is not None else str(work_[0])
    return (
        f"悬赏名称：{name_text}\n"
        f"完成概率：{work_[1]}%\n"
        f"基础报酬：{number_to(work_[2])}修为\n"
        f"预计耗时：{work_[3]}分钟\n"
        f"额外奖励：{item_msg}\n\n"
    )

# 重置悬赏令刷新次数
async def resetrefreshnum():
    business_date = runtime_clock.now().date().isoformat()
    while True:
        result = await asyncio.to_thread(work_daily_refresh_application.reset, business_date, count)
        if result.status == "operation_conflict":
            raise DomainError(result.reason, "work daily reset configuration conflict",
                              {"reason": result.reason, "subject": result.subject})
        if result.task_status != "running":
            logger.opt(colors=True).info(
                f"用户悬赏令刷新次数重置完成：{result.completed}/{result.total}，"
                f"实际变更{result.changed}人"
            )
            return result
        await asyncio.sleep(0)

async def _send_work_reminder(notification):
    bot, event = notification.context
    reminder_msg = (
        "您已有未接取的悬赏令\n"
        f"剩余时间：{notification.remaining_minutes}分钟\n"
        "请输入【悬赏令查看】查看当前悬赏"
    )
    await handle_send(
        bot,
        event,
        reminder_msg,
        md_type="悬赏令",
        k1="接取",
        v1="悬赏令接取",
        k2="刷新",
        v2="悬赏令确认刷新",
        k3="查看",
        v3="悬赏令查看",
    )


def _schedule_work_reminder(
    bot: Bot,
    event: GroupMessageEvent | PrivateMessageEvent,
    user_id: str,
    *,
    offer: dict | None = None,
) -> None:
    from ....infrastructure.clock_parsing import parse_cd_datetime

    now = runtime_clock.now()
    refreshed_at = parse_cd_datetime((offer or {}).get("refresh_time"), default=now)
    if refreshed_at.tzinfo is None and now.tzinfo is not None:
        refreshed_at = refreshed_at.replace(tzinfo=timezone.utc)
    elif refreshed_at.tzinfo is not None and now.tzinfo is None:
        refreshed_at = refreshed_at.astimezone(timezone.utc).replace(tzinfo=None)
    work_reminder_application.schedule(
        user_id,
        status=3,
        status_reader=get_user_work_status,
        notifier=_send_work_reminder,
        refresh_time=refreshed_at,
        context=(bot, event),
    )


def _work_cleanup_failure(result, fallback: str) -> str:
    data = getattr(result, "data", None)
    if isinstance(data, dict):
        from types import SimpleNamespace

        result = SimpleNamespace(**data)
    known_reason = reason_text(str(getattr(result, "reason", "") or ""))
    if not known_reason:
        return fallback
    detail = known_reason
    reason = str(getattr(result, "reason", "") or "")
    subject = str(getattr(result, "subject", "") or "")
    if reason:
        detail += f"（原因：{reason}"
        if subject:
            detail += f"；主体：{subject}"
        detail += "）"
    return detail

__work_help__ = f"""
**悬赏令帮助**
---
**指令**
- 悬赏令查看
> 查看当前可接的悬赏
- 悬赏令刷新
> 刷新悬赏列表（今日剩余：{count}次）
- 悬赏令接取+编号
> 接取指定悬赏
- 悬赏令结算
> 完成后领取奖励
- 悬赏令终止
> 放弃进行中的悬赏（可能扣灵石）
- 悬赏令重置
> 放弃已刷新/已接的悬赏

**奖励**
> 可获得修为、灵石等；境界越高奖励越好。
> 偶有大成功，额外奖励。

**规则**
- 悬赏有效时间
> {WORK_EXPIRE_MINUTES}分钟
- 每日8点重置刷新次数
- 境界越高，悬赏奖励越好

> 接取前先看清要求；过期会自动失效。
""".strip()

@do_work.handle(parameterless=[Cooldown(stamina_cost=1)])
@guard_command("悬赏令", known_rejections=(
    "operation_conflict", "work_claim_count_write_rejected", "work_claim_cooldown_write_rejected",
    "work_claim_active_snapshot_write_rejected", "work_claim_offer_snapshot_write_rejected",
    "work_claim_receipt_write_rejected", "work_refresh_count_write_rejected",
    "work_refresh_offer_snapshot_write_rejected", "work_refresh_receipt_write_rejected",
))
async def do_work_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Tuple[Any, ...] = RegexGroup()):
    bot, send_group_id = await assign_bot(bot=bot, event=event)    
    isUser, user_info, msg = check_user(event, raise_profile_errors=True)
    if not isUser:
        await handle_send(bot, event, msg, md_type="我要修仙")
        await do_work.finish()
    
    user_level = user_info['level']
    user_id = user_info['user_id']
    eligible, reason, subject = work_eligibility(user_info, True, convert_rank)
    update_last_check_info_time(user_id)
    
    if eligible != "true":
        msg = ("道友实力通天彻地，悬赏令已经不能满足道友的需求了！"
               if reason == "work_level_unsupported" else "悬赏令：境界资料异常，请联系管理员核对。")
        await handle_send(bot, event, msg)
        await do_work.finish()
        
    mode = args[0] or "查看"  # 无子命令时使用帮助中约定的查看入口。

    def _offer_task_list(offer: dict | None) -> list:
        task_list = []
        for name, data in _ordered_work_tasks(offer):
            task_list.append([
                name,
                data.get("rate", data.get("成功率", 0)),
                data.get("award", data.get("修为", 0)),
                data.get("time", 0),
                data.get("item_id", 0),
            ])
        return task_list

    def _refresh_replay_msg(offer: dict | None, remaining_count: int, fallback_list=None) -> str:
        task_list = _offer_task_list(offer) or list(fallback_list or [])
        if task_list:
            return generate_work_message(task_list, remaining_count) + "\n该刷新请求已经处理，无需重复提交。"
        return f"【道友的悬赏令】\n剩余刷新次数：{remaining_count}次\n该刷新请求已经处理，无需重复提交。"

    if mode == "查看":            
        status, work_data = get_user_work_status(user_id)
        msg = await get_work_status_message(user_id, work_data, status_result=(status, work_data), user_info=user_info)
        await send_work_message(bot, event, msg, md_type="悬赏令", k1="接取", v1="悬赏令接取", k2="刷新", v2="悬赏令确认刷新", k3="终止", v3="悬赏令终止")
        await do_work.finish()

    elif mode == "刷新":
        # 先回放：成功后已有未接取悬赏/次数变化，前置拦截会挡住同事件重放。
        operation_id = _work_operation_id(event, "refresh", user_id)
        prior = work_refresh_application.get_result(operation_id)
        if prior is not None and prior.succeeded:
            msg = _refresh_replay_msg(prior.offer, prior.remaining_count)
            await send_work_message(bot, event, msg, md_type="悬赏令", k1="悬赏壹", v1="悬赏令接取 1", k2="悬赏贰", v2="悬赏令接取 2", k3="悬赏叁", v3="悬赏令接取 3", k4="刷新", v4="悬赏令确认刷新")
            await do_work.finish()

        is_type, msg = check_user_type(user_id, 0)
        if not is_type:
            await handle_send(bot, event, msg, md_type="0", k2="修仙帮助", v2="修仙帮助", k3="悬赏令帮助", v3="悬赏令帮助")
            await do_work.finish()
            
        status, work_data = get_user_work_status(user_id)
        
        if status == 1 or status == 2:  # 进行中或可结算的悬赏
            msg = await get_work_status_message(user_id, work_data, status_result=(status, work_data), user_info=user_info)
            await send_work_message(bot, event, msg, md_type="悬赏令", k1="查看", v1="悬赏令查看 ", k2="结算", v2="悬赏令确认结算", k3="终止", v3="悬赏令终止")
            await do_work.finish()
            
        usernums = _sql_message().get_work_num(user_id)
        if usernums <= 0:
            msg = (
                f"道友今日的悬赏令刷新次数已用尽\n"
                f"每日8点重置刷新次数\n"
                f"请明日再来！"
            )
            await handle_send(bot, event, msg)
            await do_work.finish()
        
        # Reuse the SQL-backed status read above instead of reading the same offer again.
        if status == 3:
            _schedule_work_reminder(bot, event, user_id, offer=work_data)
            
            msg = (
                f"您已有未接取的悬赏令\n"
                f"请输入【悬赏令查看】查看当前悬赏\n"
                f"如需强制刷新，请输入【悬赏令确认刷新】"
            )
            await handle_send(bot, event, msg, md_type="悬赏令", k1="接取", v1="悬赏令接取", k2="刷新", v2="悬赏令确认刷新", k3="查看", v3="悬赏令查看")
            await do_work.finish()
        elif status == 4 or status == 0:  # 已过期的悬赏令/无悬赏令
            work_msg, new_offer = _prepare_work_offer(
                operation_id, user_id, user_level, user_info['exp']
            )
            result = work_refresh_application.refresh(
                operation_id=operation_id,
                user_id=user_id,
                expected_count=usernums,
                expected_cd=_work_cd_snapshot(user_id),
                expected_offer=work_data,
                new_offer=new_offer,
            )
            if result.status == "duplicate":
                msg = _refresh_replay_msg(result.offer, result.remaining_count, work_msg)
                await send_work_message(bot, event, msg, md_type="悬赏令", k1="悬赏壹", v1="悬赏令接取 1", k2="悬赏贰", v2="悬赏令接取 2", k3="悬赏叁", v3="悬赏令接取 3", k4="刷新", v4="悬赏令确认刷新")
                await do_work.finish()
            if result.status == "schema_missing":
                await handle_send(bot, event, "悬赏数据结构尚未完成升级，请联系管理员。")
                await do_work.finish()
            if result.status in {"state_changed", "user_missing", "offer_exists"}:
                await handle_send(bot, event, result_card("悬赏令", kind="warn", summary=_work_cleanup_failure(result, "悬赏信息已更新，请先发送【悬赏令】再操作。")), **nav_kwargs("work", md_type="悬赏令"))
                await do_work.finish()
            if result.status == "operation_conflict":
                await handle_send(bot, event, result_card("悬赏令", kind="warn", summary="刷新请求已失效，请重新刷新悬赏。"), **nav_kwargs("work", md_type="悬赏令"))
                await do_work.finish()
            msg = generate_work_message(work_msg, result.remaining_count)
            
            _schedule_work_reminder(bot, event, user_id, offer=result.offer)
            
            await send_work_message(bot, event, msg, md_type="悬赏令", k1="悬赏壹", v1="悬赏令接取 1", k2="悬赏贰", v2="悬赏令接取 2", k3="悬赏叁", v3="悬赏令接取 3", k4="刷新", v4="悬赏令确认刷新")
            await do_work.finish()

    elif mode == "确认刷新":
        operation_id = _work_operation_id(event, "force-refresh", user_id)
        prior = work_refresh_application.get_result(operation_id)
        if prior is not None and prior.succeeded:
            msg = _refresh_replay_msg(prior.offer, prior.remaining_count)
            await send_work_message(bot, event, msg, md_type="悬赏令", k1="悬赏壹", v1="悬赏令接取 1", k2="悬赏贰", v2="悬赏令接取 2", k3="悬赏叁", v3="悬赏令接取 3", k4="刷新", v4="悬赏令确认刷新")
            await do_work.finish()

        is_type, msg = check_user_type(user_id, 0)
        if not is_type:
            await handle_send(bot, event, msg, md_type="0", k2="修仙帮助", v2="修仙帮助", k3="悬赏令帮助", v3="悬赏令帮助")
            await do_work.finish()
            
        usernums = _sql_message().get_work_num(user_id)
        if usernums <= 0:
            msg = result_card("悬赏令", kind="done", summary="道友今日的悬赏令刷新次数已用尽！")
            await handle_send(bot, event, msg, **nav_kwargs("work", md_type="悬赏令", extra=[("日常","日常")]))
            await do_work.finish()
        
        work_reminder_application.cancel(user_id)
        
        expected_offer = work_status_application.get_offer(user_id)
        work_msg, new_offer = _prepare_work_offer(
            operation_id, user_id, user_level, user_info['exp']
        )
        result = work_refresh_application.refresh(
            operation_id=operation_id,
            user_id=user_id,
            expected_count=usernums,
            expected_cd=_work_cd_snapshot(user_id),
            expected_offer=expected_offer,
            new_offer=new_offer,
            force=True,
        )
        if result.status == "duplicate":
            msg = _refresh_replay_msg(result.offer, result.remaining_count, work_msg)
            await send_work_message(bot, event, msg, md_type="悬赏令", k1="悬赏壹", v1="悬赏令接取 1", k2="悬赏贰", v2="悬赏令接取 2", k3="悬赏叁", v3="悬赏令接取 3", k4="刷新", v4="悬赏令确认刷新")
            await do_work.finish()
        if result.status == "schema_missing":
            await handle_send(bot, event, "悬赏数据结构尚未完成升级，请联系管理员。")
            await do_work.finish()
        if result.status in {"state_changed", "user_missing"}:
            await handle_send(bot, event, result_card("悬赏令", kind="warn", summary=_work_cleanup_failure(result, "悬赏信息已更新，请先发送【悬赏令】再操作。")), **nav_kwargs("work", md_type="悬赏令"))
            await do_work.finish()
        if result.status == "operation_conflict":
            await handle_send(bot, event, result_card("悬赏令", kind="warn", summary="刷新请求已失效，请重新刷新悬赏。"), **nav_kwargs("work", md_type="悬赏令"))
            await do_work.finish()
        msg = generate_work_message(work_msg, result.remaining_count)
        
        _schedule_work_reminder(bot, event, user_id, offer=result.offer)
        
        await send_work_message(bot, event, msg, md_type="悬赏令", k1="悬赏壹", v1="悬赏令接取 1", k2="悬赏贰", v2="悬赏令接取 2", k3="悬赏叁", v3="悬赏令接取 3", k4="刷新", v4="悬赏令确认刷新")
        await do_work.finish()

    elif mode == "结算":
        # 先回放：成功后 type=0，check_user_type(2) 会误拒同事件。
        event_message_id = str(getattr(event, "message_id", "") or getattr(event, "id", "") or "").strip()
        prior = work_settlement_application.replay(
            f"work-settlement:{user_id}:{event_message_id}", user_id
        ) if event_message_id else None
        if prior is not None:
            await _send_settlement_replay(bot, event, user_id, prior)
            await do_work.finish()
        is_type, msg = check_user_type(user_id, 2)
        if not is_type:
            await handle_send(bot, event, msg, md_type="2", k2="修仙帮助", v2="修仙帮助", k3="悬赏令帮助", v3="悬赏令帮助")
            await do_work.finish()
            
        status, work_data = get_user_work_status(user_id)
        
        if status == 1:  # 进行中的悬赏
            msg = await get_work_status_message(user_id, work_data, status_result=(status, work_data), user_info=user_info)
            await send_work_message(bot, event, msg, md_type="悬赏令", k1="结算", v1="悬赏令结算", k2="终止", v2="悬赏令终止", k3="帮助", v3="悬赏令帮助")
            await do_work.finish()
        elif status != 2:  # 没有可结算的悬赏
            msg = "没有查到您的可结算悬赏令信息！"
            await handle_send(bot, event, msg, md_type="悬赏令", k1="查看", v1="悬赏令查看", k2="刷新", v2="悬赏令确认刷新", k3="帮助", v3="悬赏令帮助")
            await do_work.finish()
    
        await settle_work(bot, event, user_id, work_data)
        await do_work.finish()

    elif mode == "终止":            
        status, work_data = get_user_work_status(user_id)
    
        if status == 2:  # 可结算的悬赏，自动结算
            await settle_work(bot, event, user_id, work_data)
            await do_work.finish()
        elif status == 1:  # 进行中的悬赏，终止并惩罚
            stone = 4000000
            result = work_abort_cleanup_application.cleanup(
                _work_operation_id(event, "abort", user_id),
                user_id,
                "active_abort",
                _work_cd_snapshot(user_id),
                work_status_application.get_offer(user_id),
                as_int_like(user_info["stone"]),
                stone,
            )
            if result.status == "schema_missing":
                await handle_send(bot, event, "悬赏数据结构尚未完成升级，请联系管理员。")
                await do_work.finish()
            if not result.succeeded:
                summary = _work_cleanup_failure(
                    result,
                    "悬赏终止未完成：灵石或悬赏进度已更新，请重新查看悬赏。",
                )
                await handle_send(bot, event, result_card("悬赏令", kind="warn", summary=summary), **nav_kwargs("work", md_type="悬赏令"))
                await do_work.finish()
            msg = (
                f"道友终止了悬赏令【{work_data['scheduled_time']}】\n"
                f"灵石减少：{number_to(result.penalty)}\n"
                f"悬赏已终止！"
            )
        elif status == 3 or status == 4:  # 有未接取的悬赏
            reason = "offer_abort" if status == 3 else "expired"
            result = work_abort_cleanup_application.cleanup(
                _work_operation_id(event, reason, user_id),
                user_id,
                reason,
                _work_cd_snapshot(user_id),
                work_data,
            )
            if result.status == "schema_missing":
                await handle_send(bot, event, "悬赏数据结构尚未完成升级，请联系管理员。")
                await do_work.finish()
            if not result.succeeded:
                summary = _work_cleanup_failure(
                    result,
                    "悬赏终止未完成：悬赏信息已更新，请先发送【悬赏令】再操作。",
                )
                await handle_send(bot, event, result_card("悬赏令", kind="warn", summary=summary), **nav_kwargs("work", md_type="悬赏令"))
                await do_work.finish()
            msg = "未接取的悬赏令已终止！"
        else:
            msg = "没有查到您的悬赏令信息！"
            await handle_send(bot, event, msg)
            await do_work.finish()
        work_reminder_application.cancel(user_id)
        await handle_send(bot, event, msg, md_type="悬赏令", k1="查看", v1="悬赏令查看", k2="刷新", v2="悬赏令确认刷新", k3="帮助", v3="悬赏令帮助")
        await do_work.finish()

    elif mode == "接取":
        # 先解析编号并回放：成功后 type=2，check_user_type(0) 会误拒同事件。
        num = args[1]
        if num is None or str(num) not in ['1', '2', '3']:
            msg = '请输入正确的悬赏编号（1、2或3）'
            await handle_send(bot, event, msg, md_type="悬赏令", k1="接取", v1="悬赏令接取", k2="刷新", v2="悬赏令确认刷新", k3="查看", v3="悬赏令查看")
            await do_work.finish()
        work_num = int(num)
        event_message_id = str(getattr(event, "message_id", "") or getattr(event, "id", "") or "").strip()
        operation_id = f"work-claim:{user_id}:{event_message_id or runtime_ids.new_id()}"
        prior = work_claim_application.replay(operation_id, user_id, work_num)
        if prior is not None:
            if not prior.ok:
                await handle_send(bot, event, prior.message or "接取请求发生冲突。")
                await do_work.finish()
            work_reminder_application.cancel(user_id)
            msg = (f"成功接取悬赏令！\n悬赏名称：{prior.data['task_name']}\n请努力完成悬赏！\n"
                   "该接取请求已经处理，无需重复提交。")
            await send_work_message(bot, event, msg, md_type="悬赏令", k1="结算", v1="悬赏令结算", k2="终止", v2="悬赏令终止", k3="帮助", v3="悬赏令帮助")
            await do_work.finish()
        is_type, msg = check_user_type(user_id, 0)
        if not is_type:
            await handle_send(bot, event, msg, md_type="0", k2="修仙帮助", v2="修仙帮助", k3="悬赏令帮助", v3="悬赏令帮助")
            await do_work.finish()
            
        status, work_data = get_user_work_status(user_id)
        
        # 如果已有进行中或可结算的悬赏，显示当前悬赏状态
        if status == 1 or status == 2:
            msg = await get_work_status_message(user_id, work_data, status_result=(status, work_data), user_info=user_info)
            await send_work_message(bot, event, msg, md_type="悬赏令", k1="结算", v1="悬赏令结算", k2="终止", v2="悬赏令终止", k3="帮助", v3="悬赏令帮助")
            await do_work.finish()
            
        if status != 3:  # 未过期的悬赏令
            msg = "没有查到您的悬赏令信息，请输入【悬赏令刷新】获取新悬赏！"
            await handle_send(bot, event, msg, md_type="悬赏令", k1="查看", v1="悬赏令查看", k2="刷新", v2="悬赏令确认刷新", k3="帮助", v3="悬赏令帮助")
            await do_work.finish()
        
        tasks = _ordered_work_tasks(work_data)
        if work_num < 1 or work_num > len(tasks):
            msg = "没有这样的悬赏编号！"
            await handle_send(bot, event, msg)
            await do_work.finish()

        # work_num 是刷新次数：接取不消耗；0 也可以接已刷新出来的悬赏
        remaining = int(_sql_message().get_work_num(user_id) or 0)
            
        task_name, task_data = tasks[work_num - 1]
        from ....infrastructure.clock_parsing import format_cd_time
        started_at = format_cd_time()
        outcome = work_claim_application.claim(
            operation_id=operation_id,
            user_id=user_id,
            expected_count=remaining,
            expected_offer=work_data,
            task_index=work_num,
            started_at=started_at,
        )
        result_data = outcome.data or {}
        result_status = str(result_data.get("status", "failed"))
        result_task_name = str(result_data.get("task_name") or task_name)
        if outcome.ok and (result_status == "duplicate" or outcome.replayed):
            work_reminder_application.cancel(user_id)
            msg = (
                f"成功接取悬赏令！\n"
                f"悬赏名称：{result_task_name}\n"
                f"请努力完成悬赏！\n"
                "该接取请求已经处理，无需重复提交。"
            )
            await send_work_message(bot, event, msg, md_type="悬赏令", k1="结算", v1="悬赏令结算", k2="终止", v2="悬赏令终止", k3="帮助", v3="悬赏令帮助")
            await do_work.finish()
        if result_status == "invalid_task":
            await handle_send(bot, event, result_card("悬赏令", kind="fail", summary="没有这样的悬赏编号！"), **nav_kwargs("work", md_type="悬赏令"))
            await do_work.finish()
        if result_status in {"state_changed", "user_missing"}:
            await handle_send(bot, event, result_card("悬赏令", kind="warn", summary=_work_cleanup_failure(outcome, outcome.message or "悬赏次数或列表已更新，请先发送【悬赏令】再操作。")), **nav_kwargs("work", md_type="悬赏令"))
            await do_work.finish()
        if result_status == "operation_conflict":
            await handle_send(bot, event, result_card("悬赏令", kind="warn", summary="接取请求已失效，请重新接取悬赏。"), **nav_kwargs("work", md_type="悬赏令"))
            await do_work.finish()
        if not outcome.ok:
            await handle_send(bot, event, outcome.message or "悬赏令接取未完成。")
            await do_work.finish()

        msg = (
            f"成功接取悬赏令！\n"
            f"悬赏名称：{result_task_name}\n"
            f"请努力完成悬赏！"
        )
        work_reminder_application.cancel(user_id)
        await send_work_message(bot, event, msg, md_type="悬赏令", k1="结算", v1="悬赏令结算", k2="终止", v2="悬赏令终止", k3="帮助", v3="悬赏令帮助")
        await do_work.finish()

    elif mode == "重置":
        result = work_abort_cleanup_application.cleanup(
            _work_operation_id(event, "reset", user_id),
            user_id,
            "reset",
            _work_cd_snapshot(user_id),
            work_status_application.get_offer(user_id),
        )
        if result.status == "schema_missing":
            await handle_send(bot, event, "悬赏数据结构尚未完成升级，请联系管理员。")
            await do_work.finish()
        if not result.succeeded:
            summary = _work_cleanup_failure(
                result,
                "悬赏重置未完成：悬赏信息已更新，请先发送【悬赏令】再操作。",
            )
            await handle_send(bot, event, result_card("悬赏令", kind="warn", summary=summary), **nav_kwargs("work", md_type="悬赏令"))
            await do_work.finish()
        msg = "已重置悬赏令"
        work_reminder_application.cancel(user_id)
        await handle_send(bot, event, msg, md_type="悬赏令", k1="查看", v1="悬赏令查看", k2="刷新", v2="悬赏令确认刷新", k3="帮助", v3="悬赏令帮助")

    elif mode == "帮助":
        msg = f"\n{__work_help__}"
        await send_help_message(bot, event, msg, k1="查看", v1="悬赏令查看", k2="刷新", v2="悬赏令确认刷新", k3="帮助", v3="悬赏令帮助")

_WORK_ITEM_REJECTIONS = (
    "work_item_cooldown_write_rejected", "work_item_active_snapshot_write_rejected",
    "work_item_offer_snapshot_write_rejected", "work_item_inventory_write_rejected",
    "work_item_receipt_write_rejected",
)


@guard_command("悬赏道具", known_rejections=_WORK_ITEM_REJECTIONS)
async def use_work_order(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, item_id, quantity, *, user_info=None):
    """使用悬赏令立即结算当前悬赏"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    if user_info is None:
        isUser, user_info, msg = check_user(event, raise_profile_errors=True)
        if not isUser:
            await handle_send(bot, event, msg, md_type="我要修仙")
            return
    
    user_id = user_info['user_id']
    event_message_id = str(getattr(event, "message_id", "") or getattr(event, "id", "") or "").strip()
    operation_id = f"work-item-accelerate:{user_id}:{event_message_id or runtime_ids.new_id()}"
    previous = work_item_use_application.get_result(operation_id, user_id, item_id, "accelerate")
    if previous is not None:
        if not previous.succeeded:
            await handle_send(bot, event, _work_cleanup_failure(previous, "悬赏道具请求发生冲突。"))
            return
        settled = work_settlement_application.replay(f"work-settlement:{user_id}:{event_message_id}", user_id) if event_message_id else None
        if settled is not None:
            await _send_settlement_replay(bot, event, user_id, settled)
            return
        resumed = work_item_use_application.resume_acceleration(operation_id, user_id, item_id)
        if not resumed.succeeded:
            await handle_send(bot, event, _work_cleanup_failure(resumed, "该道具请求已经处理，请查看当前悬赏。"))
            return
        _, current_work = get_user_work_status(user_id)
        await settle_work(bot, event, user_id, current_work)
        return
    
    status, work_data = get_user_work_status(user_id)
    if status in (1, 2):
        item_count = _sql_message().goods_num(user_id, item_id)
        if item_count <= 0:
            await handle_send(bot, event, "背包中的悬赏令数量不足。")
            return
        result = work_item_use_application.accelerate(
            operation_id,
            user_id,
            item_id,
            item_count,
            {
                "type": work_data["type"],
                "create_time": work_data["create_time"],
                "scheduled_time": work_data["scheduled_time"],
            },
            "1970-01-01 00:00:00",
        )
        if result.status == "item_missing":
            await handle_send(bot, event, result_card("悬赏令", kind="fail", summary="背包中的悬赏令数量不足。"), **nav_kwargs("work", md_type="悬赏令", extra=[("背包","我的背包")]))
            return
        if result.status in {"state_changed", "user_missing", "operation_conflict"}:
            await handle_send(bot, event, result_card("悬赏令", kind="warn", summary=_work_cleanup_failure(result, "悬赏信息已更新，请重新查看悬赏后再操作。")), **nav_kwargs("work", md_type="悬赏令"))
            return
        await handle_send(bot, event, result_card("悬赏令", kind="ok", summary="悬赏令燃起灵光，当前悬赏立即进入结算。"), **nav_kwargs(md_type="悬赏令", buttons=[("结算","悬赏令结算"),("查看","悬赏令查看"),("帮助","悬赏令帮助")]))
        _, current_work = get_user_work_status(user_id)
        await settle_work(bot, event, user_id, current_work)
        return

    if status == 3:
        msg = "当前悬赏尚未接取，请先发送【悬赏令接取+编号】，再使用悬赏令立即结算。"
    elif status == 4:
        msg = "当前悬赏令已过期，无法立即结算。请重新刷新并接取悬赏。"
    else:
        msg = "当前没有已接取的悬赏，无法使用悬赏令立即结算。"

    await handle_send(bot, event, msg, md_type="悬赏令", k1="查看", v1="悬赏令查看", k2="接取", v2="悬赏令接取", k3="帮助", v3="悬赏令帮助")
    return

@guard_command("悬赏道具", known_rejections=_WORK_ITEM_REJECTIONS)
async def use_work_capture_order(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, item_id, quantity, *, user_info=None):
    """使用追捕令刷新悬赏"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    if user_info is None:
        isUser, user_info, msg = check_user(event, raise_profile_errors=True)
        if not isUser:
            await handle_send(bot, event, msg, md_type="我要修仙")
            return
    
    user_id = user_info['user_id']
    event_message_id = str(getattr(event, "message_id", "") or getattr(event, "id", "") or "").strip()
    operation_id = f"work-item-capture:{user_id}:{event_message_id or runtime_ids.new_id()}"
    previous = work_item_use_application.get_result(operation_id, user_id, item_id, "capture")
    if previous is not None:
        if not previous.succeeded:
            await handle_send(bot, event, _work_cleanup_failure(previous, "悬赏道具请求发生冲突。"))
            return
        await _send_capture_offer(bot, event, user_id, previous)
        return
    
    # 检查当前状态
    is_type, msg = check_user_type(user_id, 0)
    if not is_type:
        await handle_send(bot, event, msg, md_type="0", k2="修仙帮助", v2="修仙帮助", k3="悬赏令帮助", v3="悬赏令帮助")
        return
    
    item_count = _sql_message().goods_num(user_id, item_id)
    if item_count <= 0:
        await handle_send(bot, event, "背包中的追捕令数量不足。")
        return
    # 随机结果先固定，事务成功后再同步旧 JSON 读取投影。
    work_msg, work_data, reward_multiplier = work_reward_application.generate_capture_offer(
        user_id=user_id,
        user_level=user_info['level'],
        exp=user_info['exp'],
        random_source=runtime_random,
        clock=runtime_clock,
    )
    if not work_data:
        msg = "悬赏令数据异常：任务记录损坏或不存在。"
        await handle_send(bot, event, msg, md_type="悬赏令", k1="接取", v1="悬赏令接取", k2="刷新", v2="悬赏令确认刷新", k3="帮助", v3="悬赏令帮助")
        return
    
    user_cd = _sql_message().get_user_cd(user_id)
    result = work_item_use_application.capture(
        operation_id,
        user_id,
        item_id,
        item_count,
        int(user_cd["type"] or 0),
        work_data,
        reward_multiplier,
    )
    if result.status == "item_missing":
        await handle_send(bot, event, result_card("悬赏令", kind="fail", summary="背包中的追捕令数量不足。"), **nav_kwargs("work", md_type="悬赏令", extra=[("背包","我的背包")]))
        return
    if result.status in {"state_changed", "user_missing", "operation_conflict"}:
        await handle_send(bot, event, result_card("悬赏令", kind="warn", summary=_work_cleanup_failure(result, "悬赏信息已更新，请重新查看悬赏后再操作。")), **nav_kwargs("work", md_type="悬赏令"))
        return
    await _send_capture_offer(bot, event, user_id, result)


async def _send_capture_offer(bot, event, user_id, result):
    work_data = dict(result.result_snapshot["offer"])
    
    # 更新work_msg显示数据
    updated_work_msg = []
    for task_name, task_data in work_data["tasks"].items():
        updated_work_msg.append([
            task_name,
            task_data["rate"],
            task_data["award"],
            task_data["time"],
            task_data["item_id"],
            task_data["success_msg"],
            task_data["fail_msg"]
        ])
    
    # 生成显示消息
    msg = generate_work_message(updated_work_msg, _sql_message().get_work_num(user_id))
    applied_multiplier = result.result_snapshot.get("reward_multiplier")
    if applied_multiplier is None:
        msg2 = "※使用追捕令效果：悬赏信息已更新。"
    else:
        msg2 = f"※使用追捕令效果：所有悬赏修为奖励提升{int(applied_multiplier)}倍！"
    if result.status == "duplicate":
        msg2 += "\n该追捕令请求已经处理，无需重复使用。"
    
    await handle_send(bot, event, msg2)
    if result.status != "duplicate":
        _schedule_work_reminder(bot, event, user_id, offer=work_data)
    await send_work_message(bot, event, msg, md_type="悬赏令", k1="悬赏壹", v1="悬赏令接取 1", k2="悬赏贰", v2="悬赏令接取 2", k3="悬赏叁", v3="悬赏令接取 3", k4="刷新", v4="悬赏令确认刷新")
    return
