import copy
import random
import time
from . import cooperative_commands
from ....adapters.nonebot.dungeon_team_mutations import (
    create_team_cmd, invite_team_cmd, agree_team_cmd, reject_team_cmd,
    leave_team_cmd, kick_team_cmd, disband_team_cmd, transfer_team_cmd,
    create_team_handler, invite_team_handler, agree_team_handler, reject_team_handler,
    leave_team_handler, kick_team_handler, disband_team_handler, transfer_team_handler,
)
from ..team_mutation_presenter import TeamMutationPresenter
from ....adapters.nonebot.dungeon_queries import (
    view_team_cmd, help_team_cmd, help_dungeon_cmd, dungeon_info, dungeon_shop,
    dungeon_status, dungeon_explore_history, view_team_handler, help_team_cmd_,
    help_dungeon_cmd_, handle_dungeon_info, handle_dungeon_shop, handle_dungeon_status,
    dungeon_explore_history_,
)
from ..query_command_service import DUNGEON_SHOP, __dungeon_help__, __team_help__
from datetime import datetime, timedelta
from typing import Union, Any

from ....compatibility.framework import get_bot, require
from ....adapters.nonebot.matchers import on_command
from ....compatibility.framework import CommandArg
from ....compatibility.framework import SUPERUSER
from ....compatibility.framework import logger
from ....adapters.nonebot.command_guard import guard_command, result_failure, report_exception
from ....compatibility.framework import MatcherException, ProcessException

from ....adapters.nonebot.event_bridge import (
    Bot,
    GroupMessageEvent,
    PrivateMessageEvent,
    Message,
    MessageSegment,
    get_at_user_id,
    get_chat_scene,
)
from ....infrastructure.messaging.delivery import delivery_service

from ....infrastructure.database.game_storage import XiuxianDateManage, leave_harm_time
from ....adapters.nonebot.player_checks import check_user
from ....adapters.nonebot.message_helpers import handle_send
from ....adapters.nonebot.message_helpers import send_msg_handler
from ....core.number_format import number_to
from ....adapters.nonebot.player_checks import check_user_type
from ...admin.impersonation_state import _impersonating_users
from ...combat_settlement.engine import (
    get_players_attributes,
    pve_fight,
    resolve_final_user_statuses,
)
from ....adapters.nonebot.cooldown import assign_bot, Cooldown
from ....infrastructure.config.item_catalog import Items
from ....infrastructure.config.main import XiuConfig, convert_rank
from ....core.quantity import parse_quantity
from ....infrastructure.config.game_catalog import jsondata

from .dungeon_manager import DungeonManager
from ..application import (
    DungeonApplication,
    DungeonExploreExecutionApplication,
)
from ..explore_resolution import (
    DUNGEON_EXPLORE_RNG_VERSION,
    DungeonExplorePlanApplication,
    base_member_plan as _base_member_plan,
    dungeon_explore_random_source as _dungeon_explore_random_source,
    explore_response as _explore_response,
    progress_message as _progress_message,
)
from ..explore_rewards import (
    build_battle_rewards as _build_battle_rewards,
    calc_team_distribution as _calc_team_distribution,
    level_initial_exp as _level_initial_exp,
    reward_caps as _reward_caps,
)
from ....paths import get_paths
from ..explore_history import (
    DungeonExploreHistoryApplication,
)
from ..explore_snapshot import (
    DungeonExploreSnapshotApplication,
    DungeonExploreSnapshotError,
)
from ..team_application import DungeonTeamApplication
from ..invite_expiry import DungeonInviteExpiryWorker
from ..team_repository import TeamExitResult, TeamMutationResult, TeamStateSnapshot
from ..repository import DUNGEON_EXPLORE_WRITE_REJECTIONS
from ....infrastructure.ids import UUIDGenerator
from ....infrastructure.clock import SystemClock
from ....core.numeric import as_int_like

_sql_message_instance = None
items = Items()
runtime_clock = SystemClock()
dungeon_application = DungeonApplication(get_paths().game_db, get_paths().player_db, clock=runtime_clock)
dungeon_explore_snapshot_application = DungeonExploreSnapshotApplication(
    get_paths().game_db
)
dungeon_explore_history_application = DungeonExploreHistoryApplication(
    get_paths().game_db, clock=runtime_clock
)
dungeon_team_application = DungeonTeamApplication(get_paths().player_db, game_database=get_paths().game_db)
dungeon_ids = UUIDGenerator()


def _sql_message():
    global _sql_message_instance
    if _sql_message_instance is None:
        _sql_message_instance = XiuxianDateManage()
    return _sql_message_instance


_dungeon_manager_instance = None


def _dungeon_manager():
    global _dungeon_manager_instance
    if _dungeon_manager_instance is None:
        _dungeon_manager_instance = DungeonManager(
            clock=runtime_clock, business_timezone=getattr(scheduler, "timezone", None)
        )
    return _dungeon_manager_instance


class _LazyDungeonManager:
    def __getattr__(self, name):
        return getattr(_dungeon_manager(), name)


# Preserve the module-level manager API without importing dungeon state.
dungeon_manager = _LazyDungeonManager()

# =========================
# 组队冷却配置
# =========================
TEAM_JOIN_CD_HOURS = 3


def _now_dt():
    return runtime_clock.now()


def _team_cooldown_until(hours: int = TEAM_JOIN_CD_HOURS) -> str:
    return (_now_dt() + timedelta(hours=hours)).strftime("%Y-%m-%d %H:%M:%S")



def _freeze_json(value: Any) -> Any:
    if isinstance(value, dict):
        return {str(key): _freeze_json(value[key]) for key in sorted(value, key=str)}
    if isinstance(value, (list, tuple)):
        return [_freeze_json(item) for item in value]
    if isinstance(value, (str, int, float, bool)) or value is None:
        return value
    return str(value)


def _battle_input_snapshot(
    members_info: list[dict], level_ratios, attack_buffs
) -> dict[str, Any]:
    players = {}
    for member in members_info:
        user_id = str(member["user_id"])
        players[user_id] = {
            "attributes": _freeze_json(get_players_attributes(user_id, level_ratios)),
            "attack_multiplier": float((attack_buffs or {}).get(user_id, 1)),
        }
    return {"players": players}


def format_seconds(sec: int):
    h = sec // 3600
    m = (sec % 3600) // 60
    s = sec % 60
    if h > 0:
        return f"{h}小时{m}分{s}秒"
    if m > 0:
        return f"{m}分{s}秒"
    return f"{s}秒"


def _missing_team_snapshot(team_id: str = "") -> TeamStateSnapshot:
    return TeamStateSnapshot(str(team_id), "", "", (), 0)


def _team_mutation_message(action: str, result: TeamMutationResult) -> str:
    return TeamMutationPresenter(_sql_message(), failure=result_failure).mutation(action, result)


def _team_exit_message(action: str, result: TeamExitResult) -> str:
    return TeamMutationPresenter(_sql_message(), failure=result_failure).exit(action, result)


# =========================
# 指令注册
# =========================
explore_dungeon = on_command("探索副本", aliases={"副本探索", "挑战副本"}, priority=5, block=True)
dungeon_exit = on_command("退出副本", aliases={"离开副本"}, priority=5, block=True)
dungeon_purchase = on_command("副本兑换", aliases={"副本购买"}, priority=5, block=True)
reset_command = on_command("重置副本", aliases={"手动重置"}, priority=5, block=True, permission=SUPERUSER)

scheduler = require("nonebot_plugin_apscheduler").scheduler

cache_team_help = {}
cache_dungeon_help = {}


# =========================
# 组队逻辑
# =========================
# Reward calculation lives in the dungeon feature. Keep this facade for callers
# that still import the legacy command module.
def _get_level_initial_exp(user_level: str) -> int:
    return _level_initial_exp(user_level, jsondata.level_data())


def _get_reward_caps(user_level: str, is_boss: bool):
    return _reward_caps(user_level, is_boss, jsondata.level_data())


def build_battle_rewards(
    user_info, members_info, monsters_list, status_list, operation_id,
    inventory_snapshot=None, random_source=None,
):
    if inventory_snapshot is None:
        raise ValueError("副本奖励结算必须使用已冻结的背包快照")
    return _build_battle_rewards(
        user_info,
        members_info,
        monsters_list,
        status_list,
        operation_id,
        inventory_snapshot=inventory_snapshot,
        random_source=random_source or random.Random(operation_id),
        levels=jsondata.level_data(),
        item_lookup=items.get_data_by_item_id,
        format_number=number_to,
    )


def _explore_participants(owner_id: str, snapshot: Any) -> tuple[str, ...]:
    # 只授权同时在冻结队伍和结算成员中的玩家。旧回执缺少这些信息时仅本人可见。
    if not isinstance(snapshot, dict):
        return (owner_id,)
    team, members = snapshot.get("team"), snapshot.get("members")
    if not isinstance(team, dict) or str(team.get("leader", "")) != owner_id:
        return (owner_id,)
    roster = team.get("members")
    if not isinstance(roster, list) or not isinstance(members, list):
        return (owner_id,)

    def valid_id(value: Any) -> bool:
        return type(value) in (str, int) and value != "" and str(value) == str(value).strip()

    team_ids = {str(uid) for uid in roster if valid_id(uid)}
    settled_ids = {
        str(member["user_id"]) for member in members
        if isinstance(member, dict) and valid_id(member.get("user_id"))
    }
    participants = team_ids & settled_ids
    if owner_id not in participants:
        return (owner_id,)
    return (owner_id, *sorted(participants - {owner_id}))


async def _send_explore_response(
    bot: Bot, event, response: dict, *, operation_id: str, owner_id: str, participants: tuple[str, ...],
    replayed: bool = False,
) -> None:
    from ....adapters.nonebot.battle_report_delivery import lookup_report_id, persist_only, safe_bounded_send
    battle_messages = response.get("battle_messages") or []
    summary = str(response.get("message", "副本结算完成。"))
    key = dict(operation_id=operation_id, owner_id=owner_id, gameplay="dungeon")
    stored_id = None
    if replayed:
        # 探索回执的保留期长于战报，历史消息不能重新创建已清理的战报或授权。
        if battle_messages:
            stored_id = lookup_report_id(**key)
    elif battle_messages:
        stored_id = persist_only(
            battle_messages, **key, participants=participants, title="探索副本",
            outcome_label="胜利" if ("胜利" in summary or "击败" in summary) else "",
        )
    summary_text = summary + (f"\n📜 战报编号：{stored_id}（发送「战报 回放 {stored_id}」查看完整战报）" if stored_id else "")
    await handle_send(
        bot,
        event,
        summary_text,
        md_type="副本",
        k1="探索副本",
        v1="探索副本",
        k2="副本状态",
        v2="我的副本状态",
        k3="副本帮助",
        v3="副本帮助",
    )
    if battle_messages and (not replayed or stored_id):
        ok_send = await safe_bounded_send(send_msg_handler, bot, event, battle_messages, max_messages=2)
        if not ok_send:
            logger.exception("副本战报发送失败，结算 operation 已保留完整战报")


def _dungeon_explore_execution_application(bot: Bot) -> DungeonExploreExecutionApplication:
    def encounter_factory(snapshot):
        manager = copy.copy(_dungeon_manager())
        manager.current_dungeon = DungeonManager._template_from_snapshot(dict(snapshot))
        manager.sync_current_dungeon = lambda: None
        return manager

    async def battle(user_ids, monsters, *, level_ratios, attack_buffs, random_source, player_data_by_id):
        return await pve_fight(
            user_ids,
            monsters,
            type_in=0,
            bot_id=bot.self_id,
            level_ratios=level_ratios,
            attack_buffs=attack_buffs,
            random_source=random_source,
            player_data_by_id=player_data_by_id,
        )

    def final_statuses(statuses, level_ratios):
        return resolve_final_user_statuses(statuses, bot.self_id, level_ratios)

    def reward_builder(user_info, members, monsters, statuses, operation_id, *, inventory_snapshot, random_source):
        return build_battle_rewards(
            user_info,
            members,
            monsters,
            statuses,
            operation_id,
            inventory_snapshot=inventory_snapshot,
            random_source=random_source,
        )

    planner = DungeonExplorePlanApplication(
        encounter_factory=encounter_factory,
        battle=battle,
        final_statuses=final_statuses,
        reward_builder=reward_builder,
        item_lookup=items.get_data_by_item_id,
        format_number=number_to,
    )
    return DungeonExploreExecutionApplication(dungeon_application, planner)


def check_user_state(user_info):
    user_id = user_info["user_id"]
    state_msg = f"{user_info['user_name']}"
    is_type, msg = check_user_type(user_id, 0)
    if not is_type:
        state_msg += f"：{msg}\n"
        return True, state_msg

    if user_info['hp'] <= user_info['exp'] / 8:
        time = leave_harm_time(user_id)
        state_msg += f"：重伤未愈，动弹不得！距离脱离危险还需要{time}分钟！\n"
        return True, state_msg

    return False, "正常"


# =========================
# 副本定时任务
# =========================
async def _notify_expired_team_invite(invite):
    if not invite.bot_id or not invite.group_id:
        return
    bot = get_bot(invite.bot_id)
    if invite.notification_scene == "channel_group":
        await delivery_service.send_to_channel(
            bot, invite.group_id, "组队邀请已过期！", source_message_id=invite.source_message_id
        )
    elif invite.notification_scene == "group":
        await delivery_service.send_to_group(
            bot, invite.group_id, "组队邀请已过期！", source_message_id=invite.source_message_id
        )


team_invite_expiry_worker = DungeonInviteExpiryWorker(
    dungeon_team_application, clock=runtime_clock, notify=_notify_expired_team_invite
)


@scheduler.scheduled_job(
    "interval", seconds=5, id="dungeon_team_invite_expiry", max_instances=1, coalesce=True
)
async def expire_pending_team_invites():
    try:
        result = await team_invite_expiry_worker.run()
        if result.status not in {"ok", "busy"} or result.failures or result.notification_failures:
            logger.warning(f"副本邀请过期扫描: {result}")
            raise RuntimeError(f"副本邀请过期扫描返回失败状态: {result}")
    except Exception as exc:
        logger.exception(f"副本邀请过期扫描失败: {exc}")
        raise


@scheduler.scheduled_job(
    "cron",
    hour=0,
    minute=1,
    id="daily_dungeon_reset",
    coalesce=True,
    max_instances=1,
    misfire_grace_time=300,
)
async def daily_dungeon_reset():
    """每日自动重置副本和玩家状态"""
    try:
        logger.info("开始执行每日副本重置任务")
        result = dungeon_manager.reset_dungeon(source="daily")
        dungeon_info = dungeon_manager.get_dungeon_progress()
        logger.info(
            f"每日副本重置完成: {dungeon_info.get('name', '未知副本')} | "
            f"层数={dungeon_info.get('total_layers', 0)} | "
            f"日期={dungeon_info.get('date', '未知')} | "
            f"generation={result.generation} | status={result.status}"
        )
    except Exception as e:
        logger.exception(f"每日副本重置任务执行失败: {e}")
        raise


# =========================
# 手动重置
# =========================
@reset_command.handle(parameterless=[Cooldown(cd_time=0)])
async def handle_manual_reset(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    try:
        event_id = getattr(event, "message_id", None)
        user_id = str(event.get_user_id())
        operation_id = (
            f"dungeon-reset:manual:{event_id}:{user_id}"
            if event_id
            else f"dungeon-reset:manual:{dungeon_ids.new_id()}:{user_id}"
        )
        result = dungeon_manager.reset_dungeon(operation_id, source="manual")
        dungeon_info = result.dungeon_snapshot
        msg = (
            f"✅ 副本和所有玩家的副本进度已重置。\n"
            f"当前副本：{dungeon_info.get('dungeon_name', '未知副本')}\n"
            f"总层数：{dungeon_info.get('total_layers', 0)}\n"
            f"重置代次：{result.generation}"
        )
        logger.info(f"管理员手动重置副本成功: {dungeon_info}")
    except Exception as e:
        logger.exception(f"管理员手动重置副本失败: {e}")
        msg = f"❌ 副本重置失败：{e}"

    await handle_send(bot, event, msg, md_type="副本", k1="副本信息", v1="副本信息", k2="副本状态", v2="我的副本状态", k3="副本帮助", v3="副本帮助")
    await reset_command.finish()


@dungeon_purchase.handle(parameterless=[Cooldown(cd_time=0)])
async def handle_dungeon_purchase(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    is_user, user_info, msg = check_user(event)
    if not is_user:
        await handle_send(bot, event, msg, md_type="我要修仙")
        await dungeon_purchase.finish()
    parts = args.extract_plain_text().strip().split()
    if not 1 <= len(parts) <= 2 or not parts[0].isascii() or not parts[0].isdecimal() or len(parts[0]) > 19:
        await handle_send(bot, event, "格式：副本兑换 物品ID 数量")
        await dungeon_purchase.finish()
    item_id = int(parts[0])
    maximum = XiuConfig().max_goods_num
    quantity = parse_quantity(parts[1], maximum) if len(parts) == 2 else 1
    if quantity is None:
        await handle_send(bot, event, f"兑换数量必须为1至{maximum}的整数。")
        await dungeon_purchase.finish()
    event_id = getattr(event, "message_id", None)
    operation_id = f"dungeon-purchase:{event_id or dungeon_ids.new_id()}:{user_info['user_id']}"
    try:
        replay = dungeon_application.operation_result(
            operation_id=operation_id,
            user_id=user_info["user_id"],
            item_id=item_id,
            quantity=quantity,
            bind_flag=1,
        )
    except Exception:
        logger.exception("读取副本商店兑换 operation 失败")
        await handle_send(bot, event, "副本兑换失败：处理过程异常。")
        await dungeon_purchase.finish()
    if replay is not None:
        await handle_send(bot, event, str(replay.get("response") or "兑换失败。"))
        await dungeon_purchase.finish()
    shop_item = DUNGEON_SHOP.get(item_id)
    item_info = items.get_data_by_item_id(item_id)
    if shop_item is None or item_info is None:
        await handle_send(bot, event, "副本商店中没有该商品，或数量无效。")
        await dungeon_purchase.finish()
    try:
        outcome = dungeon_application.purchase(
            operation_id=operation_id,
            user_id=user_info["user_id"],
            item_id=item_id,
            item_name=item_info["name"],
            item_type=item_info.get("type", item_info.get("item_type", "道具")),
            quantity=quantity,
            unit_cost=shop_item["cost"],
            expected_stone=user_info["stone"],
            max_goods=maximum,
            bind_flag=1,
        )
        await handle_send(bot, event, str((outcome.data or {}).get("response") or outcome.message) if outcome.ok else result_failure("副本兑换", outcome))
    except (MatcherException, ProcessException):
        raise
    except Exception as exc:
        logger.exception("副本商店兑换事务失败")
        await handle_send(bot, event, report_exception("副本兑换", exc))
    await dungeon_purchase.finish()


@dungeon_exit.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("退出副本")
async def handle_dungeon_exit(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    is_user, user_info, msg = check_user(event)
    if not is_user:
        await handle_send(bot, event, msg, md_type="我要修仙")
        await dungeon_exit.finish()
    user_id = user_info["user_id"]
    event_id = getattr(event, "message_id", None)
    operation_id = f"dungeon-exit:{event_id or dungeon_ids.new_id()}:{user_id}"
    result = dungeon_application.session_operation(operation_id=operation_id, user_id=user_id, action="exit")
    if result is None:
        status = dungeon_manager.get_player_status(user_id)
        dungeon = dungeon_manager.get_dungeon_progress()
        raw_result = dungeon_application.session_transition(
            operation_id=operation_id,
            user_id=user_id,
            expected=status,
            dungeon={"dungeon_id": status["dungeon_id"], "date": dungeon["date"]},
            action="exit",
        )
        result = raw_result
    result_status = str(result.get("status", "state_changed"))
    if result_status == "schema_missing":
        await handle_send(bot, event, result_failure("副本操作", {"status":"schema_missing"}))
    elif result_status == "not_exploring":
        await handle_send(bot, event, "当前未在副本探索中。")
    elif result_status == "completed":
        await handle_send(bot, event, "今日副本已完成，无需退出。")
    elif result_status in {"applied", "duplicate"}:
        await handle_send(bot, event, "已退出当前副本，进度将保留。")
    else:
        await handle_send(bot, event, result_failure("退出副本", result, subjects={str(user_id): "玩家"}))
    await dungeon_exit.finish()


# =========================
# 探索副本
# =========================
def _explore_failure_subjects(exc):
    subject = str(exc.details.get("subject", ""))
    player, separator, item = subject.partition(":")
    label = f"玩家【{player}】" if player.isdigit() else ""
    if label and separator and item.isdigit():
        label += f"的物品【{item}】"
    return {subject: label} if label else {}


@explore_dungeon.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("探索副本", known_rejections=DUNGEON_EXPLORE_WRITE_REJECTIONS + (
    "dungeon_status_initialization_write_rejected",
), subjects=_explore_failure_subjects)
async def handle_explore_dungeon(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    bot, send_group_id = await assign_bot(bot=bot, event=event)

    is_user, user_info, msg = check_user(event)
    if not is_user:
        await handle_send(bot, event, msg, md_type="我要修仙")
        await explore_dungeon.finish()

    user_id = str(user_info["user_id"])
    event_id = (
        str(getattr(event, "message_id", None) or "").strip()
        or str(getattr(event, "id", None) or "").strip()
        or dungeon_ids.new_id()
    )
    operation_id = f"dungeon-explore:{event_id}:{user_id}"

    async def send_result(result, *, frozen=None, fallback=None, replayed=False):
        # 首次结算不返回 plan，沿用已持久化的准备计划或意图。
        replayed = replayed or result.get("status") == "duplicate"
        snapshot = result.get("plan") or result.get("intent") or frozen
        await _send_explore_response(
            bot, event, result.get("response") or fallback or {},
            operation_id=operation_id, owner_id=user_id,
            participants=(user_id,) if replayed else _explore_participants(user_id, snapshot),
            replayed=replayed,
        )

    async def resume_existing(record):
        if record.get("phase") == "completed":
            await send_result(record, replayed=True)
            await explore_dungeon.finish()
        if record.get("phase") == "prepared":
            resumed = _dungeon_explore_execution_application(bot).resume_prepared(
                operation_id=operation_id,
                user_id=user_id,
                max_goods_num=XiuConfig().max_goods_num,
            )
            if resumed.get("phase") == "completed":
                await send_result(resumed, frozen=record.get("plan") or record.get("intent"))
            else:
                await handle_send(bot, event, "副本结算任务恢复失败：结算未完成。")
            await explore_dungeon.finish()

    replay = dungeon_application.replay(operation_id=operation_id, user_id=user_id)
    if replay.get('status') == 'retry_pending':
        replay = dungeon_application.retry_pending(operation_id=operation_id, user_id=user_id)
        if replay is None:
            await handle_send(bot, event, '原探索已由其他请求接手，请稍后查看副本状态。')
            await explore_dungeon.finish()
    operation_id = replay.get('operation_id', operation_id)
    if replay.get("status") == "operation_conflict":
        await handle_send(bot, event, "这条探索指令与原记录不一致，无法恢复原结果，请重新发送探索指令。")
        await explore_dungeon.finish()
    await resume_existing(replay)

    frozen_intent = replay.get("intent") if replay.get("phase") == "intent" else None

    async def reject(result_status: str, message: str, status=None) -> None:
        status = status or {}
        response = _explore_response(message)
        stored_data = dungeon_application.resolve_rejection(
            operation_id=operation_id,
            user_id=user_id,
            result_status=result_status,
            response=response,
            max_goods_num=XiuConfig().max_goods_num,
            current_layer=int(status.get("current_layer", 0) or 0),
            dungeon_status=str(status.get("dungeon_status", "")),
        )
        await send_result(stored_data, fallback=response)

    async def complete_intent(intent: dict[str, Any]) -> None:
        result = await _dungeon_explore_execution_application(bot).resolve(
            operation_id=operation_id,
            user_id=user_id,
            intent=intent,
            max_goods_num=XiuConfig().max_goods_num,
        )
        if result.get("status") == "operation_conflict":
            await handle_send(bot, event, "该探索事件身份冲突，无法结算。")
        elif result.get("status") in {"schema_missing", "unsupported"}:
            await handle_send(bot, event, "副本探索结算失败：结算 schema 尚未就绪，请稍后重试。")
        elif result.get('status') == 'battle_busy':
            await handle_send(bot, event, result['response']['message'])
        elif result.get("phase") == "completed":
            await send_result(result, frozen=intent)
        else:
            await handle_send(bot, event, "副本探索结算失败：处理过程异常。")

    if isinstance(frozen_intent, dict) and frozen_intent:
        await complete_intent(frozen_intent)
        await explore_dungeon.finish()

    player_status = dungeon_manager.get_player_status(user_id)
    if player_status["dungeon_status"] == "completed":
        await reject("completed", "今日副本已完成，请等待明日刷新！", player_status)
        await explore_dungeon.finish()
    if player_status["dungeon_status"] not in {"not_started", "exited", "exploring"}:
        await reject("invalid_status", "当前副本状态异常，请稍后重试。", player_status)
        await explore_dungeon.finish()

    dungeon = dungeon_manager.get_dungeon_progress()
    if (
        str(player_status.get("dungeon_id", "")) != str(dungeon.get("dungeon_id", player_status.get("dungeon_id", "")))
        or str(player_status.get("last_reset_date", "")) != str(dungeon.get("date", ""))
    ):
        reason = "dungeon_instance_changed" if str(player_status.get("dungeon_id", "")) != str(dungeon.get("dungeon_id", player_status.get("dungeon_id", ""))) else "dungeon_reset_changed"
        await reject("state_changed", result_failure("副本探索", {"status":"state_changed", "reason":reason}), player_status)
        await explore_dungeon.finish()

    current_layer = int(player_status["current_layer"])
    total_layers = int(player_status["total_layers"])
    if total_layers <= 0 or current_layer < 0 or current_layer >= total_layers:
        await reject("invalid_progress", "当前副本进度异常，请稍后重试。", player_status)
        await explore_dungeon.finish()

    user_ids_in_battle = [str(user_id)]
    exp_ratios = None
    mentor_attack_buffs = {}
    mentor_buff_msg = ""

    team_id = dungeon_team_application.team_id_for_user(user_id)
    team_snapshot = None
    members_info = [user_info]
    if team_id:
        team_info = dungeon_team_application.team_info(team_id)
        if not team_info:
            await reject("team_missing", "队伍信息异常，请先处理队伍状态。", player_status)
            await explore_dungeon.finish()
        if str(team_info.get("leader", "")) != user_id:
            await reject("not_leader", "你不是队长，无法带领队伍探索副本！", player_status)
            await explore_dungeon.finish()
        member_ids = [str(member) for member in team_info.get("members", [])]
        if (
            not member_ids
            or user_id not in member_ids
            or len(member_ids) != len(set(member_ids))
        ):
            await reject("team_invalid", "队伍成员数据异常，请先处理队伍状态。", player_status)
            await explore_dungeon.finish()
        user_ids_in_battle = member_ids
        team_snapshot = {
            "team_id": str(team_id),
            "leader": str(team_info["leader"]),
            "members": member_ids,
        }
        if "version" in team_info:
            team_snapshot["version"] = int(team_info.get("version", 0) or 0)

    try:
        explore_snapshot = dungeon_explore_snapshot_application.read(
            user_ids_in_battle,
            supplied_profiles={user_id: user_info},
        )
    except DungeonExploreSnapshotError:
        logger.exception("读取副本探索输入快照失败")
        await reject("snapshot_unavailable", "副本探索数据暂不可用，请稍后重试。", player_status)
        await explore_dungeon.finish()

    members_info = []
    profiles = explore_snapshot.get("profiles", {})
    for member_id in user_ids_in_battle:
        member_info = profiles.get(str(member_id))
        if member_info is None:
            await reject(
                "member_missing",
                f"队伍成员 {member_id} 数据不存在，无法开始探索。",
                player_status,
            )
            await explore_dungeon.finish()
        if int(member_info.get("is_ban", 0) or 0) == 1:
            await reject(
                "member_banned",
                f"{member_info.get('user_name', member_id)}当前无法参与副本探索。",
                player_status,
            )
            await explore_dungeon.finish()
        members_info.append(member_info)

    member_cd_types = {
        str(member_id): int(explore_snapshot["cd_types"].get(str(member_id), 0) or 0)
        for member_id in user_ids_in_battle
    }

    for member in members_info:
        member_id = str(member["user_id"])
        cd_type = member_cd_types[member_id]
        if cd_type != 0:
            await reject(
                "member_busy",
                f"{member['user_name']}正处于其他修炼状态，无法参与副本探索。",
                player_status,
            )
            await explore_dungeon.finish()
        if int(member["hp"]) <= as_int_like(member['exp']) / 8:
            harm_minutes = leave_harm_time(member_id)
            await reject(
                "member_injured",
                f"{member['user_name']}：重伤未愈，动弹不得！距离脱离危险还需要{harm_minutes}分钟！",
                player_status,
            )
            await explore_dungeon.finish()

    user_exp = as_int_like(user_info['exp'])
    if len(members_info) > 1:
        exp_ratios = {
            str(member["user_id"]): (
                max(0.5, min(1.0, user_exp / as_int_like(member['exp'])))
                if as_int_like(member['exp']) > 0 and user_exp > 0
                else 1.0
            )
            for member in members_info
        }
        from ...buff.presentation.partner import get_mentor_team_attack_buffs

        mentor_attack_buffs = get_mentor_team_attack_buffs(user_ids_in_battle)
        if mentor_attack_buffs:
            buff_names = [
                member["user_name"]
                for member in members_info
                if str(member["user_id"]) in mentor_attack_buffs
            ]
            if buff_names:
                mentor_buff_msg = (
                    f"\n师徒羁绊「薪火相承」触发：{', '.join(buff_names)}攻击提升10%。"
                )

    member_plans = [
        _base_member_plan(member, member_cd_types[str(member["user_id"])])
        for member in members_info
    ]
    member_plan_map = {member["user_id"]: member for member in member_plans}
    attack_buffs = {
        str(uid): data["attack_multiplier"]
        for uid, data in mentor_attack_buffs.items()
    }

    dungeon_snapshot = dungeon_manager._template_snapshot(
        dungeon_manager.current_dungeon
    )
    live_battle_inputs = _battle_input_snapshot(
        members_info, exp_ratios, attack_buffs
    )
    live_inventory = {
        str(member_id): dict(explore_snapshot["inventory"].get(str(member_id), {}))
        for member_id in user_ids_in_battle
    }
    intent = {
        "seed_version": DUNGEON_EXPLORE_RNG_VERSION,
        "seeds": {
            "encounter": f"{DUNGEON_EXPLORE_RNG_VERSION}:encounter:{operation_id}",
            "battle": f"{DUNGEON_EXPLORE_RNG_VERSION}:battle:{operation_id}",
            "reward": f"{DUNGEON_EXPLORE_RNG_VERSION}:reward:{operation_id}",
        },
        "expected_status": _freeze_json(player_status),
        "team": _freeze_json(team_snapshot),
        "dungeon": _freeze_json(dungeon_snapshot),
        "battle_inputs": live_battle_inputs,
        "level_ratios": _freeze_json(exp_ratios or {}),
        "attack_buffs": _freeze_json(attack_buffs),
        "mentor_buff_message": mentor_buff_msg,
        "inventory": live_inventory,
        "members": _freeze_json(member_plans),
    }
    intent_result = dungeon_application.prepare_intent(
        operation_id=operation_id, user_id=user_id, intent=intent
    )
    if intent_result.get("phase") == "intent" and isinstance(intent_result.get("intent"), dict):
        intent = intent_result["intent"]
    if intent_result.get("status") in {"schema_missing", "unsupported"}:
        await handle_send(bot, event, "副本探索结算失败：结算 schema 尚未就绪，请稍后重试。")
        await explore_dungeon.finish()
    if intent_result.get("status") == "operation_conflict":
        await handle_send(bot, event, "该探索事件身份冲突，无法冻结结算输入。")
        await explore_dungeon.finish()

    # 并发探索可能已在首次查询后准备或完成，不能再以本次读取的队伍重算。
    await resume_existing(intent_result)
    await complete_intent(intent)
    await explore_dungeon.finish()


def _team_invite_or_no_team_view(user_id: str) -> tuple[str, str, str, str, str]:
    from ....adapters.nonebot.dungeon_queries import query_service

    content = query_service("team").invite_or_no_team(user_id).content
    return ("\n".join(content.lines), *content.buttons[0], *content.buttons[1])
