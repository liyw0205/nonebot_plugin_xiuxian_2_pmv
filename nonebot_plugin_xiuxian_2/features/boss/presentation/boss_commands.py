try:
    import ujson as json
except ImportError:
    import json
import re
from collections import deque
from datetime import datetime
from copy import deepcopy
import random
import os
import asyncio
import time as time_module
from ....compatibility.framework import Rule
from ....compatibility.framework import get_bots, get_bot, require
from ....adapters.nonebot.matchers import on_command
from ....adapters.nonebot import battle_report_delivery
from ....infrastructure.messaging.delivery import delivery_service
from ....compatibility.framework import CommandArg
from ....compatibility.framework import MatcherException, ProcessException
from ....adapters.nonebot.event_bridge import (
    Bot,
    GROUP,
    Message,
    GroupMessageEvent,
    PrivateMessageEvent,
    MessageSegment
)
from ....adapters.nonebot.cooldown import ADMIN_IDS, assign_bot, put_bot, layout_bot_dict, Cooldown
from ....infrastructure.config.game_catalog import jsondata
from ....compatibility.framework import SUPERUSER
from ....compatibility.framework import logger
from ....core.errors import ConflictError, DomainError
from ....paths import get_paths
from ....adapters.nonebot.command_guard import failure_reply, guard_command, result_failure, report_exception
from ....infrastructure.database.game_storage import (
    XiuxianDateManage,
    UserBuffDate,
    leave_harm_time,
)
from ....infrastructure.config.main import convert_rank, base_rank, XiuConfig, JsonConfig
from ..makeboss import createboss, createboss_jj, create_all_bosses
from ..bossconfig import get_boss_config
from .old_boss_info import GLOBAL_BOSS_KEY, old_boss_info
from ...combat_settlement.engine import Boss_fight
from ....infrastructure.config.item_catalog import Items
_items_instance = None
from ....core.number_format import number_to
from ....core.quantity import parse_quantity
from ....adapters.nonebot.player_checks import check_user
from ....adapters.nonebot.player_checks import check_user_type
from ....infrastructure.messaging.text_image import get_msg_pic
from ....adapters.nonebot.message_helpers import send_msg_handler
from ....infrastructure.observability.player_logs import log_message
from ....adapters.nonebot.message_helpers import handle_send
from ....adapters.nonebot.message_helpers import send_help_message
from ....adapters.nonebot.player_checks import update_last_check_info_time
from ....adapters.nonebot.player_checks import consume_player_stamina, get_player_stamina_receipt
from ...title.title_data import check_and_unlock_titles
from ..boss_limit import (
    DAILY_BATTLE_COUNT,
    DAILY_INTEGRAL_LIMIT,
    DAILY_STONE_LIMIT,
    daily_quota_line,
)
from ....compatibility.boss import WorldBossBattleSettlementService
from ..application import BossApplication
from ...base.ranking_position import personal_rank_line
from ...base.public_display_snapshot import display_snapshot_freshness
from ...base.shop_limit import shop_limit_line
from ..exp_reward import boss_exp_reward
from ..purchase_command_application import BossPurchaseCommandApplication
from ..schemas import boss_damage_note
from ..purchase_command_replies import render_boss_purchase_reply
from ..integral_application import BossIntegralApplication
from ...player_state.application import PlayerStateApplication
from ..repository import BossPurchaseSqlRepository
from ....infrastructure.ids import UUIDGenerator
from ....infrastructure.clock import SystemClock
from ....infrastructure.random_source import SystemRandom
from ....infrastructure.database import DatabaseUnitOfWork
from ..punishment_repository import WorldBossPunishmentSqlRepository
from ..world_boss_repository import (
    WorldBossDailyLimitResetSqlRepository,
    WorldBossManualSpawnSqlRepository,
    WorldBossManualSpawnResult,
    WorldBossSpawnError,
    WorldBossRefreshError,
)
from ...base.keyword_page import (
    empty_notice,
    matches_keyword,
    page_command,
    parse_page_arg,
)
from ....adapters.nonebot.events import DRIVER
from ....bootstrap.legacy import register_legacy_shutdown, register_legacy_startup
# boss定时任务
scheduler = require("nonebot_plugin_apscheduler").scheduler

conf_data = JsonConfig().read_data()
config = get_boss_config()
group_boss = {}
groups = config['open']
battle_flag = {GLOBAL_BOSS_KEY: False}
_world_boss_flights: dict[str, asyncio.Future[str | None]] = {}
_sql_message_instance = None
boss_application = BossApplication(
    get_paths().game_db,
    get_paths().player_db,
    activity_database=get_paths().game_db,
    repository=BossPurchaseSqlRepository(
        get_paths().game_db,
        get_paths().player_db,
        get_paths().game_db,
    ),
    full_refresh_config_loader=get_boss_config,
)
boss_integral_application = BossIntegralApplication(get_paths().player_db)
boss_ids = UUIDGenerator()
boss_purchase_command_application = BossPurchaseCommandApplication(
    get_paths().game_db,
    get_paths().player_db,
    get_boss_config,
    lambda: _items(),
    max_goods_num_provider=lambda: XiuConfig().max_goods_num,
)
# Player vital state is owned by the game database; the composition root may
# replace this instance during startup with the shared application.
player_state_application = PlayerStateApplication(get_paths().game_db)
runtime_clock = SystemClock()
runtime_random = SystemRandom()
_world_boss_battle_settlement_service_instance = None


async def _report_world_boss_settlement_exception(bot, event, exc):
    diagnostic = report_exception("世界BOSS讨伐", exc, event=event)
    await handle_send(
        bot,
        event,
        "本次世界BOSS讨伐暂时无法确认结果，请查询当前状态后再重试。\n" + diagnostic,
        md_type="世界BOSS",
    )


def _sql_message():
    global _sql_message_instance
    if _sql_message_instance is None:
        _sql_message_instance = XiuxianDateManage()
    return _sql_message_instance


def _initialize_player_state(user_id: str, profile=None):
    result = player_state_application.initialize_if_empty(user_id)
    if profile is not None and result.hp is not None:
        profile["hp"], profile["mp"], profile["atk"] = result.hp, result.mp, result.atk
    return result


def _legacy_initialize_player_state(user_id: str):
    """Explicit rollback-only bridge for callers outside the default command path."""
    return player_state_application.initialize_if_empty(
        user_id,
        fallback=lambda value: _sql_message().update_user_hp(value),
    )


def configure_player_state_application(application: PlayerStateApplication) -> None:
    """Bind the composition-root player-state owner used by boss commands."""
    global player_state_application
    player_state_application = application


def _items():
    """Load the shared item catalog only when a boss shop needs it."""
    global _items_instance
    if _items_instance is None:
        _items_instance = Items()
    return _items_instance


def _world_boss_battle_settlement_service():
    global _world_boss_battle_settlement_service_instance
    if _world_boss_battle_settlement_service_instance is None:
        _world_boss_battle_settlement_service_instance = WorldBossBattleSettlementService(
            get_paths().game_db,
            get_paths().player_db,
            get_paths().game_db,
        )
    return _world_boss_battle_settlement_service_instance


def _world_boss_daily_limit_reset_service():
    global _world_boss_daily_limit_reset_service_instance
    if _world_boss_daily_limit_reset_service_instance is None:
        _world_boss_daily_limit_reset_service_instance = WorldBossDailyLimitResetSqlRepository(
            get_paths().player_db, clock=runtime_clock
        )
    return _world_boss_daily_limit_reset_service_instance


_world_boss_manual_spawn_service_instance = None
_world_boss_full_refresh_service_instance = None


def _world_boss_manual_spawn_service():
    global _world_boss_manual_spawn_service_instance
    if _world_boss_manual_spawn_service_instance is None:
        _world_boss_manual_spawn_service_instance = WorldBossManualSpawnSqlRepository(
            get_paths().player_db,
            get_boss_config,
        )
    return _world_boss_manual_spawn_service_instance


def _world_boss_full_refresh_service():
    global _world_boss_full_refresh_service_instance
    if _world_boss_full_refresh_service_instance is None:
        # Keep the lazy accessor for scheduler/manual command compatibility;
        # the actual persistence boundary is owned by BossApplication.
        _world_boss_full_refresh_service_instance = boss_application
    return _world_boss_full_refresh_service_instance
_world_boss_punishment_service_instance = None


def _world_boss_punishment_service():
    global _world_boss_punishment_service_instance
    if _world_boss_punishment_service_instance is None:
        _world_boss_punishment_service_instance = WorldBossPunishmentSqlRepository(
            get_paths().player_db
        )
    return _world_boss_punishment_service_instance
_world_boss_daily_limit_reset_service_instance = None
BOSSDROPSPATH = get_paths().data / "boss掉落物"

create = on_command("世界BOSS生成", aliases={"世界boss生成", "世界Boss生成", "生成世界BOSS", "生成世界boss", "生成世界Boss"}, permission=SUPERUSER, priority=5, block=True)
generate_all = on_command("世界BOSS全部生成", aliases={"世界boss全部生成", "世界Boss全部生成", "生成全部世界BOSS", "生成全部世界boss", "生成全部世界Boss"}, permission=SUPERUSER, priority=5, block=True)
create_appoint = on_command("世界BOSS指定生成", aliases={"世界boss指定生成", "世界Boss指定生成", "指定生成世界BOSS", "指定生成世界boss", "指定生成世界Boss"}, permission=SUPERUSER, priority=5, block=True)
boss_info = on_command("世界BOSS查询", aliases={"世界boss查询", "世界Boss查询", "查询世界BOSS", "查询世界boss", "查询世界Boss"}, priority=6, block=True)
boss_info2 = on_command("世界BOSS列表", aliases={"世界boss列表", "世界Boss列表"}, priority=6, block=True)
battle = on_command("世界BOSS讨伐", aliases={"世界boss讨伐", "世界Boss讨伐", "讨伐世界BOSS", "讨伐世界boss", "讨伐世界Boss"}, priority=6, block=True)
boss_help = on_command("世界BOSS帮助", aliases={"世界boss帮助", "世界Boss帮助"}, priority=5, block=True)
boss_admin = on_command("世界BOSS管理", aliases={"世界boss管理", "世界Boss管理"}, permission=SUPERUSER, priority=5, block=True)
boss_delete = on_command("世界BOSS天罚", aliases={"世界boss天罚", "世界Boss天罚", "天罚世界BOSS", "天罚世界boss", "天罚世界Boss"}, permission=SUPERUSER, priority=7, block=True)
boss_delete_all = on_command("世界BOSS全部天罚", aliases={"世界boss全部天罚", "世界Boss全部天罚", "天罚全部世界BOSS", "天罚全部世界boss", "天罚全部世界Boss"}, permission=SUPERUSER, priority=5, block=True)
boss_integral_info = on_command("世界BOSS信息", aliases={"世界boss信息", "世界Boss信息"}, priority=10, block=True)
boss_integral_store = on_command("世界BOSS商店", aliases={"世界boss商店", "世界Boss商店", "世界boss积分商店", "世界Boss积分商店", "世界BOSS积分商店"}, priority=10, block=True)
boss_integral_use = on_command("世界BOSS兑换", aliases={"世界boss兑换", "世界Boss兑换"}, priority=6, block=True)
boss_integral_rank = on_command("世界BOSS积分排行榜", aliases={"世界boss积分排行榜", "世界BOSS排行榜", "世界boss排行榜"}, priority=6, block=True)
challenge_scarecrow = on_command("挑战稻草人", aliases={"挑战稻草人", "挑战稻草人"}, priority=6, block=True)
challenge_training_puppet = on_command("挑战训练傀儡", aliases={"挑战训练傀儡", "挑战训练傀儡"}, priority=6, block=True)

__boss_help__ = """
**世界BOSS帮助**
---
**查询**
- 查询世界BOSS
> 查看BOSS列表
- 世界BOSS列表 [页码]
> 分页查看BOSS
- 世界BOSS信息
> 查看个人战绩
- 世界BOSS积分排行榜
> 查看积分排行
- 世界BOSS商店 [关键词|页码]
> 查看可兑换物品，可按物品名筛选

**战斗**
- 讨伐世界BOSS [编号]
> 挑战指定BOSS
- 挑战稻草人
> 练习战斗（无消耗）
- 挑战训练傀儡 [境界] [名称]
> 自定义训练对手

**说明**
- 境界压制
> 高境界打低境界BOSS收益降低
- 积分兑换
> 战斗积分可换珍稀道具
- 随机掉落
> 击败BOSS可能掉落特殊物品
- 自动刷新
> 每小时自动清理部分BOSS

> 全服定时生成BOSS；重伤时无法挑战。世界积分可长期保存。
""".strip()

__boss_help__2 = f"""
**世界BOSS系统管理**
---
**生成指令**
- 世界BOSS生成 [数量]
> 生成随机境界BOSS
- 世界BOSS指定生成 [境界] [名称]
> 生成指定BOSS
- 世界BOSS全部生成
> 一键生成所有境界BOSS

**管理指令**
- 天罚世界BOSS [编号]
> 删除指定BOSS
- 天罚全部世界BOSS
> 清空所有BOSS
- 重置世界BOSS
> 重置所有玩家世界BOSS额度
""".strip()

@register_legacy_startup
async def read_boss_():
    global group_boss
    group_boss.update(old_boss_info.read_boss_info())
    logger.opt(colors=True).info(f"<green>历史boss数据读取成功</green>")


@register_legacy_startup
async def set_boss_generation():
    total_minutes = _boss_generation_minutes()
    if total_minutes == 0:
        logger.info("Boss生成时间参数配置为0，不开启自动生成BOSS定时任务")
        return
    scheduler.add_job(
        func=generate_all_bosses_task,
        trigger='interval',
        minutes=total_minutes,
        id="generate_all_bosses",
        coalesce=True,
        max_instances=1,
        misfire_grace_time=60,
    )
    logger.info(f"已配置自动生成全部世界BOSS定时任务，每{total_minutes}分钟执行一次。")


def _boss_generation_minutes():
    values = []
    settings = config.get('Boss生成时间参数')
    for key in ('hours', 'minutes'):
        value = settings.get(key) if isinstance(settings, dict) else None
        if (isinstance(value, bool) or not isinstance(value, (str, int))
                or re.fullmatch(r'[0-9]+', str(value).strip()) is None):
            raise WorldBossRefreshError('world_boss_schedule_invalid', f'Boss生成时间参数.{key}')
        try:
            values.append(int(value))
        except ValueError as exc:
            raise WorldBossRefreshError('world_boss_schedule_invalid', f'Boss生成时间参数.{key}') from exc
    return values[0] * 60 + values[1]


def _sync_world_boss_cache(bosses):
    cached = [dict(boss) for boss in bosses]
    group_boss[GLOBAL_BOSS_KEY] = cached
    old_boss_info.data[GLOBAL_BOSS_KEY] = deepcopy(cached)


def _refresh_all_world_bosses(operation_id: str, trigger: str):
    result = _world_boss_full_refresh_service().get_result(operation_id)
    if result is not None:
        current_bosses, _ = _world_boss_full_refresh_service().snapshot()
        _sync_world_boss_cache(current_bosses)
        return result

    expected_bosses, expected_revision = _world_boss_full_refresh_service().snapshot()
    bosses = create_all_bosses()
    realms = [str(boss.get("jj", "")) for boss in bosses]
    result = _world_boss_full_refresh_service().refresh(
        operation_id=operation_id,
        trigger=trigger,
        expected_revision=expected_revision,
        expected_bosses=expected_bosses,
        expected_config=_world_boss_full_refresh_service().config_snapshot(
            get_boss_config(),
            realms,
        ),
        bosses=bosses,
    )
    if result.succeeded:
        _sync_world_boss_cache(result.bosses)
    return result


def _punish_world_bosses(
    operation_id: str,
    action: str,
    boss_number: int | None = None,
):
    result = boss_application.punishment_result(operation_id)
    if result is not None:
        current_bosses, _ = boss_application.punishment_snapshot()
        _sync_world_boss_cache(current_bosses)
        return result

    expected_bosses, expected_revision = boss_application.punishment_snapshot()
    result = boss_application.punish(
        operation_id=operation_id, action=action,
        expected_revision=expected_revision, expected_bosses=expected_bosses,
        boss_number=boss_number,
    )
    if result.succeeded:
        _sync_world_boss_cache(result.bosses)
    return result


def _spawn_world_boss(
    operation_id: str,
    boss_jj: str | None = None,
    boss_name: str | None = None,
):
    request = {'realm': boss_jj or '', 'name': boss_name or ''}
    result = boss_application.spawn_result(operation_id, config_loader=get_boss_config, request=request)
    if result is not None:
        if result.succeeded:
            current_bosses, _ = boss_application.spawn_snapshot(config_loader=get_boss_config)
            _sync_world_boss_cache(current_bosses)
        return result

    boss_jj = boss_jj or createboss()
    current_config = get_boss_config()
    if boss_jj not in current_config.get('Boss灵石', {}):
        return WorldBossManualSpawnResult('invalid_target', reason='world_boss_realm_invalid', subject=str(boss_jj))
    if boss_name is not None and boss_name not in current_config.get('Boss名字', []):
        return WorldBossManualSpawnResult('invalid_target', reason='world_boss_name_invalid', subject=str(boss_name))
    bossinfo = createboss_jj(boss_jj, boss_name)
    if bossinfo is None:
        return WorldBossManualSpawnResult('invalid_target', reason='world_boss_realm_invalid', subject=str(boss_jj))
    expected_bosses, expected_revision = boss_application.spawn_snapshot(config_loader=get_boss_config)
    result = boss_application.spawn(
        operation_id=operation_id,
        expected_revision=expected_revision,
        expected_bosses=expected_bosses,
        expected_config=WorldBossManualSpawnSqlRepository.config_snapshot(get_boss_config(), boss_jj),
        boss=bossinfo,
        request=request,
        config_loader=get_boss_config,
    )
    if result.succeeded:
        _sync_world_boss_cache(result.bosses)
    return result


async def generate_all_bosses_task():
    interval_seconds = _boss_generation_minutes() * 60
    if interval_seconds == 0:
        return
    slot = int(runtime_clock.now().timestamp() // interval_seconds)
    operation_id = f"world-boss-full-refresh:scheduled:{interval_seconds}:{slot}"
    result = _refresh_all_world_bosses(operation_id, "scheduled")
    if not result.succeeded:
        raise WorldBossRefreshError(getattr(result, 'reason', '') or result.status,
                                    getattr(result, 'subject', '') or operation_id)
    if result.status == "duplicate":
        logger.info("世界BOSS定时刷新任务已处理，本次跳过重复通知。")
        return

    msg = f"天道循环，已自动生成全部 {len(result.bosses)} 个境界的世界BOSS！"
    
    # 只向已开启通知的群发送消息
    for notify_group_id in groups:
        bot = get_bot()
        await delivery_service.send_to_group(bot, notify_group_id, msg)

@register_legacy_shutdown
async def save_boss_():
    global group_boss
    old_boss_info.save_boss(group_boss)
    logger.opt(colors=True).info(f"<green>boss数据已保存</green>")

async def set_boss_limits_reset(business_date=None, *, chunk_size=500):
    from zoneinfo import ZoneInfo

    if business_date is None:
        moment = runtime_clock.now()
        if moment.tzinfo is not None:
            moment = moment.astimezone(getattr(scheduler, 'timezone', None) or ZoneInfo('Asia/Shanghai'))
        business_date = moment.date().isoformat()
    with DatabaseUnitOfWork.connection_scope():
        while True:
            result = boss_application.reset_daily_limit(
                business_date, chunk_size=chunk_size
            )
            if not result.succeeded or result.task_status != "running":
                if result.succeeded:
                    logger.opt(colors=True).info(
                        f"<green>世界BOSS额度重置完成：{result.completed}/{result.total}，"
                        f"实际变更{result.changed}人，跳过{result.skipped}人</green>"
                    )
                else:
                    logger.error("世界BOSS额度重置未完成：{} subject={}",
                                 getattr(result, 'reason', '') or result.status,
                                 getattr(result, 'subject', '') or business_date)
                return result
            await asyncio.sleep(0)

@boss_help.handle(parameterless=[Cooldown(cd_time=0)])
async def boss_help_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    msg = __boss_help__ 
    await send_help_message(bot, event, msg, k1="查询", v1="查询世界BOSS", k2="信息", v2="世界BOSS信息", k3="商店", v3="世界BOSS商店")
    await boss_help.finish()

@boss_admin.handle(parameterless=[Cooldown(cd_time=0)])
async def boss_admin_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    msg = __boss_help__2 
    await send_help_message(
        bot, event, msg,
        k1="生成", v1="世界BOSS生成",
        k2="全部生成", v2="世界BOSS全部生成",
        k3="列表", v3="世界BOSS列表"
    )
    await boss_admin.finish()
    
@boss_delete.handle(parameterless=[Cooldown(cd_time=0)])
async def boss_delete_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    """天罚世界boss"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    msg = args.extract_plain_text().strip()
    boss_num = re.findall(r"\d+", msg)  # boss编号    

    if boss_num:
        boss_num = int(boss_num[0])
    else:
        msg = f"请输入正确的世界Boss编号!"
        await handle_send(bot, event, msg)
        await boss_delete.finish()
    event_id = str(
        getattr(event, "message_id", "")
        or getattr(event, "id", "")
        or time_module.time_ns()
    )
    result = _punish_world_bosses(
        f"world-boss-punishment:single:{event_id}",
        "single",
        boss_num,
    )
    if result.succeeded:
        msg = "该世界Boss被突然从天而降的神雷劈中,烟消云散了"
    elif result.status == "empty":
        msg = "尚未生成世界Boss,请等待世界boss刷新!"
    elif result.status == "invalid_target":
        msg = "请输入正确的世界Boss编号!"
    else:
        msg = f"天罚未执行（{result.status}）：请重新【世界Boss】查看列表。"
    await handle_send(bot, event, msg)
    await boss_delete.finish()


@boss_delete_all.handle(parameterless=[Cooldown(cd_time=0)])
async def boss_delete_all_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    """天罚全部世界boss"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    event_id = str(
        getattr(event, "message_id", "")
        or getattr(event, "id", "")
        or time_module.time_ns()
    )
    result = _punish_world_bosses(
        f"world-boss-punishment:all:{event_id}",
        "all",
    )
    if result.succeeded:
        msg = "所有的世界Boss都烟消云散了~~"
    elif result.status == "empty":
        msg = "尚未生成世界Boss,请等待世界boss刷新!"
    else:
        msg = f"天罚未执行（{result.status}）：请重新【世界Boss】查看列表。"
    await handle_send(bot, event, msg)
    await boss_delete_all.finish()

def _with_report_id(msg, report_id):
    if report_id:
        msg += f"\n📜 战报编号：{report_id}（发送「战报 回放 {report_id}」查看）"
    return msg


async def _send_world_boss_receipt(bot, event, user_id, operation_id, settlement):
    msg = (
        "该讨伐请求已经处理，无需重复提交。\n"
        f"当前体力：{settlement.stamina}，今日讨伐：{settlement.battle_count}次"
    )
    if settlement.activity_lines:
        msg += "\n" + "\n".join(settlement.activity_lines)
    # 旧版本保存战报时曾在结算操作号前额外拼接 world-boss:。
    for key in (operation_id, f"world-boss:{operation_id}"):
        rid = battle_report_delivery.lookup_report_id(
            operation_id=key, owner_id=str(user_id), gameplay="world_boss",
        )
        if rid:
            msg = _with_report_id(msg, rid)
            break
    await handle_send(bot, event, msg, md_type="世界BOSS", k1="列表", v1="世界BOSS列表", k2="信息", v2="世界BOSS信息", k3="状态", v3="我的状态")


async def _replay_world_boss(bot, event, user_id, operation_id):
    try:
        previous = boss_application.settlement_result_compat(operation_id=operation_id, user_id=str(user_id))
    except (MatcherException, ProcessException):
        raise
    except Exception as exc:
        await _report_world_boss_settlement_exception(bot, event, exc)
        return True
    if previous is None:
        return False
    settled_bosses, _ = boss_application.full_refresh_snapshot()
    _sync_world_boss_cache(settled_bosses)
    await _send_world_boss_receipt(bot, event, user_id, operation_id, previous)
    return True


@battle.handle(parameterless=[Cooldown(allow_same_message=True)])
async def battle_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    """讨伐世界boss"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)

    global group_boss
    group_boss = old_boss_info.read_boss_info()

    isUser, user_info, msg = check_user(event)
    if not isUser:
        await handle_send(bot, event, msg, md_type="我要修仙")
        await battle.finish()

    user_id = user_info['user_id']

    event_id = str(getattr(event, "message_id", "") or "").strip() or str(getattr(event, "id", "") or "").strip()
    operation_key = event_id or boss_ids.new_id()
    operation_id = f"world-boss-battle:{operation_key}:{user_id}"
    pending = _world_boss_flights.get(operation_id)
    if pending is not None:
        notice = await asyncio.shield(pending)
        if not await _replay_world_boss(bot, event, user_id, operation_id):
            await handle_send(bot, event, notice or '暂未查到本次讨伐记录，请先核对当前状态。', md_type='世界BOSS')
        return await battle.finish()
    # 先查 operation：同事件重放必须在限购/重伤/境界前置拦截之前回放。
    if await _replay_world_boss(bot, event, user_id, operation_id):
        return await battle.finish()

    # 检查每日讨伐次数限制
    daily_limits = boss_application.daily_limit_snapshot(user_id)
    integral_snapshot = boss_integral_application.get_integral(user_id)
    if integral_snapshot.status == "schema_missing":
        await handle_send(bot, event, "世界积分数据未就绪，请稍后重试。")
        await battle.finish()
    today_battle_count = daily_limits.battle_count
    battle_count = DAILY_BATTLE_COUNT
    if today_battle_count >= battle_count:
        msg = f"今日讨伐次数已达上限（{battle_count}次），请明日再来！"
        await handle_send(bot, event, msg)
        await battle.finish()

    is_type, msg = check_user_type(user_id, 0)
    if not is_type:
        await handle_send(
            bot,
            event,
            msg,
            md_type="0",
            k2="修仙帮助",
            v2="修仙帮助",
            k3="世界BOSS帮助",
            v3="世界BOSS帮助"
        )
        await battle.finish()

    msg = args.extract_plain_text().strip()
    boss_num = _world_boss_number(msg)

    if boss_num <= 0:
        msg = "请输入正确的世界Boss编号!"
        await handle_send(
            bot,
            event,
            msg,
            md_type="世界BOSS",
            k1="再次",
            v1="讨伐世界BOSS",
            k2="查询",
            v2="查询世界BOSS",
            k3="状态",
            v3="我的状态"
        )
        await battle.finish()

    try:
        bosss = group_boss.get(GLOBAL_BOSS_KEY, [])
    except Exception:
        msg = "尚未生成世界Boss,请等待世界boss刷新!"
        await handle_send(bot, event, msg)
        await battle.finish()

    if not bosss:
        msg = "尚未生成世界Boss,请等待世界boss刷新!"
        await handle_send(bot, event, msg)
        await battle.finish()

    index = len(group_boss[GLOBAL_BOSS_KEY])
    if not (0 < boss_num <= index):
        msg = "请输入正确的世界Boss编号!"
        await handle_send(
            bot,
            event,
            msg,
            md_type="世界BOSS",
            k1="再次",
            v1="讨伐世界BOSS",
            k2="查询",
            v2="查询世界BOSS",
            k3="状态",
            v3="我的状态"
        )
        await battle.finish()

    if user_info['hp'] is None or user_info['hp'] == 0:
        state = _initialize_player_state(user_id, user_info)
        if state.status in {"schema_missing", "user_missing"} or state.hp is None:
            await handle_send(bot, event, "玩家状态数据未就绪，请稍后重试。")
            await battle.finish()
        user_info = _sql_message().get_user_info_with_id(user_id)

    if user_info['hp'] <= user_info['exp'] / 10:
        time = leave_harm_time(user_id)
        msg = (
            f"重伤未愈，动弹不得！距离脱离危险还需要{time}分钟！\n"
            f"请道友进行闭关，或者使用药品恢复气血，不要干等，没有自动回血！！！"
        )
        await handle_send(
            bot,
            event,
            msg,
            md_type="世界BOSS",
            k1="闭关",
            v1="闭关",
            k2="丹药",
            v2="丹药背包",
            k3="状态",
            v3="我的状态"
        )
        await battle.finish()

    user1_sub_buff_data = UserBuffDate(user_info['user_id']).get_user_sub_buff_data()
    exp_buff = user1_sub_buff_data['exp'] if user1_sub_buff_data is not None else 0

    bossinfo = group_boss[GLOBAL_BOSS_KEY][boss_num - 1]

    if bossinfo['jj'] == '零':
        boss_rank = convert_rank(bossinfo['jj'])[0]
    else:
        boss_rank = convert_rank(bossinfo['jj'] + '中期')[0]

    user_rank = convert_rank(user_info['level'])[0]
    rank_name_list = convert_rank(user_info["level"])[1]

    if boss_rank - user_rank >= 5:
        msg = f"道友已是{user_info['level']}之人，妄图抢小辈的Boss，可耻！"
        await handle_send(
            bot,
            event,
            msg,
            md_type="世界BOSS",
            k1="讨伐",
            v1="讨伐世界BOSS",
            k2="查询",
            v2="查询世界BOSS",
            k3="列表",
            v3="世界BOSS列表"
        )
        await battle.finish()

    if user_rank - boss_rank >= 7:
        required_rank_name = rank_name_list[len(rank_name_list) - (boss_rank + 4)]
        msg = (
            f"道友，您的实力尚需提升至{required_rank_name}，"
            f"目前仅为{user_info['level']}，不宜过早挑战Boss，还请三思。"
        )
        await handle_send(
            bot,
            event,
            msg,
            md_type="世界BOSS",
            k1="讨伐",
            v1="讨伐世界BOSS",
            k2="查询",
            v2="查询世界BOSS",
            k3="列表",
            v3="世界BOSS列表"
        )
        await battle.finish()

    stamina_cost = int(config['讨伐世界Boss体力消耗'])
    if int(user_info['user_stamina']) < stamina_cost:
        await handle_send(bot, event, "你没有足够的体力，请等待体力恢复后再试！")
        await battle.finish()

    checked_at = boss_application.battle_checked_at_snapshot(user_id)

    boss_all_hp = int(bossinfo['总血量'])
    boss_old_hp = int(bossinfo['气血'])
    boss_max_stone = int(bossinfo.get('max_stone', bossinfo.get('stone', 0)))
    expected_bosses = deepcopy(group_boss[GLOBAL_BOSS_KEY])

    # =========================
    # 执行战斗
    # =========================
    # 同消息等待首笔，其他挑战独立计入标记。计算返回后直到结算提交前没有异步切换。
    notice = None
    _world_boss_flights[operation_id] = asyncio.get_running_loop().create_future()
    battle_flag[GLOBAL_BOSS_KEY] = True
    try:
        result, victor, bossinfo_new, status_list = await Boss_fight(
            user_id, deepcopy(bossinfo), type_in=1, bot_id=bot.self_id, return_status=True,
        )
    except DomainError as exc:
        if exc.code != 'battle_busy':
            raise
        notice = failure_reply('世界BOSS讨伐', exc)
    except asyncio.CancelledError:
        raise
    finally:
        _world_boss_flights.pop(operation_id).set_result(notice)
        battle_flag[GLOBAL_BOSS_KEY] = bool(_world_boss_flights)
    if notice:
        if not await _replay_world_boss(bot, event, user_id, operation_id):
            await handle_send(bot, event, notice, md_type='世界BOSS')
        return await battle.finish()

    # =========================
    # 使用战斗系统返回的 total_dmg 作为真实伤害
    # 不再通过 boss_old_hp - bossinfo_new['气血'] 反推
    # =========================
    total_damage = 0
    for item in status_list:
        for _, stats in item.items():
            if stats.get("team_id") == 0 and str(stats.get("user_id")) == str(user_id):
                total_damage += max(0, int(stats.get("total_dmg", 0)))

    # 单次最多削减世界BOSS最大血量20%
    max_single_damage = int(boss_all_hp * 0.2)
    actual_damage = min(total_damage, max_single_damage, boss_old_hp)

    # 更新世界BOSS真实剩余血量
    boss_now_hp = max(boss_old_hp - actual_damage, 0)
    bossinfo_new['气血'] = boss_now_hp

    # 被上限截断时说明真实原因（单次 20% 上限 / 剩余血量见底），不改变伤害或奖励
    damage_note = boss_damage_note(
        total_damage, actual_damage, max_single_damage, boss_old_hp
    )
    damage_note_line = f"{damage_note}\n" if damage_note else ""

    # 奖励按实际扣除血量计算
    damage_ratio = actual_damage / boss_all_hp if boss_all_hp > 0 else 0

    today_integral = daily_limits.integral
    today_stone = daily_limits.stone
    total_integral = integral_snapshot.integral

    integral_limit = DAILY_INTEGRAL_LIMIT
    stone_limit = DAILY_STONE_LIMIT

    boss_integral = 0
    get_stone = 0
    more_msg = ""

    # =========================
    # 境界压制衰减
    # =========================
    rank_penalty = 1.0

    if user_rank < boss_rank:
        rank_diff = boss_rank - user_rank
        if rank_diff == 1:
            rank_penalty = 0.95
        elif rank_diff == 2:
            rank_penalty = 0.9
        elif rank_diff == 3:
            rank_penalty = 0.8
        elif rank_diff == 4:
            rank_penalty = 0.7
        else:
            rank_penalty = 0.5

    # =========================
    # 积分奖励
    # =========================
    if today_integral >= integral_limit:
        boss_integral = 0
        integral_msg = "今日积分已达上限，无法获得更多积分！"
    else:
        boss_integral = max(int(damage_ratio * 3000), 1)
        boss_integral = int(boss_integral * rank_penalty)

        if rank_penalty == 1.0 and user_rank > boss_rank:
            rank_bonus = max(user_rank - boss_rank, 0)
            bonus_rate = 1 + (0.3 * rank_bonus)
            boss_integral = int(boss_integral * bonus_rate)
            points_bonus = int(30 * rank_bonus)
            if points_bonus > 0:
                more_msg = f"道友低boss境界{rank_bonus}层，获得{points_bonus}%积分加成！"

        integral_buff = user1_sub_buff_data['integral'] if user1_sub_buff_data is not None else 0
        boss_integral = int(boss_integral * (1 + integral_buff))

        boss_integral = min(boss_integral, integral_limit - today_integral)
        if boss_integral <= 0:
            boss_integral = 1

        integral_msg = f"获得世界积分：{boss_integral}点"

    # =========================
    # 灵石奖励
    # =========================
    if today_stone >= stone_limit:
        get_stone = 0
        stone_msg = "今日灵石已达上限，无法获得更多灵石！"
    else:
        get_stone = int(boss_max_stone * damage_ratio)
        get_stone = int(get_stone * rank_penalty)

        stone_buff = user1_sub_buff_data['stone'] if user1_sub_buff_data is not None else 0
        get_stone = int(get_stone * (1 + stone_buff))

        get_stone = min(get_stone, stone_limit - today_stone)
        if get_stone <= 0:
            get_stone = 1

        stone_msg = f"获得灵石{number_to(get_stone)}枚"

    # =========================
    # 修为奖励
    # =========================
    exp_msg = ""
    now_exp = boss_exp_reward(
        user_exp=user_info['exp'],
        exp_buff=exp_buff,
        level=user_info['level'],
        root=user_info['root'],
        victor=victor,
    )
    if now_exp > 0:
        exp_msg = f"，获得修为{number_to(now_exp)}点！"

    # =========================
    # 掉落
    # =========================
    drops_id, drops_info = boss_drops(user_rank, boss_rank, bossinfo, user_info)
    reward_drop = bool(drops_id and drops_info and boss_rank < convert_rank('遁一境中期')[0]
                       and (boss_now_hp <= 0 or runtime_random.randint(1, 100) > 50))

    settled_bosses = deepcopy(expected_bosses)
    if boss_now_hp <= 0:
        new_boss = createboss_jj(bossinfo['jj'])
        if new_boss:
            settled_bosses[boss_num - 1] = new_boss
        else:
            settled_bosses.pop(boss_num - 1)
    else:
        settled_bosses[boss_num - 1] = deepcopy(bossinfo_new)

    final_hp = int(user_info.get("hp", 1) or 1)
    final_mp = int(user_info.get("mp", 1) or 1)
    for status in status_list:
        for stats in status.values():
            if stats.get("team_id") != 0 or str(stats.get("user_id")) != str(user_id):
                continue
            hp_multiplier = float(stats.get("hp_multiplier", 1) or 1)
            mp_multiplier = float(stats.get("mp_multiplier", 1) or 1)
            final_hp = max(1, int(float(stats.get("hp", final_hp)) / hp_multiplier))
            final_mp = max(1, int(float(stats.get("mp", final_mp)) / mp_multiplier))

    activity_bosses = []
    try:
        from ...activity.activity_boss import _active_boss_activities, _runtime_gate

        allowed, _, multiplier = _runtime_gate("boss")
        if allowed:
            for activity in _active_boss_activities():
                if activity.get("mode", "cooperative") not in {"cooperative", "both"}:
                    continue
                activity = deepcopy(activity)
                activity["multiplier"] = multiplier
                activity_bosses.append(activity)
    except (MatcherException, ProcessException):
        raise
    except Exception as e:
        log_message(user_id, f"[活动首领] 读取世界BOSS联动配置失败：{e}")

    # Rewards and combat state share the composite settlement boundary.
    now = runtime_clock.now()
    try:
        settlement = boss_application.settle_compat(
            operation_id=operation_id,
            user_id=user_id,
            expected_bosses=expected_bosses,
            settled_bosses=settled_bosses,
            boss_index=boss_num - 1,
            expected_stamina=user_info['user_stamina'],
            stamina_cost=stamina_cost,
            expected_hp=user_info['hp'],
            expected_mp=user_info['mp'],
            final_hp=final_hp,
            final_mp=final_mp,
            expected_exp=user_info['exp'],
            exp_reward=now_exp,
            expected_stone=user_info['stone'],
            stone_reward=get_stone,
            expected_daily_stone=today_stone,
            expected_daily_integral=today_integral,
            expected_total_integral=total_integral,
            integral_reward=boss_integral,
            expected_battle_count=today_battle_count,
            battle_limit=battle_count,
            expected_checked_at="" if checked_at is None else str(checked_at),
            checked_at=str(now),
            item={
                "id": drops_info['id'], "name": drops_info['name'], "type": drops_info['type'],
                "quantity": 1, "bind": drops_info['type'] in ["特殊道具", "神物"],
            } if reward_drop else None,
            max_goods_num=XiuConfig().max_goods_num,
            actual_damage=actual_damage,
            killed=boss_now_hp <= 0,
            daily_period=now.strftime("%Y-%m-%d"),
            weekly_period=f"{now.isocalendar().year}-W{now.isocalendar().week:02d}",
            activity_bosses=activity_bosses,
        )
    except (MatcherException, ProcessException):
        raise
    except Exception as exc:
        await _report_world_boss_settlement_exception(bot, event, exc)
        await battle.finish()
    if settlement.status == "stamina_insufficient":
        await handle_send(bot, event, "你没有足够的体力，请等待体力恢复后再试！")
        await battle.finish()
    if settlement.status == "limit_reached":
        await handle_send(bot, event, f"今日讨伐次数已达上限（{battle_count}次），请明日再来！")
        await battle.finish()
    if settlement.status == "inventory_full":
        await handle_send(bot, event, "世界BOSS掉落物背包已满，请整理后重新讨伐！")
        await battle.finish()
    if settlement.status == "state_changed":
        await handle_send(bot, event, result_failure("世界BOSS讨伐", settlement))
        await battle.finish()
    if settlement.status == "user_missing":
        await handle_send(bot, event, "未找到道友数据，本次世界BOSS奖励未发放。")
        await battle.finish()
    if settlement.status == "duplicate":
        await _send_world_boss_receipt(bot, event, user_id, operation_id, settlement)
        return await battle.finish()
    if not settlement.succeeded:
        await handle_send(bot, event, result_failure("世界BOSS讨伐", settlement))
        await battle.finish()
    group_boss[GLOBAL_BOSS_KEY] = settled_bosses

    # =========================
    # 判断BOSS是否真正死亡
    # 这里按实际扣除后的世界BOSS血量判断，不再单纯看 victor
    # =========================
    if boss_now_hp <= 0:
        outcome = "击败世界BOSS"
        msg = (
            f"恭喜道友击败{bossinfo['name']}！\n"
            f"本次战斗造成伤害：{number_to(total_damage)}\n"
            f"实际削减世界BOSS血量：{number_to(actual_damage)}\n"
            f"{damage_note_line}"
            f"{stone_msg}，{more_msg}{integral_msg}{exp_msg}"
        )

        if reward_drop:
            drops_msg = f"boss的尸体上好像有什么东西，凑近一看居然是{drops_info['name']}！"
            msg += f"\n{drops_msg}"


    else:
        if victor == "群友赢了":
            outcome = "战胜化身"
            msg = (
                f"道友战胜了{bossinfo['name']}的化身，但世界BOSS气机未绝！\n"
                f"本次战斗造成伤害：{number_to(total_damage)}\n"
                f"受天道限制，实际削减世界BOSS血量：{number_to(actual_damage)}\n"
                f"{damage_note_line}"
                f"Boss剩余血量：{number_to(boss_now_hp)} / {number_to(boss_all_hp)}\n"
                f"{stone_msg}，{more_msg}{integral_msg}{exp_msg}"
            )
        else:
            outcome = "败北"
            msg = (
                f"道友不敌{bossinfo['name']}，重伤逃遁。\n"
                f"本次战斗造成伤害：{number_to(total_damage)}\n"
                f"实际削减世界BOSS血量：{number_to(actual_damage)}\n"
                f"{damage_note_line}"
                f"Boss剩余血量：{number_to(boss_now_hp)} / {number_to(boss_all_hp)}\n"
                f"临逃前{stone_msg}，{more_msg}{integral_msg}"
            )

        if reward_drop:
            drops_msg = f"路上好像有什么东西，凑近一看居然是{drops_info['name']}！"
            msg += f"\n{drops_msg}"


    if user_info['root'] == "凡人" and boss_integral < 0:
        msg += "\n如果出现负积分，说明你境界太高了，玩凡人就不要那么高境界了！！！"

    msg += "\n" + daily_quota_line(settlement.battle_count)
    if settlement.activity_lines:
        msg += "\n" + "\n".join(settlement.activity_lines)
    rid = battle_report_delivery.persist_only(
        result, operation_id=operation_id, owner_id=str(user_id), gameplay="world_boss",
        title=f"世界BOSS·{bossinfo.get('name', '')}", outcome_label=outcome,
    )
    msg = _with_report_id(msg, rid)
    try:
        check_and_unlock_titles(user_id)
    except (MatcherException, ProcessException):
        raise
    except Exception as e:
        log_message(user_id, f"[成就称号] 自动检查失败：{e}")


    if drops_id and drops_info:
        await handle_send(
            bot,
            event,
            msg,
            md_type="世界BOSS",
            k1="再次",
            v1=f"讨伐世界BOSS{boss_num}",
            k2="查询",
            v2=f"查询世界BOSS{boss_num}",
            k3="物品",
            v3=f"查看效果 {drops_info['name']}"
        )
    else:
        await handle_send(
            bot,
            event,
            msg,
            md_type="世界BOSS",
            k1="再次",
            v1=f"讨伐世界BOSS{boss_num}",
            k2="查询",
            v2=f"查询世界BOSS{boss_num}",
            k3="状态",
            v3="我的状态"
        )

    log_message(user_id, msg)
    if result and not await battle_report_delivery.safe_bounded_send(send_msg_handler, bot, event, result, max_messages=2):
        log_message(user_id, "对战消息发送错误，可能被风控！")

    await battle.finish()


@challenge_scarecrow.handle(parameterless=[Cooldown(cd_time=30, allow_same_message=True)])
@guard_command("挑战稻草人", known_rejections=('stamina_receipt_invalid',))
async def challenge_scarecrow_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    """挑战稻草人"""
    await _challenge_training(bot, event, "稻草人", "boss-scarecrow")
    await challenge_scarecrow.finish()


@challenge_training_puppet.handle(parameterless=[Cooldown(cd_time=30, allow_same_message=True)])
@guard_command("挑战训练傀儡", known_rejections=('stamina_receipt_invalid',))
async def challenge_training_puppet_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    """挑战训练傀儡"""
    await _challenge_training(bot, event, "训练傀儡", "boss-training-puppet", args)
    await challenge_training_puppet.finish()


_training_inflight = {}
# 管理员没有体力回执。仅保留近期操作号，战报暂不可读时也不重复计算。
_recent_free_training = deque(maxlen=256)


def _training_charge_reply(charge, user_id, operation_id):
    if charge['status'] == 'duplicate':
        return '本次挑战已有体力消耗记录，暂无可回放的战报。'
    return result_failure('体力消耗', charge, subjects={str(user_id): '本人', operation_id: '体力消耗记录'},
                          messages={'stamina_insufficient': '你没有足够的体力，请等待体力恢复后再试！'})


async def _challenge_training(bot, event, title, prefix, args=None):
    bot, _ = await assign_bot(bot=bot, event=event)
    is_user, user_info, msg = check_user(event)
    if not is_user:
        await handle_send(bot, event, msg, md_type="我要修仙")
        return

    user_id = user_info['user_id']
    event_id = str(getattr(event, "message_id", "") or "").strip() or str(getattr(event, "id", "") or "").strip()
    operation_id = f"{prefix}:{user_id}:{event_id or boss_ids.new_id()}"
    key = dict(operation_id=operation_id, owner_id=str(user_id), gameplay="world_boss")
    buttons = dict(md_type="世界BOSS", k1="再次", v1=f"挑战{title}", k2="丹药", v2="丹药背包", k3="状态", v3="我的状态")
    # 同一事件并发到达时，等首个请求完成保存，再查同一份战报（含免扣体力的管理员）。
    pending = _training_inflight.get(operation_id)
    if pending is not None:
        rejection = await asyncio.shield(pending)
        if rejection:
            await handle_send(bot, event, rejection, **buttons)
            return
    rid = battle_report_delivery.lookup_report_id(**key)
    if rid or pending is not None or operation_id in _recent_free_training:
        msg = f"该{title}挑战请求已经处理，无需重复提交。" if rid else "相同挑战请求暂无可回放的战报。"
        await handle_send(bot, event, _with_report_id(msg, rid), **buttons)
        return

    free = str(event.get_user_id()) in ADMIN_IDS
    if not free:
        prior = get_player_stamina_receipt(user_id, 1, operation_id=operation_id)
        if prior is not None:
            await handle_send(bot, event, _training_charge_reply(prior, user_id, operation_id), **buttons)
            return

    if user_info['hp'] is None or user_info['hp'] == 0:
        state = _initialize_player_state(user_id, user_info)
        if state.status in {"schema_missing", "user_missing"} or state.hp is None:
            await handle_send(bot, event, "玩家状态数据未就绪，请稍后重试。")
            return
    if user_info['hp'] <= user_info['exp'] / 10:
        time = leave_harm_time(user_id)
        msg = f"重伤未愈，动弹不得！距离脱离危险还需要{time}分钟！\n"
        msg += f"请道友进行闭关，或者使用药品恢复气血，不要干等，没有自动回血！！！"
        await handle_send(bot, event, msg, md_type="世界BOSS", k1="闭关", v1="闭关", k2="丹药", v2="丹药背包", k3="状态", v3="我的状态")
        return

    if not free and int(user_info['user_stamina'] or 0) < 1:
        await handle_send(bot, event, '你没有足够的体力，请等待体力恢复后再试！', **buttons)
        return
    target = _training_target(user_info, args)
    initial_hp = target['气血']
    _training_inflight[operation_id] = asyncio.get_running_loop().create_future()
    rejection = None
    try:
        nodes, victor, final = await Boss_fight(user_id, target, type_in=1, bot_id=bot.self_id)
    except DomainError as exc:
        if exc.code != 'battle_busy':
            raise
        rejection = failure_reply(f'挑战{title}', exc)
    except asyncio.CancelledError:
        rejection = '本次挑战已取消，请稍后重试。'
        raise
    else:
        damage = number_to(initial_hp - final['气血'])
        won = victor == "群友赢了"
        # type_in=1 不写血蓝。计算完成后同步扣费、存战报，拒绝时丢弃计算结果。
        if free:
            _recent_free_training.append(operation_id)
        else:
            charge = consume_player_stamina(user_id, 1, operation_id=operation_id)
            if charge['status'] != 'applied':
                rejection = _training_charge_reply(charge, user_id, operation_id)
        if not rejection:
            update_last_check_info_time(user_id)
            rid = battle_report_delivery.persist_only(
                nodes, **key, title=f"挑战{title}", outcome_label="胜利" if won else "败北",
            )
    finally:
        _training_inflight.pop(operation_id).set_result(rejection)

    if rejection:
        await handle_send(bot, event, rejection, **buttons)
        return
    if won:
        msg = f"奇迹！道友击败了{title}，共造成 {damage} 伤害！不过它又站起来了，继续等待挑战者！"
    else:
        msg = f"道友挑战{title}，奋力攻击后共造成 {damage} 伤害，{title}岿然不动，继续等待挑战者！"
    await handle_send(bot, event, _with_report_id(msg, rid), **buttons)
    await battle_report_delivery.safe_bounded_send(send_msg_handler, bot, event, nodes, max_messages=2)


def _training_target(user_info, args):
    if args is None:
        hp = int(jsondata.level_data()["至高"]["power"]) * 10000
        return {
            "气血": hp, "总血量": hp, "真元": 100, "攻击": 0,
            "name": "稻草人", "jj": "感气境", "is_scarecrow": True,
        }

    arg_list = args.extract_plain_text().split()
    boss_name = "散发着威压的尸体"
    if len(arg_list) == 0:
        # 根据玩家的大境界确定训练傀儡的境界
        player_jj = (user_info['level'])
        scarecrow_jj = player_jj[:3]
        if player_jj == "江湖好手":
            scarecrow_jj = "感气境"
    if len(arg_list) >= 1:
        scarecrow_jj = arg_list[0]  # 用户指定的境界
        if len(arg_list) == 2:
            boss_name = arg_list[1]

    player = _sql_message().get_player_data(user_info['user_id'])
    bossinfo = createboss_jj(scarecrow_jj, boss_name)
    if bossinfo is None:
        boss_name = "散发着威压的尸体"
        scarecrow_jj = "祭道境"
        bossinfo = createboss_jj(scarecrow_jj, boss_name)

    # 计算训练傀儡的属性
    scarecrow_atk = (player['攻击'] // 2)
    scarecrow_mp = (player['真元'] // 2)
    scarecrow_hp = (player['气血'] * 100)

    # 定义训练傀儡属性
    return {
        "气血": scarecrow_hp,
        "总血量": scarecrow_hp,
        "真元": scarecrow_mp,
        "攻击": scarecrow_atk,
        "name": boss_name,
        "jj": scarecrow_jj
    }


def _world_boss_number(text, default=0):
    value = text.strip()
    if not value:
        return default
    if re.fullmatch(r'\d+', value) is None:
        return -1
    try:
        return int(value)
    except ValueError:
        return -1


@boss_info.handle(parameterless=[Cooldown(cd_time=0)])
async def boss_info_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    """查询世界boss"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    global group_boss 
    group_boss = old_boss_info.read_boss_info()    
    bosss = None
    try:
        bosss = group_boss.get(GLOBAL_BOSS_KEY, [])
    except Exception:
        msg = f"尚未生成世界Boss,请等待世界boss刷新!"
        await handle_send(bot, event, msg)
        await boss_info.finish()

    msg = args.extract_plain_text().strip()
    boss_num = _world_boss_number(msg)

    if not bosss:
        msg = f"尚未生成世界Boss,请等待世界boss刷新!"
        await handle_send(bot, event, msg)
        await boss_info.finish()

    Flag = False  # True查对应Boss
    if msg:
        index = len(group_boss[GLOBAL_BOSS_KEY])
        if not (0 < boss_num <= index):
            msg = f"请输入正确的世界Boss编号!"
            await handle_send(bot, event, msg, md_type="世界BOSS", k1="查询", v1="查询世界BOSS", k2="列表", v2="世界BOSS列表", k3="状态", v3="我的状态")
            await boss_info.finish()

        Flag = True

    bossmsgs = ""
    if Flag:  # 查单个Boss信息
        boss = group_boss[GLOBAL_BOSS_KEY][boss_num - 1]
        bossmsgs = f'''
世界Boss:{boss['name']}
境界：{boss['jj']}
总血量：{number_to(boss['总血量'])}
剩余血量：{number_to(boss['气血'])}
攻击：{number_to(boss['攻击'])}
携带灵石：{number_to(boss['stone'])}
        '''
        msg = bossmsgs
        if int(boss["气血"] / boss["总血量"]) < 0.5:
            boss_name = boss["name"] + "_c"
        else:
            boss_name = boss["name"]
        pic = await get_msg_pic(f"@{event.sender.nickname}\n" + msg, boss_name=boss_name)
        await delivery_service.reply(bot, event, MessageSegment.image(bot, pic))
        await boss_info.finish()
    else:
        i = 1
        for boss in bosss:
            bossmsgs += f"编号{i}、{boss['jj']}Boss:{boss['name']} \n"
            i += 1
        msg = bossmsgs
        await handle_send(bot, event, msg, md_type="世界BOSS", k1="讨伐", v1="讨伐世界BOSS", k2="查询", v2="查询世界BOSS", k3="状态", v3="我的状态")
        await boss_info.finish()
        
        
@boss_info2.handle(parameterless=[Cooldown(cd_time=0)])
async def boss_info2_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    """查询世界boss"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    global group_boss 
    group_boss = old_boss_info.read_boss_info()    
    bosss = None
    try:
        bosss = group_boss.get(GLOBAL_BOSS_KEY, [])
    except Exception:
        msg = f"尚未生成世界Boss,请等待世界boss刷新!"
        await handle_send(bot, event, msg)
        await boss_info2.finish()

    arg_list = args.extract_plain_text().strip()

    if not bosss:
        msg = f"尚未生成世界Boss,请等待世界boss刷新!"
        await handle_send(bot, event, msg)
        await boss_info2.finish()

    per_page = 5
    total_items = len(bosss)  # 总BOSS数量
    total_pages = (total_items + per_page - 1) // per_page
    
    current_page = _world_boss_number(arg_list, default=1)
    if current_page < 1 or current_page > total_pages:
        msg = f"页码错误，有效范围为1~{total_pages}页！"
        await handle_send(bot, event, msg, md_type="世界BOSS", k1="列表", v1="世界BOSS列表1", k2="讨伐", v2="讨伐世界BOSS", k3="状态", v3="我的状态")
        await boss_info2.finish()
    start_index = (current_page - 1) * per_page
    end_index = start_index + per_page
    paged_bosses = bosss[start_index:end_index]
    title = f"世界BOSS列表（第{current_page}/{total_pages}页）"
    footer = f"提示：发送 世界BOSS列表+页码 查看其他页（共{total_pages}页）"
    paged_msgs = []
    for i, boss in enumerate(paged_bosses, start=start_index + 1):
        paged_msgs.append(f"编号{i} \nBoss:{boss['name']} \n境界：{boss['jj']} \n总血量：{number_to(boss['总血量'])} \n剩余血量：{number_to(boss['气血'])} \n攻击：{number_to(boss['攻击'])} \n携带灵石：{number_to(boss['stone'])}")
    paged_msgs.append(footer)
    await send_msg_handler(bot, event, f'世界BOSS列表 - 第{current_page}页', bot.self_id, paged_msgs, title=title)
    await boss_info2.finish()

@generate_all.handle(parameterless=[Cooldown(cd_time=0)])
async def generate_all_bosses(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    if args.extract_plain_text().strip():
        await delivery_service.reply(bot, event, "世界BOSS全部生成无需参数，请直接发送指令。")
        return
    event_id = str(
        getattr(event, "message_id", "")
        or getattr(event, "id", "")
        or time_module.time_ns()
    )
    operation_id = f"world-boss-full-refresh:manual:{event_id}"
    try:
        result = _refresh_all_world_bosses(operation_id, "manual")
    except (MatcherException, ProcessException):
        raise
    except WorldBossRefreshError as exc:
        msg = _world_boss_refresh_failure(exc.code, exc.details['subject'])
    except Exception as exc:
        msg = report_exception("世界BOSS全部生成", exc, event=event)
    else:
        if result.succeeded:
            msg = f"已生成全部 {len(result.bosses)} 个境界的 BOSS！"
        else:
            msg = _world_boss_refresh_failure(getattr(result, 'reason', '') or result.status,
                                              getattr(result, 'subject', '') or operation_id)
    await delivery_service.reply(bot, event, msg)


def _world_boss_refresh_failure(reason, subject):
    messages = {
        'schema_missing': '世界BOSS功能暂不可用，请联系管理员处理。',
        'operation_conflict': '这条指令已用于其他刷新操作，请重新发送指令。',
        'config_changed': '生成配置已变化，请重新执行全部生成。',
        'session_changed': '世界BOSS场次已变化，请重试。',
        'world_boss_generated_invalid': '生成的BOSS不符合配置，请联系管理员核对。',
        'world_boss_state_invalid': '世界BOSS记录无法核对，请联系管理员核对。',
        'world_boss_refresh_receipt_invalid': '历史刷新记录有误，请联系管理员核对。',
        'world_boss_refresh_state_write_rejected': '世界BOSS状态未能保存，本次刷新已撤销，请稍后重试。',
        'world_boss_refresh_receipt_write_rejected': '刷新记录未能保存，本次刷新已撤销，请稍后重试。',
    }
    from ....core.player_reasons import reason_text
    messages = {code: text for code, text in messages.items() if not reason_text(code)}
    return result_failure('世界BOSS全部生成', {'status': reason, 'reason': reason, 'subject': subject}, messages=messages)


@create.handle(parameterless=[Cooldown(cd_time=0)])
async def create_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    """生成世界boss - 每个境界只生成一个"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    if args.extract_plain_text().strip():
        await handle_send(bot, event, "世界BOSS生成无需参数；指定境界请使用世界BOSS指定生成。")
        await create.finish()
        return
    event_id = str(
        getattr(event, "message_id", "")
        or getattr(event, "id", "")
        or time_module.time_ns()
    )
    operation_id = f"world-boss-manual-spawn:{event_id}"
    try:
        result = _spawn_world_boss(operation_id)
    except (MatcherException, ProcessException):
        raise
    except WorldBossSpawnError as exc:
        msg = _world_boss_spawn_failure(exc.code, exc.details['subject'])
    except Exception as exc:
        msg = report_exception('世界BOSS生成', exc, event=event)
    else:
        msg = _world_boss_spawn_reply(result)
    await handle_send(bot, event, msg)
    await create.finish()

@create_appoint.handle(parameterless=[Cooldown(cd_time=0)])
async def create_appointed_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    """生成指定世界boss - 替换同境界BOSS"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)

    # 解析参数
    arg_list = args.extract_plain_text().split()
    if len(arg_list) not in {1, 2}:
        msg = f"请输入正确的指令，例如：生成指定世界boss 祭道境 少姜"
        await handle_send(bot, event, msg)
        await create_appoint.finish()

    boss_jj = arg_list[0]  # 用户指定的境界
    boss_name = arg_list[1] if len(arg_list) > 1 else None  # 用户指定的Boss名称

    event_id = str(
        getattr(event, "message_id", "")
        or getattr(event, "id", "")
        or time_module.time_ns()
    )
    try:
        result = _spawn_world_boss(f"world-boss-appointed-spawn:{event_id}", boss_jj, boss_name)
    except (MatcherException, ProcessException):
        raise
    except WorldBossSpawnError as exc:
        msg = _world_boss_spawn_failure(exc.code, exc.details['subject'])
    except Exception as exc:
        msg = report_exception('世界BOSS指定生成', exc, event=event)
    else:
        msg = _world_boss_spawn_reply(result)
    await handle_send(bot, event, msg)
    await create_appoint.finish()


def _world_boss_spawn_reply(result):
    if not result.succeeded:
        return _world_boss_spawn_failure(getattr(result, 'reason', '') or result.status,
                                         getattr(result, 'subject', '') or 'global')
    prefix = '该请求此前已生成' if result.status == 'duplicate' else '已生成'
    return f"{prefix}{result.boss['jj']}Boss:{result.boss['name']}，诸位道友请击败Boss获得奖励吧！"


def _world_boss_spawn_failure(reason, subject):
    messages = {
        'schema_missing': '世界BOSS生成功能暂不可用，请联系管理员处理。',
        'operation_conflict': '这条指令已用于其他生成操作，请重新发送指令。',
        'config_changed': '生成配置已变化，请重新执行生成。',
        'session_changed': '世界BOSS场次已变化，请重新执行生成。',
        'world_boss_generated_invalid': '生成的BOSS不符合配置，请联系管理员核对。',
        'world_boss_realm_invalid': '请输入正确的境界，例如：世界BOSS指定生成 祭道境。',
        'world_boss_name_invalid': '首领名称不在生成配置中，请核对名称。',
        'world_boss_state_invalid': '世界BOSS记录无法核对，请联系管理员核对。',
        'world_boss_spawn_receipt_invalid': '历史生成记录有误，请联系管理员核对。',
        'world_boss_spawn_state_write_rejected': '世界BOSS场次未能保存，本次生成已撤销，请稍后重试。',
        'world_boss_spawn_receipt_write_rejected': '生成记录未能保存，本次生成已撤销，请稍后重试。',
    }
    from ....core.player_reasons import reason_text
    messages = {code: text for code, text in messages.items() if not reason_text(code)}
    return result_failure('世界BOSS生成', {'status': reason, 'reason': reason, 'subject': subject}, messages=messages)


@boss_integral_store.handle(parameterless=[Cooldown(cd_time=0)])
async def boss_integral_store_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    """世界积分商店"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    isUser, user_info, msg = check_user(event)
    if not isUser:
        await handle_send(bot, event, msg, md_type="我要修仙")
        await boss_integral_store.finish()

    user_id = user_info['user_id']    
    integral_snapshot = boss_integral_application.get_integral(user_id)
    boss_integral_shop = config['世界积分商品']
    
    # 获取页码参数
    arg = args.extract_plain_text().strip()
    parsed = parse_page_arg(arg)
    keyword = parsed["keyword"]
    page = parsed["page"]
    
    # 分页设置
    per_page = 10  # 每页显示10个商品
    shop_rows = []
    for item_id, item_info in boss_integral_shop.items():
        item_data = _items().get_data_by_item_id(item_id) or {}
        if matches_keyword(
            [item_id, item_data.get("name"), item_data.get("desc")], keyword
        ):
            shop_rows.append((item_id, item_info))
    if keyword and not shop_rows:
        await handle_send(bot, event, empty_notice(keyword, "世界积分商店"))
        await boss_integral_store.finish()
    total_items = len(shop_rows)
    total_pages = (total_items + per_page - 1) // per_page
    
    # 检查页码是否有效
    if page < 1 or page > total_pages:
        msg = f"页码错误，有效范围为1~{total_pages}页！"
        await handle_send(bot, event, msg)
        await boss_integral_store.finish()
    
    # 构建消息
    title = f"道友目前拥有的世界积分：{integral_snapshot.integral}点"
    l_msg = []
    l_msg.append(f"【世界积分商店】第{page}/{total_pages}页")
    
    if boss_integral_shop:
        weekly_purchases = boss_application.weekly_purchases(user_id)
        if weekly_purchases is None:
            await handle_send(bot, event, "每周限购数据未就绪，请稍后重试。")
            await boss_integral_store.finish()
        # 计算当前页的商品范围
        start_index = (page - 1) * per_page
        end_index = min(start_index + per_page, total_items)
        
        # 获取当前页的商品
        shop_items = shop_rows[start_index:end_index]
        
        for item_id, item_info in shop_items:
            item_data = _items().get_data_by_item_id(item_id)
            weekly_limit = item_info.get('weekly_limit', 1)
            already_purchased = int(weekly_purchases.get(str(item_id), 0) or 0)
            msg = f"编号:{item_id}\n"
            msg += f"名字：{item_data['name']}\n"
            msg += f"描述：{item_data.get('desc', '暂无描述')}\n"
            msg += f"所需世界积分：{item_info['cost']}点\n"
            msg += shop_limit_line(weekly_limit, already_purchased)
            l_msg.append(msg)
    else:
        l_msg.append(f"世界积分商店内空空如也！")

    next_cmd = page_command("世界BOSS商店", keyword, min(page + 1, total_pages))
    page_label = f"{page}/{total_pages}"
    l_msg.append(f"提示：发送 {next_cmd} 查看其他页（共{total_pages}页）")
    page = ["翻页", next_cmd, "信息", "世界BOSS信息", "兑换", "世界BOSS兑换", page_label]
    await send_msg_handler(bot, event, '世界积分商店', bot.self_id, l_msg, title=title, page=page)
    await boss_integral_store.finish()

@boss_integral_info.handle(parameterless=[Cooldown(cd_time=0)])
async def boss_integral_info_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    """世界BOSS信息"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    isUser, user_info, msg = check_user(event)
    if not isUser:
        await handle_send(bot, event, msg, md_type="我要修仙")
        await boss_integral_info.finish()
    
    user_id = user_info['user_id']    
    integral_snapshot = boss_integral_application.get_integral(user_id)
    
    # 获取今日已获得的积分和灵石和讨伐次数
    daily_limits = boss_application.daily_limit_snapshot(user_id)
    today_integral = daily_limits.integral
    today_stone = daily_limits.stone
    today_battle_count = daily_limits.battle_count
    
    # 设置每日上限（与结算共用同一常量来源）
    integral_limit = DAILY_INTEGRAL_LIMIT
    stone_limit = DAILY_STONE_LIMIT
    battle_count = DAILY_BATTLE_COUNT
    
    # 构建消息
    msg = (
        "【世界BOSS积分】\n"
        f"当前世界积分：{integral_snapshot.integral}点\n"
        f"今日已获积分：{today_integral}/{integral_limit}点\n"
        f"今日已获灵石：{number_to(today_stone)}/{number_to(stone_limit)}枚\n"
        f"今日讨伐次数：{today_battle_count}/{battle_count}次\n"
        "提示：每日0点重置获取上限"
    )
    
    await handle_send(bot, event, msg, md_type="世界BOSS", k1="商店", v1="世界BOSS商店", k2="查询", v2="查询世界BOSS", k3="列表", v3="世界BOSS列表")
    await boss_integral_info.finish()
    
@boss_integral_use.handle(parameterless=[Cooldown(cd_time=0)])
async def boss_integral_use_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    """世界积分商店兑换"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    isUser, user_info, msg = check_user(event)
    if not isUser:
        await handle_send(bot, event, msg, md_type="我要修仙")
        await boss_integral_use.finish()
    user_id = str(user_info["user_id"])
    raw = args.extract_plain_text().strip()
    match = re.fullmatch(r"([0-9]{1,12})(?:\s+([0-9]{1,9}))?", raw) if len(raw) <= 64 else None
    if match is None:
        await handle_send(bot, event, "请输入正确的商品编号！", md_type="世界BOSS", k1="兑换", v1="世界BOSS兑换", k2="商店", v2="世界BOSS商店", k3="信息", v3="世界BOSS信息")
        await boss_integral_use.finish()
        return
    item_id = int(match.group(1))
    maximum = XiuConfig().max_goods_num
    quantity = parse_quantity(match.group(2) or "1", maximum)
    if item_id <= 0 or quantity is None:
        await handle_send(bot, event, f"请输入正确的商品编号和数量！每次可兑换1至{maximum}件。", md_type="世界BOSS", k1="兑换", v1="世界BOSS兑换", k2="商店", v2="世界BOSS商店", k3="信息", v3="世界BOSS信息")
        await boss_integral_use.finish()
        return
    event_id = str(getattr(event, "message_id", "") or getattr(event, "id", "") or "").strip()
    operation_id = f"boss-purchase:{event_id}:{user_id}" if event_id else f"boss-purchase:{boss_ids.new_id()}:{user_id}"
    try:
        # Synchronous section only: receipt/ledger/purchase/finish keep their
        # own transactions but reuse one idle connection (no await inside).
        with DatabaseUnitOfWork.connection_scope():
            result = boss_purchase_command_application.execute(
                operation_id=operation_id, user_id=user_id, item_id=item_id, quantity=quantity,
            )
        message = render_boss_purchase_reply(result)
    except ConflictError:
        await handle_send(bot, event, "兑换请求冲突，本次未结算。", md_type="世界BOSS")
        return
    except Exception:
        logger.exception("world-boss purchase failed; operation_id={}", operation_id)
        await handle_send(bot, event, "世界BOSS兑换异常，暂时无法确认结果，请稍后核查。", md_type="世界BOSS")
        return
    await handle_send(bot, event, message, md_type="世界BOSS", k1="兑换", v1="世界BOSS兑换", k2="商店", v2="世界BOSS商店", k3="信息", v3="世界BOSS信息")
    await boss_integral_use.finish()

@boss_integral_rank.handle(parameterless=[Cooldown(cd_time=0)])
async def boss_integral_rank_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    """世界BOSS积分排行榜"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    isUser, user_info, msg = check_user(event)
    if not isUser:
        await handle_send(bot, event, msg, md_type="我要修仙")
        await boss_integral_rank.finish()

    viewer_id = str(user_info["user_id"])
    snapshot, viewer_rank = boss_integral_application.top_integrals_snapshot_with_rank(
        50, viewer_id
    )
    ranked_integral = snapshot["rows"]
    user_names = _sql_message().get_user_names_by_ids([user_id for user_id, _ in ranked_integral])
    
    # 生成排行榜
    rank_msg = "【世界BOSS积分排行榜】\n"
    for i, (user_id, integral) in enumerate(ranked_integral, start=1):
        user_name = user_names.get(str(user_id))
        rank_msg += f"第{i}位 | {user_name or user_id} | {number_to(integral)}\n"
    rank_msg += personal_rank_line(
        viewer_rank,
        label="世界积分",
        unit="点",
        number=number_to,
    )
    rank_msg += "\n" + display_snapshot_freshness(snapshot)
    
    await handle_send(bot, event, rank_msg)
    await boss_integral_rank.finish()

BOSSDROPSPATH = get_paths().data / "boss掉落物" / "boss掉落物.json"

class BossDrops:
    def __init__(self):
        self.drops_data = self.load_drops_data()
        
    def load_drops_data(self):
        """加载掉落物数据"""
        try:
            with open(BOSSDROPSPATH, "r", encoding="UTF-8") as f:
                return json.load(f)
        except Exception as e:
            logger.warning(f"加载BOSS掉落物数据失败: {e}")
            return {}
    
    def get_drop_by_id(self, drop_id):
        """通过ID获取掉落物"""
        return self.drops_data.get(str(drop_id))
    
    def get_random_drop(self, user_level):
        """
        根据用户等级随机获取一个掉落物
        :param user_level: 用户境界等级
        :return: (掉落物ID, 掉落物信息)
        """
        if not self.drops_data:
            return None, None
            
        # 计算适合用户等级的掉落物范围
        zx_rank = base_rank(user_level, 5)
        # 筛选符合条件的掉落物
        eligible_drops = []
        for drop_id, drop_info in self.drops_data.items():
            if drop_info.get('rank', 0) >= zx_rank:
                eligible_drops.append((drop_id, drop_info))
                
        if not eligible_drops:
            return None, None
            
        return runtime_random.choice(eligible_drops)

def boss_drops(user_rank, boss_rank, boss, user_info):
    """
    改进后的BOSS掉落函数
    :param user_rank: 用户境界等级
    :param boss_rank: BOSS境界等级
    :param boss: BOSS信息
    :param user_info: 用户信息
    :return: (掉落物ID, 掉落物信息) 或 (None, None)
    """
    drops_system = BossDrops()
    
    # 基础掉落概率检查(10%)
    roll = runtime_random.randint(1, 100)
    if roll >= 10: 
        return None, None
        
    # 境界差距过大时极低概率掉落(5%)
    if boss_rank - user_rank >= 4 or user_rank - boss_rank >= 4:
        roll = runtime_random.randint(1, 100)
        if roll >= 5: 
            return None, None
        
    # 获取随机掉落物
    drop_id, drop_info = drops_system.get_random_drop(user_info['level'])
    
    return drop_id, drop_info
