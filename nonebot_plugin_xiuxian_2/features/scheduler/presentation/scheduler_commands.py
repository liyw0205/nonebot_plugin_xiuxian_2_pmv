import asyncio
import os

from ....adapters.nonebot.framework import require
from ....adapters.nonebot.framework import logger
from ....bootstrap.legacy import register_legacy_startup

from ....infrastructure.database.game_storage import (
    XiuxianDateManage,
    XIUXIAN_IMPART_BUFF,
)
from ....infrastructure.filesystem.game_resources import UpdateManager
from ...arena.presentation.arena_commands import reset_arena_daily_challenges, reduce_arena_rank
from ...base.presentation.base_commands import (
    reset_lottery_participants,
    reset_stone_limits,
    reset_xiangyuan_daily
)
from ...boss.presentation.boss_commands import set_boss_limits_reset
from ...buff.presentation.buff_commands import two_exp_cd_up
from ...illusion.presentation.illusion_commands import reset_illusion_data
from ...impart_pk.presentation.impart_pk_commands import impart_re, impart_lv
from ...interactive.presentation.interactive_commands import reset_data_by_time
from ...rift.presentation.rift_commands import scheduled_rift_generation
from ...sect.presentation.sect_commands import resetusertask, auto_handle_inactive_sect_owners
from ...tower.presentation.tower_commands import reset_tower_floors
from ...work.presentation.work_commands import resetrefreshnum
from ...compensation.presentation.common import clean_all_expired
from ..job_manager import SchedulerJobManager

_sql_message_instance = None
xiuxian_impart = XIUXIAN_IMPART_BUFF()
scheduler = require("nonebot_plugin_apscheduler").scheduler
job_manager = SchedulerJobManager(scheduler)
_LEGACY_STONE_GIFT_HANDLER_ENABLED = os.environ.get("XIUXIAN_STONE_GIFT_LEGACY_HANDLER", "false").strip().lower() in {
    "1", "true", "yes", "on"
}


def _sql_message():
    global _sql_message_instance
    if _sql_message_instance is None:
        _sql_message_instance = XiuxianDateManage()
    return _sql_message_instance


def _scheduler_business_date():
    from datetime import datetime

    return datetime.now(getattr(scheduler, "timezone", None)).date().isoformat()


def _mixelixir_daily_count_reset():
    from ...mixelixir.application import MixelixirApplication
    from ....paths import get_paths

    paths = get_paths()
    return MixelixirApplication(paths.game_db, paths.player_db).reset_daily_count(
        _scheduler_business_date()
    )


def _daily_pill_usage_reset():
    from ...back.daily_pill_usage_reset_application import DailyPillUsageResetApplication
    from ....paths import get_paths

    return DailyPillUsageResetApplication(get_paths().game_db).reset(_scheduler_business_date())


def _daily_beg_reset():
    from ...beg.application import BegApplication
    from ....paths import get_paths

    return BegApplication(get_paths().game_db).reset_daily_claim_flag(_scheduler_business_date())


def _daily_sign_reset():
    from ...sign_in.application import SignInApplication
    from ....paths import get_paths

    return SignInApplication(get_paths().game_db).reset_daily_flags(_scheduler_business_date())


@register_legacy_startup
async def apply_scheduler_overrides_on_startup():
    job_manager.apply_persisted_overrides()


# =========================
# 通用安全执行包装
# =========================
async def _run_job(job_name: str, func, *args, **kwargs):
    """
    安全执行单个定时任务。

    同步重任务丢到线程池，避免堵死事件循环导致群指令卡顿。
    """
    import asyncio
    import inspect

    try:
        logger.opt(colors=True).info(f"<cyan>[定时任务开始]</cyan> <green>{job_name}</green>")
        if inspect.iscoroutinefunction(func):
            result = await func(*args, **kwargs)
        elif inspect.iscoroutine(func):
            result = await func
        else:
            result = await asyncio.to_thread(func, *args, **kwargs)
            if hasattr(result, "__await__"):
                result = await result
        if result is False or getattr(result, "succeeded", True) is False:
            status = getattr(result, "status", "failed")
            reason = getattr(result, "reason", "") or status
            subject = getattr(result, "subject", "")
            raise RuntimeError(f"任务返回失败状态：{reason} subject={subject}")
        logger.opt(colors=True).success(f"<cyan>[定时任务完成]</cyan> <green>{job_name}</green>")
        return result
    except Exception as e:
        logger.opt(colors=True).error(f"<red>[定时任务失败] {job_name}: {e}</red>")
        raise


# =========================
# 每日 0 点系列：错峰拆分
# =========================

@scheduler.scheduled_job(
    "cron",
    hour=0,
    minute=0,
    second=0,
    id="daily_reset_sign",
    misfire_grace_time=300,
    coalesce=True,
    max_instances=1
)
async def daily_reset_sign():
    """每日签到重置"""
    await _run_job("每日修仙签到重置", _daily_sign_reset)


@scheduler.scheduled_job(
    "cron",
    hour=0,
    minute=0,
    second=10,
    id="daily_reset_beg",
    misfire_grace_time=300,
    coalesce=True,
    max_instances=1
)
async def daily_reset_beg():
    """每日奇缘重置"""
    await _run_job("仙途奇缘重置", _daily_beg_reset)


@scheduler.scheduled_job(
    "cron",
    hour=0,
    minute=0,
    second=20,
    id="daily_reset_day_num",
    misfire_grace_time=300,
    coalesce=True,
    max_instances=1
)
async def daily_reset_day_num():
    """每日丹药使用次数重置"""
    await _run_job("每日丹药使用次数重置", _daily_pill_usage_reset)


@scheduler.scheduled_job(
    "cron",
    hour=0,
    minute=0,
    second=30,
    id="daily_reset_mixelixir_num",
    misfire_grace_time=300,
    coalesce=True,
    max_instances=1
)
async def daily_reset_mixelixir_num():
    """每日炼丹次数重置"""
    await _run_job("每日炼丹次数重置", _mixelixir_daily_count_reset)


@scheduler.scheduled_job(
    "cron",
    hour=0,
    minute=0,
    second=40,
    id="daily_reset_impart_num",
    misfire_grace_time=300,
    coalesce=True,
    max_instances=1
)
async def daily_reset_impart_num():
    """每日传承抽卡次数重置"""
    await _run_job("每日传承抽卡次数重置", xiuxian_impart.impart_num_reset)


@scheduler.scheduled_job(
    "cron",
    hour=0,
    minute=1,
    second=0,
    id="daily_reset_arena",
    misfire_grace_time=300,
    coalesce=True,
    max_instances=1
)
async def daily_reset_arena():
    """竞技场每日重置"""
    await _run_job("竞技场每日重置", reset_arena_daily_challenges)


@scheduler.scheduled_job(
    "cron",
    day_of_week="fri",
    hour=20,
    minute=0,
    second=0,
    id="weekly_reduce_arena_rank",
    misfire_grace_time=600,
    coalesce=True,
    max_instances=1
)
async def weekly_reduce_arena_rank():
    """每周五晚8点竞技场降段"""
    await _run_job("竞技场每周降段", reduce_arena_rank, 2)

@scheduler.scheduled_job(
    "cron",
    hour=0,
    minute=1,
    second=10,
    id="daily_reset_lottery",
    misfire_grace_time=300,
    coalesce=True,
    max_instances=1
)
async def daily_reset_lottery():
    """鸿运参与者重置"""
    await _run_job("鸿运参与者重置", reset_lottery_participants)


@scheduler.scheduled_job(
    "cron",
    hour=0,
    minute=1,
    second=20,
    id="daily_reset_stone_limits",
    misfire_grace_time=300,
    coalesce=True,
    max_instances=1
)
async def daily_reset_stone_limits_job():
    """重置显式 legacy 送灵石 handler 使用的兼容额度。"""
    if not _LEGACY_STONE_GIFT_HANDLER_ENABLED:
        logger.debug("Skip legacy stone-gift limit reset; the default application uses date-scoped limits.")
        return
    await _run_job("送灵石额度重置", reset_stone_limits)


@scheduler.scheduled_job(
    "cron",
    hour=0,
    minute=1,
    second=30,
    id="daily_reset_xiangyuan",
    misfire_grace_time=300,
    coalesce=True,
    max_instances=1
)
async def daily_reset_xiangyuan():
    """送仙缘每日重置"""
    await _run_job("送仙缘每日重置", reset_xiangyuan_daily)


@scheduler.scheduled_job(
    "cron",
    hour=0,
    minute=1,
    second=40,
    id="daily_reset_boss_limits",
    misfire_grace_time=300,
    coalesce=True,
    max_instances=1
)
async def daily_reset_boss_limits():
    """世界BOSS额度重置"""
    await _run_job("世界BOSS额度重置", set_boss_limits_reset)


@scheduler.scheduled_job(
    "cron",
    hour=0,
    minute=1,
    second=50,
    id="daily_reset_two_exp",
    misfire_grace_time=300,
    coalesce=True,
    max_instances=1
)
async def daily_reset_two_exp():
    """双修次数重置"""
    await _run_job("双修次数重置", two_exp_cd_up)


@scheduler.scheduled_job(
    "cron",
    hour=0,
    minute=2,
    second=0,
    id="daily_reset_impart_pk",
    misfire_grace_time=300,
    coalesce=True,
    max_instances=1
)
async def daily_reset_impart_pk():
    """虚神界对决/投影等每日重置"""
    await _run_job("虚神界每日重置", impart_re)


@scheduler.scheduled_job(
    "cron",
    hour=0,
    minute=2,
    second=10,
    id="daily_clean_expired_items",
    misfire_grace_time=300,
    coalesce=True,
    max_instances=1
)
async def daily_clean_expired_items():
    """清理过期礼包/补偿/兑换码"""
    await _run_job("清理过期礼包/补偿/兑换码", clean_all_expired)


@scheduler.scheduled_job(
    "cron",
    hour=3,
    minute=20,
    second=0,
    id="cleanup_media_parser_cache_job",
    misfire_grace_time=600,
    coalesce=True,
    max_instances=1,
)
async def cleanup_media_parser_cache_job():
    """清理视频解析缓存（cache/media_parser + 旧 media_parser_cache）"""
    from ...entertainment.room_store import entertainment_application

    await _run_job("清理媒体解析缓存", entertainment_application.media_parser.cleanup_cache)


def _prune_operation_audit_batch():
    from ....infrastructure.database.audit_retention import prune_operation_audit
    from ....paths import get_paths

    paths = get_paths()
    summary: dict[str, int] = {}
    for name in ("game_db", "player_db", "trade_db", "impart_db"):
        target = getattr(paths, name, None)
        if target:
            result = prune_operation_audit(target)
            summary[name] = result["deleted"]
    return sum(summary.values())


@scheduler.scheduled_job(
    "cron",
    hour=3,
    minute=35,
    second=0,
    id="cleanup_operation_audit_job",
    misfire_grace_time=1800,
    coalesce=True,
    max_instances=1,
)
async def cleanup_operation_audit_job():
    """低峰分批清理过期的 operation_audit 审计行（保留 operation_ledger 幂等回执）。"""
    removed = await _run_job("清理历史操作审计", _prune_operation_audit_batch)
    logger.opt(colors=True).info(f"<cyan>[定时任务]</cyan> 历史操作审计清理完成，本次删除 {removed} 行")


# =========================
# 每周任务：拆开并延后，避免 0:01 拥堵
# =========================

@scheduler.scheduled_job(
    "cron",
    day_of_week="mon",
    hour=0,
    minute=5,
    second=0,
    id="weekly_reduce_impart_lv",
    misfire_grace_time=600,
    coalesce=True,
    max_instances=1
)
async def weekly_reduce_impart_lv():
    """每周一降低虚神界等级"""
    await _run_job("每周虚神界等级下调", impart_lv, 2, 10)


@scheduler.scheduled_job(
    "cron",
    day_of_week="mon",
    hour=0,
    minute=5,
    second=20,
    id="weekly_reset_tower_floors",
    misfire_grace_time=600,
    coalesce=True,
    max_instances=1
)
async def weekly_reset_tower_floors():
    """每周一重置通天塔层数"""
    from datetime import date

    business_date = _scheduler_business_date()
    iso = date.fromisoformat(business_date).isocalendar()
    period_key = f"{iso.year}-W{iso.week:02d}"
    await _run_job(
        "每周重置通天塔层数",
        reset_tower_floors,
        f"tower-reset:weekly:{period_key}",
        source="scheduler",
        period_key=period_key,
    )


# =========================
# 每日虚神界深入
# =========================

@scheduler.scheduled_job(
    "cron",
    hour=0,
    minute=6,
    second=0,
    id="daily_add_impart_lv",
    misfire_grace_time=300,
    coalesce=True,
    max_instances=1
)
async def daily_add_impart_lv():
    """每日增加虚神界等级"""
    await _run_job("每日虚神界等级提升", impart_lv, 1, 1)


# =========================
# 每日 8 点系列
# =========================

@scheduler.scheduled_job(
    "cron",
    hour=8,
    minute=0,
    second=0,
    id="daily_reset_illusion",
    misfire_grace_time=300,
    coalesce=True,
    max_instances=1
)
async def daily_reset_illusion():
    """幻境寻心重置"""
    await _run_job("幻境寻心重置", reset_illusion_data)


@scheduler.scheduled_job(
    "cron",
    hour=8,
    minute=0,
    second=15,
    id="daily_reset_sect_task",
    misfire_grace_time=300,
    coalesce=True,
    max_instances=1
)
async def daily_reset_sect_task():
    """宗门丹药/宗门任务重置"""
    await _run_job("宗门丹药/宗门任务重置", resetusertask)


@scheduler.scheduled_job(
    "cron",
    hour=8,
    minute=0,
    second=30,
    id="daily_reset_work_refresh_num",
    misfire_grace_time=300,
    coalesce=True,
    max_instances=1
)
async def daily_reset_work_refresh_num():
    """悬赏令次数重置"""
    await _run_job("悬赏令次数重置", resetrefreshnum)


# =========================
# 每日 0/12 点系列
# =========================

@scheduler.scheduled_job(
    "cron",
    hour="0,12",
    minute=5,
    second=0,
    id="scheduled_rift_generation_job",
    misfire_grace_time=300,
    coalesce=True,
    max_instances=1
)
async def scheduled_rift_generation_job():
    """重置秘境"""
    await _run_job("秘境重置", scheduled_rift_generation)


@scheduler.scheduled_job(
    "cron",
    hour="0,12",
    minute=5,
    second=20,
    id="auto_handle_inactive_sect_owners_job",
    misfire_grace_time=300,
    coalesce=True,
    max_instances=1
)
async def auto_handle_inactive_sect_owners_job():
    """处理宗门状态"""
    await _run_job("处理宗门状态", auto_handle_inactive_sect_owners)


@scheduler.scheduled_job(
    "cron",
    hour="0,12",
    minute=5,
    second=40,
    id="reset_data_by_time_job",
    misfire_grace_time=300,
    coalesce=True,
    max_instances=1
)
async def reset_data_by_time_job():
    """处理早/晚数据"""
    await _run_job("处理早晚数据", reset_data_by_time)


# =========================
# 全局皮肤主题到期检测（每日 00:05）
# =========================

@scheduler.scheduled_job(
    "cron",
    hour=0,
    minute=5,
    second=0,
    id="skin_global_theme_daily_check",
    misfire_grace_time=1800,
    coalesce=True,
    max_instances=1
)
async def skin_global_theme_daily_check():
    """每天 00:05 清理已到期的全局玩法主题，恢复默认/玩家个人皮肤。"""
    from ....features.skins.global_theme import cleanup_expired_overrides

    removed = await asyncio.to_thread(cleanup_expired_overrides)
    logger.opt(colors=True).info(f"<cyan>[定时任务]</cyan> 全局皮肤主题到期检查完成，清理 {removed} 条")


# =========================
# 每 4 小时数据库备份
# =========================

@scheduler.scheduled_job(
    "cron",
    hour="*/4",
    minute=10,
    second=0,
    id="backup_database_files",
    misfire_grace_time=1800,
    coalesce=True,
    max_instances=1
)
async def backup_database_files():
    """定时备份数据库"""
    try:
        logger.opt(colors=True).info("<cyan>[定时任务开始]</cyan> <green>数据库备份</green>")
        success, message = await asyncio.to_thread(UpdateManager().backup_db_files)
        if success:
            logger.opt(colors=True).info(f"<green>{message}</green>")
            logger.opt(colors=True).success("<cyan>[定时任务完成]</cyan> <green>数据库备份</green>")
        else:
            raise RuntimeError(str(message or "数据库备份返回失败状态"))
    except asyncio.CancelledError:
        # APScheduler cancels the coroutine while reloading or stopping the
        # process.  The thread-pool backup may already have produced its local
        # archive, and this is not a backup failure.  Swallow the cancellation
        # only in this job so shutdown does not emit a misleading JOB_ERROR.
        logger.opt(colors=True).warning(
            "<yellow>[定时任务中断]</yellow> <yellow>数据库备份：服务正在重启，未等待本次备份结束。</yellow>"
        )
    except Exception as e:
        logger.opt(colors=True).error(f"<red>[定时任务失败] 数据库备份: {e}</red>")
        raise
