from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable

from ..core.ports import JobScheduler, LifecyclePort

from ..infrastructure.database.catalog import DatabaseCatalog
from ..infrastructure.clock import SystemClock
from ..infrastructure.ids import UUIDGenerator
from ..infrastructure.random_source import SystemRandom
from ..infrastructure.observability.metrics import Metrics


@dataclass
class RuntimeContext:
    paths: Any
    database: DatabaseCatalog
    clock: Any
    ids: Any
    random: Any
    metrics: Metrics
    settings: Any = None
    message_gateway: Any = None
    registry: Any = None
    migrations: Any = None
    jobs: Any = None
    job_executor: Any = None
    web_app: Any = None
    readiness: Any = None
    lifecycle: Any = None
    compatibility: Any = None
    services: Any = None
    config_service: Any = None
    reconcile_handlers: Any = None
    outbox_handlers: Any = None
    # Explicit data directories are normally used by tests and maintenance
    # commands.  They must not unexpectedly execute legacy resource download
    # hooks; the real NoneBot entry point opts in explicitly.
    legacy_startup: bool = True
    job_scheduler: JobScheduler | None = None
    activate_scheduler: Callable[[], JobScheduler | None] | None = None
    host_lifecycle: LifecyclePort | None = None


def build_runtime_context(
    *,
    data_dir: str | Path | None = None,
    settings: Any = None,
    message_gateway: Any = None,
    legacy_startup: bool | None = None,
    job_scheduler: JobScheduler | None = None,
    activate_scheduler: Callable[[], JobScheduler | None] | None = None,
    host_lifecycle: LifecyclePort | None = None,
) -> RuntimeContext:
    from ..paths import configure_paths, get_paths

    paths = configure_paths(data_dir) if data_dir is not None else get_paths()
    config_service = None
    if settings is None:
        from ..infrastructure.config import ConfigService, SettingDefinition
        from ..features.daily.configuration import boolean, exact_integer, preview_seconds, rate
        from ..features.void_realm.challenge_domain import finish_grace_minutes
        from ..features.base.season_reward_domain import active_days, claim_days, grace_minutes, monthly_only
        from ..features.dungeon.cooperative_domain import DEFAULT_CLEAR_STONE, DEFAULT_ENTRY_STONE, window as cooperative_window

        config_service = ConfigService(
            (
                SettingDefinition("web_enabled", bool, default=False, reloadable=True, env_name="XIUXIAN_WEB_STATUS", description="是否启用新 Web 适配器"),
                SettingDefinition("web_host", str, default="127.0.0.1", reloadable=True, env_name="XIUXIAN_WEB_HOST", description="Web 监听地址"),
                SettingDefinition("web_port", int, default=5888, reloadable=True, env_name="XIUXIAN_WEB_PORT", description="Web 监听端口"),
                SettingDefinition("web_secret_key", str, default="", secret=True, reloadable=False, env_name="XIUXIAN_WEB_SECRET_KEY", description="Web session 密钥"),
                SettingDefinition("web_admin_ids", list, default=(), reloadable=False, env_name="XIUXIAN_WEB_ADMIN_IDS", description="允许登录管理面板的管理员 ID JSON 列表"),
                SettingDefinition("web_allowed_hosts", list, default=(), reloadable=True, env_name="XIUXIAN_WEB_ALLOWED_HOSTS", description="Web Host 白名单；为空时仅允许本机 Host"),
                SettingDefinition("daily_fortune_enabled", bool, default=True, reloadable=True, env_name="XIUXIAN_DAILY_FORTUNE_ENABLED", description="每日运势新实现灰度开关"),
                SettingDefinition("sign_in_enabled", bool, default=True, reloadable=True, env_name="XIUXIAN_SIGN_IN_ENABLED", description="修仙签到新实现灰度开关"),
                SettingDefinition("sign_in_lower_limit", int, default=100000, reloadable=True, env_name="XIUXIAN_SIGN_IN_LOWER_LIMIT", description="签到灵石下限"),
                SettingDefinition("sign_in_upper_limit", int, default=500000, reloadable=True, env_name="XIUXIAN_SIGN_IN_UPPER_LIMIT", description="签到灵石上限"),
                SettingDefinition("sign_in_makeup_cost", int, default=100000, reloadable=True, env_name="XIUXIAN_SIGN_IN_MAKEUP_COST", description="签到补签消耗灵石"),
                SettingDefinition("daily_relief_enabled", bool, default=True, reloadable=True, env_name="XIUXIAN_DAILY_RELIEF_ENABLED", description="是否开放今日修行", converter=boolean),
                SettingDefinition("daily_recovery_enabled", bool, default=False, reloadable=True, env_name="XIUXIAN_DAILY_RECOVERY_ENABLED", description="是否开放昨日修行追回", converter=boolean),
                SettingDefinition("daily_recovery_base_stone", int, default=10000, reloadable=True, env_name="XIUXIAN_DAILY_RECOVERY_BASE_STONE", description="昨日追回的单项基础灵石", converter=exact_integer),
                SettingDefinition("daily_recovery_rate_bp", int, default=6000, reloadable=True, env_name="XIUXIAN_DAILY_RECOVERY_RATE_BP", description="昨日追回奖励比例，万分之一", converter=rate),
                SettingDefinition("daily_recovery_cost", int, default=2000, reloadable=True, env_name="XIUXIAN_DAILY_RECOVERY_COST", description="昨日追回的单项灵石费用", converter=exact_integer),
                SettingDefinition("daily_recovery_preview_seconds", int, default=300, reloadable=True, env_name="XIUXIAN_DAILY_RECOVERY_PREVIEW_SECONDS", description="昨日追回预览有效秒数，最多300秒", converter=preview_seconds),
                SettingDefinition("growth_guide_enabled", bool, default=True, reloadable=True, env_name="XIUXIAN_GROWTH_GUIDE_ENABLED", description="是否开放修行目标", converter=boolean),
                SettingDefinition("cooperative_trial_enabled", bool, default=False, reloadable=True, env_name="XIUXIAN_COOPERATIVE_TRIAL_ENABLED", description="是否开放仙途共闯", converter=boolean),
                SettingDefinition("cooperative_entry_stone", int, default=DEFAULT_ENTRY_STONE, reloadable=True, description="仙途共闯入境灵石", converter=exact_integer),
                SettingDefinition("cooperative_clear_stone", int, default=DEFAULT_CLEAR_STONE, reloadable=True, description="仙途共闯通关灵石", converter=exact_integer),
                SettingDefinition("cooperative_prepare_seconds", int, default=600, reloadable=True, description="仙途共闯集结秒数，30至600", converter=cooperative_window),
                SettingDefinition("cooperative_vote_seconds", int, default=300, reloadable=True, description="仙途共闯议策秒数，30至600", converter=cooperative_window),
                SettingDefinition("growth_step_stone", int, default=5000000, reloadable=True, env_name="XIUXIAN_GROWTH_STEP_STONE", description="单项目成长奖励灵石", converter=exact_integer),
                SettingDefinition("growth_graduation_stone", int, default=10000000, reloadable=True, env_name="XIUXIAN_GROWTH_GRADUATION_STONE", description="成长结业奖励灵石", converter=exact_integer),
                SettingDefinition("season_rewards_enabled", bool, default=False, reloadable=True, env_name="XIUXIAN_SEASON_REWARDS_ENABLED", description="是否开放公共月榜称号奖励", converter=boolean),
                SettingDefinition("season_reward_mode", str, default="monthly", reloadable=True, description="奖励周期，仅支持monthly", converter=monthly_only),
                SettingDefinition("season_reward_min_active_days", int, default=5, reloadable=True, description="每榜有效参与天数，1至5", converter=active_days),
                SettingDefinition("season_reward_close_grace_minutes", int, default=15, reloadable=True, description="封榜宽限分钟，0至1440", converter=grace_minutes),
                SettingDefinition("season_reward_claim_days", int, default=30, reloadable=True, description="封榜后领奖天数，1至90", converter=claim_days),
                SettingDefinition("void_daily_enabled", bool, default=False, reloadable=True, env_name="XIUXIAN_VOID_DAILY_ENABLED", description="是否开放每日虚空挑战", converter=boolean),
                SettingDefinition("void_daily_finish_grace_minutes", int, default=120, reloadable=True, env_name="XIUXIAN_VOID_DAILY_FINISH_GRACE_MINUTES", description="每日挑战次日结算宽限分钟，0至1440", converter=finish_grace_minutes),
                SettingDefinition("stone_gift_enabled", bool, default=True, reloadable=True, env_name="XIUXIAN_STONE_GIFT_ENABLED", description="灵石赠送新实现灰度开关"),
                SettingDefinition("stone_gift_fee_rate", float, default=0.1, reloadable=True, env_name="XIUXIAN_STONE_GIFT_FEE_RATE", description="灵石赠送手续费率"),
                SettingDefinition("accessory_package_enabled", bool, default=True, reloadable=True, env_name="XIUXIAN_ACCESSORY_PACKAGE_ENABLED", description="饰品礼包新实现灰度开关"),
                SettingDefinition("arena_enabled", bool, default=True, reloadable=True, env_name="XIUXIAN_ARENA_ENABLED", description="竞技场新资产结算灰度开关"),
                SettingDefinition("battle_report_enabled", bool, default=True, reloadable=False, env_name="XIUXIAN_BATTLE_REPORT_ENABLED", description="是否开启战报落库与回放查询", converter=boolean),
                SettingDefinition("battle_report_max_reports", int, default=200, reloadable=False, env_name="XIUXIAN_BATTLE_REPORT_MAX_REPORTS", description="每位玩家战报总保留上限条数", converter=lambda v: max(1, exact_integer(v))),
                SettingDefinition("battle_report_max_per_gameplay", int, default=50, reloadable=False, env_name="XIUXIAN_BATTLE_REPORT_MAX_PER_GAMEPLAY", description="每位玩家每个玩法最多保留的战报条数", converter=lambda v: max(1, exact_integer(v))),
                SettingDefinition("battle_report_keep_hours", int, default=168, reloadable=False, env_name="XIUXIAN_BATTLE_REPORT_KEEP_HOURS", description="战报保留小时数，默认168小时（7天）", converter=lambda v: max(1, exact_integer(v))),
                SettingDefinition("battle_report_max_nodes", int, default=1200, reloadable=False, env_name="XIUXIAN_BATTLE_REPORT_MAX_NODES", description="单场战报最多保存的战斗节点条数", converter=lambda v: max(1, exact_integer(v))),
                SettingDefinition("auction_enabled", bool, default=True, reloadable=True, env_name="XIUXIAN_AUCTION_ENABLED", description="拍卖竞价新实现灰度开关"),
                SettingDefinition("bank_enabled", bool, default=True, reloadable=True, env_name="XIUXIAN_BANK_ENABLED", description="灵庄新资产结算灰度开关"),
                SettingDefinition("bank_first_use_enabled", bool, default=False, reloadable=True, env_name="XIUXIAN_BANK_FIRST_USE_ENABLED", description="灵庄首次存款新路径灰度开关"),
                SettingDefinition("bank_first_use_limit", int, default=1000000000, reloadable=True, env_name="XIUXIAN_BANK_FIRST_USE_LIMIT", description="灵庄首次存款新路径存储上限"),
                SettingDefinition("bank_first_use_upgrade_enabled", bool, default=False, reloadable=True, env_name="XIUXIAN_BANK_FIRST_USE_UPGRADE_ENABLED", description="灵庄新会员升级路径灰度开关"),
                SettingDefinition("bank_first_use_interest_enabled", bool, default=False, reloadable=True, env_name="XIUXIAN_BANK_FIRST_USE_INTEREST_ENABLED", description="灵庄新结息路径灰度开关"),
                SettingDefinition("bank_first_use_withdrawal_enabled", bool, default=False, reloadable=True, env_name="XIUXIAN_BANK_FIRST_USE_WITHDRAWAL_ENABLED", description="灵庄新取款路径灰度开关"),
                SettingDefinition("bank_first_use_info_enabled", bool, default=False, reloadable=True, env_name="XIUXIAN_BANK_FIRST_USE_INFO_ENABLED", description="灵庄新信息查询路径灰度开关"),
                SettingDefinition("activity_reward_enabled", bool, default=True, reloadable=True, env_name="XIUXIAN_ACTIVITY_REWARD_ENABLED", description="活动奖励新实现灰度开关"),
                SettingDefinition("combat_settlement_enabled", bool, default=True, reloadable=True, env_name="XIUXIAN_COMBAT_SETTLEMENT_ENABLED", description="地图战斗结算新实现灰度开关"),
                SettingDefinition("build_preset_enabled", bool, default=True, reloadable=True, env_name="XIUXIAN_BUILD_PRESET_ENABLED", description="是否开启流派预设", converter=boolean),
                SettingDefinition("equipment_compare_enabled", bool, default=True, reloadable=True, env_name="XIUXIAN_EQUIPMENT_COMPARE_ENABLED", description="是否开启装备对比", converter=boolean),
                SettingDefinition("growth_coach_enabled", bool, default=True, reloadable=True, env_name="XIUXIAN_GROWTH_COACH_ENABLED", description="是否开启修仙建议", converter=boolean),
                SettingDefinition("sect_expedition_enabled", bool, default=True, reloadable=True, env_name="XIUXIAN_SECT_EXPEDITION_ENABLED", description="是否开启宗门远征", converter=boolean),
                SettingDefinition("sect_expedition_entry_stone", int, default=0, reloadable=True, env_name="XIUXIAN_SECT_EXPEDITION_ENTRY_STONE", description="宗门远征每人入场灵石", converter=exact_integer),
                SettingDefinition("sect_expedition_reward_stone_base", int, default=6000, reloadable=True, env_name="XIUXIAN_SECT_EXPEDITION_REWARD_STONE_BASE", description="宗门远征每关基础灵石/修为奖励", converter=lambda v: max(0, exact_integer(v))),
                SettingDefinition("sect_expedition_contribution_per_chapter", int, default=100000, reloadable=True, env_name="XIUXIAN_SECT_EXPEDITION_CONTRIBUTION_PER_CHAPTER", description="宗门远征每关胜利获得的个人宗门贡献", converter=lambda v: max(0, exact_integer(v))),
                SettingDefinition("sect_expedition_contribution_daily_cap", int, default=300000, reloadable=True, env_name="XIUXIAN_SECT_EXPEDITION_CONTRIBUTION_DAILY_CAP", description="宗门远征每人每日最多获得的宗门贡献", converter=lambda v: max(0, exact_integer(v))),
                SettingDefinition("battle_max_concurrent", int, default=2, env_name="XIUXIAN_BATTLE_MAX_CONCURRENT", description="战斗同时计算场数", converter=exact_integer),
                SettingDefinition("battle_max_queue", int, default=16, env_name="XIUXIAN_BATTLE_MAX_QUEUE", description="战斗等待队列容量", converter=exact_integer),
                SettingDefinition("battle_wait_timeout", float, default=5.0, env_name="XIUXIAN_BATTLE_WAIT_TIMEOUT", description="战斗排队超时秒数"),
                SettingDefinition("battle_compute_timeout", float, default=30.0, env_name="XIUXIAN_BATTLE_COMPUTE_TIMEOUT", description="战斗计算超时秒数"),
                SettingDefinition("admin_asset_enabled", bool, default=True, reloadable=True, env_name="XIUXIAN_ADMIN_ASSET_ENABLED", description="管理员资产新实现灰度开关"),
                SettingDefinition("tianti_settlement_enabled", bool, default=True, reloadable=True, env_name="XIUXIAN_TIANTI_SETTLEMENT_ENABLED", description="炼体结算新实现灰度开关"),
                SettingDefinition("tianti_training_enabled", bool, default=True, reloadable=True, env_name="XIUXIAN_TIANTI_TRAINING_ENABLED", description="炼体进阶新实现灰度开关"),
                SettingDefinition("tower_enabled", bool, default=True, reloadable=True, env_name="XIUXIAN_TOWER_ENABLED", description="通天塔新资产结算灰度开关"),
                SettingDefinition("sect_fairyland_enabled", bool, default=True, reloadable=True, env_name="XIUXIAN_SECT_FAIRYLAND_ENABLED", description="宗门炼体堂新实现灰度开关"),
                SettingDefinition("world_events_enabled", bool, default=True, reloadable=True, env_name="XIUXIAN_WORLD_EVENTS_ENABLED", description="世界事件奖励新实现灰度开关"),
                SettingDefinition("work_claim_enabled", bool, default=True, reloadable=True, env_name="XIUXIAN_WORK_CLAIM_ENABLED", description="悬赏令接取新实现灰度开关"),
                SettingDefinition("mixelixir_enabled", bool, default=True, reloadable=True, env_name="XIUXIAN_MIXELIXIR_ENABLED", description="炼丹灵田新实现灰度开关"),
                SettingDefinition("puppet_enabled", bool, default=True, reloadable=True, env_name="XIUXIAN_PUPPET_ENABLED", description="灵田傀儡新资产操作灰度开关"),
                SettingDefinition("boss_enabled", bool, default=True, reloadable=True, env_name="XIUXIAN_BOSS_ENABLED", description="世界BOSS资产结算灰度开关"),
                SettingDefinition("dungeon_enabled", bool, default=True, reloadable=True, env_name="XIUXIAN_DUNGEON_ENABLED", description="副本新资产边界灰度开关"),
                SettingDefinition("pet_enabled", bool, default=True, reloadable=True, env_name="XIUXIAN_PET_ENABLED", description="宠物资产动作灰度开关"),
                SettingDefinition("sect_enabled", bool, default=True, reloadable=True, env_name="XIUXIAN_SECT_ENABLED", description="宗门资产动作灰度开关"),
                SettingDefinition("natal_treasure_enabled", bool, default=True, reloadable=True, env_name="XIUXIAN_NATAL_TREASURE_ENABLED", description="本命法宝资产操作灰度开关"),
                SettingDefinition("buff_enabled", bool, default=True, reloadable=True, env_name="XIUXIAN_BUFF_ENABLED", description="功法和洞天福地事务灰度开关"),
                SettingDefinition("base_enabled", bool, default=True, reloadable=True, env_name="XIUXIAN_BASE_ENABLED", description="基础修炼事务灰度开关"),
                SettingDefinition("back_enabled", bool, default=True, reloadable=True, env_name="XIUXIAN_BACK_ENABLED", description="背包物品事务灰度开关"),
                SettingDefinition("trade_enabled", bool, default=True, reloadable=True, env_name="XIUXIAN_TRADE_ENABLED", description="交易资产事务灰度开关"),
                SettingDefinition("map_enabled", bool, default=True, reloadable=True, env_name="XIUXIAN_MAP_ENABLED", description="地图探索事务灰度开关"),
                SettingDefinition("rift_enabled", bool, default=True, reloadable=True, env_name="XIUXIAN_RIFT_ENABLED", description="裂隙世界事务灰度开关"),
                SettingDefinition("illusion_enabled", bool, default=True, reloadable=True, env_name="XIUXIAN_ILLUSION_ENABLED", description="幻境切片灰度开关"),
                SettingDefinition("interactive_enabled", bool, default=True, reloadable=True, env_name="XIUXIAN_INTERACTIVE_ENABLED", description="互动切片灰度开关"),
                SettingDefinition("activity_enabled", bool, default=True, reloadable=True, env_name="XIUXIAN_ACTIVITY_ENABLED", description="活动切片灰度开关"),
                SettingDefinition("admin_enabled", bool, default=True, reloadable=True, env_name="XIUXIAN_ADMIN_ENABLED", description="管理切片灰度开关"),
                SettingDefinition("beg_enabled", bool, default=True, reloadable=True, env_name="XIUXIAN_BEG_ENABLED", description="新手礼包切片灰度开关"),
                SettingDefinition("compensation_enabled", bool, default=True, reloadable=True, env_name="XIUXIAN_COMPENSATION_ENABLED", description="补偿切片灰度开关"),
                SettingDefinition("dongfu_enabled", bool, default=True, reloadable=True, env_name="XIUXIAN_DONGFU_ENABLED", description="洞府切片灰度开关"),
                SettingDefinition("dufang_enabled", bool, default=True, reloadable=True, env_name="XIUXIAN_DUFANG_ENABLED", description="赌坊切片灰度开关"),
                SettingDefinition("entertainment_enabled", bool, default=True, reloadable=True, env_name="XIUXIAN_ENTERTAINMENT_ENABLED", description="娱乐切片灰度开关"),
                SettingDefinition("fusion_enabled", bool, default=True, reloadable=True, env_name="XIUXIAN_FUSION_ENABLED", description="融合切片灰度开关"),
                SettingDefinition("impart_enabled", bool, default=True, reloadable=True, env_name="XIUXIAN_IMPART_ENABLED", description="传承切片灰度开关"),
                SettingDefinition("impart_pk_enabled", bool, default=True, reloadable=True, env_name="XIUXIAN_IMPART_PK_ENABLED", description="传承对战切片灰度开关"),
                SettingDefinition("info_enabled", bool, default=True, reloadable=True, env_name="XIUXIAN_INFO_ENABLED", description="信息切片灰度开关"),
                SettingDefinition("lunhui_enabled", bool, default=True, reloadable=True, env_name="XIUXIAN_LUNHUI_ENABLED", description="轮回切片灰度开关"),
                SettingDefinition("past_life_enabled", bool, default=True, reloadable=True, env_name="XIUXIAN_PAST_LIFE_ENABLED", description="前世切片灰度开关"),
                SettingDefinition("simulator_enabled", bool, default=True, reloadable=True, env_name="XIUXIAN_SIMULATOR_ENABLED", description="模拟器切片灰度开关"),
                SettingDefinition("status_enabled", bool, default=True, reloadable=True, env_name="XIUXIAN_STATUS_ENABLED", description="状态切片灰度开关"),
                SettingDefinition("tasks_enabled", bool, default=True, reloadable=True, env_name="XIUXIAN_TASKS_ENABLED", description="任务切片灰度开关"),
                SettingDefinition("tianti_enabled", bool, default=True, reloadable=True, env_name="XIUXIAN_TIANTI_ENABLED", description="炼体兼容切片灰度开关"),
                SettingDefinition("title_enabled", bool, default=True, reloadable=True, env_name="XIUXIAN_TITLE_ENABLED", description="称号切片灰度开关"),
                SettingDefinition("skins_enabled", bool, default=True, reloadable=True, env_name="XIUXIAN_SKINS_ENABLED", description="皮肤系统开关"),
                SettingDefinition("training_enabled", bool, default=True, reloadable=True, env_name="XIUXIAN_TRAINING_ENABLED", description="修炼切片灰度开关"),
            ),
            config_path=paths.config_file,
        )
        settings = config_service.load()
    if message_gateway is None:
        from ..infrastructure.messaging import MessageGatewayAdapter

        message_gateway = MessageGatewayAdapter()
    return RuntimeContext(
        paths=paths,
        database=DatabaseCatalog.from_paths(paths),
        clock=SystemClock(),
        ids=UUIDGenerator(),
        random=SystemRandom(),
        metrics=Metrics(),
        settings=settings,
        message_gateway=message_gateway,
        config_service=config_service,
        legacy_startup=(data_dir is None if legacy_startup is None else bool(legacy_startup)),
        job_scheduler=job_scheduler,
        activate_scheduler=activate_scheduler,
        host_lifecycle=host_lifecycle,
    )


__all__ = ["RuntimeContext", "build_runtime_context"]
