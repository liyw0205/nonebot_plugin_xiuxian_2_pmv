from __future__ import annotations

from copy import deepcopy
from zoneinfo import ZoneInfo

from ...bootstrap.context import RuntimeContext
from ...core.periods import get_daily_key, get_weekly_key
from ..pet.travel_rewards import PetTravelRewardPlans
from ..sect.definitions import SECT_WEEKLY_GOALS
from ..tasks.claim_plan import build_task_claim_snapshots
from ..tasks.definitions import TASKS
from ..world_events.reward_plans import DemonRewardPlans
from .activity_source import ActivityClaimSource
from .application import DailyClaimApplication
from .demon_source import DemonRewardClaimSource
from .domain import CLAIM_SOURCES
from .pet_source import PetTravelClaimSource
from .repository import DailyClaimRepository
from .sect_source import SectWeeklyClaimSource
from .task_source import TaskClaimSource


def build_daily_overview_application(context: RuntimeContext, *, item_reader=None, activity_config_loader=None):
    from .overview import DailyOverviewApplication
    from .overview_activity import read_activity
    from .overview_sources import read_demon, read_dongfu, read_map, read_pet, read_sect, read_tasks, read_work

    claims = context.services["daily_claim"]
    providers = dict(zip(("tasks", "sect_weekly", "pet_travel", "activity", "demon_reward", "work", "map", "dongfu"),
                         (read_tasks, read_sect, read_pet, read_activity, read_demon, read_work, read_map, read_dongfu)))
    settings_keys = {"tasks": "tasks_enabled", "sect_weekly": "sect_enabled", "pet_travel": "pet_enabled",
                     "activity": "activity_enabled", "demon_reward": "world_events_enabled", "work": "work_enabled",
                     "map": "map_enabled", "dongfu": "dongfu_enabled"}

    def enabled(source):
        settings = context.settings
        return settings is None or (settings.get("daily_relief_enabled", True) is True
                                    and settings.get(settings_keys[source], True) is True)

    application = DailyOverviewApplication({key: context.database.path(key) for key in ("game_db", "player_db")},
                                           providers, clock=lambda: context.clock.now(), enabled=enabled)
    application.item_reader = item_reader or claims.sources["sect_weekly"].item_reader
    application.activity_config_loader = activity_config_loader or claims.sources["activity"]._config
    return application


def build_daily_recovery_application(context: RuntimeContext):
    from .history_evidence import recovery_rule
    from .recovery_application import DailyRecoveryApplication
    from .recovery_entitlements import DailyRecoveryEntitlements
    from .recovery_repository import DailyRecoveryRepository

    def setting(key, default):
        return context.settings.get(key, default) if context.settings is not None else default

    def seconds():
        value = context.clock.now()
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("daily recovery clock must return a timezone-aware datetime")
        return value.timestamp()

    return DailyRecoveryApplication(
        DailyRecoveryRepository(context.database.path("game_db"), clock=context.clock),
        DailyRecoveryEntitlements(context.database.path("player_db")), clock=seconds,
        enabled=lambda: setting("daily_relief_enabled", True) is True and setting("daily_recovery_enabled", False) is True,
        rules=lambda: recovery_rule(context.settings), preview_seconds=lambda: setting("daily_recovery_preview_seconds", 300),
    )


def build_daily_claim_application(
    context: RuntimeContext, *, task_definitions=None, sect_definitions=None,
    item_reader=None, activity_config_loader=None, max_goods_num=None, reward_parser=None,
) -> DailyClaimApplication:
    services = context.services or {}
    missing = {"task_claim", "sect", "pet", "world_events"} - services.keys()
    if missing:
        raise ValueError(f"daily claim dependencies are missing: {', '.join(sorted(missing))}")
    game = context.database.path("game_db")
    player = context.database.path("player_db")

    def now():
        value = context.clock.now()
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("daily claim clock must return a timezone-aware datetime")
        return value

    def unix_seconds():
        return now().timestamp()

    def periods():
        business_date = now().astimezone(ZoneInfo("Asia/Shanghai")).date()
        return {"daily": get_daily_key(business_date), "weekly": get_weekly_key(business_date)}

    def catalog():
        from ..admin.item_catalog_repository import get_item_catalog_repository

        repository = get_item_catalog_repository(context.paths.data)
        repository.ensure_loaded()
        return repository

    if item_reader is None:
        def item_reader(item_id):
            return catalog().get_data_by_item_id(item_id)
    if max_goods_num is None:
        def max_goods_num():
            from ...infrastructure.config.main import XiuConfig

            return XiuConfig().max_goods_num
    if task_definitions is None:
        def task_definitions():
            return build_task_claim_snapshots(TASKS, ("daily", "weekly"), item_reader)
    if sect_definitions is None:
        def sect_definitions():
            return [{"key": goal.key, "name": goal.name, "target": goal.target,
                     "rewards": deepcopy(goal.rewards)} for goal in SECT_WEEKLY_GOALS]
    if activity_config_loader is None:
        def activity_config_loader():
            from ..activity.presentation.activity_config import read_config_state

            return read_config_state(strict=True, data_root=context.paths.data).config
    if reward_parser is None:
        def reward_parser(text):
            from ..compensation.presentation.common import get_item_list

            return get_item_list(text, item_catalog=catalog())

    sources = {
        "tasks": TaskClaimSource(services["task_claim"], task_definitions, periods, max_goods_num),
        "sect_weekly": SectWeeklyClaimSource(
            services["sect"], sect_definitions, lambda: periods()["weekly"], item_reader, max_goods_num,
        ),
        "pet_travel": PetTravelClaimSource(
            services["pet"], max_goods_num,
            plans=PetTravelRewardPlans(game, player, item_reader=item_reader, clock=unix_seconds),
        ),
        "activity": ActivityClaimSource(
            game, clock=context.clock, config_loader=activity_config_loader,
            reward_parser=reward_parser, max_goods_num=max_goods_num,
        ),
        "demon_reward": DemonRewardClaimSource(
            services["world_events"], max_goods_num,
            plans=DemonRewardPlans(game, player, item_catalog=lambda: catalog().items, clock=unix_seconds),
        ),
    }
    if set(sources) != set(CLAIM_SOURCES):
        raise ValueError("daily claim sources do not match the registered source set")
    return DailyClaimApplication(DailyClaimRepository(game), sources, clock=unix_seconds)
