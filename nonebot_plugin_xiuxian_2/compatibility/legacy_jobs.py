"""Lazy bridges from stable manifest job IDs to legacy implementations."""

from __future__ import annotations

import importlib
import warnings
from typing import Any, Callable


_ALIASES = {
    "daily_reset_stone_limits": "daily_reset_stone_limits_job",
}

# Jobs outside the historical scheduler module keep their legacy implementation
# for the compatibility release, but are resolved explicitly rather than by
# guessing a module from the job id.
_TARGETS = {
    "auto_guishi_transactions": ("features.trade.presentation.trade_commands", "auto_guishi_transactions_job"),
    "auto_harvest": ("features.puppet.presentation.puppet_commands", "auto_harvest_scheduled"),
    "auto_start_auction": ("features.trade.presentation.trade_commands", "auto_start_auction_job"),
    "check_auction_end": ("features.trade.presentation.trade_commands", "check_auction_end_job"),
    "clear_expired_baitan_orders": ("features.trade.presentation.trade_commands", "clear_expired_baitan_orders_job"),
    "daily_dungeon_reset": ("features.dungeon.presentation.dungeon_commands", "daily_dungeon_reset"),
    "dungeon_team_invite_expiry": ("features.dungeon.presentation.dungeon_commands", "expire_pending_team_invites"),
    "demon_invasion_refresh_schedule": (
        "features.world_events.presentation.world_events_commands",
        "demon_invasion_refresh_schedule_job",
    ),
    "demon_invasion_schedule": ("features.world_events.presentation.world_events_commands", "demon_invasion_schedule_job"),
    "generate_all_bosses": ("features.boss.presentation.boss_commands", "generate_all_bosses_task"),
    "newapi_auto_checkin_daily": (
        "features.entertainment.presentation.mod.newapi_scheduler",
        "newapi_auto_checkin_daily",
    ),
    "recover_user_stamina": ("adapters.nonebot.cooldown", "limit_all_stamina_"),
    "reset_message_rate_limits": ("adapters.nonebot.cooldown", "limit_all_message_"),
    "sect_materials_grant": ("features.sect.presentation.sect_commands", "materialsupdate_"),
    "spirit_vein_schedule": ("features.world_events.presentation.world_events_commands", "spirit_vein_schedule_job"),
}


def legacy_job_handler(job_id: str) -> Callable[..., Any]:
    """Return a callable that resolves the old module only when executed.

    This keeps CLI health checks usable without initializing NoneBot while the
    deployed plugin still executes the exact APScheduler handler.
    """

    stable_id = str(job_id)
    target_name = _ALIASES.get(stable_id, stable_id)
    target_module, target_name = _TARGETS.get(
        stable_id,
        ("features.scheduler.presentation.scheduler_commands", target_name),
    )

    def handler(*args: Any, **kwargs: Any) -> Any:
        warnings.warn(
            f"legacy job {stable_id} is deprecated; migrate it before the removal release",
            DeprecationWarning,
            stacklevel=2,
        )
        try:
            from .commands import record_compatibility_hit

            record_compatibility_hit(f"job:{stable_id}")
        except Exception:
            # A telemetry failure must not prevent a scheduled maintenance job
            # from running during the compatibility period.
            pass
        module = importlib.import_module(f"..{target_module}", __package__)
        target = getattr(module, target_name, None)
        if not callable(target):
            raise RuntimeError(f"legacy job handler is unavailable: {stable_id}")
        return target(*args, **kwargs)

    handler.__name__ = f"legacy_{stable_id}"
    handler.__qualname__ = handler.__name__
    return handler


__all__ = ["legacy_job_handler"]
