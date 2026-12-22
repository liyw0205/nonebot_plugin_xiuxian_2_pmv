from __future__ import annotations

from typing import Any

from ...infrastructure.scheduler.deferred import DeferredScheduler


def install_nonebot_scheduler(module: Any) -> DeferredScheduler:
    from ...compatibility import scheduler as legacy

    existing = getattr(module, "_xiuxian_scheduler_bridge", None)
    if isinstance(existing, DeferredScheduler):
        bridge = existing
    else:
        scheduler = getattr(module, "scheduler", None)
        if isinstance(scheduler, DeferredScheduler):
            bridge = scheduler
        elif scheduler is None:
            raise RuntimeError("nonebot_plugin_apscheduler has no scheduler")
        else:
            bridge = DeferredScheduler(scheduler)
            module._xiuxian_real_scheduler = scheduler
            module._xiuxian_scheduler_bridge = bridge
            module.scheduler = bridge
    # Keep the single historical lookup path during the compatibility release.
    legacy._bridge = bridge
    return bridge
