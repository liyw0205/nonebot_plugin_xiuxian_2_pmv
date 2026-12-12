"""Legacy scheduler imports and lookup retained for the compatibility release.

Declarations are owned by infrastructure; host installation belongs to the
NoneBot adapter. The single lookup alias goes away with legacy declarations.
"""

from __future__ import annotations

from typing import Any

from ..infrastructure.scheduler.deferred import DeferredScheduler


_bridge: DeferredScheduler | None = None


def install_scheduler_bridge(module: Any) -> DeferredScheduler:
    """Forward the old entry point to the NoneBot composition boundary."""
    from ..adapters.nonebot.scheduler import install_nonebot_scheduler

    return install_nonebot_scheduler(module)


def activate_scheduler_bridge() -> DeferredScheduler | None:
    if _bridge is None:
        return None
    _bridge.activate()
    return _bridge


def scheduler_bridge() -> DeferredScheduler | None:
    return _bridge


__all__ = [
    "DeferredScheduler",
    "activate_scheduler_bridge",
    "install_scheduler_bridge",
    "scheduler_bridge",
]
