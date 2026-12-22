from __future__ import annotations

from typing import Any

from nonebot import get_driver

from ...infrastructure.config.runtime_settings import SettingsProvider, settings


def _driver_config() -> Any:
    try:
        return get_driver().config
    except ValueError:
        # Maintenance imports must not initialize a driver just to read settings.
        return None


def _persisted_config() -> Any:
    from ...infrastructure.config.main import XiuConfig

    return XiuConfig()


def configure_nonebot_settings(driver: Any | None = None) -> SettingsProvider:
    provider = _driver_config if driver is None else lambda: driver.config
    settings.configure(provider, _persisted_config)
    return settings


__all__ = ["configure_nonebot_settings"]
