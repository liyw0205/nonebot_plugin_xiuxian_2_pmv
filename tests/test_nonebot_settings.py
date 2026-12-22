from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import Mock, patch

import pytest

from nonebot_plugin_xiuxian_2.adapters.nonebot import settings as adapter
from nonebot_plugin_xiuxian_2.infrastructure.config.runtime_settings import (
    SettingsProvider, get_xiuxian_settings, settings,
)
from nonebot_plugin_xiuxian_2.infrastructure import runtime_services


@pytest.fixture(autouse=True)
def restore_settings(monkeypatch):
    for name in ("_driver_config_provider", "_persisted_provider", "_driver_config", "_persisted"):
        monkeypatch.setattr(settings, name, getattr(settings, name))


def test_uninitialized_host_keeps_legacy_singleton_and_persisted_defaults(monkeypatch):
    missing_driver = Mock(side_effect=ValueError("NoneBot is not initialized"))
    monkeypatch.setattr(adapter, "get_driver", missing_driver)
    monkeypatch.setattr(adapter, "_persisted_config", lambda: SimpleNamespace(value="persisted"))
    assert adapter.configure_nonebot_settings() is settings
    assert get_xiuxian_settings() is runtime_services.settings is settings
    assert runtime_services.SettingsProvider is SettingsProvider
    assert settings.get("value", "default") == "persisted"
    assert settings.get("missing", "default") == "default"
    missing_driver.assert_called_once_with()


def test_default_binding_reloads_the_current_nonebot_driver(monkeypatch):
    current_driver = Mock(return_value=SimpleNamespace(config=SimpleNamespace(value="host")))
    monkeypatch.setattr(adapter, "get_driver", current_driver)
    monkeypatch.setattr(adapter, "_persisted_config", lambda: SimpleNamespace(value="persisted"))
    adapter.configure_nonebot_settings()
    assert settings.get("value") == "host"
    current_driver.return_value = SimpleNamespace(config=SimpleNamespace(value=None))
    assert settings.get("value") == "host"
    settings.reload()
    assert settings.get("value") == "persisted"
    assert current_driver.call_count == 2


def test_explicit_driver_binding_and_reload_do_not_query_a_different_host(monkeypatch):
    unrelated_driver = Mock(side_effect=AssertionError("queried a different host"))
    monkeypatch.setattr(adapter, "get_driver", unrelated_driver)
    monkeypatch.setattr(adapter, "_persisted_config", lambda: SimpleNamespace(value="persisted"))
    driver = SimpleNamespace(config=SimpleNamespace(value="explicit-host"))
    adapter.configure_nonebot_settings(driver)
    assert settings.get("value") == "explicit-host"
    driver.config = SimpleNamespace(value="reloaded-host")
    settings.reload()
    assert settings.get("value") == "reloaded-host"
    unrelated_driver.assert_not_called()


def test_persisted_factory_returns_a_fresh_legacy_config_on_reload():
    with patch("nonebot_plugin_xiuxian_2.infrastructure.config.main.XiuConfig") as config:
        config.side_effect = [SimpleNamespace(value="first"), SimpleNamespace(value="second")]
        adapter.configure_nonebot_settings(SimpleNamespace(config=None))
        assert settings.get("value") == "first"
        settings.reload()
        assert settings.get("value") == "second"
        assert config.call_count == 2


@pytest.mark.parametrize("failure", [RuntimeError("driver unavailable"), OSError("driver unavailable")])
def test_unknown_host_failure_is_not_disguised_as_uninitialized(monkeypatch, failure):
    monkeypatch.setattr(adapter, "get_driver", Mock(side_effect=failure))
    persisted = Mock()
    monkeypatch.setattr(adapter, "_persisted_config", persisted)
    with pytest.raises(type(failure)) as raised:
        adapter.configure_nonebot_settings()
    assert raised.value is failure
    persisted.assert_not_called()


def test_actual_consumers_share_the_bound_provider(monkeypatch):
    from nonebot_plugin_xiuxian_2.adapters.nonebot import events, delivery_transport
    from nonebot_plugin_xiuxian_2.adapters.web import core as web
    from nonebot_plugin_xiuxian_2.bootstrap import runtime

    monkeypatch.delenv("P4_TEST_ENABLED", raising=False)
    host = SimpleNamespace(
        p4_test_enabled="off", xiuxian_user_command_rate_limit="17",
        xiuxian_qq_capabilities={"default": {"markdown": False}},
    )
    monkeypatch.setattr(adapter, "_persisted_config", lambda: SimpleNamespace(p4_test_enabled=True))
    adapter.configure_nonebot_settings(SimpleNamespace(config=host))
    for consumer in (events, delivery_transport, web, runtime):
        assert consumer.settings is settings
    assert not runtime._config_bool("p4_test_enabled", True)
    monkeypatch.setenv("P4_TEST_ENABLED", "true")
    assert runtime._config_bool("p4_test_enabled", False)
    assert events._get_config_int("xiuxian_user_command_rate_limit", 1000) == 17
    assert not web._config_bool("p4_test_enabled", True)
    assert not delivery_transport._make_transport().capabilities.get("fake-bot").markdown


def test_direct_hook_installer_binds_before_delivery_and_remains_idempotent(monkeypatch):
    from nonebot_plugin_xiuxian_2 import plugin
    from nonebot_plugin_xiuxian_2.adapters.nonebot import delivery_transport

    monkeypatch.setattr(adapter, "_persisted_config", lambda: None)
    observed = []
    monkeypatch.setattr(delivery_transport, "configure_default_delivery_transport", lambda: observed.append(settings.get("value")))
    driver = SimpleNamespace(config=SimpleNamespace(value="hook-host"), on_startup=Mock(), on_shutdown=Mock())
    hooks = plugin.install_driver_hooks(driver)
    assert plugin.install_driver_hooks(driver) is hooks
    assert observed == ["hook-host"]
    driver.on_startup.assert_called_once_with(hooks[0])
    driver.on_shutdown.assert_called_once_with(hooks[1])
