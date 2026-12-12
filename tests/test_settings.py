from __future__ import annotations

import unittest
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import nonebot

nonebot.init()

from nonebot_plugin_xiuxian_2.infrastructure.config.runtime_settings import SettingsProvider


class SettingsProviderTests(unittest.TestCase):
    def test_priority_is_driver_then_persisted_then_default(self) -> None:
        driver = [SimpleNamespace(value="driver")]
        persisted = [SimpleNamespace(value="persisted", only_persisted=2)]
        provider = SettingsProvider(lambda: driver[0], lambda: persisted[0])
        self.assertEqual(provider.get("value", "default"), "driver")
        self.assertEqual(provider.get("only_persisted", 0), 2)
        self.assertEqual(provider.get("missing", "default"), "default")

        driver[0] = SimpleNamespace(value=None)
        provider.reload()
        self.assertEqual(provider.get("value"), "persisted")

    def test_typed_accessors_normalize_values(self) -> None:
        provider = SettingsProvider(
            lambda: SimpleNamespace(enabled="yes", count="3.8"),
            lambda: SimpleNamespace(),
        )
        self.assertTrue(provider.get_bool("enabled"))
        self.assertEqual(provider.get_int("count", 0, minimum=5), 5)
        self.assertEqual(provider.get_str("missing", "fallback"), "fallback")

    def test_false_zero_and_empty_host_values_do_not_fall_through(self) -> None:
        provider = SettingsProvider(
            lambda: SimpleNamespace(flag=False, count=0, text="", absent=None),
            lambda: SimpleNamespace(flag=True, count=10, text="persisted", absent=None),
        )
        self.assertFalse(provider.get_bool("flag", True))
        self.assertEqual(provider.get_int("count", 10), 0)
        self.assertEqual(provider.get_str("text", "default"), "")
        self.assertEqual(provider.get("absent", "default"), "default")

    def test_configure_and_reload_keep_complete_sources_on_failure(self) -> None:
        for action in ("configure", "reload"):
            for failing_source in ("host", "persisted"):
                with self.subTest(action=action, source=failing_source):
                    host = [SimpleNamespace(value="old-host")]
                    persisted = [SimpleNamespace(only_persisted="old-persisted")]
                    failure = RuntimeError("configuration provider unavailable")

                    def read_host():
                        if host[0] is failure:
                            raise failure
                        return host[0]

                    def read_persisted():
                        if persisted[0] is failure:
                            raise failure
                        return persisted[0]

                    provider = SettingsProvider(read_host, read_persisted)
                    host[0] = failure if failing_source == "host" else SimpleNamespace(value="new-host")
                    persisted[0] = failure if failing_source == "persisted" else SimpleNamespace(only_persisted="new-persisted")
                    with self.assertRaises(RuntimeError) as raised:
                        if action == "reload":
                            provider.reload()
                        else:
                            provider.configure(read_host, read_persisted)
                    self.assertIs(raised.exception, failure)
                    self.assertEqual(provider.get("value"), "old-host")
                    self.assertEqual(provider.get("only_persisted"), "old-persisted")

    def test_failed_rebinding_does_not_replace_reload_callbacks(self) -> None:
        original = [SimpleNamespace(value="original")]
        provider = SettingsProvider(lambda: original[0], lambda: None)

        def failing_persisted():
            raise ValueError("persisted source unavailable")

        with self.assertRaises(ValueError):
            provider.configure(lambda: SimpleNamespace(value="rebound"), failing_persisted)
        original[0] = SimpleNamespace(value="original-reloaded")
        provider.reload()
        self.assertEqual(provider.get("value"), "original-reloaded")

    def test_sources_are_cached_and_replaced_only_on_reload(self) -> None:
        from unittest.mock import Mock

        host = Mock(return_value=SimpleNamespace(value="host"))
        persisted = Mock(return_value=SimpleNamespace(only_persisted="persisted"))
        provider = SettingsProvider(host, persisted)
        host.return_value = SimpleNamespace(value=None)
        for _ in range(3):
            self.assertEqual(provider.get("value"), "host")
        host.assert_called_once_with()
        persisted.assert_called_once_with()
        provider.reload()
        self.assertIsNone(provider.get("value"))
        self.assertEqual(provider.get("only_persisted"), "persisted")
        self.assertEqual(host.call_count, 2)
        self.assertEqual(persisted.call_count, 2)

    def test_configuration_module_can_be_consumed_without_host_or_storage(self) -> None:
        script = r'''
import importlib.abc
import sqlite3
import sys
import types
from pathlib import Path

# Bypass only the NoneBot plugin initializer; import the real config modules.
package = types.ModuleType("nonebot_plugin_xiuxian_2")
package.__path__ = [str(Path.cwd() / "nonebot_plugin_xiuxian_2")]
sys.modules[package.__name__] = package

class NoHostImports(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname.split(".", 1)[0] in {"nonebot", "flask", "astrbot"} or fullname.startswith(
            ("nonebot_plugin_xiuxian_2.adapters", "nonebot_plugin_xiuxian_2.compatibility",
             "nonebot_plugin_xiuxian_2.infrastructure.config.main")
        ):
            raise AssertionError("unexpected host/storage import: " + fullname)
        return None

def no_database(*args, **kwargs):
    raise AssertionError("configuration opened a database")

sys.meta_path.insert(0, NoHostImports())
sqlite3.connect = no_database
from nonebot_plugin_xiuxian_2.core.ports import ConfigProvider
from nonebot_plugin_xiuxian_2.infrastructure.config.runtime_settings import (
    SettingsProvider, settings, get_xiuxian_settings,
)

def consume(config: ConfigProvider):
    return config.get("value", "default"), config.get("only_persisted", "default")

assert consume(settings) == ("default", "default")
assert get_xiuxian_settings() is settings
host = [types.SimpleNamespace(value="fake-host")]
persisted = [types.SimpleNamespace(value="persisted", only_persisted="persisted")]
settings.configure(lambda: host[0], lambda: persisted[0])
assert consume(settings) == ("fake-host", "persisted")
host[0] = types.SimpleNamespace(value=None)
settings.reload()
assert consume(settings) == ("persisted", "persisted")
assert "nonebot" not in sys.modules
'''
        result = subprocess.run(
            [sys.executable, "-c", script], cwd=Path(__file__).resolve().parents[1],
            capture_output=True, text=True, timeout=30,
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)


if __name__ == "__main__":
    unittest.main()
