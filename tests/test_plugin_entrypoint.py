from __future__ import annotations

import ast
import importlib
import subprocess
import sys
import unittest
from pathlib import Path
from unittest.mock import patch


ENTRYPOINT = Path(__file__).resolve().parents[1] / "nonebot_plugin_xiuxian_2" / "__init__.py"


class PluginEntrypointTests(unittest.TestCase):
    def test_dynamic_service_ports_use_the_loaded_installation_namespace(self) -> None:
        from nonebot_plugin_xiuxian_2.features import _service_port, _legacy_feature

        prefix = "src.plugins.nonebot_plugin_xiuxian_2"
        module = "nonebot_plugin_xiuxian_2.features.tasks.presentation.tasks_commands"
        with patch.object(_service_port, "__package__", prefix + ".features"):
            port = _service_port.ServicePort("tasks", module)
            self.assertEqual(port.module, prefix + ".features.tasks.presentation.tasks_commands")
        with patch.object(_legacy_feature, "__package__", prefix + ".features"):
            repository = _legacy_feature.CompatibilityRepository("tasks", legacy_module=module)
            self.assertEqual(repository.legacy_module, port.module)

    def test_entrypoint_does_not_load_plugins_from_absolute_directory(self) -> None:
        tree = ast.parse(ENTRYPOINT.read_text(encoding="utf-8"), filename=str(ENTRYPOINT))
        imported_names = {
            alias.asname or alias.name
            for node in tree.body
            if isinstance(node, ast.ImportFrom) and node.module == "nonebot"
            for alias in node.names
        }

        self.assertNotIn(
            "load_plugins",
            imported_names,
            "Directory-based loading breaks when the bot cwd differs from the plugin source directory.",
        )

    def test_internal_packages_are_not_loaded_as_plugins(self) -> None:
        from nonebot_plugin_xiuxian_2.bootstrap.entrypoints import feature_plugin_modules

        modules = feature_plugin_modules("nonebot_plugin_xiuxian_2")
        self.assertEqual(len(modules), 42)
        self.assertEqual(len({name.rsplit(".", 1)[-1] for name in modules}), 42)
        self.assertIn("nonebot_plugin_xiuxian_2.features.skins.presentation.skins_commands", modules)
        self.assertIn("nonebot_plugin_xiuxian_2.features.growth.presentation.growth_commands", modules)
        self.assertIn("nonebot_plugin_xiuxian_2.features.daily.presentation.daily_commands", modules)
        for name in modules:
            self.assertIn(".features.", name)
            self.assertIn(".presentation.", name)
            self.assertTrue(ENTRYPOINT.parent.parent.joinpath(*name.split(".")).with_suffix(".py").is_file())

    def test_feature_registration_is_idempotent(self) -> None:
        plugin = importlib.import_module("nonebot_plugin_xiuxian_2")
        driver = type("Driver", (), {"config": object(), "_xiuxian_feature_plugins_loaded": True})()
        with (
            patch.object(plugin, "get_driver", return_value=driver),
            patch.object(plugin, "load_all_plugins") as load,
            patch("nonebot_plugin_xiuxian_2.adapters.nonebot.settings.configure_nonebot_settings") as bind,
        ):
            plugin._load_feature_plugins_if_initialized()
            load.assert_not_called()
            bind.assert_not_called()

    def test_fresh_plugin_import_binds_settings_before_consumers(self) -> None:
        script = r'''
import tests
import nonebot

nonebot.init(
    _env_file=None, nickname={"fixture"},
    xiuxian_user_command_rate_limit=19,
    xiuxian_qq_capabilities={"default": {"markdown": False}},
)
import nonebot_plugin_xiuxian_2 as plugin
from nonebot_plugin_xiuxian_2.adapters.nonebot import events, delivery_transport
from nonebot_plugin_xiuxian_2.adapters.web import core as web
from nonebot_plugin_xiuxian_2.infrastructure.config.runtime_settings import settings
from nonebot_plugin_xiuxian_2.infrastructure import runtime_services
from nonebot_plugin_xiuxian_2.bootstrap import runtime

assert events.USER_COMMAND_RATE_LIMIT == 19
assert web._config_int("xiuxian_user_command_rate_limit", 1000) == 19
assert not delivery_transport._make_transport().capabilities.get("fixture").markdown
assert events.settings is web.settings is delivery_transport.settings is runtime_services.settings is settings
assert runtime._prepare_transport_hook.__module__ == "nonebot_plugin_xiuxian_2.adapters.nonebot.runtime"
assert runtime._warmup_help_hook.__module__ == "nonebot_plugin_xiuxian_2.adapters.nonebot.runtime"
driver = nonebot.get_driver()
hooks = driver._xiuxian_refactored_lifecycle_hooks
assert driver._xiuxian_feature_plugins_loaded
plugin._load_feature_plugins_if_initialized()
assert driver._xiuxian_refactored_lifecycle_hooks is hooks
assert events.USER_COMMAND_RATE_LIMIT == 19
'''
        result = subprocess.run(
            [sys.executable, "-c", script], cwd=ENTRYPOINT.parent.parent,
            capture_output=True, text=True, timeout=60,
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_library_import_preserves_persisted_fallback_and_later_driver_reload(self) -> None:
        script = r'''
import tests
import nonebot
import nonebot_plugin_xiuxian_2
from nonebot_plugin_xiuxian_2.infrastructure.config.runtime_settings import settings

try:
    nonebot.get_driver()
except ValueError:
    pass
else:
    raise AssertionError("library configuration initialized a driver")
assert type(settings._persisted).__name__ == "XiuConfig"
assert settings.get("p4_test_value", "default") == "default"
nonebot.init(_env_file=None, p4_test_value="later-host")
settings.reload()
assert settings.get("p4_test_value") == "later-host"
'''
        result = subprocess.run(
            [sys.executable, "-c", script], cwd=ENTRYPOINT.parent.parent,
            capture_output=True, text=True, timeout=30,
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_feature_command_control_keeps_historical_identities(self) -> None:
        from nonebot_plugin_xiuxian_2.bootstrap.entrypoints import command_feature_identity

        self.assertEqual(command_feature_identity("nonebot_plugin_xiuxian_2.features.admin.presentation.admin_commands"), "xiuxian_admin")
        self.assertEqual(command_feature_identity("nonebot_plugin_xiuxian_2.features.illusion.presentation.illusion_commands"), "xiuxian_Illusion")
        self.assertEqual(command_feature_identity("nonebot_plugin_xiuxian_2.features.interactive.presentation.game"), "xiuxian_Interactive")
        self.assertEqual(command_feature_identity("nonebot_plugin_xiuxian_2.features.admin.repository"), "")
        for prefix in ("nonebot_plugin_xiuxian_2", "src.plugins.nonebot_plugin_xiuxian_2"):
            self.assertEqual(command_feature_identity(prefix + ".features.growth.presentation.growth_commands"), "xiuxian_growth")
            self.assertEqual(command_feature_identity(prefix + ".adapters.nonebot.growth"), "xiuxian_growth")
            self.assertEqual(command_feature_identity(prefix + ".features.daily.presentation.daily_commands"), "xiuxian_daily")
            self.assertEqual(command_feature_identity(prefix + ".adapters.nonebot.daily"), "xiuxian_daily")
            self.assertEqual(command_feature_identity(prefix + ".features.base.presentation.season_reward_commands"), "xiuxian_base")
            self.assertEqual(command_feature_identity(prefix + ".adapters.nonebot.season_rewards"), "xiuxian_base")
            self.assertEqual(command_feature_identity(prefix + ".features.dungeon.presentation.cooperative_commands"), "xiuxian_dungeon")
            self.assertEqual(command_feature_identity(prefix + ".adapters.nonebot.cooperative"), "xiuxian_dungeon")
            self.assertEqual(command_feature_identity(prefix + ".adapters.nonebot.dungeon_queries"), "xiuxian_dungeon")
            self.assertEqual(command_feature_identity(prefix + ".adapters.nonebot.dungeon_team_mutations"), "xiuxian_dungeon")
            self.assertEqual(command_feature_identity(prefix + ".adapters.nonebot.dungeon_queries.helper"), "")
            self.assertEqual(command_feature_identity(prefix + ".adapters.nonebot.avatar_identity"), "xiuxian_info")
            self.assertEqual(command_feature_identity(prefix + ".adapters.nonebot.avatar_identity.helper"), "")
            self.assertEqual(command_feature_identity(prefix + ".adapters.nonebot.user_info"), "xiuxian_info")
            self.assertEqual(command_feature_identity(prefix + ".adapters.nonebot.user_info.helper"), "")
            self.assertEqual(command_feature_identity(prefix + ".adapters.nonebot.changelog"), "xiuxian_info")
            self.assertEqual(command_feature_identity(prefix + ".adapters.nonebot.changelog.helper"), "")
            self.assertEqual(command_feature_identity(prefix + ".adapters.nonebot.activity_mutations"), "xiuxian_activity")
            self.assertEqual(command_feature_identity(prefix + ".adapters.nonebot.activity_mutations.helper"), "")
            self.assertEqual(command_feature_identity(prefix + ".adapters.nonebot.bank"), "xiuxian_bank")
            self.assertEqual(command_feature_identity(prefix + ".adapters.nonebot.bank.helper"), "")
            self.assertEqual(command_feature_identity(prefix + ".adapters.nonebot.cooperative.helper"), "")
            self.assertEqual(command_feature_identity(prefix + ".adapters.nonebot.commands"), "")
            self.assertEqual(command_feature_identity(prefix + ".adapters.nonebot.growth.helper"), "")

    def test_bank_regex_matcher_is_registered_under_its_feature_control_identity(self) -> None:
        import nonebot
        nonebot.init(_env_file=None)
        from nonebot_plugin_xiuxian_2.adapters.nonebot import bank as bank_adapter
        from nonebot_plugin_xiuxian_2.adapters.nonebot import matchers

        self.assertIn(bank_adapter.bank, matchers._MATCHER_ROUTES)
        self.assertEqual(matchers._COMMAND_SUBMODULES[bank_adapter.bank], "xiuxian_bank")
        self.assertEqual(matchers._PRIMARY_COMMAND_NAMES[bank_adapter.bank], "灵庄")

    def test_manifests_read_the_migrated_command_sources(self) -> None:
        from nonebot_plugin_xiuxian_2.compatibility.command_inventory import (
            legacy_command_candidates,
            legacy_command_names,
            legacy_migrated_command_names,
        )

        self.assertIn("我要修仙", legacy_command_names("base"))
        self.assertIn("秘境帮助", legacy_command_names("rift"))
        self.assertEqual(legacy_command_names("growth"), {"修行目标", "领取成长奖励", "修行目标帮助"})
        self.assertEqual(legacy_command_names("daily"), set())
        self.assertEqual(legacy_migrated_command_names("daily"), {
            "今日修行", "修行领取", "修行追回", "确认修行追回", "取消修行追回", "修行领取记录", "修行帮助",
        })
        season_commands = {"赛季奖励", "领取赛季奖励", "赛季记录", "赛季历史"}
        self.assertFalse(season_commands & legacy_command_names("base"))
        self.assertTrue(season_commands <= legacy_migrated_command_names("base"))
        cooperative_commands = {"仙途共闯", "协作试炼", "退出共闯", "退出协作", "仙途共闯帮助", "协作试炼帮助"}
        self.assertFalse(cooperative_commands & legacy_command_names("dungeon"))
        self.assertTrue(cooperative_commands <= legacy_migrated_command_names("dungeon"))
        query_commands = {"查看队伍", "队伍信息", "我的队伍", "队伍帮助", "组队帮助", "组队指令", "副本信息", "今日副本",
                          "副本商店", "我的副本状态", "副本状态", "我的副本信息", "我的副本记录", "副本记录", "副本探索记录",
                          "副本帮助", "副本指令"}
        self.assertFalse(query_commands & legacy_command_names("dungeon"))
        self.assertTrue(query_commands <= legacy_migrated_command_names("dungeon"))
        self.assertFalse({"我的ID", "我的id", "myid", "id"} & legacy_command_names("info"))
        self.assertTrue({"我的ID", "我的id", "myid", "id"} <= legacy_migrated_command_names("info"))
        self.assertNotIn("身外化身", legacy_command_names("info"))
        self.assertIn("身外化身", legacy_migrated_command_names("info"))
        from nonebot_plugin_xiuxian_2.features.info import FEATURE

        info_commands = [command.name for command in FEATURE.commands]
        self.assertEqual(info_commands.count("身外化身"), 1)
        self.assertEqual(info_commands.count("我的ID"), 1)
        self.assertEqual(info_commands.count("我的修仙信息"), 1)
        self.assertEqual(info_commands.count("我的修仙信息图片版"), 1)
        self.assertEqual(info_commands.count("更新日志"), 1)
        self.assertFalse({"更新日志", "更新记录"} & legacy_command_names("info"))
        self.assertTrue({"更新日志", "更新记录"} <= legacy_migrated_command_names("info"))
        info_names = {"我的修仙信息", "我的存档", "存档", "修仙信息", "我的修仙信息图片版", "我的存档图片版", "存档图片版", "修仙信息图片版"}
        self.assertFalse(info_names & legacy_command_names("info"))
        self.assertTrue(info_names <= legacy_migrated_command_names("info"))
        from nonebot_plugin_xiuxian_2.bootstrap.registry import FeatureRegistry

        registry = FeatureRegistry()
        registry.register(FEATURE)
        self.assertEqual(set(legacy_command_candidates("growth")), {
            ("修行目标", ("修仙目标", "成长目标", "新手引导"), "user"),
            ("领取成长奖励", ("领取修仙目标奖励", "领取新手奖励"), "user"),
            ("修行目标帮助", ("修仙目标帮助", "新手引导帮助"), "user"),
        })


if __name__ == "__main__":
    unittest.main()
