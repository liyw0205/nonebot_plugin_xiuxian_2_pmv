from __future__ import annotations

import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from scripts import export_refactor_inventory
from scripts.export_refactor_inventory import ROOT, build_inventory
from scripts import export_config_read_inventory
from scripts import export_scheduler_job_inventory
from scripts import export_nonebot_permission_inventory


class RefactorInventoryTests(unittest.TestCase):
    @classmethod
    def _current_inventory(cls):
        if "_inventory_cache" not in cls.__dict__:
            cls._inventory_cache = build_inventory()
        return cls._inventory_cache

    def test_table_inventory_ignores_python_imports_comments_and_docstrings(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root / "tables.py").write_text(
                '"""Read from decoy_docs."""\n'
                'from weakref import WeakSet\n'
                '# Restore from decoy_comment.\n'
                'def query():\n'
                '    """Read from decoy_function_docs."""\n'
                '    sql = "CREATE TABLE IF NOT EXISTS actual_table (id INTEGER)"\n'
                '    error = "partner usage update did not persist exactly"\n'
                '    trigger_error = "join receipt failed"\n'
                '    qualified = "SELECT * FROM game_data.user_xiuxian AS profile JOIN player_data.partner AS partner ON 1=1"\n'
                '    update = "UPDATE player_data.actual_table SET value=1"\n'
                '    quoted_create = \'CREATE TABLE "quoted_create" (id INTEGER)\'\n'
                '    quoted_read = \'SELECT * FROM "quoted_read" WHERE id=1\'\n'
                '    quoted_insert = \'INSERT INTO main."quoted_insert" (id) VALUES(1)\'\n'
                '    quoted_update = \'UPDATE OR IGNORE main."quoted_update" SET id=1\'\n'
                '    cte = "WITH viewer AS (SELECT id FROM actual_table), counts AS (SELECT COUNT(*) FROM viewer) SELECT * FROM counts JOIN actual_table ON 1=1"\n'
                '    return f"SELECT * FROM actual_table JOIN second_table ON 1=1 WHERE id={1}"\n',
                encoding="utf-8",
            )
            with patch.object(export_refactor_inventory, "PACKAGE", root):
                self.assertEqual(
                    ["actual_table", "partner", "quoted_create", "quoted_insert", "quoted_read", "quoted_update", "second_table", "user_xiuxian"],
                    export_refactor_inventory._database_tables(),
                )

    def test_checked_in_inventory_matches_source(self) -> None:
        path = ROOT / "tests" / "fixtures" / "refactor_inventory.json"
        checked_in = json.loads(path.read_text(encoding="utf-8"))
        self.assertEqual(checked_in, self._current_inventory())

    def test_inventory_records_required_p0_surfaces(self) -> None:
        inventory = self._current_inventory()
        for section in (
            "commands",
            "routes",
            "jobs",
            "legacy_routes",
            "legacy_jobs",
            "database_tables",
            "json_files",
            "database_files",
        ):
            self.assertIn(section, inventory)
            self.assertIsInstance(inventory[section], list)
        self.assertTrue(inventory["features"])
        self.assertTrue(inventory["database_tables"])

    def test_config_inventory_maps_legacy_and_neutral_reads(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            package = Path(temporary)
            (package / "infrastructure/config").mkdir(parents=True)
            (package / "bootstrap").mkdir()
            (package / "features/sample").mkdir(parents=True)
            (package / "features/plugin_config").mkdir()
            (package / "infrastructure/config/main.py").write_text(
                "class XiuConfig:\n"
                "    def __init__(self):\n"
                "        self.legacy_value = 7\n",
                encoding="utf-8",
            )
            (package / "bootstrap/context.py").write_text(
                "SettingDefinition('neutral_value', int, default=3, reloadable=True)\n",
                encoding="utf-8",
            )
            (package / "features/plugin_config/schema.py").write_text(
                "CONFIG_EDITABLE_FIELDS = {'legacy_value': {}}\n",
                encoding="utf-8",
            )
            (package / "features/sample/reader.py").write_text(
                "from x import XiuConfig as Config\n"
                "from infrastructure.runtime_services import settings as runtime_settings\n"
                "cfg = Config()\n"
                "legacy = cfg.legacy_value\n"
                "dynamic_legacy = getattr(cfg, field_name, None)\n"
                "neutral = runtime_settings.get('neutral_value', 3)\n"
                "dynamic_neutral = runtime_settings.get(setting_name)\n"
                "external = getattr(DRIVER.config, 'command_start', None)\n",
                encoding="utf-8",
            )
            (package / "features/sample/dynamic.py").write_text(
                "def read(config, settings, name):\n"
                "    return getattr(config, name), settings.get(f'{name}_enabled'), config_map.get(name), os.environ.get(name)\n",
                encoding="utf-8",
            )
            (package / "features/sample/dynamic_settings.py").write_text(
                "from infrastructure.runtime_services import settings as runtime_settings\n"
                "settings_keys = {'tasks': 'tasks_enabled', 'map': 'map_enabled'}\n"
                "def read_source(source):\n"
                "    return runtime_settings.get(settings_keys[source], True)\n"
                "def read_availability():\n"
                "    for source, flag in ((\"work\", \"work_claim_enabled\"), (\"sect\", \"sect_enabled\")):\n"
                "        runtime_settings.get(flag)\n"
                "def read_setting(name):\n"
                "    return runtime_settings.get(name)\n"
                "def _read_setting_alias(key):\n"
                "    return read_setting(key)\n"
                "read_setting('direct_setting')\n"
                "_read_setting_alias('forwarded_setting')\n",
                encoding="utf-8",
            )
            (package / "bootstrap/context.py").write_text(
                "def build_runtime_context(settings=None):\n"
                "    SettingDefinition('neutral_value', int, default=3)\n"
                "    if settings is None:\n"
                "        config_service = ConfigService(definitions, config_path=paths.config_file)\n"
                "        settings = config_service.load()\n"
                "    return RuntimeContext(settings=settings)\n",
                encoding="utf-8",
            )
            (package / "plugin.py").write_text(
                "async def on_startup():\n"
                "    context = build_runtime_context(data_dir=data_dir)\n",
                encoding="utf-8",
            )

            payload = export_config_read_inventory.build_inventory(package)
            self.assertEqual(payload["schema"], 3)
            self.assertEqual(payload["counts"]["legacy_fields"], 1)
            self.assertEqual(payload["counts"]["neutral_settings"], 1)
            self.assertEqual(payload["counts"]["dynamic_setting_keys"], 4)
            self.assertEqual(payload["counts"]["dynamic_setting_keys_with_literal_candidates"], 3)
            self.assertEqual(payload["counts"]["dynamic_mapping_keys"], 2)
            self.assertEqual(payload["counts"]["external_static_attributes"], 1)
            self.assertTrue(payload["legacy_fields"]["legacy_value"]["editable_in_plugin_config"])
            self.assertEqual(
                payload["reads"]["legacy"]["legacy_value"][0]["file"],
                "features/sample/reader.py",
            )
            self.assertEqual(payload["reads"]["neutral"]["neutral_value"][0]["accessor"], "get")
            dynamic_kinds = {item["kind"] for item in payload["reads"]["dynamic"]}
            self.assertIn("dynamic_config_attribute", dynamic_kinds)
            self.assertIn("setting_dynamic_key", dynamic_kinds)
            self.assertIn("dynamic_mapping_key", dynamic_kinds)
            self.assertFalse(any(
                item["kind"] == "setting_dynamic_key" and item["receiver"] == "settings"
                for item in payload["reads"]["dynamic"]
            ))
            self.assertIn("environment_dynamic_key", dynamic_kinds)
            dynamic_settings = {
                item["key_expression"]: item
                for item in payload["reads"]["dynamic"]
                if item["file"].endswith("dynamic_settings.py")
            }
            self.assertEqual(dynamic_settings["settings_keys[source]"]["candidate_resolution"]["values"], ["tasks_enabled", "map_enabled"])
            self.assertEqual(dynamic_settings["flag"]["candidate_resolution"]["values"], ["work_claim_enabled", "sect_enabled"])
            self.assertEqual(dynamic_settings["name"]["candidate_resolution"]["values"], ["direct_setting", "forwarded_setting"])
            self.assertEqual(payload["reads"]["external_static_attributes"][0]["attribute"], "command_start")
            self.assertEqual(payload["runtime_wiring"]["runtime_context"]["config_service_call"]["deployment_provider_injected"], False)
            self.assertEqual(payload["runtime_wiring"]["runtime_context"]["effective_precedence"], ["environment", "JSON config file", "code default"])
            self.assertTrue(payload["runtime_wiring"]["runtime_context"]["settings_override_bypasses_config_service"])
            self.assertFalse(payload["runtime_wiring"]["nonebot_startup"]["settings_argument_passed"])
            self.assertIsNone(payload["runtime_wiring"]["legacy_settings_provider"]["nonebot_binding"]["driver_config"])
            self.assertEqual(payload["runtime_wiring"]["legacy_settings_provider"]["nonebot_binding"]["call_sites"], [])
            self.assertEqual(payload["precedence"]["config_service"][0], "environment")
            json.dumps(payload, ensure_ascii=False)

    def test_config_inventory_records_actual_nonebot_provider_and_composition_roots(self) -> None:
        wiring = export_config_read_inventory._runtime_wiring(export_config_read_inventory.PACKAGE)
        legacy = wiring["legacy_settings_provider"]
        binding = legacy["nonebot_binding"]
        for name in ("configure", "driver_config", "persisted_config"):
            self.assertEqual(binding[name]["file"], "adapters/nonebot/settings.py")
            self.assertGreater(binding[name]["line"], 0)
        self.assertEqual(
            {(call["file"], call["caller"], tuple(call["arguments"])) for call in binding["call_sites"]},
            {
                ("__init__.py", "_load_feature_plugins_if_initialized", ("driver",)),
                ("plugin.py", "install_driver_hooks", ("driver",)),
            },
        )
        self.assertEqual(legacy["precedence"], ["NoneBot driver config", "persisted XiuConfig", "call-site default"])
        self.assertFalse(wiring["runtime_context"]["config_service_call"]["deployment_provider_injected"])
        self.assertFalse(wiring["nonebot_startup"]["settings_argument_passed"])

    def test_permission_inventory_links_matcher_checkers_handler_calls_and_global_gates(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            source = Path(temporary) / "commands.py"
            source.write_text(
                "@matcher.handle()\n"
                "@guard_command('测试')\n"
                "async def handler(event):\n"
                "    ok, profile, reason = check_user(event)\n"
                "    if not ok:\n"
                "        return reason\n"
                "    _, target, _ = check_user(event)\n"
                "    if not target:\n"
                "        return 'missing'\n",
                encoding="utf-8",
            )
            payload = export_nonebot_permission_inventory.build_inventory([{
                "command": "测试命令", "aliases": ["测试别名"], "priority": 5,
                "block": True, "permission_mode": "any",
                "permission_checkers": ["nonebot.permission.SuperUser"],
                "rule_checkers": ["xiuxian.command_control"],
                "handler_sources": [{"name": "handler", "file": str(source), "line": 1}],
            }])
            command = payload["commands"][0]
            self.assertEqual(command["matcher_permission_mode"], "any")
            self.assertEqual(command["matcher_permission_checkers"], ["nonebot.permission.SuperUser"])
            self.assertEqual(command["handler_guards"][0]["guard_calls"][0]["symbol"], "check_user")
            flow = command["handler_guards"][0]["guard_calls"][0]["control_flow"][0]
            self.assertEqual(flow["tested_names"], ["ok"])
            self.assertEqual(flow["condition"], "not ok")
            self.assertTrue(flow["then"]["contains_return"])
            self.assertEqual(command["handler_guards"][0]["guard_calls"][1]["control_flow"][0]["tested_names"], ["target"])
            self.assertEqual(command["handler_guards"][0]["exception_guards"][0]["decorator"], "guard_command")
            gates = {item["gate"] for item in payload["global_gates"]}
            self.assertIn("command_disabled", gates)
            self.assertIn("blackhouse", gates)
            self.assertIn("compatibility_router_toggle", gates)
            self.assertIn("shared_player_profile_and_blackhouse_guard", gates)
            toggle = next(item for item in payload["global_gates"] if item["gate"] == "compatibility_router_toggle")
            self.assertEqual(toggle["config_key"], "xiuxian_on_compat_gate")
            self.assertIn("does not disable commands", toggle["meaning"])
            route_gate = next(item for item in payload["global_gates"] if item["gate"] == "route_selection_and_global_filters")
            self.assertEqual({"_filter_blackhoused_matchers", "_filter_disabled_matchers"}, {
                item["symbol"] for item in route_gate["guard_calls"]
            })
            event_gate = next(item for item in payload["global_gates"] if item["gate"] == "event_preprocessor_and_postprocessor_chain")
            ingress = next(item for item in event_gate["callbacks"] if item["function"] == "do_something")
            self.assertIn("_check_command_ingress_rate_limit", {
                item["symbol"] for item in ingress["guard_calls"]
            })
            self.assertEqual(payload["guard_usage"][0]["symbol"], "check_user")
            self.assertEqual(payload["shared_guard_notes"]["check_user"]["candidate_command_count"], 1)
            self.assertTrue(any(
                "blackhouse lookup failures fail closed" in item
                for item in payload["shared_guard_notes"]["check_user"]["reviewed_behavior"]
            ))
            self.assertIn("nonebot.permission.SuperUser", payload["matcher_permission_notes"])
            self.assertEqual(payload["matcher_permission_notes"]["nonebot.permission.SuperUser"]["matcher_count"], 1)
            self.assertIn("check_user_type", payload["shared_guard_notes"])
            self.assertEqual(len(payload["reviewed_call_sites"]), 2)
            self.assertIn("public status query", payload["reviewed_call_sites"][0]["meaning"])
            json.dumps(payload, ensure_ascii=False)

    def test_permission_inventory_marks_unlinked_state_guard_notes_unverified(self) -> None:
        payload = export_nonebot_permission_inventory.build_inventory([])
        reviewed = payload["reviewed_state_guard_calls"]
        self.assertEqual(len(reviewed), 17)
        self.assertTrue(all(item["source_validation"]["status"] == "not_verified" for item in reviewed))
        self.assertTrue(all(
            "registered_matcher_links_handler" in item["source_validation"]["issues"]
            for item in reviewed
        ))

    def test_scheduler_inventory_maps_decorators_add_job_and_neutral_schedule_calls(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            package = Path(temporary)
            (package / "jobs.py").write_text(
                "@scheduler.scheduled_job('cron', hour=1, id='daily.job')\n"
                "async def daily_job(): pass\n"
                "def register():\n"
                "    scheduler.add_job(func=daily_job, trigger='interval', seconds=30, id='retry.job')\n"
                "    scheduler.schedule(job_id='neutral.job', callback=daily_job, trigger={'type': 'interval', 'seconds': 45})\n"
                "    reminder.schedule(user_id, status=3)\n",
                encoding="utf-8",
            )
            payload = export_scheduler_job_inventory.build_inventory(package)
            self.assertEqual(payload["counts"]["declarations"], 3)
            by_id = {job["id"]: job for job in payload["jobs"]}
            self.assertEqual(by_id["daily.job"]["trigger"], "cron")
            self.assertEqual(by_id["daily.job"]["trigger_args"]["hour"], 1)
            self.assertEqual(by_id["retry.job"]["trigger"], "interval")
            self.assertEqual(by_id["retry.job"]["trigger_args"]["seconds"], 30)
            self.assertEqual(by_id["neutral.job"]["kind"], "schedule")
            self.assertEqual(by_id["neutral.job"]["trigger"], "interval")
            self.assertEqual(by_id["neutral.job"]["trigger_args"]["seconds"], 45)


if __name__ == "__main__":
    unittest.main()
