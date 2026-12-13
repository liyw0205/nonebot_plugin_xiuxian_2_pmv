from __future__ import annotations

import ast
import os
import subprocess
import sys
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from .bootstrap import copy_static_data


SOURCE_ROOT = Path(__file__).resolve().parents[1] / "nonebot_plugin_xiuxian_2"
PROJECT_ROOT = SOURCE_ROOT.parent


class SourceQualityTests(unittest.TestCase):
    def _run_isolated_python(self, script: str) -> None:
        with TemporaryDirectory(prefix="xiuxian-source-quality-") as directory:
            data_dir = copy_static_data(
                PROJECT_ROOT / "data" / "xiuxian", Path(directory) / "xiuxian"
            )
            env = os.environ.copy()
            env.update(
                XIUXIAN_DATA_DIR=str(data_dir),
                XIUXIAN_WEB_STATUS="true",
                PYTHONPATH=str(PROJECT_ROOT),
                PYTHONDONTWRITEBYTECODE="1",
            )
            result = subprocess.run(
                [sys.executable, "-c", script],
                cwd=directory,
                env=env,
                capture_output=True,
                text=True,
                timeout=30,
            )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_registration_uses_concurrent_insert_path(self) -> None:
        source = (
            (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/base/presentation/base_commands.py'
        ).read_text(encoding="utf-8")
        start = source.index("async def run_xiuxian_")
        end = source.index("@sign_in.handle", start)
        registration = source[start:end]
        self.assertIn("registration_batcher.submit(", registration)
        self.assertNotIn("sql_message.get_user_info_with_name(user_name)", registration)

    def test_runtime_sqlite_sidecars_are_ignored(self) -> None:
        source = (PROJECT_ROOT / ".gitignore").read_text(encoding="utf-8")
        self.assertIn("data/xiuxian/*.db-*", source)
        self.assertIn("data/xiuxian/activity/*.db-*", source)

    def test_python_sources_do_not_use_bare_except(self) -> None:
        violations: list[str] = []
        for path in SOURCE_ROOT.rglob("*.py"):
            tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
            for node in ast.walk(tree):
                if isinstance(node, ast.ExceptHandler) and node.type is None:
                    violations.append(f"{path.relative_to(SOURCE_ROOT)}:{node.lineno}")

        self.assertEqual(violations, [], "Bare except clauses found: " + ", ".join(violations))

    def test_business_sources_use_centralized_data_paths(self) -> None:
        violations: list[str] = []
        forbidden_fragments = (
            'Path() / "data" / "xiuxian"',
            "Path() / 'data' / 'xiuxian'",
        )

        for path in SOURCE_ROOT.rglob("*.py"):
            relative_path = path.relative_to(SOURCE_ROOT)
            if relative_path == Path("paths.py") or "vendor" in relative_path.parts:
                continue
            source = path.read_text(encoding="utf-8")
            if any(fragment in source for fragment in forbidden_fragments):
                violations.append(str(relative_path))

        self.assertEqual(
            violations,
            [],
            "Direct data/xiuxian path construction found: " + ", ".join(violations),
        )

    def test_message_database_uses_centralized_path(self) -> None:
        path = SOURCE_ROOT / "infrastructure" / "database" / "message_archive.py"
        source = path.read_text(encoding="utf-8")
        self.assertNotIn('MESSAGE_DB = Path() / "message.db"', source)
        self.assertIn("get_paths().message_db", source)
        self.assertIn("migrate_legacy_message_db()", source)

    def test_newapi_runtime_state_uses_feature_sql_owner(self) -> None:
        source = (
            (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/entertainment/presentation/mod/newapi_store.py'
        ).read_text(encoding="utf-8")
        self.assertNotIn("json.load(", source)
        self.assertNotIn("json.dump(", source)
        self.assertIn("EntertainmentApplication", source)
        self.assertIn("entertainment_application.bind_newapi_account", source)
        self.assertIn("entertainment_application.list_account_summaries", source)

    def test_entertainment_http_calls_use_central_client(self) -> None:
        paths = (
            (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/entertainment/presentation/mod/newapi_client.py',
            SOURCE_ROOT / "features" / "entertainment" / "webdav_repository.py",
        )
        for path in paths:
            source = path.read_text(encoding="utf-8")
            self.assertNotIn("requests.get(", source)
            self.assertNotIn("requests.post(", source)
            self.assertNotIn("requests.request(", source)
            self.assertIn("http_client", source)

        parser_provider = (
            SOURCE_ROOT / "features" / "entertainment" / "media_parser_provider.py"
        ).read_text(encoding="utf-8")
        self.assertIn("HttpClient(", parser_provider)
        self.assertIn("_BoundedResponse(", parser_provider)
        self.assertIn("wrapped = _BoundedResponse(", parser_provider)

    def test_uptime_formatters_preserve_full_duration_output(self) -> None:
        self._run_isolated_python(r'''
import nonebot_plugin_xiuxian_2
import nonebot

nonebot.init(_env_file=None)
from nonebot_plugin_xiuxian_2.adapters.web import core
from nonebot_plugin_xiuxian_2.features.status.presentation import status_commands

for formatter in (core.format_time, status_commands.format_time):
    assert formatter(90061) == "1天1小时1分1秒"
    assert formatter(0) == "未知"
''')

    def test_internal_imports_do_not_assume_top_level_package_name(self) -> None:
        violations: list[str] = []
        for path in SOURCE_ROOT.rglob("*.py"):
            if "vendor" in path.parts:
                continue
            tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
            for node in ast.walk(tree):
                if isinstance(node, ast.ImportFrom) and str(node.module or "").startswith(
                    "nonebot_plugin_xiuxian_2"
                ):
                    violations.append(f"{path.relative_to(SOURCE_ROOT)}:{node.lineno}")
                elif isinstance(node, ast.Import):
                    for alias in node.names:
                        if alias.name.startswith("nonebot_plugin_xiuxian_2"):
                            violations.append(
                                f"{path.relative_to(SOURCE_ROOT)}:{node.lineno}"
                            )

        self.assertEqual(
            violations,
            [],
            "Absolute package imports break src.plugins namespace loading: "
            + ", ".join(violations),
        )

    def test_plugin_import_does_not_run_startup_maintenance(self) -> None:
        entrypoint = SOURCE_ROOT / "adapters" / "nonebot" / "events.py"
        source = entrypoint.read_text(encoding="utf-8")
        forbidden_calls = (
            "ensure_plugin_dependencies()",
            "download_xiuxian_data()",
            "initialize_backend()",
            "_run_startup_database_maintenance()",
        )

        violations = [call for call in forbidden_calls if call in source]
        self.assertEqual(
            violations,
            [],
            "Import-time startup maintenance found: " + ", ".join(violations),
        )

    def test_web_server_is_not_started_during_import(self) -> None:
        self._run_isolated_python(r'''
import importlib
import os
import sys
import threading
from pathlib import Path
from unittest.mock import patch

def unexpected_start(*args, **kwargs):
    raise AssertionError("web server starts during import")

with patch("werkzeug.serving.make_server", side_effect=unexpected_start):
    import nonebot_plugin_xiuxian_2
    import nonebot

    nonebot.init(_env_file=None)
    from nonebot_plugin_xiuxian_2.adapters.web import core
    from nonebot_plugin_xiuxian_2.paths import get_paths

    assert get_paths().data == Path(os.environ["XIUXIAN_DATA_DIR"])
    module_name = "nonebot_plugin_xiuxian_2.adapters.web.server"
    assert module_name not in sys.modules
    with (
        patch.object(core, "initialize_web_storage", side_effect=unexpected_start),
        patch.object(threading.Thread, "start", side_effect=unexpected_start),
    ):
        server = importlib.import_module(module_name)
    assert server._server is None
    assert server._server_thread is None
''')

    def test_puppet_auto_harvest_scheduler_prevents_overlapping_runs(self) -> None:
        source = (
            (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/puppet/presentation/puppet_commands.py'
        ).read_text(encoding="utf-8")
        start = source.index('id="auto_harvest"')
        decorator = source[source.rfind("@scheduler.scheduled_job", 0, start):start + 120]
        self.assertIn("coalesce=True", decorator)
        self.assertIn("max_instances=1", decorator)
        self.assertIn("misfire_grace_time=300", decorator)

    def test_puppet_purchase_and_upgrade_use_transactional_service(self) -> None:
        puppet_root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/puppet'
        command_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/puppet/presentation/puppet_commands.py').read_text(encoding="utf-8")
        service_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/puppet/operation_service.py').read_text(
            encoding="utf-8"
        )
        self.assertIn("puppet_operation_service.purchase(", command_source)
        self.assertIn("puppet_operation_service.upgrade(", command_source)
        self.assertNotIn("sql_message.update_ls(user_id, cost, 2)", command_source)
        self.assertIn("BEGIN IMMEDIATE", service_source)
        self.assertIn("puppet_operations", service_source)

    def test_puppet_default_application_does_not_construct_legacy_repository(self) -> None:
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/puppet/presentation/puppet_commands.py').read_text(encoding="utf-8")
        self.assertIn("puppet_application = PuppetApplication(", source)
        self.assertNotIn("LegacyPuppetRepository", source)
        self.assertNotIn("repository=LegacyPuppetRepository", source)

        plugin_source = (SOURCE_ROOT / "plugin.py").read_text(encoding="utf-8")
        self.assertIn('"puppet": PuppetApplication(', plugin_source)
        self.assertNotIn("from .features.puppet.repository import LegacyPuppetRepository", plugin_source)
        self.assertNotIn("repository=LegacyPuppetRepository", plugin_source)

    def test_dongfu_infiltrate_success_handler_uses_feature_repository(self) -> None:
        facade = (
            (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/dongfu/presentation/dongfu_commands.py'
        ).read_text(encoding="utf-8")
        handler_start = facade.index("async def _settle_infiltration_plan(")
        handler = facade[
            handler_start : facade.index(
                'if result.status == "inventory_full":', handler_start
            )
        ]
        repository = (
            SOURCE_ROOT
            / "features"
            / "dongfu"
            / "infiltrate_success_repository.py"
        ).read_text(encoding="utf-8")
        self.assertIn("dongfu_application.infiltrate_success(", handler)
        self.assertIn('operation_id = str(plan["operation_id"])', handler)
        self.assertIn("operation_id=operation_id,", handler)
        self.assertIn("await _settle_infiltration_plan(bot, event,", facade)
        self.assertNotIn("_dongfu_infiltrate_success_service().settle(", handler)
        self.assertNotIn("_run_dongfu_action(", handler)
        self.assertNotIn("transaction_service", repository)

    def test_dongfu_infiltrate_failure_handler_uses_feature_repository(self) -> None:
        facade = (
            (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/dongfu/presentation/dongfu_commands.py'
        ).read_text(encoding="utf-8")
        handler_start = facade.index("async def _settle_infiltration_plan(")
        handler = facade[
            handler_start : facade.index("    result = dongfu_application.infiltrate_success(", handler_start)
        ]
        repository = (
            SOURCE_ROOT
            / "features"
            / "dongfu"
            / "infiltrate_failure_repository.py"
        ).read_text(encoding="utf-8")
        self.assertIn("dongfu_application.infiltrate_failure(", handler)
        self.assertIn('operation_id = str(plan["operation_id"])', handler)
        self.assertIn("operation_id=operation_id,", handler)
        self.assertIn("await _settle_infiltration_plan(bot, event,", facade)
        self.assertNotIn("_dongfu_infiltrate_failure_service().settle(", handler)
        self.assertNotIn("_run_dongfu_action(", handler)
        self.assertNotIn("transaction_service", repository)

    def test_daily_dungeon_reset_scheduler_prevents_overlapping_runs(self) -> None:
        source = (
            (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/dungeon/presentation/dungeon_commands.py'
        ).read_text(encoding="utf-8")
        start = source.index('id="daily_dungeon_reset"')
        decorator = source[source.rfind("@scheduler.scheduled_job", 0, start):start + 120]
        self.assertIn("coalesce=True", decorator)
        self.assertIn("max_instances=1", decorator)
        self.assertIn("misfire_grace_time=300", decorator)
        handler_start = source.index("async def daily_dungeon_reset")
        handler = source[
            handler_start : source.index("async def handle_manual_reset", handler_start)
        ]
        self.assertIn('dungeon_manager.reset_dungeon(source="daily")', handler)
        self.assertIn("raise", handler)

    def test_world_boss_scheduler_prevents_overlapping_runs(self) -> None:
        source = (
            (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/boss/presentation/boss_commands.py'
        ).read_text(encoding="utf-8")
        start = source.index('id="generate_all_bosses"')
        job = source[source.rfind("scheduler.add_job(", 0, start):start + 160]
        self.assertIn("coalesce=True", job)
        self.assertIn("max_instances=1", job)
        self.assertIn("misfire_grace_time=60", job)

    def test_guishi_matching_scheduler_prevents_overlapping_runs(self) -> None:
        source = (
            (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/trade/presentation/trade_commands.py'
        ).read_text(encoding="utf-8")
        start = source.index('id="auto_guishi_transactions"')
        decorator = source[
            source.rfind("@scheduler.scheduled_job", 0, start):start + 160
        ]
        self.assertIn("coalesce=True", decorator)
        self.assertIn("max_instances=1", decorator)
        self.assertIn("misfire_grace_time=300", decorator)

    def test_guishi_expiry_scheduler_prevents_overlapping_runs(self) -> None:
        source = (
            (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/trade/presentation/trade_commands.py'
        ).read_text(encoding="utf-8")
        start = source.index('id="clear_expired_baitan_orders"')
        decorator = source[
            source.rfind("@scheduler.scheduled_job", 0, start):start + 160
        ]
        self.assertIn("coalesce=True", decorator)
        self.assertIn("max_instances=1", decorator)
        self.assertIn("misfire_grace_time=300", decorator)

    def test_auction_schedulers_prevent_overlapping_runs(self) -> None:
        source = (
            (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/trade/presentation/trade_commands.py'
        ).read_text(encoding="utf-8")
        for job_id in ("auto_start_auction", "check_auction_end"):
            start = source.index(f'id="{job_id}"')
            decorator = source[
                source.rfind("@scheduler.scheduled_job", 0, start):start + 160
            ]
            self.assertIn("coalesce=True", decorator)
            self.assertIn("max_instances=1", decorator)
            self.assertIn("misfire_grace_time=300", decorator)

    def test_demon_invasion_scheduler_prevents_overlapping_runs(self) -> None:
        source = (
            (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/world_events/presentation/world_events_commands.py'
        ).read_text(encoding="utf-8")
        start = source.index('id="demon_invasion_schedule"')
        decorator = source[
            source.rfind("@scheduler.scheduled_job", 0, start):start + 160
        ]
        self.assertIn("coalesce=True", decorator)
        self.assertIn("max_instances=1", decorator)
        self.assertIn("misfire_grace_time=300", decorator)

    def test_web_defaults_are_local_and_have_no_feature_gates(self) -> None:
        config_path = SOURCE_ROOT / "infrastructure" / "config" / "main.py"
        source = config_path.read_text(encoding="utf-8")
        self.assertNotIn("self.web_host", source)
        self.assertNotIn("self.web_port", source)
        self.assertNotIn("self.web_status", source)
        self.assertNotIn("self.web_enable_database_write", source)
        self.assertNotIn("self.web_enable_backup_restore", source)
        self.assertNotIn("self.web_enable_message_send", source)

        web_core = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/adapters/web/core.py'
        core_source = web_core.read_text(encoding="utf-8")
        self.assertIn('os.environ.setdefault("XIUXIAN_WEB_PORT", "5888")', core_source)
        self.assertIn('if not 1 <= PORT <= 65535:', core_source)
        self.assertIn('getattr(get_driver().config, "host", "127.0.0.1")', core_source)
        self.assertNotIn("WEB_CONFIG.web_host", core_source)
        self.assertNotIn("WEB_CONFIG.web_port", core_source)

        web_entrypoint = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/adapters/web/server.py'
        entrypoint_source = web_entrypoint.read_text(encoding="utf-8")
        self.assertNotIn("web_auth_is_configured", entrypoint_source)
        self.assertIn("initialize_web_storage()", entrypoint_source)
        self.assertIn("web_enabled_from_env()", entrypoint_source)

        runtime_path = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/adapters/web/web_runtime.py'
        runtime_source = runtime_path.read_text(encoding="utf-8")
        self.assertIn('os.environ.setdefault("XIUXIAN_WEB_STATUS", "true")', runtime_source)

    def test_web_modules_do_not_use_core_star_imports(self) -> None:
        web_root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/adapters/web'
        violations = []
        for path in web_root.glob("*.py"):
            tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
            if any(
                isinstance(node, ast.ImportFrom)
                and node.module == "core"
                and any(alias.name == "*" for alias in node.names)
                for node in tree.body
            ):
                violations.append(path.name)

        self.assertEqual(
            violations,
            [],
            "Web modules importing core with *: " + ", ".join(violations),
        )

    def test_web_message_send_delegates_to_delivery_application(self) -> None:
        messages = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/adapters/web/messages.py'
        source = messages.read_text(encoding="utf-8")
        tree = ast.parse(source, filename=str(messages))
        send_route = next(
            node
            for node in tree.body
            if isinstance(node, ast.FunctionDef) and node.name == "api_messages_send"
        )
        send_source = ast.get_source_segment(source, send_route) or ""

        self.assertIn("_message_send_application().send", send_source)
        self.assertNotIn("delivery_service.send", send_source)
        self.assertNotIn("bot.send_to_group", send_source)
        self.assertNotIn("bot.send_to_c2c", send_source)
        self.assertNotIn("bot.send_to_channel", send_source)
        self.assertNotIn("bot.send_to_dms", send_source)

    def test_presenter_text_outlet_uses_delivery_service(self) -> None:
        utils = SOURCE_ROOT / "adapters" / "nonebot" / "message_helpers.py"
        source = utils.read_text(encoding="utf-8")
        tree = ast.parse(source, filename=str(utils))
        send_outlet = next(
            node
            for node in tree.body
            if isinstance(node, ast.AsyncFunctionDef)
            and node.name == "_send_event_message"
        )
        outlet_source = ast.get_source_segment(source, send_outlet) or ""

        self.assertIn("delivery_service.reply", outlet_source)
        self.assertNotIn("bot.send(", outlet_source)
        self.assertNotIn("send_reference_reply", outlet_source)

    def test_direct_adapter_sends_are_limited_to_migration_allowlist(self) -> None:
        allowed_prefixes = {
            "adapters/nonebot/event_bridge.py",
            "adapters/nonebot/message_sender.py",
            "adapters/nonebot/delivery_transport.py",
        }
        direct_methods = {
            "send",
            "send_to_group",
            "send_to_c2c",
            "send_to_channel",
            "send_to_dms",
        }
        violations = []
        for path in SOURCE_ROOT.rglob("*.py"):
            if "vendor" in path.parts:
                continue
            relative = path.relative_to(SOURCE_ROOT).as_posix()
            tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
            has_direct_send = any(
                isinstance(node, ast.Call)
                and isinstance(node.func, ast.Attribute)
                and node.func.attr in direct_methods
                and isinstance(node.func.value, ast.Name)
                and node.func.value.id == "bot"
                for node in ast.walk(tree)
            )
            allowed = any(
                relative == prefix or relative.startswith(prefix + "/")
                for prefix in allowed_prefixes
            )
            if has_direct_send and not allowed:
                violations.append(relative)

        self.assertEqual(
            violations,
            [],
            "Direct Adapter sends outside migration allowlist: "
            + ", ".join(violations),
        )

    def test_web_and_broadcast_do_not_generate_qq_msg_seq(self) -> None:
        paths = (
            (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/adapters/web/messages.py',
            SOURCE_ROOT / "adapters" / "nonebot" / "broadcast.py",
        )
        violations = [
            path.relative_to(SOURCE_ROOT).as_posix()
            for path in paths
            if "msg_seq=" in path.read_text(encoding="utf-8")
        ]
        self.assertEqual(violations, [])

    def test_runtime_http_calls_use_central_client_or_documented_protocols(self) -> None:
        checked = (
            'features/admin/presentation/empty_fallback.py',
            'features/entertainment/presentation/mod/anime_reaction.py',
            'features/entertainment/presentation/mod/music_utils.py',
            'features/info/draw_changelog.py',
            "infrastructure/http/external_api.py",
            'adapters/web/core.py',
            'adapters/web/messages.py',
        )
        forbidden = ("requests.get(", "requests.post(", "httpx.AsyncClient(", "aiohttp.ClientSession(")
        violations = []
        for relative in checked:
            source = (SOURCE_ROOT / relative).read_text(encoding="utf-8")
            if any(token in source for token in forbidden):
                violations.append(relative)
        self.assertEqual(violations, [])

    def test_high_risk_mutable_json_uses_central_store(self) -> None:
        checked = (
            "features/compensation/presentation/common.py",
            "features/compensation/presentation/invitation.py",
            "features/interactive/presentation/interactive_commands.py",
            "features/activity/presentation/activity_config.py",
            "features/base/presentation/xiangyuan.py",
            "features/entertainment/presentation/mod/gomoku.py",
            "features/entertainment/presentation/mod/half_ten.py",
            "features/entertainment/presentation/mod/minesweeper.py",
            "features/sect/sectconfig.py",
            "features/work/reward_data_source.py",
        )
        violations = []
        for relative in checked:
            source = (SOURCE_ROOT / relative).read_text(encoding="utf-8")
            tree = ast.parse(source, filename=relative)
            direct_calls = [
                node.lineno
                for node in ast.walk(tree)
                if isinstance(node, ast.Call)
                and isinstance(node.func, ast.Attribute)
                and isinstance(node.func.value, ast.Name)
                and node.func.value.id == "json"
                and node.func.attr in {"load", "dump"}
            ]
            if relative == "features/activity/presentation/activity_config.py":
                direct_calls = [
                    line for line in direct_calls
                    if line != next(
                        child.lineno
                        for node in tree.body
                        if isinstance(node, ast.FunctionDef)
                        and node.name == "_load_default_config"
                        for child in ast.walk(node)
                        if isinstance(child, ast.Call)
                        and isinstance(child.func, ast.Attribute)
                        and child.func.attr == "load"
                    )
                ]
            if direct_calls:
                violations.append(f"{relative}:{direct_calls}")
        self.assertEqual(violations, [])

    def test_illusion_state_uses_central_json_store(self) -> None:
        source = (
            (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/illusion/presentation/IllusionData.py'
        ).read_text(encoding="utf-8")
        self.assertNotIn("json.load(", source)
        self.assertNotIn("json.dump(", source)
        self.assertIn("update_json_file(", source)

    def test_xianshi_purchase_uses_transactional_service(self) -> None:
        trade_root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/trade'
        command_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/trade/presentation/trade_commands.py').read_text(encoding="utf-8")
        repository_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/trade/trade_repository.py').read_text(encoding="utf-8")
        feature_repository_source = (
            SOURCE_ROOT / "features" / "trade" / "repository.py"
        ).read_text(encoding="utf-8")
        legacy_transaction_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/trade/presentation/transaction_service.py').read_text(
            encoding="utf-8"
        )
        self.assertIn("trade_application.purchase(", command_source)
        self.assertNotIn("_xianshi_purchase_service().purchase(", command_source)
        self.assertNotIn("xianshi_buy_refund", command_source)
        self.assertIn("BEGIN IMMEDIATE", repository_source)
        self.assertIn("xianshi_operations", repository_source)
        self.assertIn("XianshiPurchaseSqlRepository", feature_repository_source)
        purchase_repository_source = (
            SOURCE_ROOT / "features" / "trade" / "xianshi_purchase_repository.py"
        ).read_text(encoding="utf-8")
        self.assertIn("class XianshiPurchaseSqlRepository", purchase_repository_source)
        self.assertIn("DatabaseUnitOfWork(self.database, immediate=True)", purchase_repository_source)
        self.assertNotIn("xiuxian_trade.repository", purchase_repository_source)
        self.assertNotIn("XianshiPurchaseService", feature_repository_source)
        self.assertNotIn("class XianshiPurchaseService", legacy_transaction_source)
        self.assertIn("GuishiDepositSqlRepository(", feature_repository_source)
        self.assertIn("GuishiWithdrawSqlRepository(", feature_repository_source)
        self.assertNotIn("GuishiStoneService", feature_repository_source)
        self.assertNotIn("class GuishiStoneService", legacy_transaction_source)
        rollback_source = (
            SOURCE_ROOT / "compatibility" / "legacy_guishi_stone.py"
        ).read_text(encoding="utf-8")
        compatibility_shim = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/trade/guishi_stone_service.py').read_text(
            encoding="utf-8"
        )
        self.assertIn("class LegacyGuishiStoneService", rollback_source)
        self.assertIn("LegacyGuishiStoneService as GuishiStoneService", compatibility_shim)

    def test_guishi_deposit_uses_feature_repository(self) -> None:
        trade_root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/trade'
        command_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/trade/presentation/trade_commands.py').read_text(encoding="utf-8")
        repository_source = (
            SOURCE_ROOT / "features" / "trade" / "guishi_deposit_repository.py"
        ).read_text(
            encoding="utf-8"
        )
        start = command_source.index("async def guishi_deposit_(")
        end = command_source.index("@guishi_take_item.handle", start)
        command = command_source[start:end]

        self.assertIn("trade_application.guishi_deposit(", command)
        self.assertNotIn("_guishi_stone_service().deposit(", command)
        self.assertIn("trade_application.guishi_withdraw(", command)
        self.assertNotIn("_guishi_stone_service().withdraw(", command)
        self.assertIn("trade_application.guishi_qiugou(", command)
        self.assertNotIn("xianshi_repository.create_guishi_qiugou_order(", command)
        self.assertIn("trade_application.guishi_baitan(", command)
        self.assertNotIn("xianshi_repository.create_guishi_baitan_order(", command)
        cancel_qiugou_start = command_source.index("async def guishi_cancel_qiugou_")
        cancel_qiugou = command_source[
            cancel_qiugou_start : command_source.index("@guishi_baitan.handle", cancel_qiugou_start)
        ]
        self.assertIn("trade_application.guishi_cancel_qiugou(", cancel_qiugou)
        self.assertNotIn("xianshi_repository.clear_guishi_qiugou_order(", cancel_qiugou)
        shoutan_start = command_source.index("async def guishi_shoutan_")
        shoutan = command_source[
            shoutan_start : command_source.index("@guishi_take_item.handle", shoutan_start)
        ]
        self.assertIn("trade_application.guishi_cancel_baitan(", shoutan)
        self.assertNotIn("xianshi_repository.clear_expired_guishi_order(", shoutan)
        self.assertNotIn("sql_message.try_update_ls(", command)
        self.assertNotIn("trade_manager.try_update_stored_stone(", command)
        self.assertIn("attach_database", repository_source)
        self.assertIn("immediate=True", repository_source)
        self.assertIn("trade_guishi_deposit_operations", repository_source)

    def test_auction_queue_uses_transactional_service(self) -> None:
        trade_root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/trade'
        command_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/trade/presentation/trade_commands.py').read_text(encoding="utf-8")
        repository_source = (
            SOURCE_ROOT / "features" / "auction" / "queue_repository.py"
        ).read_text(encoding="utf-8")
        legacy_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/trade/presentation/transaction_service.py').read_text(encoding="utf-8")
        compatibility_source = (
            SOURCE_ROOT / "compatibility" / "legacy_trade_auction_queue.py"
        ).read_text(encoding="utf-8")
        start = command_source.index("async def auction_add_(")
        end = command_source.index("@my_auction.handle", start)
        command = command_source[start:end]

        self.assertIn("_auction_queue_application().enqueue(", command)
        self.assertIn("_auction_queue_application().dequeue(", command)
        self.assertNotIn("_auction_queue_service().enqueue(", command)
        self.assertNotIn("_auction_queue_service().dequeue(", command)
        self.assertNotIn("sql_message.consume_trade_item(", command)
        self.assertNotIn("trade_manager.add_player_auction_item(", command)
        self.assertNotIn("trade_manager.claim_player_auction_item(", command)
        self.assertNotIn("sql_message.send_back(", command)
        self.assertIn("attach_database", repository_source)
        self.assertIn("immediate=True", repository_source)
        self.assertIn("auction_queue_operations", repository_source)
        self.assertNotIn("class AuctionQueueService:", legacy_source)
        compatibility_service = compatibility_source
        self.assertIn("AuctionQueueSqlRepository", compatibility_service)
        self.assertNotIn("CREATE TABLE", compatibility_service)
        self.assertNotIn("ATTACH DATABASE", compatibility_service)

    def test_guishi_take_item_uses_atomic_repository_flow(self) -> None:
        trade_root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/trade'
        command_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/trade/presentation/trade_commands.py').read_text(encoding="utf-8")
        repository_source = (
            SOURCE_ROOT / "features" / "trade" / "guishi_take_repository.py"
        ).read_text(encoding="utf-8")
        start = command_source.index("async def guishi_take_item_(")
        end = command_source.index("@guishi_info.handle", start)
        command = command_source[start:end]

        self.assertIn("trade_application.guishi_take_stored_item(", command)
        self.assertNotIn("xianshi_repository.take_guishi_stored_item(", command)
        self.assertNotIn("trade_manager.remove_stored_item(", command)
        self.assertNotIn("sql_message.send_back(", command)
        self.assertIn("attach_database", repository_source)
        self.assertIn("immediate=True", repository_source)
        self.assertIn("guishi_take_item_operations", repository_source)
        legacy_repository = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/trade/trade_repository.py').read_text(encoding="utf-8")
        take_start = legacy_repository.index("    def take_guishi_stored_item(")
        take_end = legacy_repository.index("    def create_guishi_qiugou_order(", take_start)
        compatibility_method = legacy_repository[take_start:take_end]
        self.assertIn("GuishiStoredItemTakeSqlRepository", compatibility_method)
        self.assertNotIn("CREATE TABLE", compatibility_method)

    def test_guishi_projection_reads_use_feature_owned_read_only_repository(self) -> None:
        command_source = (
            (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/trade/presentation/trade_commands.py'
        ).read_text(encoding="utf-8")
        repository_source = (
            SOURCE_ROOT / "features" / "trade" / "guishi_query_repository.py"
        ).read_text(encoding="utf-8")

        self.assertIn("trade_application.guishi_get_orders(", command_source)
        self.assertIn("trade_application.guishi_get_account(", command_source)
        self.assertNotIn("_trade_manager().get_guishi_orders(", command_source)
        self.assertNotIn("_trade_manager().get_stored_stone(", command_source)
        self.assertNotIn("_trade_manager().get_stored_items(", command_source)
        self.assertIn("DatabaseUnitOfWork(self.database, read_only=True)", repository_source)
        self.assertNotIn("CREATE TABLE", repository_source)

    def test_guishi_expired_cleanup_uses_feature_application(self) -> None:
        trade_root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/trade'
        command_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/trade/presentation/trade_commands.py').read_text(encoding="utf-8")
        job_start = command_source.index("async def clear_expired_baitan_orders_job")
        job = command_source[job_start : command_source.index("@auction_view.handle", job_start)]
        clear_start = command_source.index("async def clear_all_guishi_")
        clear_all = command_source[
            clear_start : command_source.index("async def process_guishi_transactions", clear_start)
        ]
        repository = (
            SOURCE_ROOT / "features" / "trade" / "guishi_expired_repository.py"
        ).read_text(encoding="utf-8")
        self.assertIn("trade_application.guishi_clear_expired_baitan(", job)
        self.assertIn("trade_application.guishi_clear_expired_baitan(", clear_all)
        self.assertNotIn("xianshi_repository.clear_expired_guishi_order(", job)
        self.assertNotIn("xianshi_repository.clear_expired_guishi_order(", clear_all)
        self.assertIn("immediate=True", repository)
        self.assertIn("guishi_expired_order_operations", repository)

    def test_ordinary_fast_and_system_xianshi_listing_use_feature_service(self) -> None:
        trade_root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/trade'
        command_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/trade/presentation/trade_commands.py').read_text(encoding="utf-8")
        listing_repository = (
            SOURCE_ROOT / "features" / "trade" / "xianshi_listing_repository.py"
        ).read_text(encoding="utf-8")
        ordinary_start = command_source.index("async def xian_shop_add_(")
        ordinary = command_source[
            ordinary_start : command_source.index(
                "@xianshi_auto_add.handle", ordinary_start
            )
        ]
        self.assertIn("trade_application.xianshi_list_items(", ordinary)
        self.assertNotIn("xianshi_repository.add_xianshi_items(", ordinary)

        fast_start = command_source.index("async def xianshi_fast_add_(")
        fast = command_source[
            fast_start : command_source.index("@xiuxian_shop_view.handle", fast_start)
        ]
        self.assertIn("trade_application.xianshi_list_items(", fast)
        self.assertNotIn("xianshi_repository.add_xianshi_items(", fast)
        self.assertIn("stamina_cost=10", fast)
        self.assertNotIn("spend_stone_and_consume_trade_items(", fast)
        self.assertNotIn("sql_message.send_back(", fast)

        system_start = command_source.index("async def xian_shop_added_by_admin_(")
        system = command_source[
            system_start : command_source.index(
                "@xian_shop_remove_by_admin.handle", system_start
            )
        ]
        self.assertIn("trade_application.xianshi_list_system_item(", system)
        self.assertNotIn("xianshi_repository.add_xianshi_item(", system)
        self.assertIn("immediate=True", listing_repository)
        self.assertIn("def list_system_item(", listing_repository)
        self.assertIn("xianshi_listing_operations", listing_repository)

    def test_xianshi_auto_listing_uses_feature_plan_service(self) -> None:
        trade_root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/trade'
        command_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/trade/presentation/trade_commands.py').read_text(encoding="utf-8")
        repository_source = (
            SOURCE_ROOT / "features" / "trade" / "xianshi_plan_listing_repository.py"
        ).read_text(encoding="utf-8")
        start = command_source.index("async def xianshi_auto_add_(")
        end = command_source.index("@xianshi_fast_add.handle", start)
        command = command_source[start:end]

        self.assertIn("trade_application.xianshi_list_plan(", command)
        self.assertNotIn("xianshi_repository.add_xianshi_plan_items(", command)
        self.assertIn("stamina_cost=30", command)
        self.assertNotIn("spend_stone_and_consume_trade_items(", command)
        self.assertNotIn("sql_message.send_back(", command)
        self.assertIn("immediate=True", repository_source)
        self.assertIn("xianshi_plan_listing_operations", repository_source)

    def test_main_database_package_rewards_use_transactional_service(self) -> None:
        back_root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back'
        command_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back/presentation/back_commands.py').read_text(encoding="utf-8")
        legacy_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back/transaction_service.py').read_text(encoding="utf-8")
        service_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back/package_reward_service.py').read_text(
            encoding="utf-8"
        )
        compatibility_source = (
            SOURCE_ROOT / "compatibility" / "legacy_back_package_reward.py"
        ).read_text(encoding="utf-8")
        rollback_repository_source = (
            SOURCE_ROOT / "features" / "back" / "repository.py"
        ).read_text(encoding="utf-8")
        start = command_source.index("if goods_type == \"礼包\":")
        end = command_source.index("elif goods_type == \"装备\":", start)
        command = command_source[start:end]

        self.assertIn("package_reward_application.open_package(", command)
        self.assertIn("if accessory_need == 0:", command)
        self.assertIn("BEGIN IMMEDIATE", service_source)
        self.assertIn("package_reward_operations", service_source)
        self.assertNotIn("class PackageRewardService", legacy_source)
        self.assertIn("class PackageRewardService", compatibility_source)
        self.assertIn("legacy_back_package_reward import", service_source)
        self.assertIn("legacy_back_package_reward import PackageRewardService", rollback_repository_source)

    def test_accessory_package_compatibility_wrapper_is_isolated(self) -> None:
        back_root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back'
        legacy_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back/transaction_service.py').read_text(encoding="utf-8")
        compatibility_source = (
            SOURCE_ROOT / "compatibility" / "legacy_back_accessory_package.py"
        ).read_text(encoding="utf-8")
        repository_source = (
            SOURCE_ROOT / "features" / "back" / "repository.py"
        ).read_text(encoding="utf-8")

        self.assertNotIn("class AccessoryPackageService", legacy_source)
        self.assertIn("class AccessoryPackageService", compatibility_source)
        self.assertIn(
            "legacy_back_accessory_package import AccessoryPackageService",
            repository_source,
        )

    def test_accessory_transaction_compatibility_wrapper_is_isolated(self) -> None:
        back_root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back'
        legacy_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back/transaction_service.py').read_text(encoding="utf-8")
        compatibility_source = (
            SOURCE_ROOT / "compatibility" / "legacy_back_accessory_transaction.py"
        ).read_text(encoding="utf-8")
        accessory_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back/presentation/accessory.py').read_text(encoding="utf-8")
        repository_source = (
            SOURCE_ROOT / "features" / "back" / "repository.py"
        ).read_text(encoding="utf-8")

        self.assertNotIn("class AccessoryTransactionService", legacy_source)
        self.assertIn("class AccessoryTransactionService", compatibility_source)
        self.assertIn(
            "legacy_back_accessory_transaction import AccessoryTransactionService",
            accessory_source,
        )
        self.assertIn(
            "legacy_back_accessory_transaction import AccessoryTransactionService",
            repository_source,
        )

    def test_main_package_reward_handler_uses_lifecycle_application(self) -> None:
        back_root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back'
        command_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back/presentation/back_commands.py').read_text(encoding="utf-8")
        handler = command_source[
            command_source.index('if goods_type == "礼包":'):
            command_source.index('elif goods_type == "装备":')
        ]

        self.assertIn("configure_package_reward_application", command_source)
        self.assertIn("package_reward_application.open_package(", handler)
        self.assertNotIn("back_application.open_package(", handler)
        self.assertNotIn("_package_reward_service()", handler)

    def test_pet_egg_compatibility_wrapper_is_isolated(self) -> None:
        back_root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back'
        legacy_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back/transaction_service.py').read_text(encoding="utf-8")
        compatibility_source = (
            SOURCE_ROOT / "compatibility" / "legacy_back_pet_egg.py"
        ).read_text(encoding="utf-8")
        repository_source = (
            SOURCE_ROOT / "features" / "back" / "repository.py"
        ).read_text(encoding="utf-8")
        facade_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back/presentation/back_commands.py').read_text(encoding="utf-8")

        self.assertNotIn("class BatchItemUseService", legacy_source)
        self.assertIn("class BatchItemUseService", compatibility_source)
        self.assertIn("legacy_back_pet_egg import BatchItemUseService", repository_source)
        self.assertIn("legacy_back_pet_egg import BatchItemUseService", facade_source)

    def test_backpack_repair_compatibility_wrapper_is_isolated(self) -> None:
        back_root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back'
        legacy_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back/transaction_service.py').read_text(encoding="utf-8")
        compatibility_source = (
            SOURCE_ROOT / "compatibility" / "legacy_back_repair.py"
        ).read_text(encoding="utf-8")
        repository_source = (
            SOURCE_ROOT / "features" / "back" / "repository.py"
        ).read_text(encoding="utf-8")
        facade_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back/presentation/back_commands.py').read_text(encoding="utf-8")

        self.assertNotIn("class BackpackRepairService", legacy_source)
        self.assertIn("class BackpackRepairService", compatibility_source)
        self.assertIn("legacy_back_repair import BackpackRepairService", repository_source)
        self.assertIn("legacy_back_repair import BackpackRepairService", facade_source)

    def test_back_facade_does_not_construct_unused_player_manager(self) -> None:
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back/presentation/back_commands.py').read_text(
            encoding="utf-8"
        )
        self.assertNotIn("PlayerDataManager", source)
        self.assertNotIn("player_data_manager =", source)

    def test_dungeon_facade_does_not_construct_unused_player_manager(self) -> None:
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/dungeon/presentation/dungeon_commands.py').read_text(
            encoding="utf-8"
        )
        self.assertNotIn("PlayerDataManager", source)
        self.assertNotIn("\n    player_data =", source)

    def test_title_facade_does_not_construct_unused_player_manager(self) -> None:
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/title/presentation/title_commands.py').read_text(
            encoding="utf-8"
        )
        self.assertNotIn("PlayerDataManager", source)
        self.assertNotIn("player_data_manager =", source)

    def test_user_info_facade_does_not_construct_unused_player_manager(self) -> None:
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/info/presentation/user_info.py').read_text(
            encoding="utf-8"
        )
        self.assertNotIn("PlayerDataManager", source)
        self.assertNotIn("player_data_manager =", source)

    def test_dungeon_team_manager_does_not_construct_unused_sql_manager(self) -> None:
        source = (
            (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/dungeon/presentation/team_manager.py'
        ).read_text(encoding="utf-8")
        self.assertNotIn("XiuxianDateManage", source)
        self.assertNotIn("sql_message =", source)

    def test_past_life_facade_does_not_construct_unused_player_manager(self) -> None:
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/past_life/presentation/past_life_commands.py').read_text(
            encoding="utf-8"
        )
        self.assertNotIn("PlayerDataManager", source)
        self.assertNotIn("player_data_manager =", source)

    def test_past_life_limit_defers_player_manager_construction(self) -> None:
        source = (
            (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/past_life/past_life_limit.py'
        ).read_text(encoding="utf-8")
        self.assertIn("_player_data_manager_instance = None", source)
        self.assertIn("def _player_data_manager(", source)
        self.assertIn("_player_data_manager().get_fields(", source)
        self.assertNotIn("player_data_manager = PlayerDataManager()", source)

    def test_past_life_events_defers_sql_manager_construction(self) -> None:
        source = (
            (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/past_life/past_life_events.py'
        ).read_text(encoding="utf-8")
        self.assertIn("_sql_message_instance = None", source)
        self.assertIn("def _sql_message(", source)
        self.assertNotIn("sql_message = XiuxianDateManage()", source)

    def test_past_life_events_defers_item_catalog_construction(self) -> None:
        source = (
            (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/past_life/past_life_events.py'
        ).read_text(encoding="utf-8")
        self.assertIn("_items_instance = None", source)
        self.assertIn("def _items(", source)
        self.assertNotIn("items = Items()", source)
        self.assertIn("_items().get_random_id_list_by_rank_and_item_type(", source)

    def test_rift_facade_reads_cooldown_through_application(self) -> None:
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/rift/presentation/rift_commands.py').read_text(
            encoding="utf-8"
        )
        self.assertIn("rift_application = RiftApplication(", source)
        self.assertIn("rift_application.read_cooldown(", source)
        self.assertNotIn("XiuxianDateManage()", source)

    def test_work_handle_uses_supplied_profile_snapshot(self) -> None:
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/work/work_handle.py').read_text(
            encoding="utf-8"
        )
        self.assertIn("workmake(level, exp, level,", source)
        self.assertNotIn("XiuxianDateManage", source)
        self.assertNotIn("get_user_info_with_id", source)

    def test_work_refresh_defaults_to_feature_repository_without_request_ddl(self) -> None:
        facade = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/work/presentation/work_commands.py').read_text(
            encoding="utf-8"
        )
        repository = (SOURCE_ROOT / "features" / "work" / "refresh_repository.py").read_text(
            encoding="utf-8"
        )
        projection = (
            (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/work/reward_data_source.py'
        ).read_text(encoding="utf-8")
        self.assertIn("work_refresh_application.refresh(", facade)
        self.assertIn("work_refresh_application.get_result(", facade)
        self.assertNotIn("WorkRefreshSettlementService", facade)
        self.assertNotIn("CREATE TABLE", repository)
        self.assertNotIn("ALTER TABLE", repository)
        self.assertNotIn("CREATE TABLE", projection)
        self.assertNotIn("ALTER TABLE", projection)

    def test_work_abort_cleanup_defaults_to_feature_repository_without_request_ddl(self) -> None:
        facade = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/work/presentation/work_commands.py').read_text(
            encoding="utf-8"
        )
        repository = (SOURCE_ROOT / "features" / "work" / "abort_cleanup_repository.py").read_text(
            encoding="utf-8"
        )
        transaction = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/work/transaction_service.py').read_text(
            encoding="utf-8"
        )
        legacy = (SOURCE_ROOT / "compatibility" / "legacy_work_abort_cleanup.py").read_text(
            encoding="utf-8"
        )
        self.assertEqual(facade.count("work_abort_cleanup_application.cleanup("), 3)
        self.assertNotIn("WorkAbortCleanupService", facade)
        self.assertNotIn("_work_abort_cleanup_service", facade)
        self.assertNotIn("CREATE TABLE", repository)
        self.assertNotIn("ALTER TABLE", repository)
        self.assertNotIn("class WorkAbortCleanupService", transaction)
        self.assertIn("class WorkAbortCleanupService", legacy)

    def test_work_claim_schema_is_prepared_by_startup_migration(self) -> None:
        repository = (SOURCE_ROOT / "features" / "work" / "claim_repository.py").read_text(
            encoding="utf-8"
        )
        migrations = (SOURCE_ROOT / "features" / "work" / "migrations.py").read_text(
            encoding="utf-8"
        )
        plugin = (SOURCE_ROOT / "plugin.py").read_text(encoding="utf-8")
        facade = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/work/presentation/work_commands.py').read_text(
            encoding="utf-8"
        )
        self.assertIn("work_claim_application.claim(", facade)
        self.assertNotIn("CREATE TABLE", repository)
        self.assertNotIn("ALTER TABLE", repository)
        self.assertIn("def apply_work_claim_operations(", migrations)
        self.assertIn('Migration("work.007", "work_claim_operations", apply_work_claim_operations)', plugin)

    def test_work_settlement_schema_is_prepared_by_startup_migration(self) -> None:
        repository = (SOURCE_ROOT / "features" / "work" / "settlement_repository.py").read_text(
            encoding="utf-8"
        )
        migrations = (SOURCE_ROOT / "features" / "work" / "migrations.py").read_text(
            encoding="utf-8"
        )
        plugin = (SOURCE_ROOT / "plugin.py").read_text(encoding="utf-8")
        self.assertNotIn("CREATE TABLE", repository)
        self.assertNotIn("ALTER TABLE", repository)
        self.assertIn("def apply_work_settlement_operations(", migrations)
        self.assertIn('Migration("work.008", "work_settlement_operations", apply_work_settlement_operations)', plugin)

    def test_work_settlement_legacy_service_is_compatibility_only(self) -> None:
        transaction = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/work/transaction_service.py').read_text(
            encoding="utf-8"
        )
        legacy = (SOURCE_ROOT / "compatibility" / "legacy_work_settlement.py").read_text(
            encoding="utf-8"
        )
        facade = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/work/presentation/work_commands.py').read_text(
            encoding="utf-8"
        )
        self.assertNotIn("WorkSettlementService", facade)
        self.assertNotIn("class WorkSettlementService", transaction)
        self.assertIn("legacy_work_settlement import", transaction)
        self.assertIn("class WorkSettlementService", legacy)

    def test_work_item_use_legacy_service_is_compatibility_only(self) -> None:
        transaction = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/work/transaction_service.py').read_text(
            encoding="utf-8"
        )
        legacy = (SOURCE_ROOT / "compatibility" / "legacy_work_item_use.py").read_text(
            encoding="utf-8"
        )
        facade = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/work/presentation/work_commands.py').read_text(
            encoding="utf-8"
        )
        self.assertNotIn("WorkItemUseService", facade)
        self.assertNotIn("class WorkItemUseService", transaction)
        self.assertIn("legacy_work_item_use import", transaction)
        self.assertIn("class WorkItemUseService", legacy)

    def test_work_daily_refresh_legacy_service_is_compatibility_only(self) -> None:
        transaction = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/work/transaction_service.py').read_text(
            encoding="utf-8"
        )
        legacy = (SOURCE_ROOT / "compatibility" / "legacy_work_daily_refresh_reset.py").read_text(
            encoding="utf-8"
        )
        facade = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/work/presentation/work_commands.py').read_text(
            encoding="utf-8"
        )
        self.assertNotIn("WorkDailyRefreshResetService", facade)
        self.assertNotIn("class WorkDailyRefreshResetService", transaction)
        self.assertIn("legacy_work_daily_refresh_reset import", transaction)
        self.assertIn("class WorkDailyRefreshResetService", legacy)

    def test_impart_facade_uses_feature_owned_sql_access(self) -> None:
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/impart/presentation/impart_commands.py').read_text(
            encoding="utf-8"
        )
        self.assertIn("def _impart_state(", source)
        self.assertIn("impart_application.state(", source)
        self.assertIn("impart_application.item_count(", source)
        self.assertNotIn("XiuxianDateManage", source)
        self.assertNotIn("_sql_message", source)

    def test_sect_utils_defers_sql_manager_construction(self) -> None:
        source = (SOURCE_ROOT / "features" / "sect" / "member_queries.py").read_text(
            encoding="utf-8"
        )
        self.assertIn("_sql_message_instance = None", source)
        self.assertIn("def _sql_message(", source)
        self.assertIn("manager = sql_message or _sql_message()", source)
        self.assertNotIn("_sql_message = XiuxianDateManage()", source)

    def test_compensation_common_defers_sql_manager_construction(self) -> None:
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/compensation/presentation/common.py').read_text(
            encoding="utf-8"
        )
        self.assertIn("_sql_message_instance = None", source)
        self.assertIn("def _sql_message(", source)
        self.assertIn("_economy_application().grant_stone(", source)
        self.assertIn("_sql_message().send_back(", source)
        self.assertNotIn("sql_message = XiuxianDateManage()", source)

    def test_accessory_package_rewards_use_attached_database_transaction(self) -> None:
        back_root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back'
        command_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back/presentation/back_commands.py').read_text(encoding="utf-8")
        service_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back/accessory_package_service.py').read_text(
            encoding="utf-8"
        )
        start = command_source.index("if goods_type == \"礼包\":")
        end = command_source.index("elif goods_type == \"装备\":", start)
        command = command_source[start:end]

        self.assertIn("back_application.accessory_package(", command)
        self.assertNotIn("sql_message.update_back_j(", command)
        self.assertNotIn("sql_message.send_back(", command)
        self.assertIn("ATTACH DATABASE", service_source)
        self.assertIn("BEGIN IMMEDIATE", service_source)
        self.assertIn("accessory_package_operations", service_source)

    def test_tianti_time_item_uses_attached_database_transaction(self) -> None:
        back_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back/presentation/back_commands.py').read_text(
            encoding="utf-8"
        )
        service_source = (
            (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/tianti/transaction_service.py'
        ).read_text(encoding="utf-8")
        start = back_source.index('if goods_info.get("buff_type") == "tianti_hp_time"')
        end = back_source.index("else:", start)
        command = back_source[start:end]

        self.assertIn("tianti_training_application.grant_item_tianti(", command)
        self.assertNotIn("datetime.now()", command)
        self.assertNotIn("tianti_manager.save_user_tianti_info(", command)
        self.assertNotIn("sql_message.update_back_j(", command)
        self.assertIn("ATTACH DATABASE", service_source)
        self.assertIn("BEGIN IMMEDIATE", service_source)
        self.assertIn("tianti_item_reward_operations", service_source)

    def test_tianti_stone_training_uses_attached_database_transaction(self) -> None:
        tianti_root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/tianti'
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/tianti/presentation/tianti_commands.py').read_text(encoding="utf-8")
        handler = source[source.index("@tianti_stone.handle"):source.index("@tianti_medicine_bath.handle")]
        self.assertIn("tianti_training_application.train(", handler)
        self.assertNotIn("\n    result = stone_training_service.train(", handler)
        self.assertNotIn("sql_message.update_ls(", handler)
        self.assertNotIn("tianti_manager.save_user_tianti_info(", handler)

        service_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/tianti/stone_training_service.py').read_text(encoding="utf-8")
        self.assertIn("ATTACH DATABASE", service_source)
        self.assertIn("BEGIN IMMEDIATE", service_source)
        self.assertIn("tianti_stone_training_operations", service_source)

    def test_tianti_medicine_bath_uses_attached_database_transaction(self) -> None:
        tianti_root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/tianti'
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/tianti/presentation/tianti_commands.py').read_text(encoding="utf-8")
        handler = source[
            source.index("@tianti_medicine_bath.handle"):source.index("@tianti_break.handle")
        ]
        self.assertIn("tianti_training_application.apply_bath(", handler)
        self.assertNotIn("\n    outcome = medicine_bath_service.apply(", handler)
        self.assertNotIn("sql_message.update_back_j(", handler)
        self.assertNotIn("tianti_manager.save_user_tianti_info(", handler)

        service_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/tianti/medicine_bath_service.py').read_text(encoding="utf-8")
        self.assertIn("ATTACH DATABASE", service_source)
        self.assertIn("BEGIN IMMEDIATE", service_source)
        self.assertIn("tianti_medicine_bath_operations", service_source)

    def test_tianti_breakthrough_uses_idempotent_transaction_service(self) -> None:
        tianti_root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/tianti'
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/tianti/presentation/tianti_commands.py').read_text(encoding="utf-8")
        handler = source[source.index("@tianti_break.handle"):source.index("@tianti_info.handle")]
        self.assertIn("tianti_training_application.breakthrough(", handler)
        self.assertIn("tianti_training_application.read_profile(user_id)", handler)
        self.assertNotIn("\n    result = tianti_breakthrough_service.attempt(", handler)
        self.assertNotIn("tianti_manager.get_user_tianti_info(user_id)", handler)
        self.assertNotIn("tianti_manager.save_user_tianti_info(", handler)

        service_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/tianti/breakthrough_service.py').read_text(encoding="utf-8")
        self.assertIn("BEGIN IMMEDIATE", service_source)
        self.assertIn("tianti_breakthrough_operations", service_source)

    def test_tianti_qiaoxue_uses_idempotent_transaction_service(self) -> None:
        tianti_root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/tianti'
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/tianti/presentation/tianti_commands.py').read_text(encoding="utf-8")
        handler = source[source.index("@tianti_chongqiao.handle"):source.index("def _effect_type_cn")]
        self.assertIn("tianti_training_application.open_qiaoxue(", handler)
        self.assertNotIn("\n    result = qiaoxue_service.open(", handler)
        self.assertNotIn("tianti_manager.save_user_tianti_info(", handler)

        service_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/tianti/qiaoxue_service.py').read_text(encoding="utf-8")
        self.assertIn("BEGIN IMMEDIATE", service_source)
        self.assertIn("tianti_qiaoxue_operations", service_source)

    def test_tianti_settlement_uses_idempotent_transaction_service(self) -> None:
        tianti_root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/tianti'
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/tianti/presentation/tianti_commands.py').read_text(encoding="utf-8")
        handler = source[source.index("@tianti_settle.handle"):source.index("@tianti_stone.handle")]
        self.assertIn("tianti_settlement_application.settle(", handler)
        self.assertNotIn("\n    result = tianti_settlement_service.settle(", handler)
        self.assertNotIn("tianti_manager.save_user_tianti_info(", handler)
        service_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/tianti/settlement_service.py').read_text(encoding="utf-8")
        self.assertIn("BEGIN IMMEDIATE", service_source)
        self.assertIn("tianti_settlement_operations", service_source)

    def test_tianti_profile_display_commands_are_read_only(self) -> None:
        source = (
            (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/tianti/presentation/tianti_commands.py'
        ).read_text(encoding="utf-8")
        status = source[source.index("@tianti_info.handle"):source.index("@tianti_chongqiao.handle")]
        qiaoxue = source[source.index("@tiqiao_info.handle"):source.index("@tianti_level_help.handle")]
        for handler in (status, qiaoxue):
            self.assertIn("tianti_training_application.read_profile(user_id)", handler)
            self.assertNotIn("tianti_manager.get_user_tianti_info(user_id)", handler)

    def test_tianti_facade_does_not_construct_legacy_sql_manager(self) -> None:
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/tianti/presentation/tianti_commands.py').read_text(
            encoding="utf-8"
        )
        self.assertNotIn("from ..xiuxian_utils.xiuxian2_handle import XiuxianDateManage", source)
        self.assertNotIn("sql_message = XiuxianDateManage()", source)

    def test_sect_fairyland_claim_uses_transactional_service(self) -> None:
        sect_root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/sect'
        command_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/sect/presentation/sect_commands.py').read_text(encoding="utf-8")
        service_source = (
            SOURCE_ROOT / "compatibility" / "legacy_sect_fairyland_claim.py"
        ).read_text(encoding="utf-8")
        repository_source = (
            SOURCE_ROOT / "features" / "sect_fairyland" / "claim_repository.py"
        ).read_text(encoding="utf-8")
        start = command_source.index("async def sect_fairyland_claim_(")
        end = command_source.index("@sect_elixir_room_make.handle", start)
        command = command_source[start:end]

        self.assertIn("sect_fairyland_application.claim(", command)
        self.assertNotIn("\n    outcome = fairyland_claim_service.claim(", command)
        self.assertNotIn("tianti_manager.save_user_tianti_info(", command)
        self.assertNotIn("_set_fairyland_last_claim(", command)
        self.assertIn("BEGIN IMMEDIATE", service_source)
        self.assertIn("sect_fairyland_claim_operations", service_source)
        self.assertIn("DatabaseUnitOfWork(self.player_database, immediate=True)", repository_source)
        self.assertIn("sect_fairyland_claim_days", repository_source)
        self.assertNotIn("CREATE TABLE", repository_source)
        self.assertNotIn("ALTER TABLE", repository_source)

    def test_sect_fairyland_default_application_does_not_construct_legacy_repository(self) -> None:
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/sect/presentation/sect_commands.py').read_text(encoding="utf-8")
        self.assertIn("sect_fairyland_application = SectFairylandApplication(", source)
        self.assertNotIn("LegacySectFairylandRepository", source)
        self.assertNotIn("repository=LegacySectFairylandRepository", source)

    def test_work_default_applications_do_not_construct_legacy_repositories(self) -> None:
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/work/presentation/work_commands.py').read_text(encoding="utf-8")
        self.assertIn("work_claim_application = WorkClaimApplication(", source)
        self.assertIn("work_settlement_application = WorkSettlementApplication(", source)
        self.assertNotIn("LegacyWorkClaimRepository", source)
        self.assertNotIn("LegacyWorkSettlementRepository", source)
        plugin_source = (SOURCE_ROOT / "plugin.py").read_text(encoding="utf-8")
        self.assertNotIn("from .features.work.repository import LegacyWorkClaimRepository", plugin_source)
        self.assertNotIn("repository=LegacyWorkClaimRepository", plugin_source)

    def test_base_default_application_does_not_construct_legacy_repository(self) -> None:
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/base/presentation/base_commands.py').read_text(encoding="utf-8")
        self.assertIn("base_application = BaseApplication(", source)
        self.assertNotIn("LegacyBaseRepository", source)
        self.assertNotIn("repository=LegacyBaseRepository", source)

    def test_xianshi_removal_uses_feature_application_flow(self) -> None:
        trade_root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/trade'
        command_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/trade/presentation/trade_commands.py').read_text(encoding="utf-8")
        repository_source = (SOURCE_ROOT / "features" / "trade" / "xianshi_removal_repository.py").read_text(encoding="utf-8")
        admin_start = command_source.index("async def xian_shop_remove_by_admin_")
        admin = command_source[admin_start : command_source.index("# --- 鬼市命令处理 ---", admin_start)]
        clear_start = command_source.index("async def xian_shop_off_all_")
        clear = command_source[clear_start : command_source.index("@xian_shop_added_by_admin.handle", clear_start)]
        user_start = command_source.index("async def xian_shop_remove_")
        user = command_source[user_start : command_source.index("@xian_buy.handle", user_start)]

        self.assertIn("trade_application.xianshi_remove_listing(", admin)
        self.assertIn("trade_application.xianshi_clear_all(", clear)
        self.assertIn("trade_application.xianshi_remove_by_name(", user)
        self.assertNotIn("xianshi_repository.remove_xianshi_listing(", admin)
        self.assertNotIn("xianshi_repository.clear_all_xianshi_listings(", clear)
        self.assertNotIn("xianshi_repository.remove_xianshi_by_name(", user)
        self.assertIn("immediate=True", repository_source)
        self.assertIn("xianshi_removal_operations", repository_source)
        self.assertIn("xianshi_clear_operations", repository_source)
        self.assertIn("xianshi_name_removal_operations", repository_source)

    def test_equipment_change_uses_transactional_service(self) -> None:
        back_root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back'
        command_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back/presentation/back_commands.py').read_text(encoding="utf-8")
        service_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back/equipment_service.py').read_text(encoding="utf-8")
        legacy_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back/transaction_service.py').read_text(encoding="utf-8")
        compatibility_source = (
            SOURCE_ROOT / "compatibility" / "legacy_back_equipment.py"
        ).read_text(encoding="utf-8")
        repository_source = (
            SOURCE_ROOT / "features" / "back" / "repository.py"
        ).read_text(encoding="utf-8")
        self.assertEqual(command_source.count("_equipment_service().change("), 0)
        self.assertGreaterEqual(command_source.count("back_application.change_equipment("), 2)
        self.assertIn("BEGIN IMMEDIATE", service_source)
        self.assertIn("equipment_operations", service_source)
        self.assertNotIn("class EquipmentService", legacy_source)
        self.assertIn("class EquipmentService", compatibility_source)
        self.assertIn("legacy_back_equipment import EquipmentService", service_source)
        self.assertIn("legacy_back_equipment import EquipmentService", repository_source)

    def test_stone_rewards_use_transactional_service(self) -> None:
        back_root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back'
        command_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back/presentation/back_commands.py').read_text(encoding="utf-8")
        repository_source = (SOURCE_ROOT / "features" / "back" / "stone_reward_repository.py").read_text(encoding="utf-8")
        spirit_start = command_source.index("async def use_spirit_stone_bag(")
        spirit_handler = command_source[spirit_start:command_source.index("async def use_tianji_stone_trigger(", spirit_start)]
        tianji_start = command_source.index("async def use_tianji_stone_trigger(")
        tianji_handler = command_source[tianji_start:command_source.index("async def use_three_cultivation_pill(", tianji_start)]

        self.assertIn("back_application.stone_reward(", spirit_handler)
        self.assertIn("back_application.stone_reward(", tianji_handler)
        self.assertNotIn("_stone_reward_service().apply(", command_source)
        self.assertNotIn("sql_message.update_ls(", spirit_handler + tianji_handler)
        self.assertIn("immediate=True", repository_source)
        self.assertIn("stone_item_reward_operations", repository_source)

    def test_alchemy_uses_feature_application(self) -> None:
        back_root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back'
        command_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back/presentation/back_commands.py').read_text(encoding="utf-8")
        legacy_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back/transaction_service.py').read_text(encoding="utf-8")
        compatibility_source = (
            SOURCE_ROOT / "compatibility" / "legacy_back_alchemy.py"
        ).read_text(encoding="utf-8")
        rollback_repository_source = (
            SOURCE_ROOT / "features" / "back" / "repository.py"
        ).read_text(encoding="utf-8")
        repository_source = (SOURCE_ROOT / "features" / "back" / "alchemy_repository.py").read_text(encoding="utf-8")
        single_start = command_source.index("async def goods_re_root_(")
        single_handler = command_source[single_start:command_source.index("@fast_alchemy.handle", single_start)]
        fast_start = command_source.index("async def fast_alchemy_(")
        fast_handler = command_source[fast_start:command_source.index("async def use_item_", fast_start)]

        self.assertGreaterEqual(
            (single_handler + fast_handler).count("back_application.alchemy("), 3
        )
        self.assertEqual(
            (single_handler + fast_handler).count("operation_id=_alchemy_operation_id("), 3
        )
        self.assertNotIn("alchemy_service.apply(", command_source)
        self.assertNotIn("sql_message.update_ls(", single_handler + fast_handler)
        self.assertIn("configure_back_application", command_source)
        self.assertNotIn("class AlchemyService", legacy_source)
        self.assertIn("class AlchemyService", compatibility_source)
        self.assertIn("legacy_back_alchemy import AlchemyService", command_source)
        self.assertIn("legacy_back_alchemy import AlchemyService", rollback_repository_source)
        self.assertIn("immediate=True", repository_source)
        self.assertIn("alchemy_operations", repository_source)

    def test_skill_learning_uses_transactional_service(self) -> None:
        back_root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back'
        command_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back/presentation/back_commands.py').read_text(encoding="utf-8")
        repository_source = (SOURCE_ROOT / "features" / "back" / "skill_learning_repository.py").read_text(
            encoding="utf-8"
        )
        start = command_source.index("async def confirm_use_(")
        end = command_source.index("@use_item.handle", start)
        command = command_source[start:end]

        self.assertIn("back_application.learn_skill(", command)
        self.assertIn("operation_id=_skill_learning_operation_id(", command)
        self.assertNotIn("sql_message.update_back_j(", command)
        self.assertNotIn("updata_user_", command)
        self.assertIn("immediate=True", repository_source)
        self.assertIn("skill_learning_operations", repository_source)

    def test_skill_confirmation_cache_is_bounded_without_per_invite_tasks(self) -> None:
        command_source = (
            (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back/presentation/back_commands.py'
        ).read_text(encoding="utf-8")
        cache_source = (
            SOURCE_ROOT / "features" / "back" / "skill_confirmation_cache.py"
        ).read_text(encoding="utf-8")
        start = command_source.index("async def confirm_use_(")
        end = command_source.index("@use_item.handle", start)
        confirmation_handler = command_source[start:end]
        expiry_start = command_source.index("async def _expire_confirm_use_cache()")
        expiry_end = command_source.index("@confirm_use.handle", expiry_start)
        expiry_task = command_source[expiry_start:expiry_end]

        self.assertIn(
            "SkillConfirmationCache(max_entries=2048, ttl_seconds=30)",
            command_source,
        )
        self.assertIn("OrderedDict", cache_source)
        self.assertIn("expires_at=now + self._ttl_seconds", cache_source)
        self.assertIn("asyncio.create_task(_expire_confirm_use_cache())", command_source)
        self.assertNotIn("expire_confirm_use_invite", command_source)
        self.assertNotIn("bot", expiry_task)
        self.assertNotIn("event", expiry_task)
        self.assertIn("confirm_use_cache.get(str(user_id))", confirmation_handler)
        self.assertIn(
            "expected_invite_id=data.invite_id", confirmation_handler
        )

    def test_skill_learning_compatibility_wrapper_is_isolated(self) -> None:
        back_root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back'
        legacy_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back/transaction_service.py').read_text(encoding="utf-8")
        compatibility_source = (
            SOURCE_ROOT / "compatibility" / "legacy_back_skill_learning.py"
        ).read_text(encoding="utf-8")
        facade_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back/presentation/back_commands.py').read_text(encoding="utf-8")
        service_facade_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back/skill_learning_service.py').read_text(
            encoding="utf-8"
        )
        repository_source = (
            SOURCE_ROOT / "features" / "back" / "repository.py"
        ).read_text(encoding="utf-8")

        self.assertNotIn("class SkillLearningService", legacy_source)
        self.assertIn("class SkillLearningService", compatibility_source)
        self.assertIn(
            "legacy_back_skill_learning import SkillLearningService", facade_source
        )
        self.assertIn(
            "legacy_back_skill_learning import SkillLearningService",
            service_facade_source,
        )
        self.assertIn(
            "legacy_back_skill_learning import SkillLearningService", repository_source
        )

    def test_lottery_talisman_compatibility_wrapper_is_isolated(self) -> None:
        back_root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back'
        legacy_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back/transaction_service.py').read_text(encoding="utf-8")
        compatibility_source = (
            SOURCE_ROOT / "compatibility" / "legacy_back_lottery_talisman.py"
        ).read_text(encoding="utf-8")
        facade_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back/presentation/back_commands.py').read_text(encoding="utf-8")

        self.assertNotIn("class LotteryTalismanService", legacy_source)
        self.assertIn("class LotteryTalismanService", compatibility_source)
        self.assertIn(
            "legacy_back_lottery_talisman import LotteryReward, LotteryTalismanService",
            facade_source,
        )

    def test_stone_reward_compatibility_wrapper_is_isolated(self) -> None:
        back_root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back'
        legacy_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back/transaction_service.py').read_text(encoding="utf-8")
        compatibility_source = (
            SOURCE_ROOT / "compatibility" / "legacy_back_stone_reward.py"
        ).read_text(encoding="utf-8")
        facade_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back/presentation/back_commands.py').read_text(encoding="utf-8")

        self.assertNotIn("class StoneItemRewardService", legacy_source)
        self.assertIn("class StoneItemRewardService", compatibility_source)
        self.assertIn(
            "legacy_back_stone_reward import StoneItemRewardService", facade_source
        )

    def test_three_cultivation_pill_compatibility_wrapper_is_isolated(self) -> None:
        back_root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back'
        legacy_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back/transaction_service.py').read_text(encoding="utf-8")
        compatibility_source = (
            SOURCE_ROOT / "compatibility" / "legacy_back_three_cultivation_pill.py"
        ).read_text(encoding="utf-8")
        facade_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back/presentation/back_commands.py').read_text(encoding="utf-8")

        self.assertNotIn("class ThreeCultivationPillService", legacy_source)
        self.assertIn("class ThreeCultivationPillService", compatibility_source)
        self.assertIn(
            "legacy_back_three_cultivation_pill import ThreeCultivationPillService",
            facade_source,
        )

    def test_unbind_compatibility_wrapper_is_isolated(self) -> None:
        back_root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back'
        legacy_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back/transaction_service.py').read_text(encoding="utf-8")
        compatibility_source = (
            SOURCE_ROOT / "compatibility" / "legacy_back_unbind.py"
        ).read_text(encoding="utf-8")
        facade_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back/presentation/back_commands.py').read_text(encoding="utf-8")
        service_facade_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back/unbind_item_service.py').read_text(
            encoding="utf-8"
        )
        repository_source = (
            SOURCE_ROOT / "features" / "back" / "repository.py"
        ).read_text(encoding="utf-8")

        self.assertNotIn("class UnbindItemService", legacy_source)
        self.assertIn("class UnbindItemService", compatibility_source)
        self.assertIn("legacy_back_unbind import UnbindItemService", facade_source)
        self.assertIn(
            "legacy_back_unbind import UnbindItemService", service_facade_source
        )
        self.assertIn("legacy_back_unbind import UnbindItemService", repository_source)

    def test_cultivation_item_compatibility_wrapper_is_isolated(self) -> None:
        back_root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back'
        legacy_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back/transaction_service.py').read_text(encoding="utf-8")
        compatibility_source = (
            SOURCE_ROOT / "compatibility" / "legacy_back_cultivation_item.py"
        ).read_text(encoding="utf-8")
        facade_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back/presentation/back_commands.py').read_text(encoding="utf-8")
        service_facade_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back/cultivation_item_service.py').read_text(
            encoding="utf-8"
        )
        utility_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back/presentation/back_util.py').read_text(encoding="utf-8")
        repository_source = (
            SOURCE_ROOT / "features" / "back" / "repository.py"
        ).read_text(encoding="utf-8")

        self.assertNotIn("class CultivationItemService", legacy_source)
        self.assertIn("class CultivationItemService", compatibility_source)
        self.assertIn(
            "legacy_back_cultivation_item import CultivationItemService", facade_source
        )
        self.assertIn(
            "legacy_back_cultivation_item import CultivationItemService",
            service_facade_source,
        )
        self.assertIn(
            "legacy_back_cultivation_item import CultivationItemService", utility_source
        )
        self.assertIn(
            "legacy_back_cultivation_item import CultivationItemService", repository_source
        )

    def test_breakthrough_rate_item_compatibility_wrapper_is_isolated(self) -> None:
        back_root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back'
        legacy_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back/transaction_service.py').read_text(encoding="utf-8")
        compatibility_source = (
            SOURCE_ROOT / "compatibility" / "legacy_back_breakthrough_rate_item.py"
        ).read_text(encoding="utf-8")
        utility_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back/presentation/back_util.py').read_text(encoding="utf-8")
        service_facade_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back/breakthrough_rate_item_service.py').read_text(
            encoding="utf-8"
        )
        repository_source = (
            SOURCE_ROOT / "features" / "back" / "repository.py"
        ).read_text(encoding="utf-8")

        self.assertNotIn("class BreakthroughRateItemService", legacy_source)
        self.assertIn("class BreakthroughRateItemService", compatibility_source)
        self.assertIn(
            "legacy_back_breakthrough_rate_item import BreakthroughRateItemService",
            utility_source,
        )
        self.assertIn(
            "legacy_back_breakthrough_rate_item import BreakthroughRateItemService",
            service_facade_source,
        )
        self.assertIn(
            "legacy_back_breakthrough_rate_item import BreakthroughRateItemService",
            repository_source,
        )
        self.assertIn(
            '"breakthrough_rate_item": (BreakthroughRateItemService, "apply")',
            repository_source,
        )

    def test_permanent_atk_item_compatibility_wrapper_is_isolated(self) -> None:
        back_root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back'
        legacy_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back/transaction_service.py').read_text(encoding="utf-8")
        compatibility_source = (
            SOURCE_ROOT / "compatibility" / "legacy_back_permanent_atk_item.py"
        ).read_text(encoding="utf-8")
        utility_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back/presentation/back_util.py').read_text(encoding="utf-8")
        service_facade_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back/permanent_atk_item_service.py').read_text(
            encoding="utf-8"
        )
        repository_source = (
            SOURCE_ROOT / "features" / "back" / "repository.py"
        ).read_text(encoding="utf-8")

        self.assertNotIn("class PermanentAtkItemService", legacy_source)
        self.assertIn("class PermanentAtkItemService", compatibility_source)
        self.assertIn(
            "legacy_back_permanent_atk_item import PermanentAtkItemService",
            utility_source,
        )
        self.assertIn(
            "legacy_back_permanent_atk_item import PermanentAtkItemService",
            service_facade_source,
        )
        self.assertIn(
            "legacy_back_permanent_atk_item import PermanentAtkItemService",
            repository_source,
        )
        self.assertIn(
            '"permanent_atk_item": (PermanentAtkItemService, "apply")',
            repository_source,
        )

    def test_recovery_item_compatibility_wrapper_is_isolated(self) -> None:
        back_root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back'
        legacy_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back/transaction_service.py').read_text(encoding="utf-8")
        compatibility_source = (
            SOURCE_ROOT / "compatibility" / "legacy_back_recovery_item.py"
        ).read_text(encoding="utf-8")
        utility_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back/presentation/back_util.py').read_text(encoding="utf-8")
        service_facade_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back/recovery_item_service.py').read_text(
            encoding="utf-8"
        )
        repository_source = (
            SOURCE_ROOT / "features" / "back" / "repository.py"
        ).read_text(encoding="utf-8")

        self.assertNotIn("class RecoveryItemService", legacy_source)
        self.assertIn("class RecoveryItemService", compatibility_source)
        self.assertIn(
            "legacy_back_recovery_item import RecoveryItemService", utility_source
        )
        self.assertIn(
            "legacy_back_recovery_item import RecoveryItemService", service_facade_source
        )
        self.assertIn(
            "legacy_back_recovery_item import RecoveryItemService", repository_source
        )
        self.assertIn('"recovery_item": (RecoveryItemService, "apply")', repository_source)

    def test_blessed_flag_replace_compatibility_wrapper_is_isolated(self) -> None:
        back_root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back'
        legacy_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back/transaction_service.py').read_text(encoding="utf-8")
        compatibility_source = (
            SOURCE_ROOT / "compatibility" / "legacy_back_blessed_flag_replace.py"
        ).read_text(encoding="utf-8")
        utility_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back/presentation/back_util.py').read_text(encoding="utf-8")
        repository_source = (
            SOURCE_ROOT / "features" / "back" / "repository.py"
        ).read_text(encoding="utf-8")

        self.assertNotIn("class BlessedFlagReplaceService", legacy_source)
        self.assertIn("class BlessedFlagReplaceService", compatibility_source)
        self.assertIn(
            "@dataclass(frozen=True)\nclass BlessedFlagReplaceResult", compatibility_source
        )
        self.assertIn(
            "legacy_back_blessed_flag_replace import BlessedFlagReplaceService",
            utility_source,
        )
        self.assertIn(
            "legacy_back_blessed_flag_replace import BlessedFlagReplaceService",
            repository_source,
        )
        self.assertIn(
            '"blessed_flag_replace": (BlessedFlagReplaceService, "replace")',
            repository_source,
        )
        self.assertIn("BlessedFlagReplaceService,", repository_source)

        handler_start = utility_source.index("def get_use_jlq_msg(")
        handler_end = utility_source.index("\nPATH = Path(__file__).parent", handler_start)
        handler = utility_source[handler_start:handler_end]
        self.assertIn("_blessed_flag_replace_application().replace(", handler)
        self.assertNotIn("_blessed_flag_replace_service().replace(", handler)

    def test_cultivation_item_use_is_atomic_and_idempotent(self) -> None:
        back_root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back'
        command_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back/presentation/back_commands.py').read_text(encoding="utf-8")
        utility_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back/presentation/back_util.py').read_text(encoding="utf-8")
        repository_source = (SOURCE_ROOT / "features" / "back" / "cultivation_item_repository.py").read_text(
            encoding="utf-8"
        )
        start = command_source.index('elif goods_type == "神物"')
        end = command_source.index('elif goods_type == "聚灵旗"', start)
        command = command_source[start:end]
        growth_branch = command[command.index("                exp = goods_info['buff'] * num"):]

        self.assertIn("back_application.cultivation_item(", growth_branch)
        self.assertNotIn("sql_message.update_exp(", growth_branch)
        self.assertNotIn("sql_message.update_user_attribute(", growth_branch)
        self.assertNotIn("sql_message.update_back_j(", growth_branch)
        elixir_start = utility_source.index('elif goods_info[\'buff_type\'] == "exp_up"')
        elixir_end = utility_source.index("    else:\n        msg =", elixir_start)
        elixir_branch = utility_source[elixir_start:elixir_end]
        self.assertIn("_cultivation_item_application().apply(", elixir_branch)
        self.assertNotIn("sql_message.update_exp(", elixir_branch)
        self.assertNotIn("sql_message.update_user_attribute(", elixir_branch)
        self.assertNotIn("sql_message.update_back_j(", elixir_branch)
        self.assertIn("immediate=True", repository_source)
        self.assertIn("cultivation_item_operations", repository_source)

    def test_lottery_talisman_use_is_atomic_and_idempotent(self) -> None:
        back_root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back'
        command_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back/presentation/back_commands.py').read_text(encoding="utf-8")
        repository_source = (SOURCE_ROOT / "features" / "back" / "lottery_talisman_repository.py").read_text(
            encoding="utf-8"
        )
        start = command_source.index("async def use_lottery_talisman(")
        end = command_source.index("async def use_unbind_charm", start)
        command = command_source[start:end]

        self.assertIn("back_application.lottery_talisman(", command)
        self.assertIn("operation_id=_lottery_talisman_operation_id(", command)
        self.assertNotIn("sql_message.update_back_j(", command)
        self.assertIn("immediate=True", repository_source)
        self.assertIn("lottery_talisman_operations", repository_source)

    def test_three_cultivation_pill_use_is_atomic_and_idempotent(self) -> None:
        back_root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back'
        command_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back/presentation/back_commands.py').read_text(encoding="utf-8")
        repository_source = (SOURCE_ROOT / "features" / "back" / "three_cultivation_pill_repository.py").read_text(
            encoding="utf-8"
        )
        start = command_source.index("async def use_three_cultivation_pill(")
        end = command_source.index("\n\n@chakan_wupin.handle", start)
        command = command_source[start:end]

        self.assertIn("back_application.three_cultivation_pill(", command)
        self.assertIn("operation_id=_cultivation_item_operation_id(", command)
        self.assertNotIn("sql_message.update_exp(", command)
        self.assertNotIn("sql_message.update_user_attribute(", command)
        self.assertNotIn("sql_message.update_back_j(", command)
        self.assertIn("immediate=True", repository_source)
        self.assertIn("three_cultivation_pill_operations", repository_source)

    def test_breakthrough_rate_elixir_use_is_atomic_and_idempotent(self) -> None:
        back_root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back'
        utility_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back/presentation/back_util.py').read_text(encoding="utf-8")
        repository_source = (SOURCE_ROOT / "features" / "back" / "breakthrough_rate_item_repository.py").read_text(
            encoding="utf-8"
        )
        start = utility_source.index('if goods_info[\'buff_type\'] == "level_up_rate"')
        end = utility_source.index('elif goods_info[\'buff_type\'] == "hp"', start)
        command = utility_source[start:end]

        self.assertGreaterEqual(command.count("_breakthrough_rate_item_application().apply("), 2)
        self.assertNotIn("sql_message.update_levelrate(", command)
        self.assertNotIn("sql_message.update_back_j(", command)
        self.assertIn("immediate=True", repository_source)
        self.assertIn("breakthrough_rate_item_operations", repository_source)
        self.assertNotIn("CREATE TABLE", repository_source)

    def test_recovery_elixir_use_is_atomic_and_idempotent(self) -> None:
        back_root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back'
        utility_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back/presentation/back_util.py').read_text(encoding="utf-8")
        repository_source = (SOURCE_ROOT / "features" / "back" / "recovery_item_repository.py").read_text(
            encoding="utf-8"
        )
        start = utility_source.index('elif goods_info[\'buff_type\'] == "hp"')
        end = utility_source.index('elif goods_info[\'buff_type\'] == "atk_buff"', start)
        command = utility_source[start:end]

        self.assertGreaterEqual(command.count("_recovery_item_application().apply("), 4)
        self.assertNotIn("sql_message.update_user_hp_mp(", command)
        self.assertNotIn("sql_message.update_user_hp(", command)
        self.assertNotIn("sql_message.update_user_stamina(", command)
        self.assertNotIn("sql_message.update_back_j(", command)
        self.assertIn("immediate=True", repository_source)
        self.assertIn("recovery_item_operations", repository_source)
        self.assertNotIn("CREATE TABLE", repository_source)

    def test_permanent_attack_elixir_use_is_atomic_and_idempotent(self) -> None:
        back_root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back'
        utility_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back/presentation/back_util.py').read_text(encoding="utf-8")
        repository_source = (SOURCE_ROOT / "features" / "back" / "permanent_atk_item_repository.py").read_text(
            encoding="utf-8"
        )
        start = utility_source.index('elif goods_info[\'buff_type\'] == "atk_buff"')
        end = utility_source.index('elif goods_info[\'buff_type\'] == "exp_up"', start)
        command = utility_source[start:end]

        self.assertGreaterEqual(command.count("_permanent_atk_item_application().apply("), 2)
        self.assertNotIn("sql_message.updata_user_atk_buff(", command)
        self.assertNotIn("sql_message.update_back_j(", command)
        self.assertIn("immediate=True", repository_source)
        self.assertIn("permanent_atk_item_operations", repository_source)
        self.assertNotIn("CREATE TABLE", repository_source)

    def test_unbind_charm_use_is_atomic_and_idempotent(self) -> None:
        back_root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back'
        command_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back/presentation/back_commands.py').read_text(encoding="utf-8")
        repository_source = (SOURCE_ROOT / "features" / "back" / "unbind_repository.py").read_text(
            encoding="utf-8"
        )
        start = command_source.index("async def use_unbind_charm(")
        end = command_source.index("\nasync def use_spirit_stone_bag", start)
        command = command_source[start:end]

        self.assertIn("back_application.unbind(", command)
        self.assertIn("operation_id=_cultivation_item_operation_id(", command)
        self.assertNotIn("sql_message.unbind_item(", command)
        self.assertNotIn("sql_message.update_back_j(", command)
        self.assertIn("immediate=True", repository_source)
        self.assertIn("unbind_item_operations", repository_source)

    def test_sect_owner_transfer_uses_transactional_service(self) -> None:
        sect_root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/sect'
        command_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/sect/presentation/sect_commands.py').read_text(encoding="utf-8")
        self.assertIn("sect_application.transfer_owner(", command_source)
        service_source = (SOURCE_ROOT / "compatibility" / "legacy_sect_membership.py").read_text(
            encoding="utf-8"
        )
        self.assertIn("BEGIN IMMEDIATE", service_source)
        self.assertIn("sect_operations", service_source)

    def test_sign_in_uses_transactional_idempotent_service(self) -> None:
        base_root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/base'
        command_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/base/presentation/base_commands.py').read_text(encoding="utf-8")
        service_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/base/sign_service.py').read_text(encoding="utf-8")
        self.assertIn("sign_in_application.claim(", command_source)
        self.assertNotIn("sign_in_service.sign(\n", command_source)
        self.assertNotIn("sql_message.get_sign(user_id)", command_source)
        self.assertIn("BEGIN IMMEDIATE", service_source)
        self.assertIn("sign_in_operations", service_source)

    def test_auction_session_status_uses_database_authority(self) -> None:
        trade_root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/trade'
        config_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/trade/auction_config.py').read_text(encoding="utf-8")
        utils_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/trade/presentation/auction_utils.py').read_text(encoding="utf-8")
        session_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/trade/auction_session_service.py').read_text(
            encoding="utf-8"
        )
        self.assertIn("session_service.get_active_session()", utils_source)
        self.assertIn("auction_sessions", session_source)
        self.assertNotIn("auction_session.json", config_source)
        self.assertNotIn("load_json_file(", config_source)
        self.assertNotIn("save_json_file(", config_source)
        self.assertNotIn("persist_auction_status", utils_source)

    def test_auction_settlement_default_path_is_feature_owned(self) -> None:
        auction_root = SOURCE_ROOT / "features" / "auction"
        settlement_source = (auction_root / "settlement.py").read_text(encoding="utf-8")
        repository_source = (auction_root / "settlement_repository.py").read_text(encoding="utf-8")
        plugin_source = (SOURCE_ROOT / "plugin.py").read_text(encoding="utf-8")
        trade_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/trade/presentation/transaction_service.py').read_text(encoding="utf-8")
        trade_facade = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/trade/presentation/trade_commands.py').read_text(encoding="utf-8")
        self.assertIn("AuctionSettlementSqlRepository", settlement_source)
        self.assertIn("self.repository = repository or self._build_repository()", settlement_source)
        self.assertIn("max_goods_num=self.max_goods_num", settlement_source)
        self.assertIn("DatabaseUnitOfWork(self.database, immediate=True)", repository_source)
        self.assertNotIn("transaction_service", repository_source)
        self.assertNotIn("repository=LegacyAuctionSettlementRepository(", plugin_source)
        start_repository = (auction_root / "session_start_repository.py").read_text(encoding="utf-8")
        start_application = (auction_root / "session_start_application.py").read_text(encoding="utf-8")
        bid_repository = (auction_root / "bid_repository.py").read_text(encoding="utf-8")
        self.assertIn("AuctionSessionStartSqlRepository", start_application)
        self.assertIn("attach_database", start_repository)
        self.assertIn("immediate=True", start_repository)
        self.assertIn("auction_session_start_application=_auction_session_start_application", trade_facade)
        self.assertIn("start_application.start(", trade_source)
        self.assertIn("settlement_application.settle_active(", trade_source)
        self.assertIn("auction_settlement_application=_auction_settlement_application", trade_facade)
        self.assertIn("AuctionBidSqlRepository", bid_repository)
        self.assertIn("bid_application.place_bid(", trade_source)
        self.assertIn("auction_bid_application=_auction_bid_application", trade_facade)
        self.assertIn("if bid_application is None and not bid_replayed:", trade_source)

    def test_auction_background_jobs_use_observable_boundary(self) -> None:
        trade_root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/trade'
        command_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/trade/presentation/trade_commands.py').read_text(encoding="utf-8")
        jobs_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/trade/auction_jobs.py').read_text(encoding="utf-8")
        self.assertIn('run_auction_job("auto_start"', command_source)
        self.assertIn('run_auction_job("end_check"', command_source)
        self.assertIn('"startup_reconcile"', command_source)
        self.assertIn("failure_count", jobs_source)
        self.assertIn('return "database"', jobs_source)
        self.assertIn('return "filesystem"', jobs_source)

    def test_normal_compensation_claim_and_cleanup_use_feature_application(self) -> None:
        compensation_root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/compensation'
        common_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/compensation/presentation/common.py').read_text(encoding="utf-8")
        service_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/compensation/transaction_service.py').read_text(
            encoding="utf-8"
        )
        claim_body = common_source.split("async def claim_normal_reward", 1)[1].split(
            "\ndef delete_record", 1
        )[0]
        self.assertIn("_compensation_application(", claim_body)
        self.assertIn(".claim_reward(", claim_body)
        self.assertIn(".reward_definition(", claim_body)
        self.assertNotIn("RewardClaimService", common_source)
        delete_body = common_source.split("def delete_record", 1)[1].split(
            "def clear_records", 1
        )[0]
        clear_body = common_source.split("def clear_records", 1)[1].split(
            "async def list_normal_rewards", 1
        )[0]
        self.assertIn("_compensation_application().delete_reward_definition(", delete_body)
        self.assertIn("_compensation_application().clear_reward_definitions(", clear_body)
        self.assertNotIn("delete_reward_claims(", delete_body)
        self.assertNotIn("delete_reward_claims(", clear_body)
        self.assertNotIn("send_reward_to_user(", claim_body)
        self.assertIn("BEGIN IMMEDIATE", service_source)
        self.assertIn("reward_claims", service_source)

    def test_compensation_definition_uses_application_and_keeps_bulk_compat_adapter(self) -> None:
        compensation_root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/compensation'
        common_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/compensation/presentation/common.py').read_text(encoding="utf-8")
        self.assertIn("_compensation_definition_service_instance = None", common_source)
        self.assertIn("def _compensation_definition_service(", common_source)
        self.assertIn("_compensation_application().upsert_compensation_definition(", common_source)
        self.assertIn("_compensation_application().delete_compensation_definition(", common_source)
        self.assertIn("_compensation_application().clear_compensation_definitions(", common_source)
        self.assertIn("_compensation_definition_service().sync(data)", common_source)
        self.assertNotIn("compensation_definition_service = CompensationDefinitionService", common_source)

    def test_redeem_code_uses_transactional_limited_claim(self) -> None:
        compensation_root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/compensation'
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/compensation/presentation/redeem_code.py').read_text(encoding="utf-8")
        self.assertIn("_compensation_application().claim_reward(", source)
        self.assertIn("_compensation_application().has_claimed(", source)
        self.assertNotIn("RewardClaimService", source)
        self.assertIn("usage_limit=usage_limit", source)
        self.assertIn("expected_definition_version=redeem_info.get(\"_definition_version\")", source)
        self.assertNotIn("send_reward_to_user(", source)
        self.assertNotIn("mark_claimed(", source)

    def test_compensation_web_reward_save_uses_versioned_application(self) -> None:
        source = (
            (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/adapters/web/reward_center.py'
        ).read_text(encoding="utf-8")
        save_body = source.split("def api_save_reward_record", 1)[1].split(
            '@app.route("/api/reward-center/records/<kind>/<record_id>"', 1
        )[0]
        self.assertIn("upsert_reward_definition(", save_body)
        self.assertIn("_normalize_payload(payload)", save_body)
        self.assertIn("result = upsert_reward_definition(", save_body)
        self.assertNotIn("save_data(config, data)", save_body)
        common_source = (
            (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/compensation/presentation/common.py'
        ).read_text(encoding="utf-8")
        self.assertIn("expected_version=record.get(\"_definition_version\")", common_source)
        self.assertIn("_compensation_application().upsert_compensation_definition(", common_source)
        self.assertGreaterEqual(save_body.count("if not result.succeeded:"), 1)

    def test_dungeon_team_json_fields_use_typed_normalization(self) -> None:
        source = (
            (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/dungeon/presentation/team_manager.py'
        ).read_text(encoding="utf-8")
        self.assertIn("def _normalize_team_record", source)
        self.assertIn("except (json.JSONDecodeError, TypeError, ValueError)", source)
        self.assertNotIn(
            'teams[team_id]["members"] = json.loads',
            source,
        )

    def test_dungeon_team_handlers_use_persisted_lifecycle_results(self) -> None:
        source = (
            (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/dungeon/presentation/dungeon_commands.py'
        ).read_text(encoding="utf-8")
        mutation_adapter_source = (
            SOURCE_ROOT / "adapters" / "nonebot" / "dungeon_team_mutations.py"
        ).read_text(encoding="utf-8")
        mutation_service_source = (
            SOURCE_ROOT / "features" / "dungeon" / "team_mutation_command_service.py"
        ).read_text(encoding="utf-8")
        team_manager_source = (
            (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/dungeon/presentation/team_manager.py'
        ).read_text(encoding="utf-8")
        invite_compatibility_source = (
            SOURCE_ROOT / "compatibility" / "legacy_dungeon_team_invite_mapping.py"
        ).read_text(encoding="utf-8")
        team_legacy_transactions = (
            SOURCE_ROOT / "compatibility" / "legacy_dungeon_team_transactions.py"
        ).read_text(encoding="utf-8")
        presenter_source = (
            (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/dungeon/transaction_service.py'
        ).read_text(encoding="utf-8")
        team_mutation_presenter_source = (
            SOURCE_ROOT / "features" / "dungeon" / "team_mutation_presenter.py"
        ).read_text(encoding="utf-8")
        team_presentation_source = (
            SOURCE_ROOT / "features" / "dungeon" / "team_presentation.py"
        ).read_text(encoding="utf-8")
        query_source = (SOURCE_ROOT / "features/dungeon/query_command_service.py").read_text(encoding="utf-8")
        self.assertIn("build_team_view_message(", query_source)
        self.assertIn("build_team_view(", query_source)
        self.assertIn("def _team_mutation_message", source)
        self.assertIn("def _team_exit_message", source)
        self.assertIn("class DungeonTeamMutationCommandService", mutation_service_source)
        for action, handler in (
            ("create", "create_team_handler"), ("invite", "invite_team_handler"),
            ("join", "agree_team_handler"), ("reject", "reject_team_handler"),
            ("leave", "leave_team_handler"), ("kick", "kick_team_handler"),
            ("disband", "disband_team_handler"), ("transfer", "transfer_team_handler"),
        ):
            self.assertIn(f"async def {handler}", mutation_adapter_source)
            self.assertIn(f'await execute_player(bot, event, "{action}"', mutation_adapter_source)
        for operation in ("create", "invite", "join", "reject", "leave", "kick", "disband", "transfer"):
            self.assertIn(f"self.application.{operation}(", mutation_service_source)
        self.assertIn("self.application.operation_result(", mutation_service_source)
        self.assertIn("self.application.exit_operation_result(", mutation_service_source)
        self.assertIn("self.application.pending_invite(", mutation_service_source)
        self.assertIn("self.application.snapshot(", mutation_service_source)
        self.assertNotIn("dungeon_team_application.snapshot(", source)
        self.assertIn("dungeon_team_application.team_id_for_user(", source)
        self.assertIn("dungeon_team_application.team_info(", source)
        self.assertNotIn("get_user_team(", source)
        self.assertNotIn("get_team_info(", source)
        self.assertIn("application.invite_by_id(invite_id)", team_manager_source)
        self.assertIn("application.expire(", team_manager_source)
        self.assertNotIn("service.invite_by_id(", team_manager_source)
        self.assertNotIn("class PersistentTeamInviteMapping", team_manager_source)
        self.assertIn("class PersistentTeamInviteMapping", invite_compatibility_source)
        self.assertIn("legacy_dungeon_team_transactions import", invite_compatibility_source)
        self.assertNotIn("xiuxian_dungeon.transaction_service import", invite_compatibility_source)
        self.assertIn("class DungeonTeamTransactionService", team_legacy_transactions)
        self.assertIn("class DungeonTeamExitService", team_legacy_transactions)
        self.assertIn("legacy_dungeon_team_transactions import", presenter_source)
        self.assertIn("from .team_presentation import", presenter_source)
        self.assertIn("from ..team_repository import TeamExitResult", source)
        self.assertNotIn("DungeonTeamTransactionService", source)
        self.assertNotIn("DungeonTeamExitService", source)
        self.assertNotIn("_dungeon_team_transaction_service", source)
        self.assertNotIn("_dungeon_team_exit_service", source)
        self.assertIn("build_team_invite_private_message(", mutation_service_source)
        self.assertIn("build_invite_response_message(", team_mutation_presenter_source)
        self.assertIn("build_transfer_team_success_message(", team_mutation_presenter_source)
        self.assertIn("build_transfer_team_self_message(", team_mutation_presenter_source)
        self.assertIn("build_transfer_team_not_member_message(", team_mutation_presenter_source)
        self.assertIn("class TeamInviteResult", team_presentation_source)
        self.assertIn("class TeamInviteResponseResult", team_presentation_source)
        self.assertIn("def resolve_team_invite", team_presentation_source)
        self.assertIn("def build_team_invite_message", team_presentation_source)
        self.assertIn("def resolve_invite_response", team_presentation_source)
        self.assertIn("def build_invite_response_message", team_presentation_source)
        self.assertIn("class TeamViewResult", team_presentation_source)
        self.assertIn("class TeamTransferResult", team_presentation_source)
        self.assertIn("def build_team_view", team_presentation_source)
        self.assertIn("def resolve_transfer_target", team_presentation_source)
        self.assertIn("def build_transfer_team_self_message", team_presentation_source)
        self.assertIn("def build_transfer_team_not_member_message", team_presentation_source)

    def test_adapter_compat_uses_explicit_message_record_hooks(self) -> None:
        source = (SOURCE_ROOT / "adapters" / "nonebot" / "event_bridge.py").read_text(
            encoding="utf-8"
        )
        self.assertIn("class MessageRecordHooks", source)
        self.assertIn("MESSAGE_RECORD_HOOKS = _load_message_record_hooks()", source)
        self.assertIn("record_send_message=None", source)
        self.assertIn("record_recv_message=None", source)
        self.assertIn("_record_send_if_enabled(", source)
        self.assertIn("_record_recv_if_enabled(", source)
        self.assertNotIn("def _record_recv_message(bot: Any, event: BaseEvent):", source)
        self.assertNotIn("def _record_send_message(bot: Any, **kwargs):", source)

    def test_command_disable_uses_central_json_store(self) -> None:
        source = (SOURCE_ROOT / "adapters" / "nonebot" / "command_control.py").read_text(
            encoding="utf-8"
        )
        self.assertNotIn("json.loads(", source)
        self.assertNotIn("json.dumps(", source)
        self.assertNotIn("with open(", source)
        self.assertIn("return _application().read_entries()", source)
        self.assertIn("AdminCommandControlApplication()", source)
        application = (SOURCE_ROOT / "features/admin/command_control_application.py").read_text(encoding="utf-8")
        repository = (SOURCE_ROOT / "features/admin/command_control_repository.py").read_text(encoding="utf-8")
        self.assertIn("return self.repository.read_entries()", application)
        self.assertIn("return self.repository.set_command_disabled(name, disabled=disabled)", application)
        self.assertIn("with _LOCK:", repository)
        self.assertIn("atomic_write(self.path, json.dumps(document, ensure_ascii=False, indent=2).encode(\"utf-8\"))", repository)

    def test_sect_fairyland_upgrade_uses_transactional_service(self) -> None:
        sect_root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/sect'
        command_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/sect/presentation/sect_commands.py').read_text(encoding="utf-8")
        service_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/sect/membership_service.py').read_text(
            encoding="utf-8"
        )
        self.assertIn("sect_application.upgrade_fairyland(", command_source)
        self.assertIn("sect_fairyland_operations", service_source)
        self.assertIn("BEGIN IMMEDIATE", service_source)

    def test_sect_elixir_room_upgrade_uses_transactional_service(self) -> None:
        sect_root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/sect'
        command_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/sect/presentation/sect_commands.py').read_text(encoding="utf-8")
        service_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/sect/membership_service.py').read_text(
            encoding="utf-8"
        )
        self.assertIn(
            "sect_application.upgrade_elixir_room(", command_source
        )
        self.assertIn('"elixir_room_upgrade"', command_source)
        self.assertIn("sect_elixir_room_operations", service_source)
        self.assertIn("BEGIN IMMEDIATE", service_source)

    def test_sect_mainbuff_search_uses_transactional_service(self) -> None:
        sect_root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/sect'
        command_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/sect/presentation/sect_commands.py').read_text(encoding="utf-8")
        service_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/sect/membership_service.py').read_text(
            encoding="utf-8"
        )
        self.assertIn("sect_application.apply_buff_search(", command_source)
        self.assertIn('"mainbuff_search"', command_source)
        self.assertIn("sect_buff_search_operations", service_source)
        self.assertNotIn(
            "sql_message.update_sect_mainbuff(sect_id, sql)", command_source
        )

    def test_sect_secbuff_search_uses_transactional_service(self) -> None:
        sect_root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/sect'
        command_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/sect/presentation/sect_commands.py').read_text(encoding="utf-8")
        self.assertIn("sect_application.apply_buff_search(", command_source)
        self.assertIn('"secbuff_search"', command_source)
        self.assertIn('"secondary"', command_source)
        self.assertNotIn(
            "sql_message.update_sect_secbuff(sect_id, sql)", command_source
        )

    def test_auction_runtime_tables_use_main_trade_repository(self) -> None:
        trade_root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/trade'
        command_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/trade/presentation/trade_commands.py').read_text(encoding="utf-8")
        service_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/trade/auction_service.py').read_text(
            encoding="utf-8"
        )
        repository_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/trade/trade_repository.py').read_text(
            encoding="utf-8"
        )
        self.assertIn("auction_current_from_trade_db_v1", repository_source)
        self.assertIn("auction_history_from_trade_db_v1", repository_source)
        self.assertIn("auction_repository.get_current_auction", service_source)
        self.assertIn("auction_repository.settle_auction_item", service_source)
        self.assertIn("auction_settlement_operations", repository_source)
        self.assertIn('conn.execute("BEGIN IMMEDIATE")', repository_source)
        self.assertNotIn("trade_manager.get_current_auction", command_source)
        self.assertNotIn("trade_manager.get_auction_history", command_source)

    def test_world_boss_state_uses_central_json_store(self) -> None:
        source = (
            (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/boss/presentation/old_boss_info.py'
        ).read_text(encoding="utf-8")
        self.assertIn("load_json_file(", source)
        self.assertIn("update_json_file(", source)
        self.assertNotIn("json.load(", source)

    def test_attack_practice_upgrade_uses_transactional_service(self) -> None:
        sect_root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/sect'
        command_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/sect/presentation/sect_commands.py').read_text(encoding="utf-8")
        service_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/sect/membership_service.py').read_text(
            encoding="utf-8"
        )
        self.assertIn("sect_application.upgrade_practice(", command_source)
        self.assertIn('"health_practice_upgrade"', command_source)
        self.assertIn('"mana_practice_upgrade"', command_source)
        self.assertIn("sect_practice_operations", service_source)
        self.assertIn("BEGIN IMMEDIATE", service_source)

    def test_direct_breakthrough_uses_feature_owned_transaction(self) -> None:
        base_root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/base'
        command_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/base/presentation/breakthrough_tribulation.py').read_text(
            encoding="utf-8"
        )
        repository_source = (SOURCE_ROOT / "features" / "base" / "breakthrough_repository.py").read_text(
            encoding="utf-8"
        )
        handler = command_source[
            command_source.index("@level_up_zj.handle"):command_source.index("@level_up_lx.handle")
        ]
        self.assertEqual(handler.count("application.resolve_direct_breakthrough("), 1)
        self.assertLess(handler.index("application.direct_breakthrough_replay("), handler.index("level_cd ="))
        self.assertNotIn("record_level_up_result(", handler)
        self.assertNotIn("trigger_breakthrough_relation_rewards(", handler)
        self.assertNotIn("_breakthrough_service()", handler)
        self.assertIn('outcome="success"', handler)
        self.assertIn('outcome="failure"', handler)
        self.assertIn("direct_breakthrough_operations", repository_source)
        self.assertIn("immediate=True", repository_source)
        self.assertNotIn("CREATE TABLE", repository_source)
        self.assertNotIn("ALTER TABLE", repository_source)

    def test_legacy_tribulation_state_uses_transactional_migration(self) -> None:
        base_root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/base'
        command_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/base/presentation/breakthrough_tribulation.py').read_text(
            encoding="utf-8"
        )
        service_source = (
            SOURCE_ROOT / "compatibility" / "legacy_base_tribulation_state_migration.py"
        ).read_text(encoding="utf-8")

        self.assertIn(
            "_tribulation_state_migration_service().migrate(", command_source
        )
        self.assertIn(
            "_tribulation_state_migration_service_instance = None", command_source
        )
        self.assertIn("def _tribulation_state_migration_service(", command_source)
        self.assertNotIn("tribulation_state_migration_service.migrate(", command_source)
        self.assertNotIn("sql_message.save_user_tribulation_info(", command_source)
        self.assertNotIn("sql_message.clear_user_tribulation_info(", command_source)
        self.assertIn("tribulation_state_migration_operations", service_source)
        self.assertIn("BEGIN IMMEDIATE", service_source)

    def test_base_transaction_compatibility_exports_are_bound(self) -> None:
        source = (
            (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/base/transaction_service.py'
        ).read_text(encoding="utf-8")
        self.assertIn("from ...compatibility.sign_in import SignInResult, SignInService", source)
        self.assertIn("from ...compatibility.stone_gift import StoneGiftResult, StoneGiftService", source)

    def test_tribulation_events_replay_before_resolution(self) -> None:
        base_root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/base'
        command_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/base/presentation/breakthrough_tribulation.py').read_text(
            encoding="utf-8"
        )
        ordinary = command_source[
            command_source.index("@start_tribulation.handle"):
            command_source.index("@destiny_tribulation.handle")
        ]
        destiny = command_source[
            command_source.index("@destiny_tribulation.handle"):
            command_source.index("@heart_devil_tribulation.handle")
        ]
        heart_devil = command_source[
            command_source.index("@heart_devil_tribulation.handle"):
            command_source.index("@level_up.handle")
        ]

        self.assertLess(
            ordinary.index("_ordinary_tribulation_service().replay("),
            ordinary.index("get_user_tribulation_info("),
        )
        self.assertLess(
            ordinary.index("_ordinary_tribulation_service().replay("),
            ordinary.index("random.randint("),
        )
        self.assertIn(
            "_ordinary_tribulation_service_instance = None", command_source
        )
        self.assertIn("def _ordinary_tribulation_service(", command_source)
        self.assertIn("_ordinary_tribulation_service().settle(", ordinary)
        self.assertNotIn("ordinary_tribulation_service.replay(", ordinary)
        self.assertNotIn("ordinary_tribulation_service.settle(", ordinary)
        self.assertLess(
            destiny.index("_destiny_tribulation_service().replay("),
            destiny.index("get_user_tribulation_info("),
        )
        self.assertLess(
            destiny.index("_destiny_tribulation_service().replay("),
            destiny.index("_sql_message().get_back_msg("),
        )
        self.assertIn("_destiny_tribulation_service_instance = None", command_source)
        self.assertIn("def _destiny_tribulation_service(", command_source)
        self.assertIn("_destiny_tribulation_service().settle(", destiny)
        self.assertNotIn("destiny_tribulation_service.replay(", destiny)
        self.assertNotIn("destiny_tribulation_service.settle(", destiny)
        self.assertLess(
            heart_devil.index("_heart_devil_tribulation_service().replay("),
            heart_devil.index("get_user_tribulation_info("),
        )
        self.assertLess(
            heart_devil.index("_heart_devil_tribulation_service().replay("),
            heart_devil.index("random.choices("),
        )
        self.assertLess(
            heart_devil.index("_heart_devil_tribulation_service().replay("),
            heart_devil.index("Boss_fight("),
        )
        self.assertIn(
            "_heart_devil_tribulation_service_instance = None", command_source
        )
        self.assertIn("def _heart_devil_tribulation_service(", command_source)
        self.assertIn("_heart_devil_tribulation_service().settle(", heart_devil)
        self.assertNotIn("heart_devil_tribulation_service.replay(", heart_devil)
        self.assertNotIn("heart_devil_tribulation_service.settle(", heart_devil)
        self.assertIn("battle_messages=result", heart_devil)

        for service_path in (
            SOURCE_ROOT / "compatibility" / "legacy_base_ordinary_tribulation.py",
            SOURCE_ROOT / "compatibility" / "legacy_base_destiny_tribulation.py",
            SOURCE_ROOT / "compatibility" / "legacy_base_heart_devil_tribulation.py",
        ):
            service_source = service_path.read_text(encoding="utf-8")
            self.assertIn("def replay(", service_source)

    def test_tribulation_breakthrough_uses_transactional_service(self) -> None:
        base_root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/base'
        command_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/base/presentation/breakthrough_tribulation.py').read_text(
            encoding="utf-8"
        )
        service_source = (SOURCE_ROOT / "compatibility" / "legacy_base_breakthrough.py").read_text(
            encoding="utf-8"
        )
        self.assertIn(
            "_breakthrough_service().apply_tribulation_failure(", command_source
        )
        self.assertIn(
            "_breakthrough_service().apply_tribulation_success(", command_source
        )
        self.assertIn('"tribulation_gold"', command_source)
        self.assertIn("tribulation_breakthrough_operations", service_source)

    def test_continuous_breakthrough_uses_transactional_service(self) -> None:
        base_root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/base'
        command_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/base/presentation/breakthrough_tribulation.py').read_text(
            encoding="utf-8"
        )
        service_source = (SOURCE_ROOT / "compatibility" / "legacy_base_breakthrough.py").read_text(
            encoding="utf-8"
        )
        self.assertIn("_breakthrough_service().apply_continuous(", command_source)
        self.assertIn('"continuous"', command_source)
        self.assertIn("continuous_breakthrough_operations", service_source)

    def test_continuous_tribulation_uses_transactional_service(self) -> None:
        base_root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/base'
        command_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/base/presentation/breakthrough_tribulation.py').read_text(
            encoding="utf-8"
        )
        service_source = (SOURCE_ROOT / "compatibility" / "legacy_base_breakthrough.py").read_text(
            encoding="utf-8"
        )
        self.assertIn(
            "_breakthrough_service().apply_continuous_tribulation(", command_source
        )
        self.assertIn('"continuous_tribulation"', command_source)
        self.assertIn('"continuous_tribulation_gold"', command_source)
        self.assertIn("continuous_tribulation_operations", service_source)

    def test_destiny_pill_fusion_uses_transactional_service(self) -> None:
        base_root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/base'
        command_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/base/presentation/breakthrough_tribulation.py').read_text(
            encoding="utf-8"
        )
        service_source = (SOURCE_ROOT / "compatibility" / "legacy_base_pill_fusion.py").read_text(
            encoding="utf-8"
        )
        start = command_source.index("@fusion_destiny_pill.handle")
        end = command_source.index("@start_tribulation.handle", start)
        command = command_source[start:end]

        self.assertEqual(command.count("_pill_fusion_service().apply("), 2)
        self.assertIn("_pill_fusion_service_instance = None", command_source)
        self.assertIn("def _pill_fusion_service(", command_source)
        self.assertNotIn("sql_message.get_back_msg(", command)
        self.assertNotIn("sql_message.update_back_j(", command)
        self.assertNotIn("sql_message.send_back(", command)
        self.assertIn("BEGIN IMMEDIATE", service_source)
        self.assertIn("pill_fusion_operations", service_source)

    def test_player_rename_uses_transactional_service(self) -> None:
        base_root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/base'
        command_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/base/presentation/base_commands.py').read_text(encoding="utf-8")
        service_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/base/player_rename_service.py').read_text(
            encoding="utf-8"
        )
        start = command_source.index("async def remaname_(")
        end = command_source.index("@run_xiuxian.handle", start)
        command = command_source[start:end]

        self.assertIn("base_application.rename(", command)
        self.assertNotIn("_player_rename_service().rename_user(", command)
        self.assertNotIn("_player_rename_service().rename_root(", command_source)
        self.assertIn("base_application.get_rename_result(", command)
        self.assertNotIn("_player_rename_service", command_source)
        self.assertNotIn("player_rename_service.rename_user(", command)
        self.assertNotIn("sql_message.update_ls(", command)
        self.assertNotIn("sql_message.update_back_j(", command)
        self.assertNotIn("sql_message.update_user_name(", command)
        self.assertNotIn("sql_message.update_root_name(", command)
        self.assertIn("BEGIN IMMEDIATE", service_source)
        self.assertIn("player_rename_operations", service_source)

    def test_stone_gift_uses_transactional_service(self) -> None:
        base_root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/base'
        command_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/base/presentation/base_commands.py').read_text(encoding="utf-8")
        adapter_source = (
            SOURCE_ROOT / "adapters/nonebot/commands.py"
        ).resolve().read_text(encoding="utf-8")

        self.assertIn("XIUXIAN_STONE_GIFT_LEGACY_HANDLER", command_source)
        self.assertIn('"送灵石" if _legacy_stone_gift_enabled', command_source)
        self.assertIn("_stone_gift_service_instance = None", command_source)
        self.assertIn("def _stone_gift_service(", command_source)
        self.assertNotIn("stone_gift_service = StoneGiftService(", command_source)
        self.assertIn("application.read_limits(", adapter_source)
        self.assertIn("handle_stone_gift", adapter_source)
        self.assertNotIn("stone_gift_service.transfer(", adapter_source)
        self.assertNotIn("transaction_service", adapter_source)

    def test_stone_gift_matcher_dispatches_through_feature_command(self) -> None:
        adapter_source = (
            SOURCE_ROOT / "adapters/nonebot/commands.py"
        ).read_text(encoding="utf-8")
        stone_command_source = (
            SOURCE_ROOT / "features/stone_gift/commands.py"
        ).read_text(encoding="utf-8")
        build_start = adapter_source.index("def _build_stone")
        build_end = adapter_source.index("def _build_bank_first_use", build_start)
        build = adapter_source[build_start:build_end]
        self.assertIn("handle_stone_gift", build)
        self.assertNotIn("application.reply(", build)
        self.assertIn("def handle_stone_gift", stone_command_source)

    def test_sign_in_legacy_handler_has_an_explicit_rollback_switch(self) -> None:
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/base/presentation/base_commands.py').read_text(encoding="utf-8")
        adapter_source = (SOURCE_ROOT / "adapters/nonebot/commands.py").read_text(encoding="utf-8")
        self.assertIn("XIUXIAN_SIGN_IN_LEGACY_HANDLER", source)
        self.assertIn('"修仙签到" if _legacy_sign_in_enabled', source)
        self.assertIn("handle_sign_in", adapter_source)

    def test_stone_theft_uses_feature_owned_application(self) -> None:
        base_root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/base'
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/base/presentation/base_commands.py').read_text(encoding="utf-8")
        handler = source[source.index("@steal_stone.handle"):source.index("@rob_stone.handle")]
        self.assertIn("base_application.get_stone_theft_result(", handler)
        self.assertIn("base_application.settle_stone_theft(", handler)
        self.assertNotIn("StoneContestService", source)
        self.assertNotIn("_stone_contest_service(", source)
        self.assertLess(
            handler.index("base_application.get_stone_theft_result("),
            handler.index("random.randint("),
        )
        self.assertNotIn("sql_message.update_ls(", handler)
        self.assertNotIn("sql_message.update_user_stamina(", handler)
        self.assertNotIn("Cooldown(stamina_cost=10", handler)
        service_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/base/stone_contest_service.py').read_text(encoding="utf-8")
        self.assertIn("legacy_base_stone_contest", service_source)
        feature_repository = (
            SOURCE_ROOT / "features" / "base" / "theft_repository.py"
        ).read_text(encoding="utf-8")
        self.assertIn("immediate=True", feature_repository)
        self.assertIn("stone_contest_operations", feature_repository)
        self.assertNotIn("CREATE TABLE", feature_repository)
        self.assertNotIn("ALTER TABLE", feature_repository)

    def test_stone_robbery_uses_feature_owned_application(self) -> None:
        base_root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/base'
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/base/presentation/base_commands.py').read_text(encoding="utf-8")
        start = source.index("@rob_stone.handle")
        handler = source[start:source.index("@view_logs.handle", start)]
        self.assertIn("base_application.get_stone_robbery_result(", handler)
        self.assertIn("base_application.settle_stone_robbery(", handler)
        self.assertNotIn("StoneRobberySettlementService", source)
        self.assertNotIn("_stone_robbery_service(", source)
        self.assertNotIn("stone_robbery_service.settle(", handler)
        self.assertNotIn("stone_contest_service.transfer(", handler)
        self.assertNotIn("sql_message.update_ls(", handler)
        self.assertNotIn("sql_message.update_user_stamina(", handler)
        self.assertNotIn("sql_message.update_user_hp(", handler)
        self.assertNotIn("update_statistics_value(", handler)
        self.assertNotIn("Cooldown(stamina_cost=15", handler)
        self.assertLess(
            handler.index("base_application.get_stone_robbery_result("),
            handler.index("OtherSet().player_fight("),
        )
        service = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/base/stone_robbery_service.py').read_text(encoding="utf-8")
        implementation = (
            SOURCE_ROOT / "compatibility" / "legacy_base_stone_robbery.py"
        ).read_text(encoding="utf-8")
        self.assertIn("legacy_base_stone_robbery", service)
        feature_repository = (
            SOURCE_ROOT / "features" / "base" / "robbery_repository.py"
        ).read_text(encoding="utf-8")
        self.assertIn("immediate=True", feature_repository)
        self.assertIn("AttachedDatabaseUnitOfWork", feature_repository)
        self.assertIn("stone_robbery_operations", feature_repository)
        self.assertNotIn("CREATE TABLE", feature_repository)
        self.assertNotIn("ALTER TABLE", feature_repository)
        fight_source = (
            SOURCE_ROOT / "features" / "base" / "cultivation_rules.py"
        ).read_text(encoding="utf-8")
        fight = fight_source[
            fight_source.index("    def player_fight("):
            fight_source.index("    def send_hp_mp(")
        ]
        self.assertNotIn("update_user_hp_mp(", fight)

    def test_general_fusion_uses_transactional_service(self) -> None:
        fusion_root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/fusion'
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/fusion/presentation/fusion_commands.py').read_text(encoding="utf-8")
        handler = source[source.index("async def general_fusion("):source.index("@available_fusion.handle")]
        self.assertIn("fusion_application.apply(", handler)
        self.assertNotIn("_fusion_service().apply(", handler)
        self.assertNotIn("sql_message.update_ls(", handler)
        self.assertNotIn("sql_message.update_back_j(", handler)
        self.assertNotIn("sql_message.send_back(", handler)
        service = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/fusion/fusion_service.py').read_text(encoding="utf-8")
        self.assertIn("BEGIN IMMEDIATE", service)
        self.assertIn("fusion_operations", service)

    def test_fusion_facade_does_not_construct_legacy_service_or_item_catalog(self) -> None:
        source = (
            (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/fusion/presentation/fusion_commands.py'
        ).read_text(encoding="utf-8")
        self.assertNotIn("from .fusion_service import FusionService", source)
        self.assertNotIn("def _fusion_service(", source)
        self.assertIn("_items_instance = None", source)
        self.assertIn("def _items(", source)
        self.assertNotIn("items = Items()", source)

    def test_mixelixir_recipe_uses_transactional_settlement(self) -> None:
        mixelixir_root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/mixelixir'
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/mixelixir/presentation/mixelixir_commands.py').read_text(encoding="utf-8")
        start = source.index("@mix_make.handle")
        handler = source[start:source.index("async def check_yaocai_name_in_back", start)]
        self.assertIn("mixelixir_settlement_service.settle(", handler)
        self.assertNotIn("sql_message.send_back(", handler)
        self.assertNotIn("sql_message.update_back_j(", handler)
        self.assertNotIn("sql_message.update_mixelixir_num(", handler)
        for status in ("item_insufficient", "state_changed", "user_missing", "duplicate"):
            self.assertIn(f'"{status}"', handler)
        service = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/mixelixir/settlement_service.py').read_text(encoding="utf-8")
        self.assertIn("BEGIN IMMEDIATE", service)
        self.assertIn("mixelixir_settlement_operations", service)

    def test_mixelixir_harvest_uses_cross_database_transaction(self) -> None:
        mixelixir_root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/mixelixir'
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/mixelixir/presentation/mixelixir_commands.py').read_text(encoding="utf-8")
        start = source.index("@yaocai_get.handle")
        handler = source[start:source.index("@my_mix_elixir_info.handle", start)]
        self.assertIn("mixelixir_harvest_service.harvest(", handler)
        self.assertNotIn("sql_message.send_back(", handler)
        self.assertNotIn('save_player_info(user_id, mix_elixir_info, "mix_elixir_info")', handler)
        for status in ("state_changed", "user_missing"):
            self.assertIn(f'"{status}"', handler)
        service = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/mixelixir/harvest_service.py').read_text(encoding="utf-8")
        self.assertIn("ATTACH DATABASE", service)
        self.assertIn("BEGIN IMMEDIATE", service)
        self.assertIn("mixelixir_harvest_operations", service)

    def test_mixelixir_default_application_does_not_construct_legacy_repository(self) -> None:
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/mixelixir/presentation/mixelixir_commands.py').read_text(encoding="utf-8")
        self.assertNotIn("LegacyMixelixirRepository", source)
        self.assertIn("mixelixir_application = MixelixirApplication(", source)
        self.assertNotIn("repository=LegacyMixelixirRepository", source)
        plugin_source = (SOURCE_ROOT / "plugin.py").read_text(encoding="utf-8")
        self.assertNotIn("from .features.mixelixir.repository import LegacyMixelixirRepository", plugin_source)
        self.assertNotIn("repository=LegacyMixelixirRepository", plugin_source)

    def test_mixelixir_refine_claim_uses_feature_application(self) -> None:
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/mixelixir/presentation/mixelixir_commands.py').read_text(encoding="utf-8")
        start = source.index("@mix_make.handle")
        handler = source[start:source.index("async def check_yaocai_name_in_back", start)]
        self.assertIn("mixelixir_application.refine_recovery_state(", handler)
        self.assertIn("mixelixir_application.refine_cost(", handler)
        self.assertIn("mixelixir_application.refine_reward(", handler)
        self.assertNotIn("_mixelixir_refine_reward_service()", handler)
        self.assertNotIn("_mixelixir_refine_reward_service().claim(", handler)
        self.assertNotIn("_mixelixir_refine_reward_service().latest_ready_task(", handler)

    def test_natal_treasure_training_uses_transactional_service(self) -> None:
        natal_root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/natal_treasure'
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/natal_treasure/presentation/natal_treasure_commands.py').read_text(encoding="utf-8")
        start = source.index("@natal_upgrade.handle")
        handler = source[start:source.index("# 定义本命法宝效果升阶命令", start)]
        self.assertIn("natal_treasure_application.train(", handler)
        self.assertNotIn("_natal_training_service().train(", handler)
        self.assertNotIn("sql_message.update_ls(", handler)
        self.assertNotIn("nt.add_exp(", handler)
        service = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/natal_treasure/training_service.py').read_text(encoding="utf-8")
        self.assertIn("BEGIN IMMEDIATE", service)
        self.assertIn("ATTACH DATABASE", service)
        self.assertIn("natal_training_operations", service)

    def test_natal_effect_upgrade_uses_transactional_service(self) -> None:
        natal_root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/natal_treasure'
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/natal_treasure/presentation/natal_treasure_commands.py').read_text(encoding="utf-8")
        start = source.index("@natal_effect_upgrade.handle")
        handler = source[start:source.index("# 定义铭刻道纹命令", start)]
        self.assertIn("natal_treasure_application.upgrade(", handler)
        self.assertNotIn("nt.upgrade_single_effect_level(", handler)
        self.assertNotIn("sql_message.update_back_j(", handler)
        service = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/natal_treasure/effect_upgrade_service.py').read_text(encoding="utf-8")
        self.assertIn("BEGIN IMMEDIATE", service)
        self.assertIn("ATTACH DATABASE", service)
        self.assertIn("natal_effect_upgrade_operations", service)

    def test_natal_engraving_uses_transactional_service(self) -> None:
        natal_root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/natal_treasure'
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/natal_treasure/presentation/natal_treasure_commands.py').read_text(encoding="utf-8")
        start = source.index("@natal_engrave.handle")
        handler = source[start:source.index("# 定义遗忘道纹命令", start)]
        self.assertIn("natal_treasure_application.engrave(", handler)
        self.assertNotIn("_natal_engraving_service().engrave(", handler)
        self.assertNotIn("nt.engrave_effect(", handler)
        self.assertNotIn("sql_message.update_back_j(", handler)
        for status in (
            "treasure_missing", "slots_full", "effect_exhausted",
            "item_insufficient",
        ):
            self.assertIn(f'"{status}"', handler)
        self.assertIn('result_failure("铭刻", engraving, messages=failure_reasons)', handler)
        service = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/natal_treasure/engraving_service.py').read_text(encoding="utf-8")
        self.assertIn("BEGIN IMMEDIATE", service)
        self.assertIn("ATTACH DATABASE", service)
        self.assertIn("natal_engraving_operations", service)

    def test_natal_forget_uses_transactional_service(self) -> None:
        natal_root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/natal_treasure'
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/natal_treasure/presentation/natal_treasure_commands.py').read_text(encoding="utf-8")
        start = source.index("@natal_forget.handle")
        handler = source[start:source.index("natal_help = on_command", start)]
        self.assertIn("natal_treasure_application.forget(", handler)
        self.assertNotIn("_natal_forget_service().forget(", handler)
        self.assertNotIn("nt.forget_effect(", handler)
        self.assertNotIn("sql_message.update_back_j(", handler)
        self.assertNotIn("sql_message.send_back(", handler)
        for status in (
            "treasure_missing", "effect_missing", "last_effect",
            "item_insufficient", "inventory_full",
        ):
            self.assertIn(f'"{status}"', handler)
        self.assertIn('result_failure("遗忘", forgotten, messages=failure_reasons)', handler)
        service = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/natal_treasure/forget_service.py').read_text(encoding="utf-8")
        self.assertIn("BEGIN IMMEDIATE", service)
        self.assertIn("ATTACH DATABASE", service)
        self.assertIn("natal_forget_operations", service)

    def test_natal_reawaken_uses_transactional_service(self) -> None:
        natal_root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/natal_treasure'
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/natal_treasure/presentation/natal_treasure_commands.py').read_text(encoding="utf-8")
        start = source.index("@natal_reawaken.handle")
        handler = source[start:source.index("# 定义查看本命法宝信息命令", start)]
        self.assertIn("natal_treasure_application.reawaken(", handler)
        self.assertNotIn("_natal_reawaken_service().reawaken(", handler)
        self.assertNotIn("nt.awaken(force_new=True)", handler)
        self.assertNotIn("sql_message.update_back_j(", handler)
        self.assertNotIn("sql_message.send_back(", handler)
        for status in (
            "treasure_missing", "item_insufficient", "inventory_full",
        ):
            self.assertIn(f'"{status}"', handler)
        self.assertIn('result_failure("重塑", reawakened, messages=failure_reasons)', handler)
        service = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/natal_treasure/reawaken_service.py').read_text(encoding="utf-8")
        self.assertIn("BEGIN IMMEDIATE", service)
        self.assertIn("ATTACH DATABASE", service)
        self.assertIn("natal_reawaken_operations", service)

    def test_natal_awaken_uses_transactional_service(self) -> None:
        natal_root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/natal_treasure'
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/natal_treasure/presentation/natal_treasure_commands.py').read_text(encoding="utf-8")
        start = source.index("@natal_awaken.handle")
        handler = source[start:source.index("# 新增：独立重塑命令", start)]
        self.assertIn("natal_treasure_application.awaken(", handler)
        self.assertNotIn("_natal_awaken_service().awaken(", handler)
        self.assertNotIn("nt.awaken()", handler)
        for status in ("treasure_missing", "already_awakened"):
            self.assertIn(f'"{status}"', handler)
        self.assertIn('result_failure("觉醒", {**awakened_data, "status":awakened_status}, messages=failure_reasons)', handler)
        service = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/natal_treasure/awaken_service.py').read_text(encoding="utf-8")
        self.assertIn("BEGIN IMMEDIATE", service)
        self.assertIn("natal_awaken_operations", service)

    def test_natal_data_has_no_non_transactional_write_shortcuts(self) -> None:
        natal_data = (
            (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/natal_treasure/natal_data.py'
        ).read_text(encoding="utf-8")
        for method in (
            "awaken",
            "engrave_effect",
            "forget_effect",
            "add_exp",
            "upgrade_single_effect_level",
        ):
            self.assertNotIn(f"    def {method}(", natal_data)

    def test_interaction_ack_is_wired_into_event_lifecycle(self) -> None:
        entrypoint = SOURCE_ROOT / "adapters" / "nonebot" / "events.py"
        source = entrypoint.read_text(encoding="utf-8")
        self.assertIn("@event_preprocessor\nasync def arm_qq_interaction_ack", source)
        self.assertIn("@run_postprocessor\nasync def ack_failed_qq_interaction", source)
        self.assertIn("@event_postprocessor\nasync def ack_completed_qq_interaction", source)

    def test_qq_lifecycle_state_is_wired_into_event_preprocessing(self) -> None:
        source = (SOURCE_ROOT / "adapters" / "nonebot" / "events.py").read_text(
            encoding="utf-8"
        )
        self.assertIn(
            "@event_preprocessor\nasync def track_qq_lifecycle_event",
            source,
        )
        self.assertIn("result = apply_lifecycle_event(bot, event)", source)
        self.assertIn("if is_lifecycle_event(event):\n        return", source)

    def test_reliability_queues_are_wired_into_runtime_lifecycle(self) -> None:
        source = (SOURCE_ROOT / "bootstrap" / "runtime.py").read_text(encoding="utf-8")
        self.assertIn('BackgroundJobQueue(\n    "background"', source)
        self.assertIn('BackgroundJobQueue(\n    "critical"', source)
        self.assertIn("await background_jobs.start()", source)
        self.assertIn("await critical_jobs.start()", source)
        self.assertIn("@driver.on_shutdown", source)
        self.assertIn("await critical_jobs.stop(drain=True)", source)

    def test_web_bot_lookup_uses_unified_selector(self) -> None:
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/adapters/web/core.py').read_text(
            encoding="utf-8"
        )
        self.assertIn("from ..nonebot.qq import bot_selector", source)
        self.assertIn("return bot_selector.select(adapter=", source)

    def test_entertainment_media_uses_delivery_media_facade(self) -> None:
        source = (
            (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/entertainment/presentation/command.py'
        ).read_text(encoding="utf-8")
        self.assertIn("MediaInput(media, media_names[media_type])", source)
        self.assertIn("lambda: delivery_service.reply_media(", source)
        runtime = (SOURCE_ROOT / "bootstrap" / "runtime.py").read_text(encoding="utf-8")
        self.assertIn("await submit_background_job(media_resolver.cleanup)", runtime)

    def test_activity_rule_helpers_have_explicit_dependencies(self) -> None:
        activity_rules = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/activity/activity_rules.py'
        tree = ast.parse(
            activity_rules.read_text(encoding="utf-8"),
            filename=str(activity_rules),
        )
        imported_names = {
            alias.asname or alias.name
            for node in tree.body
            if isinstance(node, (ast.Import, ast.ImportFrom))
            for alias in node.names
        }

        self.assertIn("_get_extensions", imported_names)

    def test_database_backup_scheduler_does_not_block_event_loop(self) -> None:
        scheduler = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/scheduler/presentation/scheduler_commands.py'
        source = scheduler.read_text(encoding="utf-8")

        self.assertIn(
            "await asyncio.to_thread(UpdateManager().backup_db_files)",
            source,
        )

    def test_user_info_image_rendering_does_not_block_event_loop(self) -> None:
        source = (
            (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/info/draw_user_info.py'
        ).read_text(encoding="utf-8")
        self.assertIn("await asyncio.to_thread(_render_user_info", source)
        self.assertIn("await asyncio.to_thread(_prepare_and_cache_background", source)
        self.assertNotIn("return await convert_img(final_img)", source)

    def test_shared_base64_image_rendering_does_not_block_event_loop(self) -> None:
        source = (
            SOURCE_ROOT / "adapters" / "nonebot" / "message_helpers.py"
        ).read_text(encoding="utf-8")
        image_source = (SOURCE_ROOT / "infrastructure" / "messaging" / "text_image.py").read_text(encoding="utf-8")
        get_pic_body = ast.unparse(next(node for node in ast.parse(image_source).body
                                      if isinstance(node, ast.AsyncFunctionDef) and node.name == "get_msg_pic"))
        send_body = source.split("async def send_msg_handler", 1)[1].split(
            "\ndef append_draw_card_node", 1
        )[0]
        self.assertIn("await asyncio.to_thread(img.sync_draw_to", get_pic_body)
        self.assertIn("await asyncio.to_thread(img.sync_draw_to", send_body)

    def test_changelog_file_io_does_not_block_event_loop(self) -> None:
        source = (
            SOURCE_ROOT / 'adapters/nonebot/changelog.py'
        ).read_text(encoding="utf-8")
        self.assertIn("await asyncio.to_thread(_read_generated_image", source)
        self.assertIn("await asyncio.to_thread(_delete_generated_image", source)
        handler = source.split("async def changelog_", 1)[1]
        self.assertNotIn("with open(", handler)

    def test_bank_deposit_command_uses_existing_sql_owner(self) -> None:
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/bank/presentation/bank_commands.py').read_text(encoding="utf-8")
        adapter = (SOURCE_ROOT / "adapters" / "nonebot" / "bank.py").read_text(encoding="utf-8")
        owner = (SOURCE_ROOT / "features/bank/command_application.py").read_text(encoding="utf-8")
        replies = (SOURCE_ROOT / "features/bank/command_replies.py").read_text(encoding="utf-8")
        self.assertIn("BankCommandService", adapter)
        self.assertIn("service.execute(context, mode, argument)", adapter)
        self.assertIn("BankDepositApplication", owner)
        self.assertIn(".deposit(", owner)
        self.assertNotIn("sql_message.update_ls(", source + owner)
        self.assertNotIn("savef(user_id, bankinfo)", source + owner)
        for status in ("stone_insufficient", "limit_exceeded", "state_changed", "user_missing"):
            self.assertIn(f'"{status}"', replies)
        writer = (SOURCE_ROOT / "features/bank/account_application.py").read_text(encoding="utf-8")
        self.assertIn("immediate=True", writer)
        self.assertIn("self.repository.save_deposit(", writer)

    def test_backpack_repair_uses_feature_application(self) -> None:
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back/presentation/back_commands.py').read_text(encoding="utf-8")
        start = source.index("async def check_user_back_")
        handler = source[start:]
        self.assertIn("back_application.repair(", handler)
        self.assertNotIn("_backpack_repair_service().run(", handler)

    def test_back_equipment_change_uses_feature_application(self) -> None:
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back/presentation/back_commands.py').read_text(encoding="utf-8")
        handler = source[source.index("async def no_use_zb_"):source.index("async def use_")]
        self.assertIn("back_application.change_equipment(", handler)

    def test_back_equipment_equip_uses_feature_application(self) -> None:
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/back/presentation/back_commands.py').read_text(encoding="utf-8")
        handler = source[source.index("async def use_"):source.index("async def confirm_use_invite")]
        self.assertIn('"equip", goods_id', handler)
        self.assertIn("back_application.change_equipment(", handler)

    def test_bank_withdrawal_command_uses_existing_sql_owner(self) -> None:
        owner = (SOURCE_ROOT / "features/bank/command_application.py").read_text(encoding="utf-8")
        replies = (SOURCE_ROOT / "features/bank/command_replies.py").read_text(encoding="utf-8")
        self.assertIn("BankWithdrawalApplication", owner)
        self.assertIn(".withdraw(", owner)
        self.assertNotIn("sql_message.update_ls(", owner)
        self.assertNotIn("savef(user_id, bankinfo)", owner)
        for status in ("saved_stone_insufficient", "state_changed", "user_missing"):
            self.assertIn(f'"{status}"', replies)
        writer = (SOURCE_ROOT / "features/bank/account_withdrawal_application.py").read_text(encoding="utf-8")
        self.assertIn("immediate=True", writer)
        self.assertIn("self.repository.save_withdrawal(", writer)

    def test_bank_upgrade_command_uses_existing_sql_owner(self) -> None:
        owner = (SOURCE_ROOT / "features/bank/command_application.py").read_text(encoding="utf-8")
        replies = (SOURCE_ROOT / "features/bank/command_replies.py").read_text(encoding="utf-8")
        self.assertIn("BankUpgradeApplication", owner)
        self.assertIn(".upgrade(", owner)
        self.assertNotIn("sql_message.update_ls(", owner)
        self.assertNotIn("savef(user_id, bankinfo)", owner)
        for status in ("stone_insufficient", "state_changed", "user_missing"):
            self.assertIn(f'"{status}"', replies)
        writer = (SOURCE_ROOT / "features/bank/account_upgrade_application.py").read_text(encoding="utf-8")
        self.assertIn("immediate=True", writer)
        self.assertIn("self.repository.save_upgrade(", writer)

    def test_bank_interest_command_uses_existing_sql_owner(self) -> None:
        owner = (SOURCE_ROOT / "features/bank/command_application.py").read_text(encoding="utf-8")
        replies = (SOURCE_ROOT / "features/bank/command_replies.py").read_text(encoding="utf-8")
        self.assertIn("BankInterestApplication", owner)
        self.assertIn(".settle_interest(", owner)
        self.assertNotIn("sql_message.update_ls(", owner)
        self.assertNotIn("savef(user_id, bankinfo)", owner)
        for status in ("state_changed", "user_missing"):
            self.assertIn(f'"{status}"', replies)
        writer = (SOURCE_ROOT / "features/bank/account_interest_application.py").read_text(encoding="utf-8")
        self.assertIn("immediate=True", writer)
        self.assertIn("self.repository.save_interest(", writer)

    def test_bank_replay_services_are_absent_from_default_facade(self) -> None:
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/bank/presentation/bank_commands.py').read_text(encoding="utf-8")
        self.assertNotIn("BankDepositService", source)
        self.assertNotIn("BankWithdrawalService", source)
        self.assertNotIn("_bank_deposit_service", source)
        self.assertNotIn("_bank_withdrawal_service", source)

    def test_bank_facade_does_not_construct_unused_legacy_sql_manager(self) -> None:
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/bank/presentation/bank_commands.py').read_text(
            encoding="utf-8"
        )
        self.assertNotIn("PlayerDataManager", source)
        self.assertNotIn("_player_data_manager", source)
        self.assertNotIn("XiuxianDateManage", source)
        self.assertNotIn("sql_message =", source)
        self.assertIn("adapters.nonebot.bank", source)
        self.assertNotIn("bank_command_application.execute(", source)
        self.assertNotIn("_bank_deposit_service().get_result", source)
        self.assertNotIn("_bank_withdrawal_service().get_result", source)
        self.assertNotIn("_bank_upgrade_service().get_result", source)
        self.assertNotIn("_bank_interest_service().get_result", source)
        self.assertNotIn("LegacyBankOperationReceiptRepository", source)

        adapter = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/adapters/nonebot/bank.py').read_text(
            encoding="utf-8"
        )
        self.assertIn("bank_command_application = BankCommandApplication(", adapter)
        self.assertIn("BankCommandService(", adapter)
        self.assertIn("service.execute(context, mode, argument)", adapter)

    def test_bank_default_application_does_not_construct_legacy_repository(self) -> None:
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/bank/presentation/bank_commands.py').read_text(encoding="utf-8")
        adapter = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/adapters/nonebot/bank.py').read_text(encoding="utf-8")
        plugin = (SOURCE_ROOT / "plugin.py").read_text(encoding="utf-8")
        self.assertNotIn("LegacyBankRepository", source)
        self.assertNotIn("bank_command_application = BankCommandApplication(", source)
        self.assertIn("bank_command_application = BankCommandApplication(", adapter)
        self.assertNotIn("get_paths().player_db", source)
        self.assertNotIn("repository=LegacyBankRepository", source)
        self.assertIn('"bank": BankApplication(', plugin)
        bank_start = plugin.index('"bank": BankApplication(')
        bank_wiring = plugin[bank_start:plugin.index('"activity_reward":', bank_start)]
        self.assertNotIn('context.database.path("player_db")', bank_wiring)
        self.assertNotIn("LegacyBankRepository", plugin)

    def test_bank_matcher_does_not_read_legacy_player_accounts(self) -> None:
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/bank/presentation/bank_commands.py').read_text(encoding="utf-8")
        adapter = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/adapters/nonebot/bank.py').read_text(encoding="utf-8")
        source += "\n" + adapter
        self.assertNotIn("player_database=get_paths().player_db", source)
        self.assertNotIn("get_paths().player_db", source)
        self.assertNotIn("get_legacy_info(", source)
        self.assertNotIn("_read_legacy_bankinfo", source)

    def test_bank_account_writes_require_startup_schema(self) -> None:
        for filename in (
            "account_application.py",
            "account_withdrawal_application.py",
            "account_upgrade_application.py",
            "account_interest_application.py",
        ):
            source = (SOURCE_ROOT / "features" / "bank" / filename).read_text(encoding="utf-8")
            self.assertIn("self.repository.assert_schema_ready(uow)", source)
            self.assertNotIn("CREATE TABLE", source)

    def test_world_boss_rewards_use_cross_database_transaction(self) -> None:
        boss_root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/boss'
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/boss/presentation/boss_commands.py').read_text(encoding="utf-8")
        start = source.index("settlement = boss_application.settle_compat(")
        handler = source[start:source.index("await handle_send", start)]
        self.assertIn("boss_application.settle_compat(", handler)
        self.assertNotIn("boss_reward_service.grant(", handler)
        self.assertNotIn("sql_message.update_ls(", handler)
        self.assertNotIn("boss_limit.update_stone(", handler)
        self.assertNotIn("boss_limit.update_integral(", handler)
        self.assertNotIn("save_user_boss_fight_info(", handler)
        service = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/boss/transaction_service.py').read_text(encoding="utf-8")
        self.assertIn("ATTACH DATABASE", service)
        self.assertIn("BEGIN IMMEDIATE", service)
        self.assertIn("boss_reward_operations", service)
        for status in ("state_changed", "user_missing"):
            self.assertIn(f'"{status}"', service)

    def test_world_boss_purchase_uses_cross_database_transaction(self) -> None:
        boss_root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/boss'
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/boss/presentation/boss_commands.py').read_text(encoding="utf-8")
        start = source.index("result = boss_purchase_command_application.execute(", source.index("async def boss_integral_use_"))
        handler = source[start:source.index("await handle_send", start)]
        self.assertIn("boss_purchase_command_application.execute(", handler)
        self.assertNotIn("boss_application.purchase(", handler)
        self.assertNotIn("boss_purchase_service.purchase(\n", handler)
        self.assertIn("boss_ids.new_id()", source[source.index("async def boss_integral_use_"):start])
        self.assertNotIn("boss_application.weekly_purchases(", handler)
        self.assertNotIn("boss_integral_application.get_integral(", handler)
        self.assertNotIn("_items()", handler)
        replies = (SOURCE_ROOT / "features" / "boss" / "purchase_command_replies.py").read_text(encoding="utf-8")
        for status in ("integral_insufficient", "limit_reached", "inventory_full", "state_changed", "user_missing"):
            self.assertIn(f'"{status}"', replies)
        service = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/boss/transaction_service.py').read_text(encoding="utf-8")
        self.assertIn("ATTACH DATABASE", service)
        self.assertIn("BEGIN IMMEDIATE", service)
        self.assertIn("boss_purchase_operations", service)

    def test_pet_travel_claim_uses_cross_database_transaction(self) -> None:
        pet_root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/pet'
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/pet/presentation/pet_commands.py').read_text(encoding="utf-8")
        start = source.index("@pet_travel_claim.handle")
        handler = source[start:source.index("@pet_bag.handle", start)]
        self.assertIn("pet_application.prepare_travel_reward(", handler)
        self.assertIn("pet_application.claim_travel(", handler)
        self.assertNotIn("pet_travel_claim_service.claim(\n", handler)
        self.assertNotIn("complete_pet_travel(", handler)
        self.assertNotIn("sql_message.update_ls(", handler)
        self.assertNotIn("sql_message.update_exp(", handler)
        self.assertNotIn("sql_message.send_back(", handler)
        self.assertIn('"inventory_full"', handler)
        self.assertIn('result_failure("宠物游历领奖", claim_result)', handler)
        service = (
            SOURCE_ROOT / "compatibility" / "legacy_pet_transactions.py"
        ).read_text(encoding="utf-8")
        self.assertIn("ATTACH DATABASE", service)
        self.assertIn("BEGIN IMMEDIATE", service)
        self.assertIn("pet_travel_claim_operations", service)

    def test_pet_legacy_transaction_services_are_isolated_from_runtime_facade(self) -> None:
        pet_root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/pet'
        facade = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/pet/presentation/pet_commands.py').read_text(encoding="utf-8")
        shim = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/pet/transaction_service.py').read_text(encoding="utf-8")
        compatibility = (
            SOURCE_ROOT / "compatibility" / "legacy_pet_transactions.py"
        ).read_text(encoding="utf-8")

        self.assertNotIn("class PetTravelClaimService", shim)
        self.assertIn("legacy_pet_transactions import", shim)
        for service in (
            "PetTravelClaimService",
            "PetFeedService",
            "PetSkillReplaceService",
            "PetTravelStartService",
            "PetHatchService",
            "PetReleaseService",
            "PetFusionBreakthroughService",
            "PetSkillRerollService",
            "PetActiveSwitchService",
        ):
            self.assertIn(f"class {service}", compatibility)
            self.assertNotIn(service, facade)

    def test_pet_default_application_does_not_construct_legacy_repository(self) -> None:
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/pet/presentation/pet_commands.py').read_text(encoding="utf-8")
        self.assertNotIn("LegacyPetRepository", source)
        self.assertIn("pet_application = PetApplication(", source)
        self.assertNotIn("repository=LegacyPetRepository", source)

    def test_pet_release_commands_use_feature_application(self) -> None:
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/pet/presentation/pet_commands.py').read_text(encoding="utf-8")
        release_start = source.index("@pet_release.handle")
        batch_start = source.index("@pet_release_batch.handle")
        feed_start = source.index("@pet_feed.handle")
        release = source[release_start:batch_start]
        batch = source[batch_start:feed_start]
        self.assertIn("pet_application.release(", release)
        self.assertIn("pet_application.release_batch(", batch)
        self.assertNotIn("_pet_release_service().release(", release)
        self.assertNotIn("_pet_release_service().release_batch(", batch)

    def test_pet_fusion_command_uses_feature_application(self) -> None:
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/pet/presentation/pet_commands.py').read_text(encoding="utf-8")
        start = source.index("@pet_fusion.handle")
        end = source.index("@pet_reroll_skill.handle", start)
        handler = source[start:end]
        self.assertIn("pet_application.fusion_breakthrough(", handler)
        self.assertNotIn("_pet_fusion_breakthrough_service().breakthrough(", handler)

    def test_pet_skill_reroll_command_uses_feature_application(self) -> None:
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/pet/presentation/pet_commands.py').read_text(encoding="utf-8")
        start = source.index("@pet_reroll_skill.handle")
        end = source.index("@pet_replace_skill.handle", start)
        handler = source[start:end]
        self.assertIn("pet_application.skill_reroll(", handler)
        self.assertNotIn("_pet_skill_reroll_service().reroll(", handler)

    def test_rift_default_application_does_not_construct_legacy_repository(self) -> None:
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/rift/presentation/rift_commands.py').read_text(encoding="utf-8")
        self.assertNotIn("LegacyRiftRepository", source)
        self.assertIn("rift_application = RiftApplication(", source)
        self.assertNotIn("repository=LegacyRiftRepository", source)

    def test_illusion_choice_uses_transactional_service(self) -> None:
        illusion_root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/illusion'
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/illusion/presentation/illusion_commands.py').read_text(encoding="utf-8")
        start = source.index("@illusion_choice.handle")
        handler = source[start:source.index("@illusion_reset.handle", start)]
        self.assertIn("_run_illusion_action(\n", handler)
        self.assertNotIn("illusion_choice_service.choose(\n", handler)
        self.assertNotIn("IllusionData.save_user_illusion_info(", handler)
        self.assertNotIn("IllusionData.update_question_stats(", handler)
        self.assertNotIn("sql_message.update_ls(", handler)
        self.assertNotIn("sql_message.update_exp(", handler)
        self.assertNotIn("sql_message.send_back(", handler)
        for status in ("already_chosen", "inventory_full", "state_changed", "user_missing"):
            self.assertIn(f'"{status}"', handler)
        service = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/illusion/choice_service.py').read_text(encoding="utf-8")
        self.assertIn("BEGIN IMMEDIATE", service)
        self.assertIn("illusion_choice_operations", service)

    def test_demon_claim_uses_cross_database_transaction(self) -> None:
        root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/world_events'
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/world_events/presentation/world_events_commands.py').read_text(encoding="utf-8")
        start = source.index("@claim_demon_reward.handle")
        handler = source[start:]
        self.assertIn("demon_claim_application.get_result(", handler)
        self.assertNotIn("claimed[claim_key] = True", handler)
        self.assertNotIn("sql_message.update_ls(", handler)
        self.assertNotIn("sql_message.update_exp(", handler)
        self.assertNotIn("sql_message.send_back(", handler)
        service = (SOURCE_ROOT / "compatibility" / "legacy_demon_claim.py").read_text(encoding="utf-8")
        self.assertIn("ATTACH DATABASE", service)
        self.assertIn("BEGIN IMMEDIATE", service)
        self.assertNotIn("_demon_claim_service_instance", source)
        self.assertNotIn("def _demon_claim_service(", source)
        self.assertIn("demon_claim_application.claim(", handler)
        self.assertNotIn("demon_claim_service.claim(", handler)

    def test_demon_attack_uses_feature_owned_settlement(self) -> None:
        root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/world_events'
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/world_events/presentation/world_events_commands.py').read_text(encoding="utf-8")
        start = source.index("async def attack_demon_invasion_")
        handler = source[start:source.index("async def claim_demon_reward_", start)]
        self.assertIn("demon_attack_application.get_result(", handler)
        self.assertIn("demon_attack_application.settle(", handler)
        self.assertNotIn("_demon_attack_settlement_service", source)
        self.assertNotIn("DemonAttackSettlementService", source)
        app = (SOURCE_ROOT / "features" / "world_events" / "attack_application.py").read_text(encoding="utf-8")
        repository = (SOURCE_ROOT / "features" / "world_events" / "attack_repository.py").read_text(encoding="utf-8")
        self.assertIn("DemonAttackSettlementSqlRepository", app)
        self.assertIn("class DemonAttackSettlementSqlRepository", repository)
        self.assertIn("DatabaseUnitOfWork(self.player_database, immediate=True)", repository)

    def test_demon_event_lifecycle_uses_feature_application(self) -> None:
        root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/world_events'
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/world_events/presentation/world_events_commands.py').read_text(encoding="utf-8")
        self.assertIn("demon_event_lifecycle_application = DemonEventLifecycleApplication(", source)
        self.assertIn("demon_event_lifecycle_application.replay(", source)
        self.assertIn("demon_event_lifecycle_application.transition(", source)
        self.assertNotIn("DemonEventLifecycleService", source)
        transaction = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/world_events/transaction_service.py').read_text(encoding="utf-8")
        compatibility = (SOURCE_ROOT / "compatibility" / "legacy_demon_event_lifecycle.py").read_text(encoding="utf-8")
        self.assertNotIn("class DemonEventLifecycleService", transaction)
        self.assertIn("class DemonEventLifecycleService", compatibility)

    def test_demon_wave_refresh_uses_feature_application(self) -> None:
        root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/world_events'
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/world_events/presentation/world_events_commands.py').read_text(encoding="utf-8")
        self.assertIn("demon_wave_refresh_application = DemonWaveRefreshApplication(", source)
        self.assertIn("demon_wave_refresh_application.replay(", source)
        self.assertIn("demon_wave_refresh_application.refresh(", source)
        self.assertNotIn("DemonWaveRefreshService", source)
        transaction = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/world_events/transaction_service.py').read_text(encoding="utf-8")
        compatibility = (SOURCE_ROOT / "compatibility" / "legacy_demon_wave_refresh.py").read_text(encoding="utf-8")
        self.assertNotIn("class DemonWaveRefreshService", transaction)
        self.assertIn("class DemonWaveRefreshService", compatibility)

    def test_world_boss_manual_spawn_uses_lazy_service(self) -> None:
        root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/boss'
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/boss/presentation/boss_commands.py').read_text(encoding="utf-8")
        helper = source[source.index("def _spawn_world_boss("):source.index("async def generate_all_bosses_task")]
        self.assertIn("boss_application.spawn_result(", helper)
        self.assertIn("boss_application.spawn_snapshot(", helper)
        self.assertIn("boss_application.spawn(", helper)
        self.assertNotIn("_world_boss_manual_spawn_service().get_result(", helper)
        self.assertNotIn("_world_boss_manual_spawn_service().snapshot(", helper)
        self.assertNotIn("_world_boss_manual_spawn_service().spawn(", helper)
        self.assertIn("_world_boss_manual_spawn_service_instance = None", source)
        self.assertIn("def _world_boss_manual_spawn_service(", source)
        self.assertNotIn("world_boss_manual_spawn_service.spawn(", helper)

    def test_world_boss_full_refresh_uses_lazy_service(self) -> None:
        root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/boss'
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/boss/presentation/boss_commands.py').read_text(encoding="utf-8")
        helper = source[source.index("def _refresh_all_world_bosses"):source.index("async def generate_all_bosses_task")]
        self.assertIn("_world_boss_full_refresh_service().get_result(", helper)
        self.assertIn("_world_boss_full_refresh_service().snapshot(", helper)
        self.assertIn("_world_boss_full_refresh_service().refresh(", helper)
        self.assertIn("_world_boss_full_refresh_service_instance = None", source)
        self.assertIn("def _world_boss_full_refresh_service(", source)
        self.assertNotIn("world_boss_full_refresh_service.refresh(", helper)

    def test_world_boss_punishment_uses_lazy_service(self) -> None:
        root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/boss'
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/boss/presentation/boss_commands.py').read_text(encoding="utf-8")
        helper = source[source.index("def _punish_world_bosses"):source.index("async def boss_delete_")]
        self.assertIn("boss_application.punishment_result(", helper)
        self.assertIn("boss_application.punishment_snapshot(", helper)
        self.assertIn("boss_application.punish(", helper)
        self.assertIn("_world_boss_punishment_service_instance = None", source)
        self.assertIn("def _world_boss_punishment_service(", source)
        self.assertNotIn("world_boss_punishment_service.punish(", helper)

    def test_world_boss_item_catalog_is_lazy(self) -> None:
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/boss/presentation/boss_commands.py').read_text(
            encoding="utf-8"
        )
        self.assertIn("_items_instance = None", source)
        self.assertIn("def _items(", source)
        self.assertNotIn("items = Items()", source)
        self.assertIn("_items().get_data_by_item_id(", source)

    def test_activity_config_uses_lazy_event_service(self) -> None:
        root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/activity'
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/activity/presentation/activity_config.py').read_text(encoding="utf-8")
        self.assertIn("_activity_config_event_service_instance = None", source)
        self.assertIn("def _activity_config_event_service(", source)
        self.assertIn("_activity_config_event_service().load_or_import(", source)
        self.assertIn("_activity_config_event_service().replay(", source)
        self.assertIn("_activity_config_event_service().replace(", source)
        self.assertNotIn("activity_config_event_service.replace(", source)

    def test_admin_root_change_uses_feature_repository(self) -> None:
        root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/admin'
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/admin/presentation/admin_commands.py').read_text(encoding="utf-8")
        self.assertIn("AdminRootChangeSqlRepository.root_values(", source)
        self.assertIn("admin_asset_application.change_root(", source)
        self.assertNotIn("_admin_root_change_service", source)

    def test_title_transaction_uses_lazy_replay_service(self) -> None:
        root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/title'
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/title/presentation/title_commands.py').read_text(encoding="utf-8")
        data_source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/title/title_data.py').read_text(encoding="utf-8")
        self.assertIn("_title_transaction_service_instance = None", source)
        self.assertIn("def _title_transaction_service(", source)
        self.assertIn("title_application.get_result(", source)
        self.assertNotIn("_title_transaction_service().get_result(", source)
        self.assertIn("title_application.execute(", source)
        self.assertNotIn("title_transaction_service.get_result(", source)
        self.assertIn("from .presentation.title_commands import title_application", data_source)
        self.assertIn("title_application.execute(", data_source)

    def test_tower_purchase_uses_cross_database_transaction(self) -> None:
        tower_root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/tower'
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/tower/presentation/tower_commands.py').read_text(encoding="utf-8")
        command_start = source.index("@tower_buy.handle")
        start = source.index("event_id =", command_start)
        handler = source[start:source.index('msg = f"成功兑换', start)]
        self.assertIn("tower_purchase_service.purchase(", handler)
        self.assertNotIn("tower_limit.save_user_tower_info(", handler)
        self.assertNotIn("tower_limit.update_weekly_purchase(", handler)
        self.assertNotIn("sql_message.send_back(", handler)
        self.assertIn("tower_application.purchase(", handler)
        self.assertIn("tower_ids.new_id()", handler)
        self.assertNotIn("tower_purchase_service.purchase(\n", handler)
        for status in ("score_insufficient", "limit_reached", "inventory_full", "state_changed", "user_missing"):
            self.assertIn(f'"{status}"', handler)
        service = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/tower/transaction_service.py').read_text(encoding="utf-8")
        self.assertIn("ATTACH DATABASE", service)
        self.assertIn("BEGIN IMMEDIATE", service)
        self.assertIn("tower_purchase_operations", service)

    def test_tower_single_challenge_uses_atomic_settlement(self) -> None:
        tower_root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/tower'
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/tower/presentation/tower_battle.py').read_text(encoding="utf-8")
        start = source.index("async def _single_challenge")
        handler = source[start:source.index("async def _continuous_challenge", start)]
        self.assertIn("tower_application.settle(", handler)
        self.assertIn("tower_application.settlement_result(", handler)
        self.assertNotIn("tower_settlement_service.settle(\n", handler)
        self.assertNotIn("tower_limit.save_user_tower_info(", handler)
        self.assertNotIn("sql_message.update_ls(", handler)
        self.assertNotIn("sql_message.update_exp(", handler)
        self.assertNotIn("sql_message.send_back(", handler)
        service = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/tower/transaction_service.py').read_text(encoding="utf-8")
        self.assertIn("ATTACH DATABASE", service)
        self.assertIn("BEGIN IMMEDIATE", service)
        self.assertIn("tower_settlement_operations", service)

    def test_tower_continuous_challenge_uses_atomic_settlement(self) -> None:
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/tower/presentation/tower_battle.py').read_text(encoding="utf-8")
        start = source.index("async def _continuous_challenge")
        handler = source[start:source.index("def _select_random_item", start)]
        self.assertIn("tower_application.settle(", handler)
        self.assertIn("tower_application.settlement_result(", handler)
        self.assertNotIn("tower_settlement_service.settle(\n", handler)
        self.assertNotIn("tower_limit.save_user_tower_info(", handler)
        self.assertNotIn("sql_message.update_ls(", handler)
        self.assertNotIn("sql_message.update_exp(", handler)
        self.assertNotIn("sql_message.send_back(", handler)

    def test_tower_battle_does_not_construct_unused_legacy_settlement_service(self) -> None:
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/tower/presentation/tower_battle.py').read_text(encoding="utf-8")
        self.assertNotIn("TowerSettlementService", source)
        self.assertNotIn("tower_settlement_service", source)

    def test_dungeon_exploration_uses_cross_database_operation_transaction(self) -> None:
        root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/dungeon'
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/dungeon/presentation/dungeon_commands.py').read_text(encoding="utf-8")
        start = source.index("async def handle_explore_dungeon")
        handler = source[start:source.index("def _team_invite_or_no_team_view", start)]
        self.assertIn("dungeon_application.replay(", handler)
        self.assertIn("dungeon_application.prepare_intent(", handler)
        self.assertIn("_dungeon_explore_execution_application(bot).resolve(", handler)
        self.assertIn("_dungeon_explore_execution_application(bot).resume_prepared(", handler)
        self.assertIn("dungeon_application.resolve_rejection(", handler)
        self.assertIn("dungeon_explore_snapshot_application.read(", handler)
        self.assertNotIn("_sql_message().get_user_info_with_id(", handler)
        self.assertNotIn("_get_user_cd_type(", handler)
        self.assertNotIn("_inventory_snapshot(", handler)
        self.assertNotIn("dungeon_reward_service.award(", handler)
        self.assertNotIn("sql_message.update_ls(", handler)
        self.assertNotIn("sql_message.update_exp(", handler)
        self.assertNotIn("sql_message.send_back(", handler)
        application = (SOURCE_ROOT / "features" / "dungeon" / "application.py").read_text(encoding="utf-8")
        self.assertIn("class DungeonExploreExecutionApplication", application)
        self.assertIn("self.storage.prepare_resolution(", application)
        self.assertIn("self.storage.settle(", application)
        repository = (SOURCE_ROOT / "features" / "dungeon" / "repository.py").read_text(encoding="utf-8")
        self.assertIn("with DatabaseUnitOfWork(self.game_database, immediate=True) as uow:", repository)
        self.assertIn('uow.attach_database(self.player_database, "player_data")', repository)
        self.assertIn("dungeon_explore_operations", repository)
        self.assertIn("UPDATE user_xiuxian SET hp=?", repository)
        self.assertIn("UPDATE player_data.player_dungeon_status SET current_layer=?", repository)

    def test_training_completion_freezes_plan_before_cross_database_transaction(self) -> None:
        root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/training'
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/training/presentation/training_commands.py').read_text(encoding="utf-8")
        start = source.index("def make_choice")
        handler = source[start:source.index("def training_reset_limits", start)]
        self.assertIn("training_application.run_event(", handler)
        self.assertNotIn("training_events.handle_event(", handler)
        self.assertNotIn("get_all_field_data", source)
        planner = (SOURCE_ROOT / "features" / "training" / "event_planner.py").read_text(encoding="utf-8")
        repository = (SOURCE_ROOT / "features" / "training" / "event_repository.py").read_text(encoding="utf-8")
        self.assertIn("build_training_event_plan(", planner)
        self.assertIn("def freeze_plan(", repository)
        self.assertIn("def apply_frozen(", repository)
        self.assertIn("training_event_resolutions", repository)
        self.assertIn("AttachedDatabaseUnitOfWork", repository)
        self.assertIn("DELETE FROM training_event_resolutions", repository)

    def test_sect_rename_uses_transactional_service(self) -> None:
        source = (
            (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/sect/presentation/sect_commands.py'
        ).read_text(encoding="utf-8")
        service_source = (
            (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/sect/membership_service.py'
        ).read_text(encoding="utf-8")
        start = source.index("async def sect_rename_")
        end = source.index("@create_sect.handle", start)
        command = source[start:end]
        self.assertIn("sect_application.rename(", command)
        self.assertNotIn("sect_membership_service.rename_sect(", command)
        self.assertNotIn("sql_message.update_sect_name(", command)
        self.assertNotIn("sql_message.update_back_j(", command)
        self.assertNotIn("sql_message.update_sect_used_stone(", command)
        self.assertIn("BEGIN IMMEDIATE", service_source)
        self.assertIn("sect_rename_operations", service_source)

    def test_sect_member_removal_commands_use_transactional_service(self) -> None:
        source = (
            (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/sect/presentation/sect_commands.py'
        ).read_text(encoding="utf-8")

        kick_start = source.index("async def sect_kick_out_")
        out_start = source.index("async def sect_out_", kick_start)
        donate_start = source.index("async def sect_donate_", out_start)
        kick_command = source[kick_start:out_start]
        out_command = source[out_start:donate_start]

        self.assertIn("sect_application.kick(", kick_command)
        self.assertNotIn("sect_membership_service.kick_member(", kick_command)
        self.assertNotIn("sql_message.update_usr_sect(", kick_command)
        self.assertNotIn("sql_message.update_user_sect_contribution(", kick_command)

        self.assertIn("sect_application.leave(", out_command)
        self.assertNotIn("sect_membership_service.leave_sect(", out_command)
        self.assertNotIn("sql_message.update_usr_sect(", out_command)
        self.assertNotIn("sql_message.update_user_sect_contribution(", out_command)

    def test_sect_position_update_uses_transactional_service(self) -> None:
        source = (
            (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/sect/presentation/sect_commands.py'
        ).read_text(encoding="utf-8")
        start = source.index("async def sect_position_update_")
        end = source.index("@join_sect.handle", start)
        command = source[start:end]

        self.assertIn("sect_application.change_position(", command)
        self.assertNotIn("sect_membership_service.change_position(", command)
        self.assertNotIn("sql_message.update_usr_sect(", command)

    def test_sect_task_completion_preserves_period_and_initializes_message(self) -> None:
        sect_root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/sect'
        member_utils = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/sect/sect_member_utils.py').read_text(encoding="utf-8")
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/sect/presentation/sect_commands.py').read_text(encoding="utf-8")
        buff = (
            (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/buff/presentation/buff_commands.py'
        ).read_text(encoding="utf-8")
        start = source.index("async def sect_task_complete_")
        end = source.index("@sect_owner_change.handle", start)
        command = source[start:end]

        self.assertIn("def get_user_sect_task(user_id):", member_utils)
        self.assertNotIn("userstask", member_utils)
        self.assertIn("from ...sect.presentation.sect_commands import get_user_sect_task", buff)
        self.assertNotIn("userstask", buff)
        self.assertIn('msg = ""', command)
        self.assertIn('active_task["period"]', command)

    def test_entertainment_network_calls_use_io_runtime(self) -> None:
        entertainment = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/entertainment'
        expected_calls = {
            (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/entertainment/presentation/mod/alist_webdav.py': (
                "await run_blocking_io(\n            entertainment_application.webdav_list",
                "await run_blocking_io(\n            entertainment_application.webdav_info",
                "await run_blocking_io(\n            entertainment_application.webdav_download_link",
            ),
            (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/entertainment/presentation/mod/newapi_commands.py': (
                "await run_blocking_io(\n                    _run_checkin_for_target",
                "await run_blocking_io(\n        fetch_user_self",
            ),
            (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/entertainment/presentation/media_parser/service.py': (
                "return await entertainment_application.media_parser.parse_metas",
            ),
            SOURCE_ROOT
            / "features"
            / "entertainment"
            / "media_parser_application.py": (
                "return await self._blocking_runner(self._parse_sync, text, timeout=35)",
            ),
            (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/entertainment/presentation/mod/anime_reaction.py': (
                "await run_blocking_io(_fetch_nekos_sync",
            ),
            (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/entertainment/presentation/mod/music.py': (
                "songs = await run_blocking_io(",
            ),
        }

        missing = []
        for path, calls in expected_calls.items():
            source = path.read_text(encoding="utf-8")
            missing.extend(
                f"{path.relative_to(SOURCE_ROOT)}: {call}"
                for call in calls
                if call not in source
            )

        self.assertEqual(
            missing,
            [],
            "Blocking entertainment I/O found: " + ", ".join(missing),
        )

        direct_to_thread = []
        for path in entertainment.rglob("*.py"):
            if path.name == "io_runtime.py" or "vendor" in path.parts:
                continue
            if "asyncio.to_thread" in path.read_text(encoding="utf-8"):
                direct_to_thread.append(str(path.relative_to(SOURCE_ROOT)))

        self.assertEqual(
            direct_to_thread,
            [],
            "Entertainment code bypasses bounded I/O runtime: "
            + ", ".join(direct_to_thread),
        )

    def test_dufang_bet_enters_feature_application(self) -> None:
        source = (
            (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/dufang/presentation/dufang_commands.py'
        ).read_text(encoding="utf-8")
        start = source.index("async def unseal_(bot")
        handler = source[start:source.index("# 尘封之物类型", start)]
        self.assertIn("dufang_application.bet(", handler)
        self.assertNotIn("dufang_bet_service.place(", handler)
        self.assertIn("dufang_application.payout(", handler)
        self.assertIn("dufang_application.resolution(operation_id)", handler)
        self.assertIn("dufang_application.plan_for_bet(", handler)
        self.assertIn("dufang_application.reconcile_pending(", handler)
        self.assertLess(
            handler.index("dufang_application.reconcile_pending("),
            handler.index("current_stone = int(user_info['stone'])"),
        )
        self.assertIn("_settle_frozen_share(", handler)
        self.assertNotIn("runtime_random.", handler)
        self.assertNotIn("dufang_application.payout_result(", handler)
        self.assertNotIn("dufang_payout_service.settle(", handler)
        self.assertNotIn("dufang_payout_service.get_result(", handler)

    def test_lunhui_replay_queries_enter_feature_application(self) -> None:
        source = (
            (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/lunhui/presentation/lunhui_commands.py'
        ).read_text(encoding="utf-8")
        self.assertIn("lunhui_application.reset_result(", source)
        self.assertIn("lunhui_application.recall_result(", source)
        self.assertIn("lunhui_application.settle_result(", source)
        self.assertNotIn("cultivation_reset_service.get_result(", source)
        self.assertNotIn("lunhui_recall_service.get_result(", source)
        self.assertNotIn("lunhui_settlement_service.get_result(", source)

    def test_partner_protection_is_rechecked_inside_transactions(self) -> None:
        root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/buff'
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/buff/presentation/partner.py').read_text(encoding="utf-8")

        protection_start = source.index("async def two_exp_protect_")
        protection_end = source.index("@mentor_protect.handle", protection_start)
        protection_handler = source[protection_start:protection_end]
        self.assertIn("_partner_protection_service().set_status(", protection_handler)
        self.assertNotIn("save_player_user(", source)

        invite_start = source.index("async def two_exp_invite_")
        invite_end = source.index("async def check_is_partner", invite_start)
        invite_handler = source[invite_start:invite_end]
        self.assertIn('expected_target_protection="on"', invite_handler)
        self.assertIn('expected_target_protection="off"', invite_handler)

        invite_service = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/buff/transaction_service.py').read_text(encoding="utf-8")
        cultivation_service = (
            SOURCE_ROOT / "features" / "buff" / "partner_cultivation_repository.py"
        ).read_text(encoding="utf-8")
        protection_service = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/buff/partner_protection_service.py').read_text(encoding="utf-8")
        self.assertIn("_partner_cultivation_application_instance = None", source)
        self.assertIn("def _partner_cultivation_application(", source)
        self.assertIn("_partner_cultivation_application().apply(", source)
        self.assertNotIn("PartnerCultivationService", source)
        direct = source[source.index("async def direct_two_exp("):source.index("@two_exp_invite.handle")]
        self.assertNotIn("two_exp_cd.add_user(", direct)
        self.assertIn("BEGIN IMMEDIATE", invite_service)
        self.assertIn("AttachedDatabaseUnitOfWork", cultivation_service)
        self.assertIn("BEGIN IMMEDIATE", protection_service)
        self.assertIn("partner_protection_operations", protection_service)

        self.assertIn("_partner_invite_service_instance = None", source)
        self.assertIn("def _partner_invite_service(", source)
        self.assertIn("_partner_invite_service().create(", invite_handler)
        self.assertIn("_partner_invite_service().pending_for_user(", invite_handler)
        self.assertIn("_partner_invite_service().resolve(", source)
        self.assertNotIn("partner_invite_service.create(", source)
        self.assertNotIn("partner_invite_service.resolve(", source)
        self.assertIn("partner_cultivation_invites", invite_service)
        self.assertIn("expected_target_protection", invite_service)
        self.assertIn("_partner_protection_service_instance = None", source)
        self.assertIn("def _partner_protection_service(", source)
        self.assertIn("_partner_protection_service().get_status(", source)
        self.assertNotIn("partner_protection_service.set_status(", source)

    def test_partner_token_uses_feature_application(self) -> None:
        root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/buff'
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/buff/presentation/partner.py').read_text(encoding="utf-8")
        start = source.index("async def use_two_exp_token")
        end = source.index("@bind_partner.handle", start)
        handler = source[start:end]
        self.assertIn("_partner_token_application().apply(", handler)
        self.assertIn("_partner_token_application_instance = None", source)
        self.assertNotIn("PartnerTokenUseService", source)
        self.assertNotIn("_partner_token_service().apply(", handler)
        self.assertIn("expected_item_count=_sql_message().goods_num", handler)
        self.assertIn("expected_used_count=current_count", handler)

    def test_partner_bind_uses_lazy_transactional_service(self) -> None:
        root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/buff'
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/buff/presentation/partner.py').read_text(encoding="utf-8")
        start = source.index("async def agree_bind_")
        end = source.index("@apply_mentor.handle", start)
        handler = source[start:end]
        self.assertIn("_partner_bind_service_instance = None", source)
        self.assertIn("def _partner_bind_service(", source)
        self.assertIn("_partner_bind_service().apply(", handler)
        self.assertNotIn("partner_bind_service.apply(", handler)
        self.assertIn("expected_invitee_partner=invitee_partner", handler)
        self.assertIn("expected_inviter_partner=inviter_partner", handler)

    def test_partner_unbind_uses_lazy_transactional_service(self) -> None:
        root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/buff'
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/buff/presentation/partner.py').read_text(encoding="utf-8")
        start = source.index("async def unbind_partner_")
        end = source.index("@partner_rank.handle", start)
        handler = source[start:end]
        self.assertIn("_partner_unbind_service_instance = None", source)
        self.assertIn("def _partner_unbind_service(", source)
        self.assertIn("_partner_unbind_service().apply(", handler)
        self.assertNotIn("partner_unbind_service.apply(", handler)
        self.assertIn("expected_user_bind_time=partner_data.get", handler)
        self.assertIn("expected_partner_bind_time=partner_side.get", handler)

    def test_partner_breakthrough_uses_lazy_transactional_service(self) -> None:
        root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/buff'
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/buff/presentation/partner.py').read_text(encoding="utf-8")
        start = source.index("async def check_is_partner")
        handler = source[start:]
        self.assertIn("_partner_breakthrough_service_instance = None", source)
        self.assertIn("def _partner_breakthrough_service(", source)
        self.assertIn("_partner_breakthrough_service().apply(", handler)
        self.assertNotIn("partner_breakthrough_service.apply(", handler)
        self.assertIn("expected_user_exp=self_exp", handler)
        self.assertIn("expected_partner_exp=partner_exp", handler)
        self.assertIn("expected_affection=affection", handler)

    def test_mentor_protection_uses_one_application_transaction(self) -> None:
        root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/buff'
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/buff/presentation/partner.py').read_text(encoding="utf-8")
        service = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/buff/mentor_application_service.py').read_text(
            encoding="utf-8"
        )

        protection_start = source.index("async def mentor_protect_")
        protection_end = source.index("@my_exp_num.handle", protection_start)
        protection_handler = source[protection_start:protection_end]
        self.assertIn("_mentor_application_service().set_protection(", protection_handler)
        self.assertNotIn("save_mentor(", protection_handler)
        self.assertNotIn("_mentor_application_service().resolve(", protection_handler)

        apply_start = source.index("async def apply_mentor_")
        apply_end = source.index("async def expire_mentor_invite", apply_start)
        apply_handler = source[apply_start:apply_end]
        self.assertIn('event, "mentor-application"', apply_handler)
        self.assertIn("_mentor_application_service().create(", apply_handler)
        self.assertIn(
            "_mentor_application_result_message(created, mentor_id)", apply_handler
        )

        cooldown_start = source.index("def _get_mentor_apply_remaining")
        cooldown_end = source.index("def _get_pending_mentor_invites", cooldown_start)
        self.assertNotIn("save_mentor(", source[cooldown_start:cooldown_end])
        self.assertIn("BEGIN IMMEDIATE", service)
        self.assertIn("mentor_protection_operations", service)
        self.assertIn("rejected_applications", service)

    def test_mentor_bind_replays_before_pending_validation(self) -> None:
        root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/buff'
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/buff/presentation/partner.py').read_text(encoding="utf-8")
        service = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/buff/mentor_bind_service.py').read_text(encoding="utf-8")

        start = source.index("async def agree_mentor_")
        end = source.index("@reject_mentor.handle", start)
        handler = source[start:end]
        self.assertLess(
            handler.index("_mentor_bind_service().replay("),
            handler.index("_get_pending_mentor_invites("),
        )
        self.assertIn('event, "mentor-bind", mentor_id', handler)
        self.assertIn("_mentor_bind_service().apply(\n        operation_id", handler)

        send_start = source.index("async def _send_mentor_bind_success")
        send_end = source.index("@agree_mentor.handle", send_start)
        sender = source[send_start:send_end]
        self.assertIn('if result.status == "applied":', sender)
        self.assertIn("log_message(", sender)
        self.assertIn("_grant_mentor_titles_by_stats(", sender)
        self.assertIn("def replay(", service)
        self.assertIn("_operation_identity", service)

    def test_mentor_application_events_replay_before_mutable_state(self) -> None:
        root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/buff'
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/buff/presentation/partner.py').read_text(encoding="utf-8")
        service = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/buff/mentor_application_service.py').read_text(
            encoding="utf-8"
        )

        apply_start = source.index("async def apply_mentor_")
        apply_end = source.index("async def expire_mentor_invite", apply_start)
        apply_handler = source[apply_start:apply_end]
        self.assertLess(
            apply_handler.index("_mentor_application_service().replay_create("),
            apply_handler.index("_validate_mentor_application("),
        )
        self.assertIn('event, "mentor-application", user_id', apply_handler)
        self.assertNotIn("_find_pending_mentor_invite_by_apprentice(", apply_handler)
        self.assertNotIn("mentor_data.get(\"mentor_protect\")", apply_handler)

        expire_start = source.index("async def expire_mentor_invite")
        expire_end = source.index("async def _send_mentor_bind_success", expire_start)
        expire_handler = source[expire_start:expire_end]
        self.assertIn("mentor-application-expire:{invite_id}", expire_handler)
        self.assertIn('if expired.status == "applied":', expire_handler)
        self.assertNotIn("_get_pending_mentor_invites(", expire_handler)

        reject_start = source.index("async def reject_mentor_")
        reject_end = source.index("@my_mentor.handle", reject_start)
        reject_handler = source[reject_start:reject_end]
        self.assertLess(
            reject_handler.index("_mentor_application_service().replay_resolution("),
            reject_handler.index("_get_pending_mentor_invites("),
        )
        self.assertIn('event, "mentor-application-reject", mentor_id', reject_handler)
        self.assertIn("operation_id=operation_id", reject_handler)

        self.assertIn("mentor_application_create_operations", service)
        self.assertIn("mentor_application_resolution_operations", service)
        self.assertIn("def replay_create(", service)
        self.assertIn("def replay_resolution(", service)

    def test_mentor_expel_uses_lazy_transactional_service(self) -> None:
        root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/buff'
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/buff/presentation/partner.py').read_text(encoding="utf-8")
        start = source.index("async def unbind_mentor_")
        end = source.index("@mentor_transmission.handle", start)
        handler = source[start:end]
        # 解除关系同时清算 120% 传功修为：由 feature 清算服务承担，仍为惰性单例。
        self.assertIn("_mentor_dissolution_service_instance = None", source)
        self.assertIn("def _mentor_dissolution_service(", source)
        self.assertIn("_mentor_dissolution_service().settle(", handler)
        self.assertIn('action="expel"', handler)
        self.assertNotIn("mentor_dissolution_service.settle(", handler)
        self.assertIn("mentor_cd_until=mentor_cd_until", handler)
        self.assertIn("cooldown_until=apprentice_cd_until", handler)
        self.assertIn("pair_rebind_until=pair_rebind_until", handler)

    def test_mentor_breakthrough_reward_uses_lazy_transactional_service(self) -> None:
        root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/buff'
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/buff/presentation/partner.py').read_text(encoding="utf-8")
        start = source.index("def trigger_mentor_breakthrough_reward")
        handler = source[start:]
        self.assertIn("_mentor_breakthrough_reward_service_instance = None", source)
        self.assertIn("def _mentor_breakthrough_reward_service(", source)
        self.assertIn("_mentor_breakthrough_reward_service().apply(", handler)
        self.assertNotIn("mentor_breakthrough_reward_service.apply(", handler)
        self.assertIn("business_event_id", handler)
        self.assertIn("expected_reward_count=reward_count", handler)
        self.assertIn("reward_limit=MENTOR_BREAKTHROUGH_REWARD_LIMIT", handler)

    def test_apprentice_leave_uses_lazy_transactional_service(self) -> None:
        root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/buff'
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/buff/presentation/partner.py').read_text(encoding="utf-8")
        start = source.index("async def unbind_mentor_")
        end = source.index("@mentor_transmission.handle", start)
        handler = source[start:end]
        # 徒弟自行解除同样走 feature 清算服务（与逐出共用同一原子事务）。
        self.assertIn("_mentor_dissolution_service_instance = None", source)
        self.assertIn("def _mentor_dissolution_service(", source)
        self.assertIn("_mentor_dissolution_service().settle(", handler)
        self.assertIn('action="leave"', handler)
        self.assertNotIn("apprentice_leave_service.apply(", handler)
        self.assertIn('expected_apprentice_level=user_info["level"]', handler)
        self.assertIn("cooldown_until=apprentice_cd_until", handler)
        self.assertIn("pair_rebind_until=pair_rebind_until", handler)

    def test_mentor_graduation_uses_lazy_transactional_service(self) -> None:
        root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/buff'
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/buff/presentation/partner.py').read_text(encoding="utf-8")
        start = source.index("async def unbind_mentor_")
        end = source.index("@mentor_transmission.handle", start)
        handler = source[start:end]
        graduation_start = handler.index("if is_wujie_or_above")
        graduation_handler = handler[graduation_start:]
        self.assertIn("_mentor_graduation_service_instance = None", source)
        self.assertIn("def _mentor_graduation_service(", source)
        self.assertIn("_mentor_graduation_service().apply(", graduation_handler)
        self.assertNotIn("mentor_graduation_service.apply(", graduation_handler)
        self.assertIn("expected_mentor_stone=mentor_info[\"stone\"]", graduation_handler)
        self.assertIn("expected_apprentice_stone=user_info[\"stone\"]", graduation_handler)
        self.assertIn("cooldown_days=MENTOR_GRADUATE_PAIR_REBIND_COOLDOWN_DAYS", graduation_handler)
        self.assertIn("apprentice_title_ids=[MENTOR_TITLE_IDS[\"graduate\"]]", graduation_handler)
        self.assertIn("mentor_title_ids=mentor_titles", graduation_handler)

    def test_mentor_transmission_uses_lazy_transactional_service(self) -> None:
        root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/buff'
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/buff/presentation/partner.py').read_text(encoding="utf-8")
        start = source.index("async def mentor_transmission_")
        end = source.index("@partner_rank.handle", start)
        handler = source[start:end]
        self.assertIn("_mentor_transmission_service_instance = None", source)
        self.assertIn("def _mentor_transmission_service(", source)
        self.assertIn("_mentor_transmission_service().apply(", handler)
        self.assertNotIn("mentor_transmission_service.apply(", handler)
        self.assertIn('event, "transmission", mentor_id, target_id', handler)
        self.assertIn("expected_apprentice_exp=apprentice_exp", handler)
        self.assertIn("mentor_used=mentor_transmission_limit - mentor_remain", handler)
        self.assertIn("apprentice_used=mentor_transmission_limit - apprentice_remain", handler)
        self.assertIn("daily_limit=mentor_transmission_limit", handler)
        self.assertLess(handler.index("_mentor_transmission_service().apply("), handler.index("mentor_exp_cd.add_user"))

    def test_map_home_return_uses_one_event_transaction(self) -> None:
        root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/map'
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/map/presentation/map_commands.py').read_text(encoding="utf-8")
        service = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/map/home_return_service.py').read_text(encoding="utf-8")

        start = source.index("@go_home.handle")
        end = source.index("@map_help.handle", start)
        handler = source[start:end]
        self.assertIn("map_application.return_home(", handler)
        self.assertNotIn("map_home_return_service.return_home(", handler)
        self.assertIn('_map_operation_id(event, "home", user_id)', handler)
        self.assertNotIn("_save_map_status(", handler)
        self.assertNotIn("player_data_manager.get_fields(", handler)

        self.assertIn("BEGIN IMMEDIATE", service)
        self.assertIn("map_home_return_operations", service)
        self.assertLess(
            service.index("FROM map_home_return_operations WHERE operation_id=%s"),
            service.index('conn.table_exists("dongfu_status")'),
        )

    def test_map_interactive_actions_use_persistent_lifecycle(self) -> None:
        root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/map'
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/map/presentation/map_commands.py').read_text(encoding="utf-8")
        lifecycle = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/map/interactive_action_service.py').read_text(
            encoding="utf-8"
        )
        reward = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/map/resource_reward_service.py').read_text(
            encoding="utf-8"
        )

        start = source.index("async def _process_node_action")
        end = source.index("async def _resolve_interactive_action", start)
        start_handler = source[start:end]
        self.assertIn("map_application.interactive_replay(", start_handler)
        self.assertIn("map_application.interactive_start(", start_handler)
        self.assertNotIn("map_interactive_action_service.start(", start_handler)
        self.assertNotIn("update_user_stamina(", start_handler)
        self.assertNotIn("INTERACTIVE_ACTION_STATE", source)

        resolve_start = source.index("async def _resolve_interactive_action")
        resolve_end = source.index("def _build_map_enemy", resolve_start)
        resolve_handler = source[resolve_start:resolve_end]
        self.assertIn("map_application.get_active(", resolve_handler)
        self.assertIn("map_application.interactive_replay(", start_handler)
        self.assertNotIn("map_interactive_action_service.replay_start(", start_handler)
        self.assertNotIn("map_interactive_action_service.get_active(", resolve_handler)
        self.assertIn("map_application.interactive_settlement(", resolve_handler)
        self.assertNotIn("map_interactive_action_service.save_settlement(", resolve_handler)
        self.assertIn("map_application.resource_reward(", resolve_handler)
        self.assertNotIn("map_resource_reward_service.settle(", resolve_handler)
        self.assertIn("decide_interactive_reward(runtime_random.random()", resolve_handler)
        self.assertIn("random_source=runtime_random", resolve_handler)
        self.assertNotIn("decide_interactive_reward(random.random()", resolve_handler)
        self.assertIn("action_settlement=settlement", resolve_handler)
        self.assertNotIn('_set_cd(uid, "gather_cd_until"', resolve_handler)

        self.assertIn("map_interactive_start_operations", lifecycle)
        self.assertIn("map_interactive_terminal_operations", lifecycle)
        self.assertIn("BEGIN IMMEDIATE", lifecycle)
        self.assertIn("SET status='completed'", reward)
        self.assertIn("gather_cd_until=EXCLUDED.gather_cd_until", reward)

    def test_map_interactive_finish_reuses_feature_settlement_application(self) -> None:
        source = (SOURCE_ROOT / "features/map/application.py").read_text(encoding="utf-8")

        start = source.index("    def interactive_finish(")
        end = source.index("    def combat_pending(", start)
        finish = source[start:end]

        self.assertIn("return self.interactive_settlement(", finish)
        self.assertNotIn('return self._action("interactive_finish"', finish)

    def test_map_combat_settle_uses_combat_settlement_application(self) -> None:
        source = (SOURCE_ROOT / "features/map/application.py").read_text(encoding="utf-8")

        self.assertIn("from ..combat_settlement.application import CombatSettlementApplication", source)
        self.assertNotIn("repository or LegacyMapRepository(", source)
        init_start = source.index("    def __init__(")
        init_end = source.index("    def _action(", init_start)
        initialization = source[init_start:init_end]
        self.assertIn("CombatSettlementApplication(", initialization)

        start = source.index("    def combat_settle(")
        end = source.index("    def explore_start(", start)
        settle = source[start:end]

        self.assertIn("if self._explicit_repository is None:", settle)
        self.assertIn("_combat_settlement_application.settle(", settle)
        self.assertIn('return self._action("combat_settle"', settle)
        self.assertLess(
            settle.index("_combat_settlement_application.settle("),
            settle.index('return self._action("combat_settle"'),
        )

    def test_map_projection_helpers_use_feature_application(self) -> None:
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/map/presentation/map_commands.py').read_text(encoding="utf-8")

        daily_start = source.index("def _get_daily_limit")
        daily_end = source.index("def _save_daily_limit", daily_start)
        daily = source[daily_start:daily_end]
        self.assertIn("map_application.daily_limit(", daily)
        self.assertNotIn("_player_data_manager()", daily)

        cooldown_start = source.index("def _get_cd")
        cooldown_end = source.index("def _set_cd", cooldown_start)
        cooldown = source[cooldown_start:cooldown_end]
        self.assertIn("map_application.cooldown_until(", cooldown)
        self.assertNotIn("_player_data_manager()", cooldown)

        daily_write_start = source.index("def _save_daily_limit")
        daily_write_end = source.index("def _inc_daily_count", daily_write_start)
        self.assertIn("map_application.save_daily_limit(", source[daily_write_start:daily_write_end])
        cooldown_write_start = source.index("def _set_cd")
        cooldown_write_end = source.index("def _default_map_mission", cooldown_write_start)
        self.assertIn("map_application.set_cooldown(", source[cooldown_write_start:cooldown_write_end])

        explore_start = source.index("async def _start_explore")
        explore_end = source.index("async def _settle_explore", explore_start)
        explore = source[explore_start:explore_end]
        self.assertIn('map_application.cooldown_until(uid, "explore_start_cd_until")', explore)
        self.assertNotIn('get_field_data(uid, MAP_CD_TABLE', explore)

    def test_map_status_reads_through_feature_application_before_legacy_fallback(self) -> None:
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/map/presentation/map_commands.py').read_text(encoding="utf-8")
        start = source.index("def _get_player_map_status")
        end = source.index("def _init_player_map_status", start)
        helper = source[start:end]
        self.assertIn("map_application.map_status(", helper)
        self.assertIn("if data is None:", helper)
        self.assertNotIn("_player_data_manager().get_fields", helper)

    def test_map_status_initialization_and_repair_use_feature_writer(self) -> None:
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/map/presentation/map_commands.py').read_text(encoding="utf-8")
        start = source.index("def _get_player_map_status")
        save_start = source.rfind("\ndef _save_player_map_status", 0, start) + 1
        end = source.index("def _parse_map_query", start)
        helpers = source[save_start:end]
        normalize = helpers[helpers.index("def _get_player_map_status"):]
        normalize = normalize[:normalize.index("def _is_canonical_map_status")]
        self.assertEqual(normalize.count("_save_player_map_status("), 1)
        self.assertIn("node_id = node[\"id\"]", normalize)
        self.assertIn("def _save_player_map_status(", helpers)
        self.assertIn("map_application.save_status(", helpers)
        self.assertNotIn("def _save_map_status", helpers)

    def test_map_explore_status_reads_through_feature_application(self) -> None:
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/map/presentation/map_commands.py').read_text(encoding="utf-8")
        start = source.index("def _get_explore_status")
        end = source.index("def _save_explore_status", start)
        helper = source[start:end]
        self.assertIn("map_application.explore_status(", helper)
        self.assertNotIn("_player_data_manager().get_fields", helper)

        write_start = source.index("def _save_explore_status")
        write_end = source.index("# =========================================\n# 探索事件流", write_start)
        self.assertIn("map_application.save_explore_status(", source[write_start:write_end])

    def test_map_mission_reads_through_feature_application(self) -> None:
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/map/presentation/map_commands.py').read_text(encoding="utf-8")
        start = source.index("def _get_map_mission")
        end = source.index("def _save_map_mission", start)
        helper = source[start:end]
        self.assertIn("map_application.mission(", helper)
        self.assertNotIn("_player_data_manager().get_fields", helper)

        write_start = source.index("def _save_map_mission")
        write_end = source.index("def _roll_new_map_mission", write_start)
        self.assertIn("map_application.save_mission(", source[write_start:write_end])

    def test_map_dongfu_existing_check_reads_through_feature_application(self) -> None:
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/map/presentation/map_commands.py').read_text(encoding="utf-8")
        start = source.index("@build_dongfu.handle")
        end = source.index("@go_home.handle", start)
        handler = source[start:end]
        self.assertIn("map_application.dongfu(", handler)
        self.assertNotIn("get_fields(user_id, DONGFU_TABLE)", handler)

    def test_map_nearby_display_reads_through_bounded_feature_application(self) -> None:
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/map/presentation/map_commands.py').read_text(encoding="utf-8")
        start = source.index("@nearby_users_cmd.handle")
        end = source.index("@dao_qc.handle", start)
        handler = source[start:end]
        self.assertIn("await map_application.nearby_display(", handler)
        self.assertIn("random_source=runtime_random", handler)
        self.assertNotIn("_get_all_in_same_node", source)
        self.assertNotIn("seen_ids", handler)
        self.assertNotIn("map_application.nearby_players(", handler)

    def test_map_node_combat_uses_persistent_start_task(self) -> None:
        root = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/map'
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/map/presentation/map_commands.py').read_text(encoding="utf-8")
        application = (SOURCE_ROOT / "features" / "map" / "application.py").read_text(encoding="utf-8")
        battle_adapter = (SOURCE_ROOT / "compatibility" / "legacy_map_battle.py").read_text(encoding="utf-8")
        player_fight = (SOURCE_ROOT / "features" / "combat_settlement" / "engine.py").read_text(encoding="utf-8")
        lifecycle = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/map/combat_lifecycle_service.py').read_text(
            encoding="utf-8"
        )

        start = source.index("async def _process_node_combat")
        end = source.index("def _get_explore_status", start)
        handler = source[start:end]
        self.assertIn("map_application.combat_pending(", handler)
        self.assertIn("map_application.combat_replay(", handler)
        self.assertIn("map_application.combat_start(", handler)
        self.assertIn("map_application.combat_save_plan(", handler)
        self.assertIn("await map_application.combat_battle(", handler)
        self.assertNotIn("Boss_fight(", handler)
        self.assertIn("random_source=runtime_random", handler)
        self.assertNotIn("= random.random()", handler)
        self.assertNotIn("map_combat_lifecycle_service.save_plan(", handler)
        self.assertNotIn("update_user_stamina(", handler)
        self.assertNotIn('_set_cd(uid, "combat_cd_until"', handler)
        self.assertNotIn("player_data_manager.update_or_write_data(", handler)
        self.assertIn("map_combat_start_operations", lifecycle)
        self.assertIn("BEGIN IMMEDIATE", lifecycle)
        self.assertIn("combat_cd_until=EXCLUDED.combat_cd_until", lifecycle)
        self.assertIn("async def combat_battle(", application)
        self.assertIn("combat_runner=build_legacy_map_battle_runner()", source)
        self.assertNotIn("from ..xiuxian_utils.player_fight import Boss_fight", source)
        for provider in (
            "player_data_provider=get_players_attributes",
            "boss_attribute_provider=get_boss_attributes",
            "boss_buff_provider=generate_boss_buff",
            "boss_skill_provider=generate_boss_skill",
            "boss_status_updater=update_data_boss_status",
            "player_status_updater=update_all_user_status",
        ):
            self.assertIn(provider, battle_adapter)
        self.assertIn("player_status_updater=None", player_fight)

    def test_map_explore_start_uses_feature_repository(self) -> None:
        source = (
            (Path(__file__).parents[1]) / 'nonebot_plugin_xiuxian_2/features/map/presentation/map_commands.py'
        ).read_text(encoding="utf-8")
        start = source.index("async def _start_explore")
        end = source.index("async def _settle_explore", start)
        handler = source[start:end]
        self.assertIn("map_application.explore_start(", handler)
        self.assertNotIn("map_explore_start_service.start(", handler)
        self.assertIn("runtime_clock.now()", handler)
        self.assertIn("runtime_ids.new_id()", handler)
        self.assertNotIn("datetime.now()", handler)
        self.assertNotIn("time.time_ns()", handler)

    def test_map_explore_settlement_uses_feature_repository(self) -> None:
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/map/presentation/map_commands.py').read_text(encoding="utf-8")
        start = source.index("async def _settle_explore")
        end = source.index("@fishing_cmd.handle", start)
        handler = source[start:end]
        self.assertIn("map_application.explore_settle(", handler)
        self.assertNotIn("map_explore_settlement_service.settle(", handler)
        self.assertIn("clock=runtime_clock", handler)
        self.assertIn("random_source=runtime_random", handler)
        self.assertNotIn("random.random()", handler)

    def test_map_mission_claim_uses_feature_repository(self) -> None:
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/map/presentation/map_commands.py').read_text(encoding="utf-8")
        start = source.index("@map_mission_claim_cmd.handle")
        handler = source[start:]
        self.assertIn("map_application.mission_claim(", handler)
        self.assertNotIn("map_mission_claim_service.claim(", handler)
        self.assertIn("clock=runtime_clock", handler)

    def test_map_seed_purchase_uses_feature_repository(self) -> None:
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/map/presentation/map_commands.py').read_text(encoding="utf-8")
        start = source.index("@buy_seed.handle")
        end = source.index("def _interactive_start_message", start)
        handler = source[start:end]
        self.assertIn("map_application.purchase_seed(", handler)
        self.assertNotIn("seed_purchase_service.purchase(", handler)
        self.assertIn("runtime_ids.new_id()", handler)
        self.assertIn("clock=runtime_clock", handler)

    def test_map_dongfu_build_uses_feature_repository(self) -> None:
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/map/presentation/map_commands.py').read_text(encoding="utf-8")
        start = source.index("@build_dongfu.handle")
        end = source.index("@go_home.handle", start)
        handler = source[start:end]
        self.assertIn("map_application.build_dongfu(", handler)
        self.assertNotIn("map_dongfu_build_service.build(", handler)
        self.assertIn("runtime_ids.new_id()", handler)

    def test_map_dao_battle_uses_injected_random(self) -> None:
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/map/presentation/map_commands.py').read_text(encoding="utf-8")
        start = source.index("@dao_qc.handle")
        end = source.index("@dao_view.handle", start)
        handler = source[start:end]
        self.assertIn("await map_application.random_nearby_target(", handler)
        self.assertIn("random_source=runtime_random", handler)
        self.assertNotIn("_get_all_in_same_node", handler)
        self.assertIn("runtime_random.random()", handler)
        self.assertNotIn("else random.choice(nearby)", handler)
        self.assertNotIn("= random.random()", handler)

    def test_map_json_io_uses_infrastructure_adapter(self) -> None:
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/map/presentation/map_commands.py').read_text(encoding="utf-8")
        provider = (SOURCE_ROOT / "features" / "map" / "static_data.py").read_text(encoding="utf-8")
        start = source.index("def _load_map_data")
        end = source.index("def _all_realms", start)
        loader = source[start:end]
        self.assertIn("map_data_provider.load()", loader)
        self.assertIn("map_data_provider = MapStaticDataProvider(", source)
        self.assertIn("path=MAP_FILE", source)
        self.assertIn("self.reader.read_object(self.path)", provider)
        self.assertNotIn("open(", loader)
        self.assertNotIn("json.load(", loader)

    def test_map_reward_resolution_uses_injected_feature_resolver(self) -> None:
        facade = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/map/presentation/map_commands.py').read_text(encoding="utf-8")
        resolver = (SOURCE_ROOT / "features" / "map" / "rewards.py").read_text(encoding="utf-8")

        self.assertIn("map_reward_resolver = MapRewardResolver(", facade)
        self.assertIn("item_catalog=map_item_catalog", facade)
        self.assertIn("self._catalog = None", facade)
        self.assertIn("self._catalog = Items()", facade)
        for method in ("roll_rewards", "roll_dongfu_material", "roll_skill_equip_drop", "roll_mission_reward"):
            self.assertIn(f"map_reward_resolver.{method}(", facade)
            self.assertIn(f"def {method}(", resolver)
        self.assertNotIn("items = Items()", facade)
        self.assertNotIn("def _roll_rewards(", facade)
        self.assertNotIn("def _roll_skill_equip_drop(", facade)

    def test_dungeon_purchase_uses_sql_application(self) -> None:
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/dungeon/presentation/dungeon_commands.py').read_text(encoding="utf-8")
        start = source.index("async def handle_dungeon_purchase")
        end = source.index("@dungeon_exit.handle", start)
        handler = source[start:end]
        self.assertIn("dungeon_application.operation_result(", handler)
        self.assertIn("dungeon_application.purchase(", handler)
        self.assertNotIn("dungeon_purchase_service.purchase(", handler)
        self.assertIn("dungeon_ids.new_id()", handler)

    def test_arena_purchase_uses_feature_application_and_uuid(self) -> None:
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/arena/presentation/arena_commands.py').read_text(encoding="utf-8")
        start = source.index("async def arena_buy_")
        end = source.index("@arena_honor.handle", start)
        handler = source[start:end]
        self.assertIn("arena_application.purchase(", handler)
        self.assertIn("arena_ids.new_id()", handler)
        self.assertNotIn("arena_purchase_service.purchase(\n", handler)

    def test_arena_challenge_replays_through_application(self) -> None:
        source = ((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/arena/presentation/arena_commands.py').read_text(encoding="utf-8")
        start = source.index("async def arena_challenge_")
        handler = source[start:source.index("@arena_view.handle", start)]
        self.assertIn("arena_application.settlement_result(", handler)
        self.assertIn("arena_application.settle(", handler)
        self.assertNotIn("arena_challenge_settlement_service.settle(\n", handler)
        self.assertIn("arena_ids.new_id()", handler)
        self.assertNotIn("arena_challenge_settlement_service.get_result(", handler)


if __name__ == "__main__":
    unittest.main()
