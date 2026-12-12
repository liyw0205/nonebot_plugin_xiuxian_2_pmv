from __future__ import annotations

import asyncio
import ast
import contextlib
import io
import json
import sqlite3
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

from nonebot_plugin_xiuxian_2.bootstrap import (
    CommandSpec,
    FeatureManifest,
    FeatureRegistry,
    Lifecycle,
    LifecyclePhase,
    RouteSpec,
    build_runtime_context,
)
from nonebot_plugin_xiuxian_2.core.result import OperationOutcome, utc_now
from nonebot_plugin_xiuxian_2.features.daily_fortune.application import DailyFortuneApplication
from nonebot_plugin_xiuxian_2.features.daily_fortune.migrations import apply_daily_fortune
from nonebot_plugin_xiuxian_2.infrastructure.database import (
    DatabaseUnitOfWork,
    Migration,
    MigrationRunner,
    OperationLedger,
    ReconcileService,
)
from nonebot_plugin_xiuxian_2.infrastructure.observability import current_context, trace_context
from nonebot_plugin_xiuxian_2.adapters.nonebot import context_from_event
from nonebot_plugin_xiuxian_2.plugin import apply_platform_schema, build_lifecycle, build_migrations, build_registry
from nonebot_plugin_xiuxian_2.cli import main as cli_main


class RefactorArchitectureTests(unittest.TestCase):
    def test_runtime_and_deferred_scheduler_do_not_import_a_framework_boundary(self) -> None:
        root = Path(__file__).resolve().parents[2] / "nonebot_plugin_xiuxian_2"
        forbidden = {"nonebot", "flask", "astrbot", "adapters", "compatibility"}
        for relative in (
            "bootstrap/runtime.py", "infrastructure/scheduler/deferred.py",
            "infrastructure/scheduler/job_queue.py",
        ):
            with self.subTest(path=relative):
                tree = ast.parse((root / relative).read_text(encoding="utf-8"))
                for node in ast.walk(tree):
                    if isinstance(node, ast.ImportFrom):
                        self.assertFalse(set((node.module or "").split(".")) & forbidden)
                    elif isinstance(node, ast.Import):
                        for alias in node.names:
                            self.assertFalse(set(alias.name.split(".")) & forbidden)

    def test_messaging_models_do_not_import_nonebot_adapter(self) -> None:
        path = (
            Path(__file__).resolve().parents[2]
            / "nonebot_plugin_xiuxian_2/infrastructure/messaging/models.py"
        )
        tree = ast.parse(path.read_text(encoding="utf-8"))
        imported_modules = {
            node.module
            for node in ast.walk(tree)
            if isinstance(node, ast.ImportFrom) and node.module
        }
        self.assertFalse(
            any(
                module.startswith("nonebot_plugin_xiuxian_2.adapters.nonebot")
                for module in imported_modules
            ),
            sorted(imported_modules),
        )

    def test_messaging_delivery_and_resolution_do_not_construct_nonebot_segments(self) -> None:
        root = Path(__file__).resolve().parents[2]
        for relative in (
            "nonebot_plugin_xiuxian_2/infrastructure/messaging/delivery.py",
            "nonebot_plugin_xiuxian_2/infrastructure/messaging/media.py",
        ):
            with self.subTest(path=relative):
                path = root / relative
                source = path.read_text(encoding="utf-8")
                tree = ast.parse(source)
                imported_modules = {
                    node.module
                    for node in ast.walk(tree)
                    if isinstance(node, ast.ImportFrom) and node.module
                }
                self.assertFalse(
                    any(
                        module.startswith("nonebot_plugin_xiuxian_2.adapters.nonebot")
                        for module in imported_modules
                    ),
                    sorted(imported_modules),
                )
                self.assertNotIn("MessageSegment", source)
                for platform_marker in ("QQ", "OneBot", "mqqapi", "40054005", "40034128", "11293"):
                    self.assertNotIn(platform_marker, source)

    def test_messaging_port_is_owned_by_core(self) -> None:
        root = Path(__file__).resolve().parents[2]
        path = root / "nonebot_plugin_xiuxian_2/core/ports/contracts.py"
        tree = ast.parse(path.read_text(encoding="utf-8"))
        names = {
            node.name
            for node in tree.body
            if isinstance(node, (ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef))
        }
        self.assertIn("MessageTransport", names)

    def test_core_messaging_contracts_do_not_import_platform_adapters(self) -> None:
        root = Path(__file__).resolve().parents[2]
        for relative in (
            "nonebot_plugin_xiuxian_2/core/messaging.py",
            "nonebot_plugin_xiuxian_2/core/ports/contracts.py",
        ):
            with self.subTest(path=relative):
                tree = ast.parse((root / relative).read_text(encoding="utf-8"))
                imported_modules = {
                    node.module
                    for node in ast.walk(tree)
                    if isinstance(node, ast.ImportFrom) and node.module
                }
                self.assertFalse(
                    any("adapters" in module.split(".") for module in imported_modules),
                    sorted(imported_modules),
                )

    def test_background_scheduler_does_not_import_nonebot_adapter(self) -> None:
        path = (
            Path(__file__).resolve().parents[2]
            / "nonebot_plugin_xiuxian_2/infrastructure/scheduler/background_jobs.py"
        )
        tree = ast.parse(path.read_text(encoding="utf-8"))
        imported_modules = {
            node.module
            for node in ast.walk(tree)
            if isinstance(node, ast.ImportFrom) and node.module
        }
        self.assertFalse(
            any(
                module.startswith("nonebot_plugin_xiuxian_2.adapters.nonebot")
                for module in imported_modules
            ),
            sorted(imported_modules),
        )

    def test_runtime_settings_do_not_read_a_host_or_persisted_sources_at_import(self) -> None:
        path = (
            Path(__file__).resolve().parents[2]
            / "nonebot_plugin_xiuxian_2/infrastructure/config/runtime_settings.py"
        )
        tree = ast.parse(path.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom):
                self.assertFalse(set((node.module or "").split(".")) & {"nonebot", "adapters", "compatibility", "main"})
            elif isinstance(node, ast.Import):
                for alias in node.names:
                    self.assertFalse(set(alias.name.split(".")) & {"nonebot", "adapters", "compatibility"})
            elif isinstance(node, ast.Call) and isinstance(node.func, ast.Name):
                self.assertNotIn(node.func.id, {"get_driver", "XiuConfig"})

    def test_operation_outcome_uses_injected_clock(self) -> None:
        class FixedClock:
            def now(self):
                return datetime(2026, 9, 12, 1, 2, 3, tzinfo=timezone.utc)

        clock = FixedClock()
        self.assertEqual(utc_now(clock), "2026-09-12T01:02:03+00:00")
        outcome = OperationOutcome.applied("op", "action", clock=clock)
        self.assertEqual(outcome.occurred_at, "2026-09-12T01:02:03+00:00")
        self.assertEqual(OperationOutcome.applied("op-2", "action").occurred_at, "")

    def test_command_context_normalizes_qq_and_onebot_events(self) -> None:
        class Event:
            __module__ = "nonebot.adapters.qq.event"
            group_openid = "g"
            message_id = "m"
            author = type("Author", (), {"id": "u"})()

        context = context_from_event(Event())
        self.assertEqual((context.platform, context.scene, context.group_id, context.user_id), ("qq", "group", "g", "u"))

    def test_framework_compatibility_preserves_nonebot_injection_markers(self) -> None:
        from nonebot.params import CommandArg as NoneBotCommandArg

        from nonebot_plugin_xiuxian_2.compatibility.framework import CommandArg

        self.assertIs(CommandArg, NoneBotCommandArg)

    def test_compatibility_package_exports_remain_lazy_and_stable(self) -> None:
        from nonebot_plugin_xiuxian_2.compatibility import SignInService as PackageSignInService
        from nonebot_plugin_xiuxian_2.compatibility.sign_in import SignInService

        self.assertIs(PackageSignInService, SignInService)

    def test_manifest_rejects_duplicate_commands_and_requires_permissions(self) -> None:
        registry = FeatureRegistry()
        registry.register(
            FeatureManifest(
                key="one", title="one", owner="test",
                commands=(CommandSpec("same", permission="user"),),
                routes=(RouteSpec("/one", permission="user"),),
                test_tag="one",
            )
        )
        with self.assertRaises(ValueError):
            registry.register(
                FeatureManifest(
                    key="two", title="two", owner="test",
                    commands=(CommandSpec("same", permission="user"),),
                    test_tag="two",
                )
            )

    def test_registry_accepts_immutable_disabled_collection(self) -> None:
        registry = build_registry(disabled=frozenset({"daily_fortune"}))
        self.assertNotIn("daily_fortune", {feature.key for feature in registry.features})

    def test_lifecycle_is_idempotent_and_orders_callbacks(self) -> None:
        calls: list[str] = []
        lifecycle = Lifecycle()
        for phase in Lifecycle.ORDER:
            lifecycle.register(phase, lambda phase=phase: calls.append(phase.value))
        asyncio.run(lifecycle.start())
        asyncio.run(lifecycle.start())
        self.assertEqual(calls, [phase.value for phase in Lifecycle.ORDER])
        self.assertEqual(lifecycle.state.phase, LifecyclePhase.READY)

    def test_readiness_forced_state_does_not_evaluate_live_check(self) -> None:
        from nonebot_plugin_xiuxian_2.bootstrap import Readiness

        readiness = Readiness()
        readiness.register("database", lambda: (_ for _ in ()).throw(RuntimeError("closed")))
        readiness.set("database", True)
        report = readiness.report()
        self.assertTrue(report.ready)
        self.assertEqual(report.checks, {"database": True})

    def test_concurrent_lifecycle_start_runs_each_phase_once(self) -> None:
        calls: list[str] = []
        lifecycle = Lifecycle()
        for phase in Lifecycle.ORDER:
            lifecycle.register(phase, lambda phase=phase: calls.append(phase.value))

        async def run():
            await asyncio.gather(lifecycle.start(), lifecycle.start())

        asyncio.run(run())
        self.assertEqual(calls, [phase.value for phase in Lifecycle.ORDER])

    def test_failed_phase_runs_its_shutdown_callback(self) -> None:
        calls: list[str] = []
        lifecycle = Lifecycle()

        def ensure_filesystem() -> None:
            calls.append("ensure")
            raise RuntimeError("half-started")

        def shutdown_filesystem() -> None:
            calls.append("shutdown")

        lifecycle.register(
            LifecyclePhase.FILESYSTEM,
            ensure_filesystem,
            shutdown=shutdown_filesystem,
        )
        state = asyncio.run(lifecycle.start())
        self.assertEqual(state.phase, LifecyclePhase.NOT_READY)
        self.assertEqual(calls, ["ensure", "shutdown"])

    def test_daily_fortune_ledger_and_reconcile(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            database = str(Path(directory) / "game.db")
            with DatabaseUnitOfWork(database) as uow:
                apply_platform_schema(uow)
                apply_daily_fortune(uow)
            clock = lambda: datetime(2026, 9, 12, tzinfo=timezone.utc)
            random_source = type("Random", (), {"randint": lambda self, start, end: 90})()
            app = DailyFortuneApplication(database, clock=clock, random_source=random_source)
            first = app.claim(user_id="u-1", operation_id="op-1")
            replay = app.claim(user_id="u-1", operation_id="op-1")
            self.assertTrue(first.ok)
            self.assertEqual(replay.status, "replayed")
            with DatabaseUnitOfWork(database) as uow:
                report = ReconcileService().inspect(uow)
            self.assertTrue(report.clean)

    def test_migration_checksum_and_order_are_persisted(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            database = str(Path(directory) / "game.db")
            runner = MigrationRunner(
                [Migration("001", "one", lambda uow: uow.execute("CREATE TABLE sample (id INTEGER)"))]
            )
            with DatabaseUnitOfWork(database) as uow:
                self.assertEqual(runner.apply(uow), ["001"])
            with DatabaseUnitOfWork(database) as uow:
                self.assertEqual(runner.apply(uow), [])
                row = uow.query_one("SELECT version, checksum FROM schema_migrations")
                self.assertEqual(row["version"], "001")

    def test_migration_preview_is_read_only(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            database = str(Path(directory) / "game.db")
            runner = MigrationRunner(
                [Migration("001", "one", lambda uow: uow.execute("CREATE TABLE sample (id INTEGER)"))]
            )
            with DatabaseUnitOfWork(database) as uow:
                self.assertEqual(runner.preview(uow), ["001"])
            with DatabaseUnitOfWork(database) as uow:
                table = uow.query_one(
                    "SELECT 1 AS present FROM sqlite_master "
                    "WHERE type = 'table' AND name = 'schema_migrations'"
                )
                self.assertIsNone(table)

    def test_cli_migrate_dry_run_does_not_record_schema_versions(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            self.assertEqual(cli_main(["migrate", "--data-dir", directory, "--dry-run"]), 0)
            database = Path(directory) / "xiuxian.db"
            with sqlite3.connect(database) as connection:
                self.assertEqual(
                    connection.execute(
                        "SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'schema_migrations'"
                    ).fetchone(),
                    None,
                )

    def test_cli_migrate_routes_arena_weekly_rank_schema_to_player_database(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            output = io.StringIO()
            with contextlib.redirect_stdout(output):
                self.assertEqual(cli_main(["migrate", "--data-dir", directory, "--dry-run"]), 0)
            pending = json.loads(output.getvalue())["pending"]
            self.assertIn("arena.006", pending["player_db"])
            self.assertNotIn("arena.006", pending["game_db"])
            self.assertIn("world_events.002", pending["player_db"])
            self.assertNotIn("world_events.002", pending["game_db"])

    def test_trace_context_redacts_scope_and_restores_values(self) -> None:
        self.assertEqual(current_context()["operation_id"], "")
        with trace_context(request_id="req", operation_id="op", user_scope="user-1234"):
            context = current_context()
            self.assertEqual(context["request_id"], "req")
            self.assertEqual(context["operation_id"], "op")
            self.assertEqual(context["user_scope"], "us***34")
        self.assertEqual(current_context()["operation_id"], "")

    def test_migration_catalog_is_complete_and_reused_by_runtime(self) -> None:
        migrations = build_migrations()
        self.assertGreaterEqual(len(migrations), 50)
        versions = [migration.version for migration in migrations]
        self.assertEqual(versions, sorted(set(versions)))
        with tempfile.TemporaryDirectory() as directory:
            _lifecycle, _readiness, context = build_lifecycle(
                build_runtime_context(data_dir=directory)
            )
            self.assertEqual(
                versions,
                [migration.version for migration in context.migrations.migrations],
            )


if __name__ == "__main__":
    unittest.main()
