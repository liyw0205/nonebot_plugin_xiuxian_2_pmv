import asyncio
import tempfile
import unittest
from pathlib import Path

from nonebot_plugin_xiuxian_2.bootstrap import LifecyclePhase, build_runtime_context
from nonebot_plugin_xiuxian_2.features.void_realm.pvp import default_build
from nonebot_plugin_xiuxian_2.features.void_realm.migrations import MIGRATION
from nonebot_plugin_xiuxian_2.features.void_realm.interaction_migration import MIGRATION as INTERACTION_MIGRATION
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork, MigrationRunner
from nonebot_plugin_xiuxian_2.paths import configure_paths, get_paths
from nonebot_plugin_xiuxian_2.plugin import build_lifecycle, build_migrations, build_registry, migrations_for_database
from tests.bootstrap import copy_static_data


class RuntimeTests(unittest.IsolatedAsyncioTestCase):
    async def test_public_migration_ownership_and_real_lifecycle_worker_recovery(self):
        versions = [m.version for m in build_migrations()]
        self.assertEqual(versions, sorted(set(versions)))
        self.assertIn(MIGRATION, migrations_for_database(build_migrations(), "game_db"))
        self.assertIn(INTERACTION_MIGRATION, migrations_for_database(build_migrations(), "game_db"))
        for db in ("player_db", "trade_db", "impart_db", "message_db"):
            self.assertNotIn(MIGRATION, migrations_for_database(build_migrations(), db))
            self.assertNotIn(INTERACTION_MIGRATION, migrations_for_database(build_migrations(), db))
        self.assertEqual(build_registry().command_index()["虚空幻境"][0], "void_realm")
        self.assertNotIn("虚空幻境", build_registry(disabled={"void_realm"}).command_index())
        old_paths = get_paths().data
        try:
            with tempfile.TemporaryDirectory(prefix="void-runtime-") as directory:
                data = copy_static_data(Path(__file__).resolve().parents[1] / "data/xiuxian", Path(directory) / "data")
                context = build_runtime_context(data_dir=data, settings={}, legacy_startup=False)
                lifecycle, readiness, context = build_lifecycle(context)
                state = await lifecycle.start()
                self.assertEqual(state.phase, LifecyclePhase.READY, state.error_traceback)
                try:
                    commands = context.services["void_realm"]
                    self.assertEqual(commands.names.database, context.database.path("game_db"))
                    pvp = context.services["void_realm_pvp"]
                    owners = ("onebot:bot:1", "onebot:bot:2")
                    for owner in owners:
                        commands.handle(owner, "start", "开始")
                        commands.handle(owner, "build", "PVP 保存")
                    invite = pvp.execute(owners[0], "invite", "invite", {"target": owners[1]}, version=1)
                    pvp.execute(owners[1], "accept", "accept", {"invite": invite["invite_id"]}, version=1)
                    match = pvp.execute(owners[0], "confirm", "confirm", {"invite": invite["invite_id"]}, version=2)
                    worker = context.services["void_realm_worker"]
                    daily_worker = context.services["void_realm_daily_worker"]
                    self.assertFalse(daily_worker.done())
                    for _ in range(100):
                        if pvp.match(owners[0], match["match_id"])[1] > 1:
                            break
                        await asyncio.sleep(0.01)
                    self.assertGreater(pvp.match(owners[0], match["match_id"])[1], 1)
                    self.assertFalse(worker.done())
                    for spec in context.database.specs():
                        with DatabaseUnitOfWork(spec.path, read_only=True) as uow:
                            tables = uow.query_all("SELECT name FROM sqlite_master WHERE name LIKE 'void_realm_%'")
                        self.assertEqual(bool(tables), spec.key == "game_db")
                finally:
                    await lifecycle.shutdown()
                self.assertTrue(worker.done())
                self.assertTrue(daily_worker.done())
                restarted = build_runtime_context(data_dir=data, settings={}, legacy_startup=False)
                next_lifecycle, _, restarted = build_lifecycle(restarted)
                next_state = await next_lifecycle.start()
                self.assertEqual(next_state.phase, LifecyclePhase.READY, next_state.error_traceback)
                try:
                    recovered = restarted.services["void_realm_pvp"]
                    version = recovered.match(owners[0], match["match_id"])[1]
                    for _ in range(100):
                        if recovered.match(owners[0], match["match_id"])[1] > version:
                            break
                        await asyncio.sleep(0.01)
                    self.assertGreater(recovered.match(owners[0], match["match_id"])[1], version)
                    self.assertIsNotNone(restarted.services["void_realm"].pve.current(owners[0]))
                finally:
                    await next_lifecycle.shutdown()
        finally:
            configure_paths(old_paths)
