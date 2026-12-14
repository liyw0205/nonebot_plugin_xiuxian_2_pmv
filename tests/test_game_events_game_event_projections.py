import tempfile
import sys
import unittest
from importlib import import_module
from types import ModuleType
from pathlib import Path
from unittest.mock import Mock, patch

from nonebot_plugin_xiuxian_2.core.errors import DomainError
from nonebot_plugin_xiuxian_2.compatibility.game_event_effects import LegacyGameEventEffects
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork, Migration, MigrationRunner, OutboxStore
from nonebot_plugin_xiuxian_2.plugin import build_migrations, migrations_for_database
from nonebot_plugin_xiuxian_2.features.game_events.migrations import (
    DAILY_SOURCE_STATISTICS_MIGRATION_VERSION,
    DONGFU_HARVEST_STATISTICS_MIGRATION_VERSION,
    MIGRATION_VERSION,
    apply_dongfu_harvest_statistics_player,
    apply_game_event_statistics_player,
    apply_daily_source_statistics_player,
)
from nonebot_plugin_xiuxian_2.features.game_events.statistics import GameEventStatisticsRepository


class GameEventProjectionTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        root = Path(self.temp.name)
        self.game = root / "game.db"
        self.player = root / "player.db"
        with DatabaseUnitOfWork(self.game) as uow:
            OutboxStore().ensure_schema(uow)
        with DatabaseUnitOfWork(self.player) as uow:
            apply_game_event_statistics_player(uow)

    def tearDown(self) -> None:
        self.temp.cleanup()

    def test_statistics_receipt_makes_replay_idempotent(self) -> None:
        repository = GameEventStatisticsRepository(self.player)
        increments = {"宠物游历领取": 1, "宠物游历次数": 1, "宠物游历时长": 8}
        self.assertTrue(repository.record(
            event_id="pet.travel.effects:op",
            user_id="u",
            increments=increments,
            occurred_at="2026-10-02T12:00:00+00:00",
        ))
        self.assertFalse(repository.record(
            event_id="pet.travel.effects:op",
            user_id="u",
            increments=increments,
            occurred_at="2026-10-02T12:00:00+00:00",
        ))
        with DatabaseUnitOfWork(self.player, read_only=True) as uow:
            row = uow.query_one(
                'SELECT "宠物游历领取","宠物游历次数","宠物游历时长" FROM statistics WHERE user_id=?',
                ("u",),
            )
            self.assertEqual((1, 1, 8), tuple(row.values()))

    def test_migrations_are_routed_to_their_owned_databases(self) -> None:
        migrations = build_migrations()
        game = {item.version for item in migrations_for_database(migrations, "game_db")}
        player = {item.version for item in migrations_for_database(migrations, "player_db")}
        self.assertIn("game_events.001", player)
        self.assertNotIn("game_events.001", game)
        self.assertIn(DONGFU_HARVEST_STATISTICS_MIGRATION_VERSION, player)
        self.assertNotIn(DONGFU_HARVEST_STATISTICS_MIGRATION_VERSION, game)
        self.assertIn(DAILY_SOURCE_STATISTICS_MIGRATION_VERSION, player)
        self.assertNotIn(DAILY_SOURCE_STATISTICS_MIGRATION_VERSION, game)
        self.assertIn("pet.004", game)
        self.assertNotIn("pet.004", player)

    def test_missing_statistics_schema_is_explicit_and_not_created_on_write(self) -> None:
        repository = GameEventStatisticsRepository(self.player)
        for table in ("statistics", "game_event_statistics_events"):
            with self.subTest(table=table):
                with DatabaseUnitOfWork(self.player, immediate=True) as uow:
                    definition = uow.query_one("SELECT sql FROM sqlite_master WHERE name=?", (table,))["sql"]
                    uow.execute(f'DROP TABLE "{table}"')
                with self.assertRaises(DomainError) as error:
                    repository.record(event_id="missing-schema", user_id="u",
                                      increments={"宠物游历次数": 1}, occurred_at="2026-12-14")
                self.assertEqual(error.exception.details, {"reason": "schema_missing", "subject": table})
                with DatabaseUnitOfWork(self.player, immediate=True) as uow:
                    self.assertIsNone(uow.query_one("SELECT name FROM sqlite_master WHERE name=?", (table,)))
                    uow.execute(definition)

    def test_ignored_statistics_writes_roll_back_whole_event_and_recover_once(self) -> None:
        repository = GameEventStatisticsRepository(self.player)
        for table in ("game_event_statistics_events", "statistics"):
            with self.subTest(table=table):
                with DatabaseUnitOfWork(self.player, immediate=True) as uow:
                    uow.execute("DELETE FROM statistics")
                    uow.execute("DELETE FROM game_event_statistics_events")
                    uow.execute("DROP TRIGGER IF EXISTS ignore_statistics")
                    when = " WHEN NEW.event_key='宠物游历次数'" if table.endswith("events") else " WHEN NEW.\"宠物游历次数\"=1"
                    uow.execute(f"CREATE TRIGGER ignore_statistics BEFORE INSERT ON {table}{when} BEGIN SELECT RAISE(IGNORE); END")
                kwargs = dict(event_id="ignored", user_id="u", increments={"宠物游历领取": 1, "宠物游历次数": 1}, occurred_at="2026-12-14")
                with self.assertRaises(DomainError) as error:
                    repository.record(**kwargs)
                self.assertEqual(error.exception.details, {"reason": "game_event_statistics_write_rejected", "subject": table})
                with DatabaseUnitOfWork(self.player, immediate=True) as uow:
                    self.assertIsNone(uow.query_one("SELECT * FROM statistics"))
                    self.assertIsNone(uow.query_one("SELECT * FROM game_event_statistics_events"))
                    uow.execute("DROP TRIGGER ignore_statistics")
                self.assertTrue(repository.record(**kwargs))
                self.assertFalse(repository.record(**kwargs))
                with DatabaseUnitOfWork(self.player, read_only=True) as uow:
                    row = uow.query_one('SELECT "宠物游历领取","宠物游历次数" FROM statistics WHERE user_id=?', ("u",))
                self.assertEqual(tuple(row.values()), (1, 1))

    def test_daily_source_migration_preserves_existing_counts(self) -> None:
        with DatabaseUnitOfWork(self.player, immediate=True) as uow:
            uow.execute('ALTER TABLE statistics ADD COLUMN "宗门任务" INTEGER DEFAULT 0')
            uow.execute('INSERT INTO statistics(user_id,"宗门任务") VALUES(?,?)', ("u", 7))
            apply_daily_source_statistics_player(uow)
            apply_daily_source_statistics_player(uow)
            row = uow.query_one('SELECT "宗门任务","宗门任务完成","悬赏令结算次数" FROM statistics WHERE user_id=?', ("u",))
            self.assertEqual((7, 0, 0), tuple(row.values()))

    def test_harvest_statistic_migration_upgrades_existing_projection(self) -> None:
        initial = Migration(
            MIGRATION_VERSION,
            "game_event_statistics_projection",
            apply_game_event_statistics_player,
        )
        upgrade = Migration(
            DONGFU_HARVEST_STATISTICS_MIGRATION_VERSION,
            "dongfu_harvest_statistics_projection",
            apply_dongfu_harvest_statistics_player,
        )
        initial_runner = MigrationRunner((initial,))
        complete_runner = MigrationRunner((initial, upgrade))
        with DatabaseUnitOfWork(self.player, immediate=True) as uow:
            self.assertEqual(initial_runner.apply(uow), [MIGRATION_VERSION])
            uow.execute(
                'INSERT INTO statistics(user_id,"宠物游历次数") VALUES(?,?)',
                ("existing", 4),
            )
        with DatabaseUnitOfWork(self.player, immediate=True) as uow:
            self.assertEqual(
                complete_runner.apply(uow),
                [DONGFU_HARVEST_STATISTICS_MIGRATION_VERSION],
            )
        with DatabaseUnitOfWork(self.player, immediate=True) as uow:
            self.assertEqual(complete_runner.apply(uow), [])
        repository = GameEventStatisticsRepository(self.player)
        self.assertTrue(
            repository.record(
                event_id="dongfu.harvest.effects:op",
                user_id="existing",
                increments={"洞府收获": 2},
                occurred_at="2026-11-21T12:00:00+00:00",
            )
        )
        self.assertFalse(
            repository.record(
                event_id="dongfu.harvest.effects:op",
                user_id="existing",
                increments={"洞府收获": 2},
                occurred_at="2026-11-21T12:00:00+00:00",
            )
        )
        with DatabaseUnitOfWork(self.player, read_only=True) as uow:
            row = uow.query_one(
                'SELECT "宠物游历次数","洞府收获" FROM statistics WHERE user_id=?',
                ("existing",),
            )
            self.assertEqual((4, 2), tuple(row.values()))
            self.assertEqual(
                1,
                uow.query_one(
                    "SELECT COUNT(*) AS count FROM game_event_statistics_events "
                    "WHERE event_id=?",
                    ("dongfu.harvest.effects:op",),
                )["count"],
            )

    def test_dispatch_acknowledges_once_and_retries_failed_projection(self) -> None:
        outbox = OutboxStore()
        event_id = "map.mission.effects:op"
        with DatabaseUnitOfWork(self.game) as uow:
            outbox.append(
                uow,
                event_id=event_id,
                aggregate_type="player",
                aggregate_id="u",
                event_type="game_event.projection",
                payload={"user_id": "u", "event_key": "map_mission_complete", "occurred_at": "2026-10-02T12:00:00+00:00"},
            )
        effects = LegacyGameEventEffects(self.game, self.player)
        with patch.object(effects, "on_outbox_event", side_effect=[RuntimeError("projection failed"), None]) as project:
            self.assertFalse(effects.dispatch(event_id))
            self.assertTrue(effects.dispatch(event_id))
            self.assertTrue(effects.dispatch(event_id))
        self.assertEqual(2, project.call_count)
        self.assertEqual(event_id, project.call_args_list[0].args[0]["event_id"])
        with DatabaseUnitOfWork(self.game, read_only=True) as uow:
            event = outbox.get(uow, event_id)
            self.assertEqual("sent", event["status"])
            self.assertEqual(1, event["attempts"])

    def test_partial_game_event_projection_replay_reuses_all_effect_ids(self) -> None:
        effects = LegacyGameEventEffects(self.game, self.player)
        record = {
            "event_id": "pet.travel.effects:projection-replay",
            "event_type": "game_event.projection",
            "payload": {
                "user_id": "u",
                "event_key": "pet_travel_claim",
                "amount": 1,
                "occurred_at": "2026-10-02T12:00:00+00:00",
                "stat_increments": {"宠物游历次数": 1, "宠物游历时长": 8},
                "meta": {
                    "source": "pet",
                    "action": "travel_claim",
                    "trace_id": "projection-replay",
                    "skip_sect_weekly": True,
                    "skip_season_rank": True,
                    "check_titles": False,
                },
            },
        }
        activity_error = RuntimeError("simulate interruption after task receipt")
        economy_log = ModuleType("nonebot_plugin_xiuxian_2.infrastructure.observability.economy_log")
        economy_log.safe_log_economy_change = Mock(return_value=7)
        tasks = ModuleType("nonebot_plugin_xiuxian_2.features.tasks.presentation.tasks_commands")
        tasks.__path__ = []
        task_data = ModuleType("nonebot_plugin_xiuxian_2.features.tasks.task_data")
        task_data.record_task_progress_event = Mock(return_value=[])
        task_data.record_task_progress_event_strict = Mock(return_value=[])
        activity = ModuleType("nonebot_plugin_xiuxian_2.features.activity.presentation.activity_commands")
        activity.__path__ = []
        activity_service = ModuleType("nonebot_plugin_xiuxian_2.features.activity.service")
        activity_service.record_activity_event = Mock(side_effect=[activity_error, []])
        task_modules = {
            "nonebot_plugin_xiuxian_2.infrastructure.observability.economy_log": economy_log,
            "nonebot_plugin_xiuxian_2.features.tasks.presentation.tasks_commands": tasks,
            "nonebot_plugin_xiuxian_2.features.tasks.task_data": task_data,
            "nonebot_plugin_xiuxian_2.features.activity.presentation.activity_commands": activity,
            "nonebot_plugin_xiuxian_2.features.activity.service": activity_service,
        }
        game_events_name = "nonebot_plugin_xiuxian_2.features.world_events.game_events"
        with patch.dict(sys.modules, task_modules):
            game_events = import_module(game_events_name)
            # The event module may already hold its import-time economy binding.
            with patch.object(game_events, "safe_log_economy_change", economy_log.safe_log_economy_change):
                with self.assertRaisesRegex(RuntimeError, "simulate interruption"):
                    effects.on_outbox_event(record)
                effects.on_outbox_event(record)

        with DatabaseUnitOfWork(self.player, read_only=True) as uow:
            row = uow.query_one(
                'SELECT "宠物游历次数","宠物游历时长" FROM statistics WHERE user_id=?',
                ("u",),
            )
            self.assertEqual((1, 8), tuple(row.values()))
        task_projection = task_data.record_task_progress_event_strict
        activity_projection = activity_service.record_activity_event
        economy_projection = economy_log.safe_log_economy_change
        self.assertEqual(2, task_projection.call_count)
        self.assertEqual(
            task_projection.call_args_list[0].kwargs["operation_id"],
            task_projection.call_args_list[1].kwargs["operation_id"],
        )
        activity_ids = [item.kwargs["event_id"] for item in activity_projection.call_args_list]
        self.assertEqual(["pet.travel.effects:projection-replay:activity:pet_travel_claim"] * 2, activity_ids)
        self.assertEqual(1, economy_projection.call_count)
        self.assertEqual("pet.travel.effects:projection-replay", economy_projection.call_args.kwargs["event_id"])


if __name__ == "__main__":
    unittest.main()
