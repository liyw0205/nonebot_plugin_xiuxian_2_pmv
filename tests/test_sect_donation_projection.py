from __future__ import annotations

import json
import subprocess
import sys
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from nonebot_plugin_xiuxian_2.features.base import season_rank_service
from nonebot_plugin_xiuxian_2.features.sect.application import SectApplication
from nonebot_plugin_xiuxian_2.features.sect.donation_projection import SectDonationProjection
from nonebot_plugin_xiuxian_2.features.sect.migrations import apply_sect_donation, apply_sect_weekly
from nonebot_plugin_xiuxian_2.features.title.migrations import apply_title_schema
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork, OperationLedger, OutboxStore
from nonebot_plugin_xiuxian_2.infrastructure.database import message_store
from nonebot_plugin_xiuxian_2.infrastructure.database.economy import apply_economy_log


class SectDonationProjectionTests(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        root = Path(self.temp_dir.name)
        self.game_db = root / "game.sqlite3"
        self.player_db = root / "player.sqlite3"
        self.clock = SimpleNamespace(now=lambda: datetime(2026, 12, 15, 23, 59, 59, tzinfo=timezone.utc))
        with DatabaseUnitOfWork(self.game_db) as uow:
            uow.execute("CREATE TABLE user_xiuxian(user_id TEXT PRIMARY KEY,sect_id INTEGER,stone INTEGER,sect_contribution INTEGER)")
            uow.execute("INSERT INTO user_xiuxian VALUES('u',1,100,0)")
            uow.execute("CREATE TABLE sects(sect_id INTEGER PRIMARY KEY,sect_used_stone INTEGER,sect_scale INTEGER,sect_materials INTEGER)")
            uow.execute("INSERT INTO sects VALUES(1,0,0,0)")
            apply_sect_donation(uow)
            apply_sect_weekly(uow)
            apply_economy_log(uow)
            OperationLedger(clock=self.clock).ensure_schema(uow)
            OutboxStore(clock=self.clock).ensure_schema(uow)
            message_store.apply_season_rank_schema(uow)
            uow.execute("CREATE TABLE season_rank_event_receipts(event_id TEXT PRIMARY KEY,payload_hash TEXT NOT NULL,created_at TEXT NOT NULL)")
        with DatabaseUnitOfWork(self.player_db) as uow:
            apply_title_schema(uow)
            OperationLedger().ensure_schema(uow)
        self.projection = SectDonationProjection(
            self.game_db, self.player_db,
            title_catalog={"90": {"name": "Donor", "condition": "sect_contribution>=30"}},
            levels=(), clock=self.clock,
        )
        self.assertTrue(self.projection.prepare())

    def tearDown(self):
        self.temp_dir.cleanup()

    def test_frozen_donation_projection_retries_weekly_once_without_host_paths(self):
        app = SectApplication(self.game_db, clock=self.clock, game_event_effects=self.projection)
        with patch.object(season_rank_service, "record_event_season_scores", side_effect=RuntimeError("retry season")):
            first = app.donate(
                operation_id="message-7", user_id="u", sect_id=1, stone=30, materials=3,
                durable_effects=True,
            )
        self.assertTrue(first.ok)
        self.assertTrue(first.data["effects_pending"])
        event_id = first.data["effects_event_id"]
        with DatabaseUnitOfWork(self.game_db, read_only=True) as uow:
            outbox = OutboxStore(clock=self.clock).get(uow, event_id)
            week_key = "2026-W51"
            weekly = uow.query_one(
                "SELECT progress,participants FROM sect_weekly_goal "
                "WHERE sect_id=1 AND week_key=? AND goal_key='sect_supply'",
                (week_key,),
            )
            self.assertEqual(outbox["status"], "pending")
            self.assertEqual((weekly["progress"], json.loads(weekly["participants"])), (30, {"u": 30}))
            self.assertEqual(uow.query_one("SELECT COUNT(*) AS n FROM season_rank")["n"], 0)
            receipt = OutboxStore(clock=self.clock).get(uow, f"{event_id}:projection:sect_weekly")
            self.assertEqual(receipt["status"], "sent")

        with DatabaseUnitOfWork(self.game_db) as uow:
            uow.execute(
                "CREATE TRIGGER refuse_sent BEFORE UPDATE OF status ON domain_outbox "
                "WHEN NEW.event_id=? AND NEW.status='sent' BEGIN SELECT RAISE(IGNORE); END"
                .replace("?", "'" + event_id + "'"),
            )
        # A fresh interpreter catches host dependencies hidden by pytest's module cache.
        script = """
import sys, types
from pathlib import Path
from unittest.mock import patch
package = types.ModuleType('nonebot_plugin_xiuxian_2')
package.__path__ = [str(Path.cwd() / 'nonebot_plugin_xiuxian_2')]
sys.modules[package.__name__] = package
class BlockHostImports:
    def find_spec(self, fullname, path=None, target=None):
        if fullname.split('.')[0] in {'nonebot', 'astrbot'} or fullname in {
            'nonebot_plugin_xiuxian_2.paths',
            'nonebot_plugin_xiuxian_2.infrastructure.database.game_storage',
            'nonebot_plugin_xiuxian_2.infrastructure.observability.economy_log',
        }:
            raise AssertionError(fullname)
sys.meta_path.insert(0, BlockHostImports())
from nonebot_plugin_xiuxian_2.features.sect.donation_projection import SectDonationProjection
from nonebot_plugin_xiuxian_2.features.base import season_rank_service
projection = SectDonationProjection(
    sys.argv[1], sys.argv[2],
    title_catalog={'90': {'name': 'Donor', 'condition': 'sect_contribution>=30'}},
    levels=(),
)
assert projection.prepare()
with patch.object(season_rank_service, '_sql_message', side_effect=AssertionError('global season DB')):
    assert not projection.dispatch(sys.argv[3])
"""
        result = subprocess.run(
            [sys.executable, "-c", script, str(self.game_db), str(self.player_db), event_id],
            cwd=Path(__file__).resolve().parents[1], capture_output=True, text=True, timeout=30,
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        with DatabaseUnitOfWork(self.game_db) as uow:
            self.assertEqual(OutboxStore().get(uow, event_id)["status"], "pending")
            self.assertEqual(uow.query_one("SELECT COUNT(*) AS n FROM season_rank_event_receipts")["n"], 3)
            uow.execute("DROP TRIGGER refuse_sent")
        self.clock.now = lambda: datetime(2027, 1, 4, tzinfo=timezone.utc)
        self.assertTrue(self.projection.dispatch(event_id))
        with DatabaseUnitOfWork(self.game_db, read_only=True) as uow:
            weekly = uow.query_one(
                "SELECT progress,participants FROM sect_weekly_goal "
                "WHERE sect_id=1 AND week_key=? AND goal_key='sect_supply'",
                (week_key,),
            )
            ranks = uow.query_all("SELECT mode,score FROM season_rank ORDER BY mode")
            self.assertEqual((weekly["progress"], json.loads(weekly["participants"])), (30, {"u": 30}))
            self.assertEqual([(row["mode"], row["score"]) for row in ranks], [
                ("monthly", 30), ("quarterly", 30), ("weekly", 30),
            ])
            self.assertEqual(OutboxStore(clock=self.clock).get(uow, event_id)["status"], "sent")
            self.assertEqual(uow.query_one("SELECT COUNT(*) AS n FROM economy_log")["n"], 1)
        with DatabaseUnitOfWork(self.player_db, read_only=True) as uow:
            self.assertEqual(json.loads(uow.query_one("SELECT unlocked FROM title WHERE user_id='u'")["unlocked"]), ["90"])
            self.assertEqual(uow.query_one("SELECT COUNT(*) AS n FROM title_transaction_operations")["n"], 1)


if __name__ == "__main__":
    unittest.main()
