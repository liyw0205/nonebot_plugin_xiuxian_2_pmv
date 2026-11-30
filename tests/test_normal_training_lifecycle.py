from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import unittest
from datetime import datetime
from pathlib import Path

import nonebot

nonebot.init()

from nonebot_plugin_xiuxian_2.features.buff.transaction_service import NormalTrainingLifecycleService
from tests.test_db_backend import db_backend


ROOT = Path(__file__).resolve().parents[1]


def test_buff_training_handler_uses_feature_application_for_start_and_completion():
    source = Path(
        'nonebot_plugin_xiuxian_2/features/buff/presentation/buff_commands.py'
    ).read_text(encoding="utf-8")
    handler = source[source.index("async def up_exp_"):source.index("async def stone_exp_")]
    assert "buff_application.training_start(" in handler
    assert "buff_application.training_complete(" in handler
    assert "_normal_training_lifecycle_service" not in handler
    assert "_normal_training_lifecycle_service" not in source
    assert "if not start_result.ok" in handler
    assert 'start_result.status not in {"started", "duplicate"}' not in handler
    assert "if not result.ok" in handler
    assert "result.data" in handler


def test_normal_training_migrations_are_routed_to_game_and_player_owners():
    # The full plugin graph can be partially initialized by this module's
    # legacy command imports.  Inspect the startup catalog in a clean process.
    script = """
import json
import nonebot
nonebot.init()
from nonebot_plugin_xiuxian_2.plugin import build_migrations, migrations_for_database
catalog = build_migrations()
print(json.dumps({
    key: [item.version for item in migrations_for_database(catalog, key)]
    for key in ("game_db", "player_db")
}, ensure_ascii=False))
"""
    result = subprocess.run(
        [sys.executable, "-c", script],
        cwd=ROOT,
        env={
            **os.environ,
            "PYTHONDONTWRITEBYTECODE": "1",
            "XIUXIAN_AUTO_DOWNLOAD_RESOURCES": "false",
            "XIUXIAN_WEB_STATUS": "false",
        },
        capture_output=True,
        text=True,
        check=True,
    )
    payload = json.loads(result.stdout.splitlines()[-1])
    game = set(payload["game_db"])
    player = set(payload["player_db"])
    assert "buff.010" in game
    assert "buff.010" not in player
    assert "buff.011" in player
    assert "buff.011" not in game


class NormalTrainingLifecycleTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        root = Path(self.temp.name)
        self.game, self.player = root / "game.db", root / "player.db"
        with db_backend.transaction(self.game) as conn:
            conn.execute("CREATE TABLE user_xiuxian(user_id TEXT PRIMARY KEY,exp INTEGER,stone INTEGER,hp INTEGER,mp INTEGER,atk INTEGER,power INTEGER)")
            conn.execute("CREATE TABLE user_cd(user_id TEXT PRIMARY KEY,type INTEGER,create_time TEXT,scheduled_time TEXT)")
            conn.executemany("INSERT INTO user_xiuxian VALUES(%s,%s,%s,%s,%s,%s,%s)", [
                ("cultivator", 100, 50, 1, 2, 3, 4), ("mortal", 0, 20, 0, 0, 0, 0),
            ])
            conn.executemany("INSERT INTO user_cd VALUES(%s,0,0,NULL)", [("cultivator",), ("mortal",)])
        self.service = NormalTrainingLifecycleService(self.game, self.player)

    def tearDown(self):
        self.temp.cleanup()

    def test_cultivation_lifecycle_is_atomic_and_idempotent(self):
        started = self.service.start(
            "op-c", "cultivator", kind="cultivation", expected_exp=100, expected_stone=50,
            reward=30, exp_cap=120, power_multiplier=2, now=datetime(2026, 7, 13, 12),
        )
        self.assertEqual("started", started.status)
        first = self.service.complete("op-c", task_period="2026-W29")
        second = self.service.complete("op-c", task_period="2026-W29")
        self.assertEqual(("applied", 20), (first.status, first.exp_gain))
        self.assertEqual("duplicate", second.status)
        with db_backend.connection(self.game) as conn:
            self.assertEqual((120, 11, 7, 10, 240), tuple(conn.execute("SELECT exp,hp,mp,atk,power FROM user_xiuxian WHERE user_id='cultivator'").fetchone()))
            self.assertEqual((0, "0"), tuple(conn.execute("SELECT type,create_time FROM user_cd WHERE user_id='cultivator'").fetchone()))
        with db_backend.connection(self.player) as conn:
            self.assertEqual((1, 20), tuple(conn.execute('SELECT "修炼次数","修炼修为" FROM statistics WHERE user_id=\'cultivator\'').fetchone()))
            progress = json.loads(conn.execute("SELECT weekly_progress FROM xiuxian_tasks WHERE user_id='cultivator'").fetchone()[0])
            self.assertEqual(1, progress["weekly_out_closing"])

    def test_mining_and_state_change(self):
        self.service.start("op-m", "mortal", kind="mining", expected_exp=0, expected_stone=20,
                           reward=500, exp_cap=0, power_multiplier=1, now=datetime(2026, 7, 13, 12))
        with db_backend.transaction(self.game) as conn:
            conn.execute("UPDATE user_cd SET type=0 WHERE user_id='mortal'")
        self.assertEqual("state_changed", self.service.complete("op-m", task_period="2026-W29").status)
        with db_backend.transaction(self.game) as conn:
            conn.execute("UPDATE user_cd SET type=5,create_time=%s WHERE user_id='mortal'", ("2026-07-13 12:00:00.000000",))
        self.assertEqual("applied", self.service.complete("op-m", task_period="2026-W29").status)
        with db_backend.connection(self.game) as conn:
            self.assertEqual(520, conn.execute("SELECT stone FROM user_xiuxian WHERE user_id='mortal'").fetchone()[0])

    def test_completion_failure_rolls_back_everything(self):
        self.service.start("op-f", "cultivator", kind="cultivation", expected_exp=100, expected_stone=50,
                           reward=10, exp_cap=200, power_multiplier=2, now=datetime(2026, 7, 13, 12))
        with db_backend.transaction(self.game) as conn:
            conn.execute("CREATE TRIGGER fail_training BEFORE UPDATE OF status ON normal_training_operations BEGIN SELECT RAISE(ABORT,'fail'); END")
        with self.assertRaises(Exception):
            self.service.complete("op-f", task_period="2026-W29")
        with db_backend.connection(self.game) as conn:
            self.assertEqual((100, 5), tuple(conn.execute("SELECT exp,(SELECT type FROM user_cd WHERE user_id='cultivator') FROM user_xiuxian WHERE user_id='cultivator'").fetchone()))
        with db_backend.connection(self.player) as conn:
            self.assertIsNone(conn.execute("SELECT name FROM sqlite_master WHERE type='table' AND name='statistics'").fetchone())


if __name__ == "__main__":
    unittest.main()
