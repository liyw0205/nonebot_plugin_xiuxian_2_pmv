import json
import importlib
import tempfile
import unittest
from pathlib import Path

import nonebot

nonebot.init()

from nonebot_plugin_xiuxian_2.features.tower.transaction_service import TowerSettlementService
from tests.test_db_backend import db_backend


def test_tower_facade_does_not_construct_legacy_settlement_service():
    tower = importlib.import_module(
        "nonebot_plugin_xiuxian_2.features.tower.presentation.tower_commands"
    )
    assert not hasattr(tower, "_tower_settlement_service_instance")


def test_tower_challenge_replay_uses_lazy_settlement_reader():
    source = Path(
        'nonebot_plugin_xiuxian_2/features/tower/presentation/tower_commands.py'
    ).read_text(encoding="utf-8")
    battle_source = Path(
        'nonebot_plugin_xiuxian_2/features/tower/presentation/tower_battle.py'
    ).read_text(encoding="utf-8")
    assert "_tower_settlement_service_instance" not in source
    assert "def _tower_settlement_service(" not in source
    assert source.count("tower_application.settlement_result(operation_id=operation_id)") == 2
    assert "_tower_settlement_service().get_result(" not in source
    assert "TowerSettlementService" not in source
    assert "tower_application.settle(" in battle_source
    assert "tower_application.settlement_result(" in battle_source


def test_tower_battle_defers_sql_manager_construction():
    battle_source = Path(
        'nonebot_plugin_xiuxian_2/features/tower/presentation/tower_battle.py'
    ).read_text(encoding="utf-8")
    assert "_sql_message_instance = None" in battle_source
    assert "def _sql_message(" in battle_source
    assert "_sql_message().get_user_info_with_id(" in battle_source
    assert "sql_message = XiuxianDateManage()" not in battle_source


class TowerSettlementServiceTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp_dir = tempfile.TemporaryDirectory()
        root = Path(self.temp_dir.name)
        self.game_database, self.player_database = root / "game.sqlite3", root / "player.sqlite3"
        with db_backend.transaction(self.game_database) as conn:
            conn.execute("CREATE TABLE user_xiuxian (user_id TEXT PRIMARY KEY, stone INTEGER, exp INTEGER, hp INTEGER, mp INTEGER, user_stamina INTEGER)")
            conn.execute("INSERT INTO user_xiuxian VALUES (%s, %s, %s, %s, %s, %s)", ("user", 10, 100, 50, 80, 12))
            conn.execute("CREATE TABLE back (user_id TEXT, goods_id INTEGER, goods_name TEXT, goods_type TEXT, goods_num INTEGER, create_time TEXT, update_time TEXT, bind_num INTEGER, UNIQUE(user_id, goods_id))")
        with db_backend.transaction(self.player_database) as conn:
            conn.execute("CREATE TABLE tower (user_id TEXT PRIMARY KEY, current_floor INTEGER, max_floor INTEGER, score INTEGER, weekly_purchases TEXT)")
            conn.execute("INSERT INTO tower VALUES (%s, %s, %s, %s, %s)", ("user", 9, 9, 50, "{}"))
        self.service = TowerSettlementService(self.game_database, self.player_database)
        self.expected = {"current_floor": 9, "max_floor": 9, "score": 50}

    def tearDown(self) -> None:
        self.temp_dir.cleanup()

    def settle(self, operation_id="settlement", **overrides):
        values = dict(expected=self.expected, floor=10, score=8, stone=20, exp=30, items=[{"id": 1, "name": "item", "type": "type", "amount": 1}], max_goods=99)
        values.update(overrides)
        extras = {key: values[key] for key in ("expected_player", "final_hp", "final_mp", "stamina_cost", "challenge_succeeded") if key in values}
        return self.service.settle(operation_id, "user", values["expected"], values["floor"], values["score"], values["stone"], values["exp"], values["items"], values["max_goods"], **extras)

    def state(self):
        with db_backend.connection(self.player_database) as conn:
            tower = conn.execute("SELECT current_floor, max_floor, score FROM tower WHERE user_id=%s", ("user",)).fetchone()
        with db_backend.connection(self.game_database) as conn:
            user = conn.execute("SELECT stone, exp, hp, mp, user_stamina FROM user_xiuxian WHERE user_id=%s", ("user",)).fetchone()
            item = conn.execute("SELECT goods_num, bind_num FROM back WHERE user_id=%s AND goods_id=%s", ("user", 1)).fetchone()
        return tuple(map(int, tower)), tuple(map(int, user)), tuple(map(int, item)) if item else None

    def test_success_commits_tower_assets_and_item_together(self) -> None:
        result = self.settle()
        self.assertEqual((result.status, result.score, result.stone, result.exp), ("applied", 8, 20, 30))
        self.assertEqual(self.state(), ((10, 10, 58), (30, 130, 50, 80, 12), (1, 1)))

    def test_duplicate_reuses_result_and_conflict_is_rejected(self) -> None:
        first = self.settle("repeat")
        # mutable score/reward snapshots must not break same-op replay
        duplicate = self.settle("repeat", score=999, stone=1, exp=1, items=[])
        # different request identity (floor) should conflict
        conflict = self.settle("repeat", floor=11)
        self.assertEqual((first.status, duplicate.status, conflict.status), ("applied", "duplicate", "state_changed"))
        self.assertEqual((duplicate.score, duplicate.stone, duplicate.exp), (8, 20, 30))
        self.assertEqual(self.state(), ((10, 10, 58), (30, 130, 50, 80, 12), (1, 1)))
        prior = self.service.get_result("repeat")
        self.assertIsNotNone(prior)
        self.assertEqual(prior.status, "duplicate")
        self.assertEqual(prior.score, 8)

    def test_stale_state_and_full_inventory_leave_everything_unchanged(self) -> None:
        self.assertEqual(self.settle("stale", expected={"current_floor": 8, "max_floor": 9, "score": 50}).status, "state_changed")
        with db_backend.transaction(self.game_database) as conn:
            conn.execute("INSERT INTO back VALUES (%s, %s, %s, %s, %s, %s, %s, %s)", ("user", 1, "item", "type", 99, "", "", 99))
        self.assertEqual(self.settle("full").status, "inventory_full")
        self.assertEqual(self.state(), ((9, 9, 50), (10, 100, 50, 80, 12), (99, 99)))

    def test_challenge_settlement_commits_vitals_stamina_and_rewards(self) -> None:
        result = self.settle(expected_player={"hp": 50, "mp": 80, "user_stamina": 12}, final_hp=17, final_mp=41, stamina_cost=3)
        self.assertEqual(result.status, "applied")
        self.assertEqual(self.state(), ((10, 10, 58), (30, 130, 17, 41, 9), (1, 1)))

    def test_failed_challenge_only_commits_vitals_and_stamina_idempotently(self) -> None:
        values = dict(expected_player={"hp": 50, "mp": 80, "user_stamina": 12}, final_hp=1, final_mp=33, stamina_cost=3, challenge_succeeded=False, score=0, stone=0, exp=0, items=[])
        first = self.settle("failed", **values)
        duplicate = self.settle("failed", **values)
        self.assertEqual((first.status, duplicate.status), ("applied", "duplicate"))
        self.assertEqual(self.state(), ((9, 9, 50), (10, 100, 1, 33, 9), None))

    def test_operation_write_failure_rolls_back_all_changes(self) -> None:
        with db_backend.transaction(self.game_database) as conn:
            conn.execute("CREATE TABLE tower_settlement_operations (operation_id TEXT PRIMARY KEY, payload TEXT NOT NULL, created_at TIMESTAMP)")
            conn.execute("CREATE TRIGGER fail_settlement BEFORE INSERT ON tower_settlement_operations BEGIN SELECT RAISE(ABORT, 'failed'); END")
        with self.assertRaises(db_backend.IntegrityError):
            self.settle("rollback")
        self.assertEqual(self.state(), ((9, 9, 50), (10, 100, 50, 80, 12), None))


if __name__ == "__main__":
    unittest.main()
