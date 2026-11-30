from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork
from nonebot_plugin_xiuxian_2.plugin import apply_platform_schema
from nonebot_plugin_xiuxian_2.features.pet.application import PetApplication
from nonebot_plugin_xiuxian_2.features.pet.migrations import (
    apply_pet_game_operations,
    apply_pet_player_operations,
    apply_pet_travel_claim,
)


class _Repository:
    def __init__(self) -> None:
        self.calls: list[str] = []

    def travel_claim(self, *args, **kwargs):
        self.calls.append("claim")
        return {"status": "applied", "stone": 10, "exp": 20, "items": [(1, 2)]}

    def travel_start(self, *args, **kwargs):
        self.calls.append("start")
        return {"status": "applied"}

    def feed(self, *args, **kwargs):
        self.calls.append("feed")
        return {"status": "applied", "stars": 1, "exp": 2, "total_exp": 3}

    def hatch(self, *args, **kwargs):
        self.calls.append("hatch")
        return {"status": "applied", "cost": 10, "pets": [], "updated_meta": [], "bag_limit": 99}

    def hatch_result(self, *, operation_id):
        # Mirror the production keyword-only signature so a handler passing
        # operation_id positionally fails here too.
        return None


class _RecordingEffects:
    def __init__(self) -> None:
        self.event_ids: list[str] = []

    def dispatch(self, event_id: str) -> bool:
        self.event_ids.append(event_id)
        return True


class PetApplicationTests(unittest.TestCase):
    def test_claim_and_feed_are_idempotent(self):
        with tempfile.TemporaryDirectory() as directory:
            with DatabaseUnitOfWork(Path(directory) / "game.db") as uow:
                apply_platform_schema(uow)
                apply_pet_game_operations(uow)
            repository = _Repository()
            app = PetApplication(Path(directory) / "game.db", Path(directory) / "player.db", repository=repository)
            claim = dict(operation_id="pet-claim-1", user_id="u", expected_travel={"pet_uid": "p"}, stone=10, exp=20, items=[], max_goods_num=99)
            first = app.claim_travel(**claim)
            replay = app.claim_travel(**claim)
            self.assertTrue(first.ok and replay.replayed)
            feed = app.feed(operation_id="pet-feed-1", user_id="u", uid="p", item_id=1, count=1, expected=(0, 0, 0), updated=(1, 2, 3))
            self.assertTrue(feed.ok)
            self.assertEqual(repository.calls, ["claim", "feed"])

    def test_invalid_hatch_does_not_call_repository(self):
        with tempfile.TemporaryDirectory() as directory:
            repository = _Repository()
            app = PetApplication(Path(directory) / "game.db", Path(directory) / "player.db", repository=repository)
            with self.assertRaises(Exception):
                app.hatch(operation_id="", user_id="u", expected_stone=1, cost=1, expected_meta=[], pets=[], updated_meta=[], bag_limit=1)
            self.assertEqual(repository.calls, [])

    def test_default_switch_uses_feature_repository(self):
        with tempfile.TemporaryDirectory() as directory:
            player = Path(directory) / "player.db"
            with DatabaseUnitOfWork(player) as uow:
                apply_pet_player_operations(uow)
                uow.execute("CREATE TABLE player_pet(user_id TEXT PRIMARY KEY, active_uid TEXT, active TEXT)")
                uow.execute("INSERT INTO player_pet VALUES('u','old','old')")
                uow.execute("CREATE TABLE player_pet_item(user_id TEXT, uid TEXT, is_active INTEGER, updated_at INTEGER)")
                uow.execute("INSERT INTO player_pet_item VALUES('u','old',1,0)")
                uow.execute("INSERT INTO player_pet_item VALUES('u','new',0,0)")
            result = PetApplication(Path(directory) / "game.db", player).switch(
                operation_id="pet-switch-1", user_id="u", expected_active_uid="old", target_uid="new"
            )
            replay = PetApplication(Path(directory) / "game.db", player).switch(
                operation_id="pet-switch-1", user_id="u", expected_active_uid="old", target_uid="new"
            )
            self.assertEqual((result.status, replay.status), ("applied", "duplicate"))

    def test_default_feed_uses_feature_repository(self):
        with tempfile.TemporaryDirectory() as directory:
            game = Path(directory) / "game.db"
            player = Path(directory) / "player.db"
            with DatabaseUnitOfWork(game) as uow:
                apply_platform_schema(uow)
                apply_pet_game_operations(uow)
                uow.execute("CREATE TABLE back(user_id TEXT, goods_id INTEGER, goods_num INTEGER, PRIMARY KEY(user_id,goods_id))")
                uow.execute("INSERT INTO back VALUES('u',1,2)")
            with DatabaseUnitOfWork(player) as uow:
                uow.execute("CREATE TABLE player_pet_item(user_id TEXT, uid TEXT, stars INTEGER, exp INTEGER, total_exp INTEGER, is_active INTEGER, updated_at INTEGER, PRIMARY KEY(user_id,uid))")
                uow.execute("INSERT INTO player_pet_item VALUES('u','p',1,2,3,1,0)")
            app = PetApplication(game, player)
            result = app.feed(operation_id="pet-feed-default", user_id="u", uid="p", item_id=1, count=1, expected=(1, 2, 3), updated=(2, 4, 6))
            replay = app.feed(operation_id="pet-feed-default", user_id="u", uid="p", item_id=1, count=1, expected=(1, 2, 3), updated=(2, 4, 6))
            self.assertEqual((result.status, replay.status), ("applied", "replayed"))

    def test_default_travel_start_uses_feature_repository(self):
        with tempfile.TemporaryDirectory() as directory:
            game = Path(directory) / "game.db"
            player = Path(directory) / "player.db"
            with DatabaseUnitOfWork(game) as uow:
                apply_platform_schema(uow)
                apply_pet_game_operations(uow)
            with DatabaseUnitOfWork(player) as uow:
                apply_pet_player_operations(uow)
                uow.execute("CREATE TABLE player_pet(user_id TEXT PRIMARY KEY, travel TEXT)")
                uow.execute("INSERT INTO player_pet VALUES('u',NULL)")
                uow.execute("CREATE TABLE player_pet_item(user_id TEXT, uid TEXT, is_active INTEGER)")
                uow.execute("INSERT INTO player_pet_item VALUES('u','p',1)")
            app = PetApplication(game, player)
            travel = {"pet_uid": "p", "start_at": 1}
            result = app.start_travel(operation_id="pet-travel-default", user_id="u", pet_uid="p", expected_travel=None, travel=travel)
            replay = app.start_travel(operation_id="pet-travel-default", user_id="u", pet_uid="p", expected_travel=None, travel=travel)
            self.assertEqual((result.status, replay.status), ("applied", "replayed"))

    def test_default_travel_claim_uses_feature_repository(self):
        with tempfile.TemporaryDirectory() as directory:
            game = Path(directory) / "game.db"
            player = Path(directory) / "player.db"
            travel = {"pet_uid": "p", "start_at": 1, "end_at": 2}
            with DatabaseUnitOfWork(game) as uow:
                apply_platform_schema(uow)
                apply_pet_game_operations(uow)
                apply_pet_travel_claim(uow)
                uow.execute("CREATE TABLE user_xiuxian(user_id TEXT PRIMARY KEY, stone INTEGER, exp INTEGER)")
                uow.execute("INSERT INTO user_xiuxian VALUES('u',100,200)")
                uow.execute("CREATE TABLE back(user_id TEXT, goods_id INTEGER, goods_name TEXT, goods_type TEXT, goods_num INTEGER, bind_num INTEGER, PRIMARY KEY(user_id,goods_id))")
            with DatabaseUnitOfWork(player) as uow:
                uow.execute("CREATE TABLE player_pet_item(user_id TEXT, uid TEXT, total_exp INTEGER)")
                uow.execute("INSERT INTO player_pet_item VALUES('u','p',0)")
                uow.execute("CREATE TABLE player_pet(user_id TEXT PRIMARY KEY, travel TEXT)")
                uow.execute("INSERT INTO player_pet VALUES('u',?)", (json.dumps(travel),))
            effects = _RecordingEffects()
            app = PetApplication(game, player, game_event_effects=effects)
            rewards = ({"id": 1, "name": "item", "type": "type", "amount": 2},)
            result = app.claim_travel(operation_id="pet-claim-default", user_id="u", expected_travel=travel, stone=10, exp=20, items=rewards, max_goods_num=99)
            replay = app.claim_travel(operation_id="pet-claim-default", user_id="u", expected_travel=travel, stone=10, exp=20, items=rewards, max_goods_num=99)
            self.assertEqual((result.status, replay.status), ("applied", "replayed"))
            self.assertEqual(["pet.travel.effects:pet-claim-default"] * 2, effects.event_ids)


if __name__ == "__main__":
    unittest.main()
