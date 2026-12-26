import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork
from nonebot_plugin_xiuxian_2.plugin import apply_platform_schema
from nonebot_plugin_xiuxian_2.features.natal_treasure import application as natal_application
from nonebot_plugin_xiuxian_2.features.natal_treasure.application import NatalTreasureApplication


class Repo:
    def awaken(self, *args, **kwargs): return {"status": "applied", "granted": {"slot": 1}}


class NatalTreasureApplicationTest(unittest.TestCase):
    def test_success_and_replay(self):
        with tempfile.TemporaryDirectory() as directory:
            database = Path(directory) / "game.db"
            with DatabaseUnitOfWork(database) as uow:
                apply_platform_schema(uow)
            app = NatalTreasureApplication(Path(directory) / "player.db", database, repository=Repo())
            first = app.awaken(operation_id="natal-1", user_id="u")
            second = app.awaken(operation_id="natal-1", user_id="u")
            self.assertTrue(first.ok)
            self.assertTrue(second.replayed)

    def test_reawaken_uses_the_configured_game_database(self):
        with tempfile.TemporaryDirectory() as directory:
            database = Path(directory) / "game.db"
            with DatabaseUnitOfWork(database) as uow:
                apply_platform_schema(uow)
            calls = []

            class FakeReawakenRepository:
                def __init__(self, game_database, player_database):
                    calls.append((game_database, player_database))

                def reawaken(self, *args, **kwargs):
                    return {"status": "applied"}

            with patch.object(natal_application, "NatalReawakenSqlRepository", FakeReawakenRepository):
                app = NatalTreasureApplication(Path(directory) / "player.db", database)
                outcome = app.reawaken(operation_id="natal-reawaken-1", user_id="u")

            self.assertTrue(outcome.ok)
            self.assertEqual(calls, [(str(database), str(Path(directory) / "player.db"))])


if __name__ == "__main__": unittest.main()
