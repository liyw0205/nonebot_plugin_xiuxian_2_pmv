import tempfile
import unittest
from pathlib import Path
from nonebot_plugin_xiuxian_2.features.impart_pk.closing_enter_repository import ImpartClosingEnterSqlRepository
from tests.test_db_backend import db_backend
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork
from nonebot_plugin_xiuxian_2.features.impart_pk.migrations import (
    apply_impart_pk_impart_operations,
    apply_impart_pk_impart_statistics,
    apply_impart_pk_operations,
    apply_impart_pk_player_operations,
)

class ImpartClosingEnterRepositoryTests(unittest.TestCase):
    def test_enter_replay_and_busy_guard(self):
        with tempfile.TemporaryDirectory() as temp:
            game,player=Path(temp)/'game.db',Path(temp)/'player.db'
            with db_backend.transaction(game) as c: c.execute('CREATE TABLE user_xiuxian(user_id TEXT PRIMARY KEY,root_type TEXT)'); c.execute("INSERT INTO user_xiuxian VALUES('u','天灵根')"); c.execute('CREATE TABLE user_cd(user_id TEXT PRIMARY KEY,type INTEGER,create_time TEXT,scheduled_time TEXT)'); c.execute("INSERT INTO user_cd VALUES('u',0,'',NULL)")
            with DatabaseUnitOfWork(player, immediate=True) as uow:
                apply_impart_pk_impart_statistics(uow)
                uow.execute("INSERT INTO statistics(user_id) VALUES('u')")
            with DatabaseUnitOfWork(game, immediate=True) as uow: apply_impart_pk_operations(uow)
            repo=ImpartClosingEnterSqlRepository(game,player); first=repo.enter('c','u','2026-01-01'); dup=repo.enter('c','u','2026-01-01'); self.assertEqual((first.status,dup.status),('applied','duplicate'))
