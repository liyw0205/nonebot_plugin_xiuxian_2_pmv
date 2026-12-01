import json
import sqlite3

from nonebot_plugin_xiuxian_2.features.buff.application import BuffApplication
from nonebot_plugin_xiuxian_2.features.buff.migrations import apply_normal_training_game
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork


def test_historical_completed_training_replays_without_a_ledger(tmp_path):
    game, player = tmp_path / "game.db", tmp_path / "player.db"
    with DatabaseUnitOfWork(game) as uow:
        apply_normal_training_game(uow)
        uow.execute(
            "INSERT INTO normal_training_operations(operation_id,user_id,payload,kind,create_time,scheduled_time,status,result_json) "
            "VALUES('old','u','[]','cultivation','start','end','applied',?)",
            (json.dumps(dict(exp_gain=10, stone_gain=0, hp_gain=1, mp_gain=2)),),
        )
    result = BuffApplication(game, player).training_replay(operation_id="old", user_id="u")
    assert result.ok and result.replayed and result.data["exp_gain"] == 10
    with sqlite3.connect(game) as connection:
        assert connection.execute("SELECT name FROM sqlite_master WHERE name='operation_ledger'").fetchone() is None
