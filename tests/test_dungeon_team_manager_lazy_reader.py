from pathlib import Path
import subprocess
import sys


def test_team_manager_constructs_player_reader_only_on_first_read():
    script = r'''
import importlib
import os
import sys
import tempfile
import types
from pathlib import Path

root = Path.cwd()
package = types.ModuleType("nonebot_plugin_xiuxian_2")
package.__path__ = [str(root / "nonebot_plugin_xiuxian_2")]
sys.modules[package.__name__] = package

data_dir = tempfile.TemporaryDirectory()
os.environ["XIUXIAN_DATA_DIR"] = data_dir.name
from nonebot_plugin_xiuxian_2.paths import configure_paths

configure_paths(data_dir.name)

from nonebot_plugin_xiuxian_2.infrastructure.database import game_storage

calls = []
class PlayerReader:
    def __init__(self):
        calls.append(("construct",))

    def get_all_records(self, table):
        calls.append(("get_all_records", table))
        return []

    def get_fields(self, user_id, table):
        calls.append(("get_fields", user_id, table))
        return None

game_storage.PlayerDataManager = PlayerReader
assert game_storage.trade_manager.trade_db_path.parent == Path(data_dir.name)
assert game_storage._sql_message_instance is None
team_manager = importlib.import_module(
    "nonebot_plugin_xiuxian_2.features.dungeon.presentation.team_manager"
)
assert calls == []
assert game_storage._sql_message_instance is None
assert team_manager.load_teams() == {}
assert calls == [("construct",), ("get_all_records", "teams")]
assert team_manager.get_team_info("team") is None
assert calls == [("construct",), ("get_all_records", "teams"), ("get_fields", "team", "teams")]
assert game_storage._sql_message_instance is None
'''
    result = subprocess.run(
        [sys.executable, "-c", script],
        cwd=Path(__file__).resolve().parents[1],
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert result.returncode == 0, result.stdout + result.stderr
