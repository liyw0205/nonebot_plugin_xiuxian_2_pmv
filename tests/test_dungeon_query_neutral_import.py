import ast
import subprocess
import sys
from pathlib import Path


def test_query_service_has_no_host_imports_or_registration():
    path = Path(__file__).resolve().parents[1] / "nonebot_plugin_xiuxian_2/features/dungeon/query_command_service.py"
    tree = ast.parse(path.read_text(encoding="utf-8"))
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom):
            assert not set((node.module or "").split(".")) & {"adapters", "compatibility", "nonebot", "astrbot", "flask"}
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name):
            assert node.func.id not in {"on_command", "guard_command", "Cooldown"}


def test_actual_query_imports_execute_without_host_or_database():
    script = r'''
import importlib.abc
import sqlite3
import sys
import types
from pathlib import Path

# Bypass only the root plugin initializer, not any transitive dependency.
package = types.ModuleType("nonebot_plugin_xiuxian_2")
package.__path__ = [str(Path.cwd() / "nonebot_plugin_xiuxian_2")]
sys.modules[package.__name__] = package

class NoHostImports(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname.split(".", 1)[0] in {"nonebot", "flask", "astrbot"} or fullname.startswith(
            ("nonebot_plugin_xiuxian_2.adapters", "nonebot_plugin_xiuxian_2.compatibility")
        ):
            raise AssertionError("unexpected host import: " + fullname)
        return None

def no_database(*args, **kwargs):
    raise AssertionError("unexpected database connection")

sys.meta_path.insert(0, NoHostImports())
sqlite3.connect = no_database
from nonebot_plugin_xiuxian_2.core.errors import DomainError
from nonebot_plugin_xiuxian_2.core.ports import CommandContext
from nonebot_plugin_xiuxian_2.features.dungeon.query_command_service import DungeonQueryCommandService
from nonebot_plugin_xiuxian_2.features.dungeon.team_application import DungeonTeamApplication
from nonebot_plugin_xiuxian_2.features.dungeon.explore_history import DungeonExploreHistoryApplication

class FakeManager:
    def get_dungeon_progress(self):
        return {"name": "Trial", "description": "fixture", "total_layers": 3, "date": "2026-12-12"}
    def get_player_status(self, user_id):
        assert user_id == "profile"
        raise DomainError("dungeon_status_initialization_write_rejected", "SQL fixture", {"subject": user_id})

class FakeTeam:
    def team_id_for_user(self, user_id):
        assert user_id == "profile"
        return None
    def pending_invite(self, user_id, now):
        assert (user_id, now) == ("profile", 100)
        return None

class FakeHistory:
    def summary(self, user_id):
        assert user_id == "profile"
        return {"total": 0, "recent": []}

request = CommandContext("fake", "private", user_id="profile", message_id="message-real",
                         reply_to_message_id="reference-real")
service = DungeonQueryCommandService(manager=FakeManager(), team=FakeTeam(), history=FakeHistory(), timestamp=lambda: 100)
for action in ("info", "shop", "status", "history", "team", "team_help", "dungeon_help"):
    value = service.execute(request, action)
    assert value.content.lines and "mqqapi" not in value.content.plain
rejection = service.execute(request, "status")
assert (rejection.content.reason, rejection.content.subject) == ("dungeon_status_initialization_write_rejected", "profile")
assert "SQL fixture" not in rejection.content.plain
assert "近7天没有副本探索记录" in service.execute(request, "history").content.plain
assert (request.message_id, request.reply_to_message_id) == ("message-real", "reference-real")
'''
    result = subprocess.run([sys.executable, "-c", script], cwd=Path(__file__).resolve().parents[1],
                            capture_output=True, text=True, timeout=30)
    assert result.returncode == 0, result.stdout + result.stderr
