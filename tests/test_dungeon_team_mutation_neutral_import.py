from pathlib import Path
import subprocess
import sys


def test_team_mutation_service_executes_without_host_or_database():
    script = r'''
import importlib.abc
import sqlite3
import sys
import types
from datetime import datetime, timezone
from pathlib import Path

package = types.ModuleType("nonebot_plugin_xiuxian_2")
package.__path__ = [str(Path.cwd() / "nonebot_plugin_xiuxian_2")]
sys.modules[package.__name__] = package

class NoHostImports(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname.split(".", 1)[0] in {"nonebot", "astrbot", "flask"} or fullname.startswith(
            ("nonebot_plugin_xiuxian_2.adapters", "nonebot_plugin_xiuxian_2.compatibility")
        ):
            raise AssertionError("unexpected host import: " + fullname)
        return None

def no_database(*args, **kwargs):
    raise AssertionError("unexpected database connection")

sys.meta_path.insert(0, NoHostImports())
sqlite3.connect = no_database
from nonebot_plugin_xiuxian_2.core.ports import CommandContext
from nonebot_plugin_xiuxian_2.features.dungeon.team_mutation_command_service import DungeonTeamMutationCommandService
from nonebot_plugin_xiuxian_2.features.dungeon.team_repository import TeamMutationResult

class Application:
    def create(self, *args):
        assert args == ("dungeon-team-create:message:user", "group_message", "team", "user", "group", "2026-01-01 00:00:00", 1767225600.0)
        return TeamMutationResult("applied", team_id="group_message", team_name="team")

clock = types.SimpleNamespace(now=lambda: datetime(2026, 1, 1, tzinfo=timezone.utc))
profiles = types.SimpleNamespace(get_user_info_with_id=lambda _: {})
context = CommandContext("fake", "group", user_id="user", group_id="group", message_id="message")
reply = DungeonTeamMutationCommandService(Application(), clock, profiles).execute(context, "create", "team")
assert "创建成功" in reply.reply.content.lines[0]
missing = CommandContext("fake", "private", user_id="user", event_id="not-message", reply_to_message_id="not-message")
reply = DungeonTeamMutationCommandService(object(), object(), object()).execute(missing, "create")
assert (reply.reply.content.reason, reply.reply.content.subject) == ("request_missing", "operation")
'''
    result = subprocess.run([sys.executable, "-c", script], cwd=Path(__file__).resolve().parents[1],
                            capture_output=True, text=True, timeout=30)
    assert result.returncode == 0, result.stdout + result.stderr
