from pathlib import Path
import subprocess
import sys


def test_activity_mutation_service_executes_without_host_or_database():
    script = r'''
import importlib.abc
import sqlite3
import sys
import types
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
from nonebot_plugin_xiuxian_2.features.activity.mutation_command_service import ActivityMutationCommandService

class Application:
    def execute(self, **kwargs):
        assert kwargs == {"operation_id": "activity:claim-all:user:message", "user_id": "user",
                          "payload": {"action": "claim_activity_rewards"}}
        return types.SimpleNamespace(ok=False, message="拒绝", data={"reason": "activity_unavailable", "subject": "actor"})

context = CommandContext("fake", "private", user_id="user", message_id="message")
reply = ActivityMutationCommandService(Application()).execute(context, "claim_all")
assert (reply.content.reason, reply.content.subject, reply.content.plain) == ("activity_unavailable", "actor", "拒绝")
missing = CommandContext("fake", "private", user_id="user", event_id="not-message", reply_to_message_id="not-message")
reply = ActivityMutationCommandService(object()).execute(missing, "claim_all")
assert (reply.content.reason, reply.content.subject) == ("request_missing", "operation")
'''
    result = subprocess.run([sys.executable, "-c", script], cwd=Path(__file__).resolve().parents[1],
                            capture_output=True, text=True, timeout=30)
    assert result.returncode == 0, result.stdout + result.stderr
