from pathlib import Path
import subprocess
import sys


def test_bank_command_service_and_application_import_without_host_or_database_and_require_real_message_id():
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
from nonebot_plugin_xiuxian_2.features.bank.command_application import BankCommandApplication
from nonebot_plugin_xiuxian_2.features.bank.command_service import BankCommandService

application_path = Path.cwd() / "isolated-bank.db"
real_application = BankCommandApplication(application_path, {})
assert real_application.receipts.database == application_path

class Application:
    def __init__(self):
        self.calls = []

    def execute(self, **kwargs):
        self.calls.append(kwargs)
        return {"action": "deposit", "status": "stone_insufficient",
                "reason": "stone_insufficient", "subject": "wallet"}

application = Application()
service = BankCommandService(application, {})
context = CommandContext("fake", "private", user_id="user", message_id="message")
reply = service.execute(context, "存灵石", "10")
assert application.calls == [{"operation_id": "bank-deposit:message:user", "user_id": "user",
                              "mode": "存灵石", "argument": "10"}]
assert (reply.content.reason, reply.content.subject) == ("stone_insufficient", "wallet")

missing = CommandContext("fake", "private", user_id="user", event_id="not-message",
                         reply_to_message_id="not-message")
reply = service.execute(missing, "存灵石", "10")
assert (reply.content.reason, reply.content.subject) == ("request_missing", "operation")
assert len(application.calls) == 1
'''
    result = subprocess.run(
        [sys.executable, "-S", "-c", script],
        cwd=Path(__file__).resolve().parents[1],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stdout + result.stderr
