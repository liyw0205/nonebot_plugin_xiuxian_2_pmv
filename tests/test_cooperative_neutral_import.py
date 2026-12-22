from __future__ import annotations

import ast
import subprocess
import sys
from pathlib import Path


def test_cooperative_command_sources_do_not_import_host_or_register_handlers():
    root = Path(__file__).resolve().parents[1] / "nonebot_plugin_xiuxian_2"
    for relative in ("features/dungeon/cooperative_command_service.py", "features/dungeon/cooperative_messages.py"):
        tree = ast.parse((root / relative).read_text(encoding="utf-8"))
        modules = []
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom):
                modules.append(node.module or "")
            elif isinstance(node, ast.Import):
                modules.extend(alias.name for alias in node.names)
            elif isinstance(node, ast.Call) and isinstance(node.func, ast.Name):
                assert node.func.id not in {"on_command", "guard_command", "Cooldown"}, relative
        assert not any(
            set(module.split(".")) & {"adapters", "compatibility", "nonebot", "astrbot", "flask"}
            for module in modules
        ), (relative, modules)
    facade = ast.parse((root / "features/dungeon/presentation/cooperative_commands.py").read_text(encoding="utf-8"))
    assert not any(isinstance(node, (ast.Call, ast.FunctionDef, ast.AsyncFunctionDef)) for node in ast.walk(facade))


def test_cooperative_command_layer_executes_without_host_imports_or_database():
    root = Path(__file__).resolve().parents[1]
    # Only the root plugin initializer is bypassed; every command import is real.
    script = r'''
import asyncio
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
from nonebot_plugin_xiuxian_2.features.dungeon.cooperative_command_service import CooperativeCommandService, cooperative_help, parse

class FakeApplication:
    def mutate(self, actor, scene, operation_id, action, **options):
        assert (actor.namespace, actor.user_id, scene) == ("fake:account", "profile", "group:group")
        assert operation_id == "cooperative:fake:account:profile:message-real"
        assert action == "enter" and options == {"trial_id": "a" * 32, "version": 7, "stage": 0}
        raise DomainError("stone_insufficient", "fixture", {"reason": "stone_insufficient", "subject": "member-b"})

request = CommandContext("fake", "group", user_id="profile", group_id="group", account_id="account",
                         message_id="message-real", reply_to_message_id="reference-real")
reply = asyncio.run(CooperativeCommandService(FakeApplication()).execute(request, parse("入场 凭证 " + "a" * 32 + " 7 0")))
assert (reply.content.reason, reply.content.subject) == ("stone_insufficient", "member-b")
assert "灵石不足" in reply.content.plain and "member-b" in reply.content.plain
missing = CommandContext("fake", "private", user_id="profile", account_id="account",
                         event_id="not-a-message", reply_to_message_id="not-a-request")
reply = asyncio.run(CooperativeCommandService(object()).execute(missing, parse("发起")))
assert reply.content.reason == "request_missing"
help_reply = cooperative_help("")
assert "三职同心" in help_reply.content.plain and "mqqapi" not in help_reply.content.plain
assert cooperative_help("extra").content.reason == "arguments_invalid"
'''
    result = subprocess.run([sys.executable, "-c", script], cwd=root, capture_output=True, text=True, timeout=30)
    assert result.returncode == 0, result.stdout + result.stderr
