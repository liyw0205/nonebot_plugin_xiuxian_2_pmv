from __future__ import annotations

import ast
import subprocess
import sys
from pathlib import Path


def test_season_reward_command_sources_do_not_register_host_handlers():
    root = Path(__file__).resolve().parents[1] / "nonebot_plugin_xiuxian_2"
    for relative in ("features/base/season_reward_command_service.py", "features/base/season_reward_messages.py"):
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
    facade = ast.parse((root / "features/base/presentation/season_reward_commands.py").read_text(encoding="utf-8"))
    assert not any(isinstance(node, (ast.Call, ast.FunctionDef, ast.AsyncFunctionDef)) for node in ast.walk(facade))


def test_season_reward_command_layer_executes_without_host_imports_or_database():
    root = Path(__file__).resolve().parents[1]
    # Only the root plugin initializer is bypassed; the command imports are real.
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
from nonebot_plugin_xiuxian_2.core.ports import CommandContext
from nonebot_plugin_xiuxian_2.features.base.season_reward_command_service import SeasonRewardCommandService, parse

class FakeApplication:
    def claim(self, actor, operation_id, name, period):
        assert actor.user_id == "user" and operation_id == "season:fake:account:user:message"
        return {"status": "rejected", "reason": "season_not_sealed", "subject": name, "period_key": period}

context = CommandContext("fake", "private", user_id="user", account_id="account", message_id="message")
reply = asyncio.run(SeasonRewardCommandService(FakeApplication()).execute(context, parse("claim", "讨伐 2026-11")))
assert reply.content.reason == "season_not_sealed" and reply.content.subject == "讨伐"
assert "该月尚未封榜" in reply.content.plain and "mqqapi" not in reply.content.plain
missing = CommandContext("fake", "private", user_id="user", account_id="account", event_id="not-a-message")
reply = asyncio.run(SeasonRewardCommandService(object()).execute(missing, parse("claim", "讨伐")))
assert reply.content.reason == "season_request_missing"
'''
    result = subprocess.run([sys.executable, "-c", script], cwd=root, capture_output=True, text=True, timeout=30)
    assert result.returncode == 0, result.stdout + result.stderr
