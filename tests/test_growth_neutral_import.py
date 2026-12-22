from __future__ import annotations

import ast
import subprocess
import sys
from pathlib import Path


def test_growth_neutral_sources_have_no_host_imports_or_matcher_registration():
    root = Path(__file__).resolve().parents[1] / "nonebot_plugin_xiuxian_2"
    for relative in ("features/growth/command_service.py", "features/growth/messages.py"):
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

    shim = ast.parse((root / "features/growth/presentation/growth_commands.py").read_text(encoding="utf-8"))
    assert not any(isinstance(node, (ast.Call, ast.FunctionDef, ast.AsyncFunctionDef)) for node in ast.walk(shim))


def test_growth_command_layer_imports_without_nonebot_or_adapters():
    root = Path(__file__).resolve().parents[1]
    # Bypass only the existing plugin package initializer, not any core/feature module.
    script = r'''
import importlib.abc
import sys
import types
from pathlib import Path
from tempfile import TemporaryDirectory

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

sys.meta_path.insert(0, NoHostImports())
from nonebot_plugin_xiuxian_2.core.ports import CommandContext
from nonebot_plugin_xiuxian_2.features.growth.application import GrowthGuideApplication
from nonebot_plugin_xiuxian_2.features.growth.command_service import (
    GrowthCommandService, growth_help, parse_growth_command,
)

class NoStorage:
    def __getattr__(self, name):
        raise AssertionError("missing identity reached application: " + name)

result = GrowthCommandService(NoStorage()).execute(
    CommandContext("fake", "private", user_id="user", account_id="account"),
    parse_growth_command("开启"),
)
assert result.content.reason == "operation_invalid"
assert result.content.subject == "operation"
assert growth_help("").content.links
with TemporaryDirectory() as directory:
    root = Path(directory)
    application = GrowthGuideApplication(root / "player.db", root / "game.db", clock=object())
    refused = GrowthCommandService(application).execute(
        CommandContext("fake", "private", user_id="user", account_id="account"),
        parse_growth_command("开启"),
    )
    assert refused.content.reason == "operation_invalid"
    assert list(root.iterdir()) == []
'''
    result = subprocess.run(
        [sys.executable, "-c", script], cwd=root, capture_output=True, text=True, timeout=30
    )
    assert result.returncode == 0, result.stdout + result.stderr
