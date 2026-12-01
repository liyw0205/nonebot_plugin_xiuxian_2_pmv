from __future__ import annotations

import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from nonebot_plugin_xiuxian_2.adapters.nonebot import markdown


class HelpCommandSourcePathsTests(unittest.TestCase):
    def test_nested_multiline_decorated_and_normalized_registrations(self) -> None:
        source = '''
"on_command('string_only')"
# on_command('comment_only')
unrelated = [str(index) for index in range(100)]
@on_command("decorated", aliases={"decorated_alias"})
def outer():
    def inner():
        return namespace.on_command(
            ("nested", "tuple_command"),
            aliases=["nested_alias", dynamic_alias, ""],
        )
    return inner

@namespace.on_command("decorated_class")
class Example:
    pass

async def conditional():
    if enabled:
        return on_command("conditional", aliases=("conditional_alias",))

normalized = \uff4f\uff4e\uff3f\uff43\uff4f\uff4d\uff4d\uff41\uff4e\uff44("normalized")
dynamic = on_command(dynamic_name, aliases={"dynamic_alias"})
'''
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            path = root / "features/example/presentation/commands.py"
            path.parent.mkdir(parents=True)
            path.write_text(source, encoding="utf-8")
            adapter = root / "adapters/nonebot/commands.py"
            adapter.parent.mkdir(parents=True)
            adapter.write_text('command = on_command("adapter")', encoding="ascii")
            path.with_name("broken.py").write_text('on_command("broken"', encoding="ascii")
            markdown._get_known_help_commands.cache_clear()
            self.addCleanup(markdown._get_known_help_commands.cache_clear)
            with patch.object(markdown, "__file__", str(adapter.with_name("markdown.py"))):
                commands = markdown._get_known_help_commands()
                self.assertIs(commands, markdown._get_known_help_commands())
            self.assertEqual(commands - markdown._EXTRA_HELP_COMMANDS, {
                "decorated", "decorated_alias", "nested", "tuple_command", "nested_alias",
                "decorated_class", "conditional", "conditional_alias", "normalized",
                "dynamic_alias", "adapter",
            })

    def test_collects_feature_entries_and_adapter_commands_without_test_sources(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            sources = {
                "features/example/presentation/example_commands.py":
                    'command = on_command("fixture_main", aliases={"fixture_alias"})',
                "features/example/presentation/nested/extra.py":
                    'command = on_command("fixture_nested")',
                "adapters/nonebot/commands.py":
                    'command = on_command("fixture_adapter")',
                "features/example/tests/test_commands.py":
                    'command = on_command("fixture_test_only")',
                "features/example/application.py":
                    'command = on_command("fixture_non_entry")',
            }
            for filename, source in sources.items():
                path = root / filename
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text(source, encoding="ascii")
            markdown._get_known_help_commands.cache_clear()
            self.addCleanup(markdown._get_known_help_commands.cache_clear)
            with patch.object(markdown, "__file__", str(root / "adapters/nonebot/markdown.py")):
                commands = markdown._get_known_help_commands()
            self.assertTrue({"fixture_main", "fixture_alias", "fixture_nested", "fixture_adapter"} <= commands)
            self.assertNotIn("fixture_test_only", commands)
            self.assertNotIn("fixture_non_entry", commands)


if __name__ == "__main__":
    unittest.main()
