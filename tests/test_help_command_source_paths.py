from __future__ import annotations

import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from nonebot_plugin_xiuxian_2.adapters.nonebot import markdown


class HelpCommandSourcePathsTests(unittest.TestCase):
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
