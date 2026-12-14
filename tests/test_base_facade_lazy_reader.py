from pathlib import Path
import subprocess
import sys
import textwrap
import unittest


class BaseFacadeLazyReaderTests(unittest.TestCase):
    def test_base_facade_defers_sql_manager_construction(self):
        code = textwrap.dedent("""
            import importlib
            from types import SimpleNamespace
            from unittest.mock import Mock, patch

            import tests
            import nonebot

            storage = importlib.import_module(
                "nonebot_plugin_xiuxian_2.infrastructure.database.game_storage"
            )
            name = "nonebot_plugin_xiuxian_2.features.base.presentation.base_commands"
            sql_manager = object()
            player_manager = SimpleNamespace(statistics=object())
            with patch.object(storage, "XiuxianDateManage", return_value=sql_manager) as sql_factory, \\
                 patch.object(storage, "PlayerDataManager", return_value=player_manager) as player_factory:
                nonebot.init()
                facade = importlib.import_module(name)
                sql_factory.assert_not_called()
                player_factory.assert_not_called()
                proxy = facade._player_data_manager()
                player_factory.assert_not_called()

                assert facade._sql_message() is sql_manager
                assert facade._sql_message() is sql_manager
                sql_factory.assert_called_once_with()
                assert proxy.statistics is player_manager.statistics
                assert facade._player_data_manager().statistics is player_manager.statistics
                player_factory.assert_called_once_with()
        """)
        result = subprocess.run(
            [sys.executable, "-c", code],
            cwd=Path(__file__).resolve().parents[1],
            capture_output=True,
            text=True,
            timeout=80,
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)


if __name__ == "__main__":
    unittest.main()
