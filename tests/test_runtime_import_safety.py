"""Real import-safety and formatter runtime tests (replaces source-spelling checks)."""
from __future__ import annotations

import os
import subprocess
import sys
import textwrap
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from .bootstrap import copy_static_data


PROJECT_ROOT = Path(__file__).resolve().parents[1]


class RuntimeImportSafetyTests(unittest.TestCase):
    def _run_isolated_python(self, script: str) -> None:
        with TemporaryDirectory(prefix="xiuxian-source-quality-") as directory:
            data_dir = copy_static_data(
                PROJECT_ROOT / "data" / "xiuxian", Path(directory) / "xiuxian"
            )
            env = os.environ.copy()
            env.update(
                XIUXIAN_DATA_DIR=str(data_dir),
                XIUXIAN_WEB_STATUS="true",
                PYTHONPATH=str(PROJECT_ROOT),
                PYTHONDONTWRITEBYTECODE="1",
            )
            result = subprocess.run(
                [sys.executable, "-c", "\n".join(l[4:] if l.startswith("    ") else l for l in script.strip().splitlines())],
                cwd=directory,
                env=env,
                capture_output=True,
                text=True,
                timeout=30,
            )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_uptime_formatters_preserve_full_duration_output(self) -> None:
            self._run_isolated_python(r'''
    import nonebot_plugin_xiuxian_2
    import nonebot

    nonebot.init(_env_file=None)
    from nonebot_plugin_xiuxian_2.adapters.web import core
    from nonebot_plugin_xiuxian_2.features.status.presentation import status_commands

    for formatter in (core.format_time, status_commands.format_time):
        assert formatter(90061) == "1天1小时1分1秒"
        assert formatter(0) == "未知"
    ''')

    def test_web_server_is_not_started_during_import(self) -> None:
            self._run_isolated_python(r'''
    import importlib
    import os
    import sys
    import threading
    from pathlib import Path
    from unittest.mock import patch

    def unexpected_start(*args, **kwargs):
        raise AssertionError("web server starts during import")

    with patch("werkzeug.serving.make_server", side_effect=unexpected_start):
        import nonebot_plugin_xiuxian_2
        import nonebot

        nonebot.init(_env_file=None)
        from nonebot_plugin_xiuxian_2.adapters.web import core
        from nonebot_plugin_xiuxian_2.paths import get_paths

        assert get_paths().data == Path(os.environ["XIUXIAN_DATA_DIR"])
        module_name = "nonebot_plugin_xiuxian_2.adapters.web.server"
        assert module_name not in sys.modules
        with (
            patch.object(core, "initialize_web_storage", side_effect=unexpected_start),
            patch.object(threading.Thread, "start", side_effect=unexpected_start),
        ):
            server = importlib.import_module(module_name)
        assert server._server is None
        assert server._server_thread is None
    ''')


if __name__ == "__main__":
    unittest.main()
