"""Run release regressions in a fresh, offline src.plugins import environment."""
import os
from pathlib import Path
import subprocess
import sys
import tempfile


def test_daily_duel_and_fairyland_real_handlers():
    with tempfile.TemporaryDirectory(prefix="deployed-cmd-") as directory:
        result = subprocess.run(
            [sys.executable, "-m", "tests.deployed_command_regression_probe"],
            cwd=Path(__file__).resolve().parents[1],
            env=dict(os.environ, PYTHONDONTWRITEBYTECODE="1",
                     XIUXIAN_DATA_DIR=str(Path(directory) / "xiuxian"),
                     XIUXIAN_TEST_DATA_DIR=str(Path(directory) / "xiuxian")),
            capture_output=True,
            text=True,
            timeout=120,
        )
    assert result.returncode == 0, result.stdout + result.stderr
    assert "deployed command regressions: 9 handler paths passed" in result.stdout
