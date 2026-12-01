import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile


def test_cultivation_real_commands_parameters_and_recovery():
    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory)
        report = root / "cultivation.json"
        temporary = root / "tmp"
        temporary.mkdir()
        environment = dict(os.environ, XIUXIAN_TEST_DATA_DIR=str(root / "data"),
                           XIUXIAN_DATA_DIR=str(root / "data"),
                           TMPDIR=str(temporary), TMP=str(temporary), TEMP=str(temporary))
        result = subprocess.run(
            [sys.executable, "-m", "tests.parameter_probe", "--minimal-cultivation",
             "--group", "cultivation-group", "--report", str(report)],
            cwd=Path(__file__).resolve().parents[1], env=environment,
            text=True, capture_output=True, timeout=150,
        )
        assert result.returncode == 0, result.stdout + result.stderr
        evidence = json.loads(report.read_text())
        assert evidence["summary"] == {"pass": 34}, evidence["results"]
