import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile

import pytest
from tests.parameter_assertions import parameter_suite_passed


@pytest.fixture(autouse=True)
def isolated_xiuxian_data_dir():
    yield


def test_work_background_reminders_and_cron_use_real_sql_and_adapters():
    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory)
        temporary = root / "tmp"
        temporary.mkdir()
        report = root / "background.json"
        environment = dict(os.environ, XIUXIAN_TEST_DATA_DIR=str(root / "data"),
            XIUXIAN_DATA_DIR=str(root / "data"), TMPDIR=str(temporary), TMP=str(temporary), TEMP=str(temporary))
        result = subprocess.run([sys.executable, "-m", "tests.parameter_probe", "--minimal-work",
            "--group", "work-background", "--limit-per-group", "2", "--report", str(report)], cwd=Path(__file__).resolve().parents[1],
            env=environment, text=True, capture_output=True, timeout=150)
        assert result.returncode == 0, result.stdout + result.stderr
        evidence = json.loads(report.read_text())
        assert parameter_suite_passed(evidence), evidence["results"]
