import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
from tests.parameter_assertions import parameter_suite_passed


def test_beg_real_entries_rewards_eligibility_and_recovery():
    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory)
        report = root / "beg.json"
        temporary = root / "tmp"
        temporary.mkdir()
        environment = dict(os.environ, XIUXIAN_TEST_DATA_DIR=str(root / "data"),
                           XIUXIAN_DATA_DIR=str(root / "data"),
                           TMPDIR=str(temporary), TMP=str(temporary), TEMP=str(temporary))
        result = subprocess.run(
            [sys.executable, "-m", "tests.parameter_probe", "--minimal-beg",
             "--case", "beg-daily-valid-replay-reset",
             "--case", "beg-novice-valid-replay-private", "--case", "beg-daily-eligibility",
             "--case", "beg-novice-age-capacity", "--case", "beg-write-refusal-recovery",
             "--case", "beg-delivery-failure-replay", "--case", "shared-help-\u4ed9\u9014\u5947\u7f18\u5e2e\u52a9",
             "--report", str(report)],
            cwd=Path(__file__).resolve().parents[1], env=environment,
            text=True, capture_output=True, timeout=120,
        )
        assert result.returncode == 0, result.stdout + result.stderr
        evidence = json.loads(report.read_text())
        assert parameter_suite_passed(evidence), evidence["results"]
