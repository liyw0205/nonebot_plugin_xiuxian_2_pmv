import json
from pathlib import Path
import subprocess
import sys
import tempfile
from tests.parameter_assertions import parameter_suite_passed


def test_all_info_commands_run_real_local_paths():
    with tempfile.TemporaryDirectory() as directory:
        report = Path(directory) / "parameters.json"
        result = subprocess.run(
            [sys.executable, "-m", "tests.parameter_probe", "--minimal-info", "--group", "info-group", "--report", str(report)],
            cwd=Path(__file__).resolve().parents[1], text=True, capture_output=True, timeout=180,
        )
        evidence = json.loads(report.read_text())
        assert result.returncode == 0, result.stdout + result.stderr + json.dumps(evidence["results"], ensure_ascii=False)
        assert parameter_suite_passed(evidence), evidence["results"]
        rows = {row["key"]: row for row in evidence["results"]}
        assert rows["info-avatar-and-id-real-state"]["evidence"]["replay_unchanged"]
        assert len(rows["info-image-real-render-aliases"]["evidence"]["images"]) == 6
        assert len(rows["info-changelog-parameters-real-render"]["evidence"]["images"]) == 3
