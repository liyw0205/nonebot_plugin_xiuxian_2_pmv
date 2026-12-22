import json
from pathlib import Path
import subprocess
import sys


def test_real_user_info_context_activity_and_delivery_boundary(tmp_path):
    report = tmp_path / "info-boundary.json"
    result = subprocess.run(
        [sys.executable, "-m", "tests.parameter_probe", "--minimal-info", "--case",
         "info-context-activity-and-delivery", "--report", str(report)],
        cwd=Path(__file__).resolve().parents[1], text=True, capture_output=True, timeout=150,
    )
    assert result.returncode == 0, result.stdout + result.stderr + (report.read_text() if report.exists() else "")
    data = json.loads(report.read_text())
    assert data["summary"] == {"pass": 1}
    assert all(data["results"][0]["evidence"].values())
