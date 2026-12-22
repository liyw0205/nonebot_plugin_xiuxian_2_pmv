import json
from pathlib import Path
import subprocess
import sys


def test_real_changelog_public_context_and_delivery_boundary(tmp_path):
    report = tmp_path / "changelog-boundary.json"
    result = subprocess.run(
        [sys.executable, "-m", "tests.parameter_probe", "--minimal-info", "--case",
         "info-changelog-public-context-and-failures", "--report", str(report)],
        cwd=Path(__file__).resolve().parents[1], text=True, capture_output=True, timeout=150,
    )
    assert result.returncode == 0, result.stdout + result.stderr + (report.read_text() if report.exists() else "")
    data = json.loads(report.read_text())
    assert data["summary"] == {"pass": 1}
    assert all(data["results"][0]["evidence"].values())
