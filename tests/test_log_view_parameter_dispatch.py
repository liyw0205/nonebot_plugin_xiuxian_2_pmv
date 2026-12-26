from __future__ import annotations

import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from tests.parameter_assertions import parameter_suite_passed


class LogViewParameterDispatchTests(unittest.TestCase):
    def test_real_log_queries_cover_parameters_dates_aliases_and_isolation(self):
        root = Path(__file__).resolve().parents[1]
        with tempfile.TemporaryDirectory() as directory:
            report = Path(directory) / "parameters.json"
            result = subprocess.run(
                [
                    sys.executable,
                    "-m",
                    "tests.parameter_probe",
                    "--group",
                    "log-view-parameters",
                    "--limit-per-group", "2", "--report",
                    str(report),
                    "--base-sha",
                    "2bea00c2bc2879729e8a6b262cffbfc63facb4c1",
                ],
                cwd=root,
                text=True,
                capture_output=True,
                timeout=180,
            )
            evidence = json.loads(report.read_text(encoding="utf-8"))
            details = json.dumps(evidence["results"], ensure_ascii=False, indent=2)
            self.assertEqual(0, result.returncode, result.stdout + result.stderr + details)
            self.assertTrue(parameter_suite_passed(evidence), evidence["results"])


if __name__ == "__main__":
    unittest.main()
