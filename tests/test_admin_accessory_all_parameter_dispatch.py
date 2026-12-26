"""Real permissions, background work and replay for full-roster asset commands."""

import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from tests.parameter_assertions import parameter_suite_passed


class AdminAccessoryAllParameterDispatchTests(unittest.TestCase):
    def test_full_roster_grant_destroy_and_replay(self):
        cases = {"admin-accessory-all-lifecycle": 4, "admin-accessory-all-empty": 2,
                 "admin-crystal-all-lifecycle": 4, "admin-item-all-lifecycle": 4}
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            report = root / "parameters.json"
            environment = dict(os.environ, XIUXIAN_TEST_DATA_DIR=str(root / "data"),
                               XIUXIAN_DATA_DIR=str(root / "data"))
            result = subprocess.run(
                [sys.executable, "-m", "tests.parameter_probe", "--minimal-admin-batches",
                 "--group", "admin-accessory-ingress", "--group", "admin-crystal-ingress",
                 "--group", "admin-item-ingress", "--report", str(report), "--base-sha", "admin-batch-regression"],
                cwd=Path(__file__).resolve().parents[1], env=environment,
                text=True, capture_output=True, timeout=120,
            )
            self.assertTrue(report.is_file() and report.stat().st_size, result.stdout + result.stderr)
            evidence = json.loads(report.read_text(encoding="utf-8"))
            failures = [row for row in evidence.get("results", []) if row["status"] != "pass"]
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr + str(failures))
            self.assertTrue(parameter_suite_passed(evidence), evidence["results"])
            self.assertTrue(parameter_suite_passed(evidence), evidence["results"])
            self.assertEqual({row["key"]: len(row["calls"]) for row in evidence["results"]}, cases)
            self.assertTrue(all(row["evidence"] for row in evidence["results"]))
