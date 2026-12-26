import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from tests.parameter_assertions import parameter_suite_passed


class SectPositionParameterDispatchTests(unittest.TestCase):
    def test_position_replay_conflict_and_adapter_contract(self):
        with tempfile.TemporaryDirectory() as directory:
            report = Path(directory) / "parameters.json"
            result = subprocess.run(
                [sys.executable, "-m", "tests.parameter_probe", "--group", "sect-position-parameters",
                 "--limit-per-group", "2", "--report", str(report), "--base-sha", "sect-position-parameters-red"],
                cwd=Path(__file__).resolve().parents[1], text=True,
                capture_output=True, timeout=180,
            )
            evidence = json.loads(report.read_text(encoding="utf-8"))
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            self.assertTrue(parameter_suite_passed(evidence), evidence["results"])
            row = evidence["results"][0]
            self.assertEqual(row["evidence"]["adapter_contracts"], 4)
            from nonebot_plugin_xiuxian_2.core.player_reasons import reason_text
            self.assertIn(reason_text("operation_conflict"), row["evidence"]["conflict"])

    def test_position_write_rejections_roll_back_and_recover(self):
        with tempfile.TemporaryDirectory() as directory:
            report = Path(directory) / "parameters.json"
            result = subprocess.run(
                [sys.executable, "-m", "tests.parameter_probe", "--group", "sect-position-recovery",
                 "--limit-per-group", "2", "--report", str(report), "--base-sha", "sect-position-recovery-red"],
                cwd=Path(__file__).resolve().parents[1], text=True,
                capture_output=True, timeout=180,
            )
            evidence = json.loads(report.read_text(encoding="utf-8"))
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            self.assertTrue(parameter_suite_passed(evidence), evidence["results"])
            self.assertTrue(all(row["evidence"]["recovered"] for row in evidence["results"]))


if __name__ == "__main__":
    unittest.main()
