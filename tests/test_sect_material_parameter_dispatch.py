from pathlib import Path
import tempfile
import sys
import subprocess
import json
import unittest

from tests.parameter_assertions import parameter_suite_passed
from tests import test_guishi_parameter_dispatch as dispatch


class SectMaterialParameterDispatchTests(unittest.TestCase):
    def check_group(self, group, count=None, outcomes=None, *, probe_flags=()):
        with tempfile.TemporaryDirectory() as directory:
            report = Path(directory) / "parameters.json"
            result = subprocess.run(
                [sys.executable, "-m", "tests.parameter_probe", *probe_flags, "--group", group,
                 "--report", str(report), "--base-sha", "group-smoke"],
                cwd=Path(__file__).resolve().parents[1], text=True,
                capture_output=True, timeout=180,
            )
            evidence = json.loads(report.read_text(encoding="utf-8")) if report.exists() else {}
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            self.assertTrue(parameter_suite_passed(evidence), evidence.get("results"))

    def test_scheduled_grant_player_reads_and_write_recovery(self):
        self.check_group('sect-material-schedule', 2, {'success': 2})

    def test_daily_maintenance_player_claim_and_write_recovery(self):
        self.check_group('sect-daily-maintenance', 2, {'success': 2})

    def test_elixir_claim_write_recovery_and_multiple_rewards(self):
        self.check_group('sect-elixir-claim', 2, {'success': 2})

    def test_daily_task_handoff_replay_and_write_recovery(self):
        self.check_group('sect-task-daily', 2, {'success': 2})

    def test_daily_task_stamina_handoff_and_write_recovery(self):
        self.check_group('sect-task-stamina', 1, {'success': 1})

    def test_scheduled_stamina_recovery_and_task_handoff(self):
        self.check_group('stamina-recovery', 1, {'success': 1})
