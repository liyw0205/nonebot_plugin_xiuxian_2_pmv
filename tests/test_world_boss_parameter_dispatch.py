from pathlib import Path
import tempfile
import sys
import subprocess
import json
import unittest

from tests.parameter_assertions import parameter_suite_passed
from tests import test_guishi_parameter_dispatch as dispatch


class WorldBossParameterDispatchTests(unittest.TestCase):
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

    def test_purchase_player_lifecycle_and_write_recovery(self):
        self.check_group('world-boss-purchase', 3, {'success': 3})

    def test_refresh_player_and_write_recovery(self):
        self.check_group('world-boss-refresh', 3, {'success': 2, 'rejection': 1})

    def test_battle_write_rejection_and_ledger_recovery(self):
        self.check_group('world-boss-battle-recovery', 1, {'success': 1})

    def test_daily_reset_player_and_write_recovery(self):
        self.check_group('world-boss-daily-reset', 2, {'success': 2}, probe_flags=('--minimal-boss-reset',))

    def test_manual_spawn_session_parameters_and_write_recovery(self):
        self.check_group('world-boss-manual-spawn', 3, {'success': 3})
