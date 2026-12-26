from pathlib import Path
import tempfile
import sys
import subprocess
import json
import unittest

from tests.parameter_assertions import parameter_suite_passed
from tests import test_guishi_parameter_dispatch as dispatch


class AuctionParameterDispatchTests(unittest.TestCase):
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

    def test_auction_queue_handoff_recovery_and_boundaries(self):
        self.check_group('market-auction-queue', 2, {'success': 2})

    def test_auction_bid_handoff_recovery_and_settlement(self):
        self.check_group('market-auction-bid-write', 1, {'success': 1})

    def test_auction_lifecycle(self):
        self.check_group('market-auction-lifecycle', 2, {'success': 2})

    def test_auction_start_write_recovery(self):
        self.check_group('market-auction-start-write', 1, {'success': 1})

    def test_auction_settlement_write_recovery(self):
        self.check_group('market-auction-settlement-write', 2, {'success': 2})

    def test_auction_pending_claim_lifecycle(self):
        self.check_group('market-auction-claim', 1, {'success': 1})
