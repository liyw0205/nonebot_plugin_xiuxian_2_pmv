import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from tests.parameter_assertions import parameter_suite_passed
from tests.parameter_group_cache import probe_report_for_groups


class SectDonationParameterDispatchTests(unittest.TestCase):
    def _run_group(self, group, base_sha):
            return probe_report_for_groups([group])[group]

    def test_donation_parameters_replay_conflict_boundaries_and_adapters(self):
        evidence = self._run_group("sect-donation-parameters", "sect-donation-parameters-fixed")
        self.assertTrue(parameter_suite_passed(evidence), evidence["results"])
        valid = next(row for row in evidence["results"] if row["key"] == "sect-donate-valid-amount")
        self.assertEqual(valid["status"], "pass", valid)
        self.assertEqual(valid["evidence"]["adapter_contracts"], 4)

    def test_donation_write_recovery_preserves_reason_and_assets(self):
        evidence = self._run_group("sect-donation-recovery", "sect-donation-recovery-fixed")
        self.assertTrue(parameter_suite_passed(evidence), evidence["results"])
        self.assertTrue(all(row["evidence"]["complete_rollback"] for row in evidence["results"]))


if __name__ == "__main__":
    unittest.main()
