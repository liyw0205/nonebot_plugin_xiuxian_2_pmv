import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from tests.parameter_assertions import parameter_suite_passed
from tests.parameter_group_cache import probe_report_for_groups


class SectMemberRemovalParameterDispatchTests(unittest.TestCase):
    def _run_group(self, group):
            return probe_report_for_groups([group])[group]

    def test_replay_and_leave_after_membership_is_cleared(self):
        evidence = self._run_group("sect-member-removal-parameters")
        self.assertTrue(parameter_suite_passed(evidence), evidence["results"])
        kick = next(row for row in evidence["results"] if row["key"] == "sect-kick-replay")
        self.assertEqual(kick["evidence"]["adapter_contracts"], 4)

    def test_member_and_receipt_write_recovery(self):
        evidence = self._run_group("sect-member-removal-recovery")
        self.assertTrue(parameter_suite_passed(evidence), evidence["results"])
        self.assertTrue(all(row["evidence"]["recovered"] for row in evidence["results"]))


if __name__ == "__main__":
    unittest.main()
