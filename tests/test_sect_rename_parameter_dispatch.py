import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from tests.parameter_assertions import parameter_suite_passed
from tests.parameter_group_cache import probe_report_for_groups


class SectRenameParameterDispatchTests(unittest.TestCase):
    def _run_group(self, group, base_sha):
            return probe_report_for_groups([group])[group]

    def test_rename_replay_and_operation_conflict(self):
        evidence = self._run_group("sect-rename-parameters", "sect-rename-parameters-red")
        self.assertTrue(parameter_suite_passed(evidence), evidence["results"])
        row = next(row for row in evidence["results"] if row["key"] == "sect-rename-replay-conflict")
        self.assertTrue(row["evidence"]["unchanged"])
        self.assertEqual(row["evidence"]["adapter_contracts"], 4)

    def test_rename_write_rejections_roll_back_and_recover(self):
        evidence = self._run_group("sect-rename-recovery", "sect-rename-recovery-red")
        self.assertTrue(parameter_suite_passed(evidence), evidence["results"])
        self.assertTrue(all(row["evidence"]["complete_rollback"] and row["evidence"]["recovered"] for row in evidence["results"]))


if __name__ == "__main__":
    unittest.main()
