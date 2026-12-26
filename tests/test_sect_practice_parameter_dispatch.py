import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from tests.parameter_assertions import parameter_suite_passed
from tests.parameter_group_cache import probe_report_for_groups


class SectPracticeParameterDispatchTests(unittest.TestCase):
    def _run_group(self, group, base_sha):
            return probe_report_for_groups([group])[group]

    def test_receipt_ignore_recovers_same_practice_command(self):
        evidence = self._run_group("sect-practice-handoff", "sect-practice-fixed")
        self.assertTrue(parameter_suite_passed(evidence), evidence["results"])
        self.assertTrue(all(row["status"] == "pass" for row in evidence["results"]), evidence)
        self.assertTrue(all(row["evidence"]["rollback"] for row in evidence["results"]), evidence)

    def test_three_practice_commands_and_boundaries(self):
        evidence = self._run_group("sect-practice-parameters", "sect-practice-parameters-fixed")
        self.assertTrue(parameter_suite_passed(evidence), evidence["results"])
        self.assertEqual(
            {"sect-practice-three-types-replay-conflict", "sect-practice-argument-boundaries",
             "sect-practice-resource-position-boundaries"},
            {row["key"] for row in evidence["results"]},
        )


if __name__ == "__main__":
    unittest.main()
