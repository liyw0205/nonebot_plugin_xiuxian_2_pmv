import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from tests.parameter_assertions import parameter_suite_passed
from tests.parameter_group_cache import probe_report_for_groups


class SectMainbuffParameterDispatchTests(unittest.TestCase):
    def _run_group(self, group, base_sha):
            return probe_report_for_groups([group])[group]

    def test_receipt_ignore_is_reproduced_through_real_command_path(self):
        evidence = self._run_group("sect-mainbuff-handoff", "sect-mainbuff-fixed")
        self.assertTrue(parameter_suite_passed(evidence), evidence["results"])
        row = evidence["results"][0]
        self.assertEqual(row["status"], "pass", row)
        self.assertEqual(row["evidence"]["receipt_count"], [[0]])
        self.assertEqual(row["evidence"]["recovery"]["receipt_count"], 1)

    def test_mainbuff_parameter_matrix_uses_real_command_path(self):
        evidence = self._run_group("sect-mainbuff-parameters", "sect-mainbuff-parameters-fixed")
        self.assertTrue(parameter_suite_passed(evidence), evidence["results"])
        self.assertEqual(
            {"sect-mainbuff-valid-replay", "sect-mainbuff-invalid-arguments",
             "sect-mainbuff-materials-insufficient", "sect-mainbuff-position-forbidden"},
            {row["key"] for row in evidence["results"]},
        )


if __name__ == "__main__":
    unittest.main()
