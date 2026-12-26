import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from tests.parameter_assertions import parameter_suite_passed
from tests.parameter_group_cache import probe_report_for_groups


class SectSecbuffParameterDispatchTests(unittest.TestCase):
    def _run_group(self, group, base_sha):
            return probe_report_for_groups([group])[group]

    def test_receipt_ignore_and_same_operation_recovery(self):
        evidence = self._run_group("sect-secbuff-handoff", "sect-secbuff-fixed")
        self.assertTrue(parameter_suite_passed(evidence), evidence["results"])
        row = evidence["results"][0]
        self.assertEqual(row["status"], "pass", row)
        self.assertEqual(row["evidence"]["receipt_count"], 1)

    def test_secbuff_parameter_matrix_uses_real_command_path(self):
        evidence = self._run_group("sect-secbuff-parameters", "sect-secbuff-parameters-fixed")
        self.assertTrue(parameter_suite_passed(evidence), evidence["results"])
        self.assertEqual(
            {"sect-secbuff-valid-replay", "sect-secbuff-invalid-arguments",
             "sect-secbuff-materials-and-position"},
            {row["key"] for row in evidence["results"]},
        )


if __name__ == "__main__":
    unittest.main()
