import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from tests.parameter_assertions import parameter_suite_passed
from tests.parameter_group_cache import probe_report_for_groups


class SectBuffSearchParameterDispatchTests(unittest.TestCase):
    def _run_group(self, group, base_sha):
            return probe_report_for_groups([group])[group]

    def test_search_receipt_ignore_recovers_same_message(self):
        evidence = self._run_group("sect-buff-search-handoff", "sect-buff-search-fixed")
        self.assertTrue(parameter_suite_passed(evidence), evidence["results"])
        row = evidence["results"][0]
        self.assertEqual(row["status"], "pass", row)
        self.assertTrue(row["evidence"]["rollback"])

    def test_both_search_commands_cover_parameters_and_boundaries(self):
        evidence = self._run_group("sect-buff-search-parameters", "sect-buff-search-parameters-fixed")
        self.assertTrue(parameter_suite_passed(evidence), evidence["results"])
        self.assertEqual(
            {"sect-buff-search-main-replay", "sect-buff-search-secondary-replay",
             "sect-buff-search-resource-boundary", "sect-buff-search-owner-boundary"},
            {row["key"] for row in evidence["results"]},
        )


if __name__ == "__main__":
    unittest.main()
