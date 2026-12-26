import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from tests.parameter_assertions import parameter_suite_passed
from tests.parameter_group_cache import probe_report_for_groups


class SectFairylandParameterDispatchTests(unittest.TestCase):
    def _run(self, group):
            return probe_report_for_groups([group])[group]

    def test_receipt_recovery_and_adapters(self):
        evidence = self._run("sect-fairyland-upgrade-recovery")
        self.assertTrue(parameter_suite_passed(evidence), evidence["results"])
        self.assertEqual(4, evidence["results"][0]["evidence"]["adapter_contracts"])

    def test_replay_conflict_and_boundaries(self):
        evidence = self._run("sect-fairyland-upgrade-parameters")
        self.assertTrue(parameter_suite_passed(evidence), evidence["results"])


if __name__ == "__main__":
    unittest.main()
