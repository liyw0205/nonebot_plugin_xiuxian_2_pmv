import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from tests.parameter_assertions import parameter_suite_passed
from tests.parameter_group_cache import probe_report_for_groups


class SectOwnerLifecycleParameterDispatchTests(unittest.TestCase):
    def _run(self, group):
            return probe_report_for_groups([group])[group]

    def test_close_and_inherit_replay_and_adapter_contract(self):
        evidence = self._run("sect-owner-lifecycle-parameters")
        self.assertTrue(parameter_suite_passed(evidence), evidence["results"])
        self.assertEqual(evidence["results"][0]["evidence"]["adapter_contracts"], 4)

    def test_close_and_inherit_write_rejections_recover(self):
        evidence = self._run("sect-owner-lifecycle-recovery")
        self.assertTrue(parameter_suite_passed(evidence), evidence["results"])
        self.assertTrue(all(row["evidence"]["recovered"] for row in evidence["results"]))


if __name__ == "__main__":
    unittest.main()
