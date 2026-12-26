import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from tests.parameter_assertions import parameter_suite_passed
from tests.parameter_group_cache import probe_report_for_groups


class SectOwnerTransferParameterDispatchTests(unittest.TestCase):
    def _run(self, group):
            return probe_report_for_groups([group])[group]

    def test_owner_transfer_replay_conflict_and_adapter_contract(self):
        evidence = self._run("sect-owner-transfer-parameters")
        self.assertTrue(parameter_suite_passed(evidence), evidence["results"])
        row = evidence["results"][0]
        self.assertEqual(row["evidence"]["adapter_contracts"], 4)
        from nonebot_plugin_xiuxian_2.core.player_reasons import reason_text
        self.assertIn(reason_text("operation_conflict"), row["evidence"]["conflict"])

    def test_owner_transfer_write_rejections_recover(self):
        evidence = self._run("sect-owner-transfer-recovery")
        self.assertTrue(parameter_suite_passed(evidence), evidence["results"])
        self.assertTrue(all(row["evidence"]["recovered"] for row in evidence["results"]))


if __name__ == "__main__":
    unittest.main()
