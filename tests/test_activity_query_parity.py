"""Exercise the activity query probe in a fresh, isolated process."""
from __future__ import annotations

import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest


ROOT = Path(__file__).resolve().parents[1]


class ActivityQueryParityTests(unittest.TestCase):
    def test_registered_activity_queries_preserve_read_only_contract(self):
        with tempfile.TemporaryDirectory(prefix="nonebot-activity-query-test-") as temporary:
            report = Path(temporary) / "report.json"
            environment = os.environ.copy()
            environment.pop("XIUXIAN_TEST_DATA_DIR", None)
            environment.pop("XIUXIAN_DATA_DIR", None)
            result = subprocess.run(
                [sys.executable, "-m", "tests.activity_query_probe", "--report", str(report)],
                cwd=ROOT, env=environment, text=True, capture_output=True, timeout=120,
            )
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            value = json.loads(report.read_text(encoding="utf-8"))
        self.assertEqual(value["commands"], 16)
        self.assertEqual(value["cases"], 68)
        self.assertEqual(value["databases_unchanged"], ["game", "player", "impart"])
        self.assertEqual(value["summary"], {"pass": 65, "blocked": 3})
        self.assertEqual(set(value["qq_outputs"]), {"center", "bag", "community", "info", "rewards", "gameplay"})
        self.assertIn("mqqapi://aio/inlinecmd", value["qq_outputs"]["center"])
        for label in ("community", "rewards", "gameplay"):
            self.assertIn("mqqapi://aio/inlinecmd", value["qq_outputs"][label])
        scenarios = {row["scenario"] for row in value["results"]}
        self.assertTrue({"registered", "unregistered", "private", "alias", "superuser", "superuser-private", "argument"} <= scenarios)


if __name__ == "__main__":
    unittest.main()
