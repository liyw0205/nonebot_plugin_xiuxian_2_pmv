from __future__ import annotations

from contextlib import redirect_stdout
from io import StringIO
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from scripts.run_unittest_shard import _report_github_failures


class UnittestFailureAnnotationTests(unittest.TestCase):
    def test_ci_reports_failure_and_error_without_workflow_command_injection(self):
        case = SimpleNamespace(id=lambda: "tests.example:case,one")
        result = SimpleNamespace(
            failures=[(case, "failure 100%\n::error::injected\rline")],
            errors=[(case, "error traceback")],
        )
        output = StringIO()
        with patch.dict("os.environ", {"GITHUB_ACTIONS": "true"}), redirect_stdout(output):
            _report_github_failures(result)
        self.assertEqual(output.getvalue().splitlines(), [
            "::error title=tests.example%3Acase%2Cone::failure 100%25%0A::error::injected%0Dline",
            "::error title=tests.example%3Acase%2Cone::error traceback",
        ])
        self.assertEqual(len(result.failures), 1)
        self.assertEqual(len(result.errors), 1)

    def test_local_run_does_not_emit_workflow_commands(self):
        output = StringIO()
        with patch.dict("os.environ", {"GITHUB_ACTIONS": "false"}), redirect_stdout(output):
            _report_github_failures(SimpleNamespace(failures=[(self, "failure")], errors=[]))
        self.assertEqual(output.getvalue(), "")


if __name__ == "__main__":
    unittest.main()
