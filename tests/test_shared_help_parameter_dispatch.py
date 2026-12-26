import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile

import pytest

from tests.parameter_cases_shared_help import HELP_GROUPS
from tests.parameter_assertions import parameter_suite_passed


@pytest.mark.parametrize("group", HELP_GROUPS)
def test_shared_help_real_entries_and_all_aliases(group):
    cases = ["shared-help-" + command for _, commands in HELP_GROUPS[group] for command in commands]
    if group == "foundation":
        cases.extend(("help-search-live-contracts", "help-keyword-nested-install"))
    with tempfile.TemporaryDirectory() as directory:
        report = Path(directory) / "help.json"
        temporary = Path(directory) / "tmp"
        temporary.mkdir()
        environment = dict(os.environ, XIUXIAN_TEST_DATA_DIR=str(Path(directory) / "data"),
                           XIUXIAN_DATA_DIR=str(Path(directory) / "data"),
                           TMPDIR=str(temporary), TMP=str(temporary), TEMP=str(temporary))
        result = subprocess.run(
            [sys.executable, "-m", "tests.parameter_probe", "--minimal-help", group,
             "--report", str(report), *(argument for key in cases for argument in ("--case", key))],
            cwd=Path(__file__).resolve().parents[1], env=environment,
            text=True, capture_output=True, timeout=240,
        )
        assert result.returncode == 0, result.stdout + result.stderr
        evidence = json.loads(report.read_text())
        assert parameter_suite_passed(evidence), evidence["results"]
        assert all(row["evidence"]["business_databases_unchanged"] for row in evidence["results"]
                   if row["key"].startswith("shared-help-"))
