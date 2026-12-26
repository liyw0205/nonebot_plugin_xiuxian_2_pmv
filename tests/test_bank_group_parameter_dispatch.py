import json
from pathlib import Path
import subprocess
import sys
import tempfile
from tests.parameter_assertions import parameter_suite_passed


def test_bank_group_real_dispatch_and_opt_in_entries():
    cases = ["bank-subcommands-success", "bank-help-info-upgrade-real", "bank-withdrawal-boundaries-real",
             "bank-interest-hours-and-limits-real", "bank-ingress-receipt-ignore-rollback",
             "bank-opt-in-four-real-entries"]
    cases.extend("bank-deposit-reject-" + name for name in ("zero", "negative", "decimal", "extra", "huge", "missing"))
    with tempfile.TemporaryDirectory() as directory:
        report = Path(directory) / "bank.json"
        result = subprocess.run([sys.executable, "-m", "tests.parameter_probe", "--minimal-bank", "--report", str(report),
                                 *(argument for key in cases for argument in ("--case", key))],
                                cwd=Path(__file__).resolve().parents[1], text=True, capture_output=True, timeout=120)
        evidence = json.loads(report.read_text())
        assert result.returncode == 0, result.stdout + result.stderr
        assert parameter_suite_passed(evidence), evidence["results"]
        rows = {row["key"]: row for row in evidence["results"]}
        assert rows["bank-ingress-receipt-ignore-rollback"]["evidence"]["rollback_actions"] == 4
        assert rows["bank-opt-in-four-real-entries"]["evidence"]["opt_in_commands"] == 4
