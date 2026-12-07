#!/usr/bin/env python3
"""Collect executable test identities without running test bodies."""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys
import time


def execution_result(exit_code, nodes, reports):
    missing = [node for node in nodes if node not in reports]
    if exit_code == 0 and missing:
        exit_code = 2
    return int(exit_code), missing


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("--execute", action="store_true", help="run collected pytest cases exactly once")
    args, pytest_options = parser.parse_known_args()
    sys.path.insert(0, str(Path.cwd()))
    import tests  # Bootstrap before importing any production module.

    started = time.monotonic()
    identities, nodes, outcomes, reports = [], [], {}, {}
    import pytest

    class Inventory:
        def pytest_collection_finish(self, session):
            for item in session.items:
                nodes.append(item.nodeid)
                identities.append(item.nodeid)
            if len(identities) != len(set(identities)):
                pytest.exit("duplicate test identities; refusing repeated execution", returncode=2)

        def pytest_runtest_logreport(self, report):
            if hasattr(report, "context"):
                key = "subtests_" + report.outcome
                outcomes[key] = outcomes.get(key, 0) + 1
                if report.outcome == "failed":
                    reports[report.nodeid] = "failed"
            elif report.when == "call" or report.outcome != "passed":
                outcomes[report.outcome] = outcomes.get(report.outcome, 0) + 1
                if reports.get(report.nodeid) != "failed":
                    reports[report.nodeid] = report.outcome

    code = pytest.main(["-q", "--durations=20", *([] if args.execute else ["--collect-only"]),
                        *pytest_options], plugins=[Inventory()])
    code, unexecuted = execution_result(code, nodes, reports) if args.execute else (int(code), [])
    result = {"framework": "pytest", "count": len(identities), "seconds": time.monotonic() - started,
              "identities": identities, "nodes": nodes,
              "outcomes": dict(outcomes), "reports": reports,
              "unexecuted": unexecuted,
              "returncode": code}
    args.output.write_text(json.dumps(result, indent=2) + "\n")
    print(json.dumps({key: result[key] for key in ("framework", "count", "seconds", "returncode")}))
    return code


if __name__ == "__main__":
    raise SystemExit(main())
