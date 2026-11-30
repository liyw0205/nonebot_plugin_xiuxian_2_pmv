#!/usr/bin/env python3
"""Collect executable test identities without running test bodies."""
from __future__ import annotations

import argparse
from collections import Counter
import json
from pathlib import Path
import sys
import time
import unittest


def cases(suite):
    for case in suite:
        if isinstance(case, unittest.TestSuite):
            yield from cases(case)
        else:
            yield case


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("framework", choices=("pytest", "unittest"))
    parser.add_argument("output", type=Path)
    parser.add_argument("--execute", action="store_true", help="run collected pytest cases exactly once")
    parser.add_argument("--against-pytest", type=Path, help="require unittest coverage in a pytest inventory")
    args, pytest_options = parser.parse_known_args()
    if args.framework != "pytest" and (args.execute or pytest_options):
        parser.error("execution/options require pytest")
    if args.against_pytest and args.framework != "unittest":
        parser.error("--against-pytest requires unittest")
    sys.path.insert(0, str(Path.cwd()))
    import tests  # Bootstrap before importing any production module.

    started = time.monotonic()
    identities, nodes, outcomes, reports = [], [], Counter(), {}
    if args.framework == "pytest":
        import pytest

        class Inventory:
            def pytest_collection_finish(self, session):
                for item in session.items:
                    nodes.append(item.nodeid)
                    identities.append(item.module.__name__ + "." + item.nodeid.split("::", 1)[1].replace("::", "."))
                if len(identities) != len(set(identities)):
                    pytest.exit("duplicate test identities; refusing repeated execution", returncode=2)

            def pytest_runtest_logreport(self, report):
                if hasattr(report, "context"):
                    outcomes["subtests_" + report.outcome] += 1
                    if report.outcome == "failed":
                        reports[report.nodeid] = "failed"
                elif report.when == "call" or report.outcome != "passed":
                    outcomes[report.outcome] += 1
                    if reports.get(report.nodeid) != "failed":
                        reports[report.nodeid] = report.outcome

        code = pytest.main(["-q", "--durations=20", *([] if args.execute else ["--collect-only"]),
                            *pytest_options], plugins=[Inventory()])
    else:
        loader = unittest.TestLoader()
        root = Path.cwd()
        suite = loader.discover(str(root / "tests"), pattern="test_*.py", top_level_dir=str(root))
        for case in cases(suite):
            if isinstance(case, unittest.FunctionTestCase):
                # load_tests adapters retain their original pytest function in defaults.
                function = next((value for value in case._testFunc.__defaults__ or ()
                                 if callable(value) and value.__name__.startswith("test_")), None)
                identities.append(function.__module__ + "." + case._description if function else case.id())
            else:
                identities.append(case.id())
        code = int(bool(loader.errors))
        for error in loader.errors:
            print(error, file=sys.stderr)
    counts = Counter(identities)
    duplicates = {key: n for key, n in counts.items() if n > 1}
    missing = {}
    if args.against_pytest:
        inventory = json.loads(args.against_pytest.read_text())
        if inventory["framework"] != "pytest" or inventory["returncode"] or inventory["duplicates"]:
            raise ValueError("pytest inventory must be complete and successful")
        # FunctionTestCase descriptions use (args); pytest uses [parameter-id].
        expected = Counter(identity.split("(", 1)[0] for identity in identities)
        collected = Counter(identity.split("[", 1)[0] for identity in inventory["identities"])
        missing = dict(expected - collected)
    code = int(code) or int(bool(duplicates or missing))
    result = {"framework": args.framework, "count": len(identities), "seconds": time.monotonic() - started,
              "identities": identities, "nodes": nodes, "duplicates": duplicates, "missing_from_pytest": missing,
              "outcomes": dict(outcomes), "reports": reports,
              "unexecuted": [node for node in nodes if node not in reports] if args.execute else [],
              "returncode": int(code)}
    args.output.write_text(json.dumps(result, indent=2) + "\n")
    print(json.dumps({key: result[key] for key in ("framework", "count", "seconds", "returncode")}))
    return code


if __name__ == "__main__":
    raise SystemExit(main())
