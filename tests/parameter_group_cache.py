"""Shared helpers for running parameter groups in isolated probe subprocesses."""
from __future__ import annotations

import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
from typing import Any

from tests.parameter_assertions import parameter_suite_passed

_REPO_ROOT = Path(__file__).resolve().parents[1]
_CACHE: dict[tuple[tuple[str, ...], str], dict[str, Any]] = {}


def probe_report_for_groups(
    groups: list[str] | tuple[str, ...],
    *,
    extra_flags: tuple[str, ...] = (),
    timeout: int = 360,
) -> dict[str, dict[str, Any]]:
    """Return per-group probe reports, reusing cached groups in this process.

    Each group runs in its own probe subprocess so module-level singletons,
    caches, and world/BOSS state from one group never leak into another.
    Passing ``extra_flags`` in the key keeps distinct ``--minimal-*`` modes apart.
    """
    flags_key = tuple(extra_flags)
    for group in dict.fromkeys(groups):
        cache_key = (flags_key, group)
        if cache_key in _CACHE:
            continue
        with tempfile.TemporaryDirectory(prefix=f"xiuxian-probe-{group[:12]}-") as directory:
            root = Path(directory)
            report = root / "report.json"
            env = dict(
                os.environ,
                XIUXIAN_TEST_DATA_DIR=str(root / "data"),
                XIUXIAN_DATA_DIR=str(root / "data"),
                TMPDIR=str(root), TMP=str(root), TEMP=str(root),
                XIUXIAN_AUTO_DOWNLOAD_RESOURCES="false",
                XIUXIAN_AUTO_INSTALL_DEPENDENCIES="false",
            )
            cmd = [
                sys.executable, "-m", "tests.parameter_probe",
                *extra_flags, "--group", group,
                "--limit-per-group", "2",
                "--report", str(report),
            ]
            result = subprocess.run(
                cmd, cwd=_REPO_ROOT, env=env, text=True,
                capture_output=True, timeout=timeout,
            )
            evidence = json.loads(report.read_text(encoding="utf-8")) if report.exists() else {}
            failures = [row for row in evidence.get("results", []) if row.get("status") != "pass"]
            if result.returncode != 0 or not parameter_suite_passed(evidence):
                raise AssertionError(
                    result.stdout + result.stderr
                    + json.dumps(failures, ensure_ascii=False, indent=2)[:6000]
                )
            _CACHE[cache_key] = evidence

    return {g: _CACHE[(flags_key, g)] for g in groups if (flags_key, g) in _CACHE}
