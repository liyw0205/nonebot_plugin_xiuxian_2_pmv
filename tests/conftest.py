"""Pytest bootstrap: keep runtime databases outside the repository."""

from __future__ import annotations

import json
from pathlib import Path
import subprocess
import sys

import pytest

import tests as _tests_pkg
from .bootstrap import copy_static_data


def _ensure_test_nonebot_driver() -> None:
    """Initialize NoneBot once with command_start={""} before test modules import matchers.

    Command rules bake ``driver.config.command_start`` into ``TrieRule`` at import
    time; initializing with ``{""}`` once here prevents a test's default ``{'/'}``
    init from poisoning matcher prefixes for the rest of the process.
    """
    import nonebot

    try:
        driver = nonebot.get_driver()
    except ValueError:
        nonebot.init(command_start={""})
        driver = nonebot.get_driver()
    if "" not in driver.config.command_start:
        driver.config.command_start = {*driver.config.command_start, ""}


_ensure_test_nonebot_driver()


@pytest.fixture(scope="session")
def map_parameter_probe_results(tmp_path_factory):
    root = Path(__file__).resolve().parents[1]
    report = tmp_path_factory.mktemp("map-parameter-probe") / "report.json"
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "tests.parameter_probe",
            "--minimal-map",
            "--group",
            "map-dao-view",
            "--group",
            "map-nearby-display",
            "--report",
            str(report),
        ],
        cwd=root,
        text=True,
        capture_output=True,
        timeout=180,
    )
    payload = json.loads(report.read_text(encoding="utf-8")) if report.exists() else {}
    results = payload.get("results", [])
    failures = [row for row in results if row["status"] != "pass"]
    assert result.returncode == 0 and not failures, (
        result.stdout + result.stderr
        + json.dumps(failures, ensure_ascii=False, indent=2)
    )
    assert len(results) >= 6, result.stdout
    return payload


@pytest.fixture(autouse=True)
def isolated_xiuxian_data_dir(tmp_path_factory, monkeypatch):
    # Keep global paths pinned to the process-isolated static data copy so
    # repositories that bound self.database at import time and migrations read
    # the same database file (never an already-deleted per-test tmp dir).
    data_dir = tmp_path_factory.mktemp("xiuxian-data")
    monkeypatch.setenv("XIUXIAN_DATA_DIR", str(_tests_pkg._data_dir))
    monkeypatch.setenv("XIUXIAN_AUTO_DOWNLOAD_RESOURCES", "false")
    monkeypatch.setenv("XIUXIAN_AUTO_INSTALL_DEPENDENCIES", "false")

    from nonebot_plugin_xiuxian_2.paths import configure_paths

    configure_paths(str(_tests_pkg._data_dir))

    _delivery = sys.modules.get("nonebot_plugin_xiuxian_2.infrastructure.messaging.delivery")
    if _delivery is not None and _delivery._delivery_transport_factory is None:
        try:
            from nonebot_plugin_xiuxian_2.adapters.nonebot.delivery_transport import (
                configure_default_delivery_transport,
            )
            configure_default_delivery_transport()
        except Exception:
            pass

    _events = sys.modules.get("nonebot_plugin_xiuxian_2.adapters.nonebot.events")
    if _events is not None:
        monkeypatch.setattr(_events, "response_group", False)
        monkeypatch.setattr(_events, "shield_group", [])
        monkeypatch.setattr(_events, "shield_private", False)
        monkeypatch.setattr(_events, "QQ_EVENT_DEDUP_ENABLED", False)
        _events._user_command_rate_hits.clear()
        _events._global_command_rate_hits.clear()
    try:
        import nonebot
        monkeypatch.setattr(nonebot.get_driver().config, "command_start", {""})
    except Exception:
        pass
    try:
        yield
    finally:
        configure_paths(str(_tests_pkg._data_dir))
