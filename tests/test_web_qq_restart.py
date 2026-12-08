import importlib.util
from pathlib import Path
from unittest.mock import Mock

import pytest

_MODULE_PATH = (
    (Path(__file__).parents[1]) / 'nonebot_plugin_xiuxian_2/adapters/web/qq_restart.py'
)
_spec = importlib.util.spec_from_file_location("xiuxian_web_qq_restart", _MODULE_PATH)
assert _spec and _spec.loader
_module = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_module)
detect_restart = _module.detect_restart


def _ignore_docker(monkeypatch):
    original = Path.exists
    monkeypatch.setattr(
        Path,
        "exists",
        lambda self: False if str(self) == "/.dockerenv" else original(self),
    )


def test_detect_restart_uses_verified_manage_script(tmp_path: Path, monkeypatch):
    _ignore_docker(monkeypatch)
    command = tmp_path / "manage.sh"
    command.write_text("#!/bin/bash\ncase x in\nrestart) stop; start ;;\nesac\n")
    command.chmod(0o755)

    result = detect_restart(tmp_path)

    assert result["automatic"] is True
    assert result["mode"] == "manager"
    assert result["command"] == str(command)


def test_detect_restart_rejects_script_without_restart(tmp_path: Path, monkeypatch):
    _ignore_docker(monkeypatch)
    command = tmp_path / "manage.sh"
    command.write_text("case x in\nstart) true ;;\nesac\n")
    command.chmod(0o755)

    result = detect_restart(tmp_path)

    assert result["automatic"] is False
    assert result["mode"] == "manual"


def test_detect_restart_never_auto_restarts_docker(tmp_path: Path, monkeypatch):
    original = Path.exists
    monkeypatch.setattr(
        Path,
        "exists",
        lambda self: True if str(self) == "/.dockerenv" else original(self),
    )

    result = detect_restart(tmp_path)

    assert result["automatic"] is False
    assert result["mode"] == "docker"


def test_detect_restart_never_auto_restarts_windows(tmp_path: Path, monkeypatch):
    monkeypatch.setattr(_module.sys, "platform", "win32")

    result = detect_restart(tmp_path)

    assert result["automatic"] is False
    assert result["mode"] == "windows"


LEGACY_MANAGER = '''PROJECT_DIR="/fixture"
VENV_DIR="/fixture/venv"
run_installer() { true; }
case "$ACTION" in
restart) stop; start ;;
esac
'''


@pytest.mark.parametrize("header,legacy", [("#!/bin/bash\n", False), ("", True)])
def test_schedule_uses_safe_argv_for_new_and_legacy_managers(tmp_path, monkeypatch, header, legacy):
    _ignore_docker(monkeypatch)
    command = tmp_path / "manager with spaces.sh"
    command.write_text(header + LEGACY_MANAGER)
    command.chmod(0o755)
    spawn = Mock()
    targets = []
    monkeypatch.setattr(_module.subprocess, "Popen", spawn)
    monkeypatch.setattr(_module.time, "sleep", lambda delay: None)
    monkeypatch.setattr(_module.threading, "Thread", lambda **kwargs: Mock(start=lambda: targets.append(kwargs["target"])))
    capability = {"automatic": True, "command": str(command)}
    assert _module.schedule_restart(capability)
    spawn.assert_not_called()
    targets.pop()()
    expected = [_module.shutil.which("bash"), str(command), "restart"] if legacy else [str(command), "restart"]
    assert spawn.call_args.args == (expected,)
    assert spawn.call_args.kwargs["start_new_session"] is True
    assert "shell" not in spawn.call_args.kwargs


@pytest.mark.parametrize("source,expected", [
    ("case x in\nrestart) true ;;\nesac", "无 shebang"),
    ("#!/missing/bash\nrestart)", "解释器不可执行"),
    ("#!/usr/bin/env definitely-missing-shell\nrestart)", "env 解释器无法确认"),
    (LEGACY_MANAGER, "需要 Bash"),
])
def test_detect_and_schedule_reject_unsafe_managers(tmp_path, monkeypatch, source, expected):
    _ignore_docker(monkeypatch)
    monkeypatch.setattr(_module.shutil, "which", lambda name: None)
    command = tmp_path / "manage.sh"
    command.write_text(source)
    command.chmod(0o755)
    result = detect_restart(tmp_path)
    assert result["automatic"] is False
    assert expected in result["message"]
    spawn = Mock()
    monkeypatch.setattr(_module.subprocess, "Popen", spawn)
    capability = {"automatic": True, "command": str(command)}
    assert _module.schedule_restart(capability) is False
    assert expected in capability["message"]
    spawn.assert_not_called()


@pytest.mark.parametrize("failure", ["unreadable", "not_executable", "removed", "popen", "thread"])
def test_restart_failures_are_observable_without_spawning(tmp_path, monkeypatch, caplog, failure):
    _ignore_docker(monkeypatch)
    command = tmp_path / "manage.sh"
    command.write_text("#!/bin/bash\nrestart)\n")
    command.chmod(0o755)
    capability = detect_restart(tmp_path)
    targets = []
    spawn = Mock(side_effect=OSError("fixture exec failed"))
    monkeypatch.setattr(_module.subprocess, "Popen", spawn)
    monkeypatch.setattr(_module.time, "sleep", lambda delay: None)
    thread = Mock(side_effect=RuntimeError("fixture thread failed")) if failure == "thread" else (
        lambda **kwargs: Mock(start=lambda: targets.append(kwargs["target"]))
    )
    monkeypatch.setattr(_module.threading, "Thread", thread)
    if failure == "unreadable":
        monkeypatch.setattr(Path, "read_text", Mock(side_effect=PermissionError("fixture unreadable")))
    elif failure == "not_executable":
        command.chmod(0o644)
    if failure in {"unreadable", "not_executable", "thread"}:
        assert _module.schedule_restart(capability) is False
        spawn.assert_not_called()
    else:
        assert _module.schedule_restart(capability) is True
        if failure == "removed":
            command.unlink()
        targets.pop()()
        assert spawn.call_count == (1 if failure == "popen" else 0)
    assert capability["automatic"] is False
    assert capability["reason"] in {"invalid_restart_manager", "restart_launch_failed"}
    if failure in {"removed", "popen", "thread"}:
        assert "Web restart launch failed" in caplog.text
        assert capability["message"].split("：")[-1] in caplog.text
