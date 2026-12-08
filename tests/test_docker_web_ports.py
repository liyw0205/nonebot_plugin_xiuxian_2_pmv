"""Exercise installer branches with a shell Docker double, never a daemon."""

import os
import json
from pathlib import Path
import subprocess
import sys

import pytest

ROOT = Path(__file__).resolve().parents[1]
SOURCE = (ROOT / "scripts/install_docker.sh").read_text().rsplit('\nmain "$@"', 1)[0]


def run_start(tmp_path, config="", *, state="new", action="start_container", overrides=None):
    directory = tmp_path / "project with spaces"
    (directory / "plugin/nonebot_plugin_xiuxian_2").mkdir(parents=True)
    (directory / "config").mkdir()
    (directory / "config/runtime.env").write_text(config)
    trace = tmp_path / "docker-args"
    # Resolve inline Python through the same interpreter as the test runner.
    bindings = r'''
python3() { "$TEST_PYTHON" "$@"; }
container_running() { [[ "$TEST_STATE" == running ]]; }
container_exists() { [[ "$TEST_STATE" != new ]]; }
docker() {
  printf '%s\n' '--CALL--' "$@" >> "$TEST_TRACE"
  case "$1" in run|start) return 0 ;; *) return 97 ;; esac
}
"$TEST_ACTION" "$TEST_DIRECTORY"
'''
    env = {key: value for key, value in os.environ.items() if not key.startswith("XIUXIAN_DOCKER_")}
    env.update(HOME=str(tmp_path), TEST_PYTHON=sys.executable, TEST_STATE=state, TEST_TRACE=str(trace),
               TEST_DIRECTORY=str(directory), TEST_ACTION=action)
    env.update(overrides or {})
    result = subprocess.run(["bash", "-c", SOURCE + bindings], env=env,
                            text=True, capture_output=True, timeout=10)
    calls = trace.read_text().splitlines() if trace.exists() else []
    return result, calls


@pytest.mark.parametrize("config,overrides,mapping", [
    ("", {}, "127.0.0.1:5888:5888"),
    ("XIUXIAN_WEB_PORT=6001\n", {}, "127.0.0.1:6001:6001"),
    ("XIUXIAN_WEB_PORT=6001\n", {"XIUXIAN_DOCKER_WEB_PORT": "7001", "XIUXIAN_DOCKER_WEB_BIND": "0.0.0.0",
                                  "XIUXIAN_DOCKER_PORT": "8081", "XIUXIAN_DOCKER_NAME": "second"}, "0.0.0.0:7001:6001"),
    ("", {"XIUXIAN_DOCKER_WEB_BIND": "::1"}, "[::1]:5888:5888"),
    ("XIUXIAN_WEB_STATUS=false\n", {}, None),
])
def test_new_container_maps_actual_web_port(tmp_path, config, overrides, mapping):
    result, calls = run_start(tmp_path, config, overrides=overrides)
    assert result.returncode == 0, result.stderr
    assert calls.count("--CALL--") == 1
    assert calls[1] == "run"
    assert calls.count("-p") == (2 if mapping else 1)
    if mapping:
        assert mapping in calls
        assert mapping in result.stderr
    assert f"{overrides.get('XIUXIAN_DOCKER_PORT', '8080')}:8080" in calls
    assert overrides.get("XIUXIAN_DOCKER_NAME", "xiuxian2") in calls
    assert str(tmp_path / "project with spaces/config/runtime.env") in calls


@pytest.mark.parametrize("config,overrides,reason", [
    ("XIUXIAN_WEB_PORT=0\n", {}, "XIUXIAN_WEB_PORT"),
    ("XIUXIAN_WEB_PORT=65536\n", {}, "XIUXIAN_WEB_PORT"),
    ("XIUXIAN_WEB_PORT=0088\n", {}, "XIUXIAN_WEB_PORT"),
    ("XIUXIAN_WEB_PORT=8080\n", {}, "冲突"),
    ("", {"XIUXIAN_DOCKER_WEB_PORT": "8080"}, "冲突"),
    ("", {"XIUXIAN_DOCKER_WEB_PORT": "abc"}, "XIUXIAN_DOCKER_WEB_PORT"),
    ("", {"XIUXIAN_DOCKER_WEB_BIND": "127.0.0.999"}, "Web 端口配置错误"),
    ("XIUXIAN_WEB_STATUS=perhaps\n", {}, "XIUXIAN_WEB_STATUS"),
    ("XIUXIAN_WEB_PORT=6000\nXIUXIAN_WEB_PORT=6001\n", {}, "唯一"),
    ('XIUXIAN_WEB_PORT="6000"\n', {}, "XIUXIAN_WEB_PORT"),
])
def test_invalid_mapping_refuses_before_docker_run(tmp_path, config, overrides, reason):
    result, calls = run_start(tmp_path, config, overrides=overrides)
    assert result.returncode != 0
    assert reason in result.stderr
    assert calls == []


@pytest.mark.parametrize("state", ["running", "stopped"])
def test_existing_container_is_never_recreated_for_web_configuration(tmp_path, state):
    result, calls = run_start(tmp_path, "XIUXIAN_WEB_PORT=6001\n", state=state)
    assert result.returncode == 0, result.stderr
    assert "不会自动重建" in result.stderr
    assert calls == ([] if state == "running" else ["--CALL--", "start", "xiuxian2"])


@pytest.mark.parametrize("state", ["running", "stopped"])
def test_recreate_entry_refuses_existing_container(tmp_path, state):
    result, calls = run_start(tmp_path, state=state, action="recreate_container")
    assert result.returncode != 0
    assert "不会删除或重建" in result.stderr
    assert calls == []


@pytest.mark.parametrize("legacy", [False, True])
def test_base_updates_stop_before_replacing_existing_container(tmp_path, legacy):
    manifest = tmp_path / "manifest.json"
    manifest.write_text(json.dumps({"base": {"md5": "new"}, "plugin": {"md5": "new"}}))
    bindings = r'''
python3() { "$TEST_PYTHON" "$@"; }
container_exists() { return 0; }
fetch_manifest() { [[ "$TEST_LEGACY" == 0 ]] || return 1; printf '%s\n' "$TEST_MANIFEST"; }
read_state() { printf '%s\n' old; }
download_base_from_manifest() { echo UNEXPECTED_DOWNLOAD >&2; return 97; }
legacy_download_merge() { echo UNEXPECTED_DOWNLOAD >&2; return 97; }
docker() { echo UNEXPECTED_DOCKER >&2; return 97; }
apply_from_manifest "$TEST_DIRECTORY" full
'''
    result = subprocess.run(["bash", "-c", SOURCE + bindings], text=True, capture_output=True, timeout=10,
                            env=os.environ | {"HOME": str(tmp_path), "TEST_PYTHON": sys.executable, "TEST_MANIFEST": str(manifest),
                                              "TEST_DIRECTORY": str(tmp_path), "TEST_LEGACY": str(int(legacy))})
    assert result.returncode != 0
    assert "人工维护已有容器" in result.stderr
    assert "UNEXPECTED" not in result.stderr
