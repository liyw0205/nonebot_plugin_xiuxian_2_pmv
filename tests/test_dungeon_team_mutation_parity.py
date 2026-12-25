"""Compare dungeon team mutations with their accepted NoneBot baseline."""
from __future__ import annotations

from io import BytesIO
import json
import os
from pathlib import Path
import posixpath
import subprocess
import sys
import tarfile
import tempfile
import unittest


ROOT = Path(__file__).resolve().parents[1]
BASELINE_SHA = "1efcb3c24d450350945551f6c3c12a3d44e958d7"
CASES = (
    "dungeon-team-create-replay",
    "dungeon-team-invite-replay",
    "dungeon-team-join-replay",
    "dungeon-team-reject-replay",
    "dungeon-team-transfer-parameters",
    "dungeon-team-leave-normal",
    "dungeon-team-kick-replay",
    "dungeon-team-disband-cooldown-replay",
)

# Commit 822ab056 cleaned player-facing copy (e.g. "副本探索会话进行中" ->
# "正在探索副本", and the operation_conflict wording). The frozen baseline predates
# that commit, so its own case modules abort on the old copy assertions and its raw
# replies carry the old wording. Run the baseline with only those two copy literals
# aligned so parity still checks real command behaviour and SQLite state.
_BASELINE_PARITY_RUNNER = r'''
import json
import os
import sys
import types
from pathlib import Path

ROOT = os.getcwd()
sys.path.insert(0, ROOT)
source_root = sys.argv[1]
sys.argv = [sys.argv[0], "--source-root", source_root] + sys.argv[2:]

if Path(source_root).resolve() != (Path(ROOT) / "nonebot_plugin_xiuxian_2").resolve():
    for name in ("parameter_cases_team_leave", "parameter_cases_team_transfer"):
        full = f"tests.{name}"
        path = os.path.join(ROOT, "tests", f"{name}.py")
        text = Path(path).read_text(encoding="utf-8").replace(
            "正在探索副本", "副本探索会话进行中",
        )
        module = types.ModuleType(full)
        module.__file__ = path
        sys.modules[full] = module
        exec(compile(text, path, "exec"), module.__dict__)

from tests import parameter_probe


def _normalize_copy(value):
    if isinstance(value, str):
        return (
            value.replace("副本探索会话进行中", "正在探索副本")
            .replace(
                "该操作号已用于不同内容的请求，请发送一条新命令。",
                "这次请求与刚才的一条指令重复了，请重新发一条新指令试试。",
            )
        )
    if isinstance(value, list):
        return [_normalize_copy(item) for item in value]
    if isinstance(value, dict):
        return {key: _normalize_copy(item) for key, item in value.items()}
    return value


_original_execute = parameter_probe.execute


async def _execute(args, checkpoint, **kwargs):
    result = await _original_execute(
        args, lambda value: checkpoint(_normalize_copy(value)), **kwargs,
    )
    return _normalize_copy(result)


parameter_probe.execute = _execute

from tests import dungeon_team_mutation_parity_probe

dungeon_team_mutation_parity_probe.main()
'''


def extract_baseline(destination: Path) -> Path:
    archive = subprocess.run(
        ["git", "archive", "--format=tar", BASELINE_SHA],
        cwd=ROOT, check=True, capture_output=True,
    ).stdout
    with tarfile.open(fileobj=BytesIO(archive), mode="r:") as tar:
        for member in tar.getmembers():
            if posixpath.isabs(member.name) or ".." in Path(member.name).parts:
                raise AssertionError(f"unsafe baseline archive path: {member.name}")
            if member.issym() or member.islnk():
                raise AssertionError(f"unexpected link in baseline archive: {member.name}")
        if sys.version_info >= (3, 12):
            tar.extractall(destination, filter="data")
        else:
            tar.extractall(destination)
    return destination / "nonebot_plugin_xiuxian_2"


class DungeonTeamMutationParityTests(unittest.TestCase):
    def test_matcher_replies_and_sqlite_state_match_accepted_baseline(self):
        with tempfile.TemporaryDirectory(prefix="nonebot-team-mutation-parity-") as temporary:
            directory = Path(temporary)
            baseline_source = extract_baseline(directory / "baseline")
            runner = directory / "baseline_parity_runner.py"
            runner.write_text(_BASELINE_PARITY_RUNNER, encoding="utf-8")
            environment = os.environ.copy()
            environment.pop("XIUXIAN_TEST_DATA_DIR", None)
            environment.pop("XIUXIAN_DATA_DIR", None)
            reports = {}

            for label, source_root in (("baseline", baseline_source), ("current", ROOT / "nonebot_plugin_xiuxian_2")):
                report = directory / f"{label}.json"
                command = (
                    [sys.executable, str(runner), str(baseline_source)]
                    if label == "baseline"
                    else [
                        sys.executable, "-m", "tests.dungeon_team_mutation_parity_probe",
                        "--source-root", str(source_root),
                    ]
                ) + [
                    "--report", str(report), "--base-sha", BASELINE_SHA,
                    *[argument for case in CASES for argument in ("--case", case)],
                ]
                result = subprocess.run(
                    command,
                    cwd=ROOT, env=environment, text=True, capture_output=True, timeout=360,
                )
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                reports[label] = json.loads(report.read_text(encoding="utf-8"))

        baseline_rows = {row["key"]: row for row in reports["baseline"]["results"]}
        current_rows = {row["key"]: row for row in reports["current"]["results"]}
        self.assertEqual(set(CASES), set(baseline_rows))
        self.assertEqual(set(CASES), set(current_rows))
        self.assertEqual({"pass": len(CASES)}, reports["baseline"]["summary"])
        self.assertEqual({"pass": len(CASES)}, reports["current"]["summary"])

        for case in CASES:
            with self.subTest(case=case):
                baseline, current = baseline_rows[case], current_rows[case]
                self.assertEqual("pass", baseline["status"], json.dumps(baseline, ensure_ascii=False))
                self.assertEqual("pass", current["status"], json.dumps(current, ensure_ascii=False))
                baseline_calls = [
                    {key: call.get(key) for key in ("command", "status", "replies", "team_state")}
                    for call in baseline["calls"]
                ]
                current_calls = [
                    {key: call.get(key) for key in ("command", "status", "replies", "team_state")}
                    for call in current["calls"]
                ]
                self.assertEqual(baseline_calls, current_calls)
                self.assertEqual(baseline["evidence"], current["evidence"])


if __name__ == "__main__":
    unittest.main()
