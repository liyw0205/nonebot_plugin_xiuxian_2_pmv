"""Compare registered activity mutations with the accepted presentation baseline."""
from __future__ import annotations

import json
from io import BytesIO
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


def normalize_onebot_reply(value: str) -> str:
    return value.removeprefix("[CQ:at,qq=900001]\r").replace("\r", "\n")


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
    return destination


class ActivityMutationParityTests(unittest.TestCase):
    def test_registered_mutations_preserve_calls_and_delivery_from_baseline(self):
        with tempfile.TemporaryDirectory(prefix="nonebot-activity-mutation-test-") as temporary:
            baseline = extract_baseline(Path(temporary) / "baseline")
            reports = {}
            environment = os.environ.copy()
            environment.pop("XIUXIAN_TEST_DATA_DIR", None)
            environment.pop("XIUXIAN_DATA_DIR", None)
            for label, source_root in (("baseline", baseline), ("current", ROOT)):
                report = Path(temporary) / f"{label}.json"
                result = subprocess.run(
                    [
                        sys.executable, "-m", "tests.activity_mutation_probe",
                        "--source-root", str(source_root), "--report", str(report),
                    ],
                    cwd=ROOT, env=environment, text=True, capture_output=True, timeout=260,
                )
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                reports[label] = json.loads(report.read_text(encoding="utf-8"))

        baseline, current = reports["baseline"], reports["current"]
        self.assertEqual(baseline["commands"], 15)
        self.assertEqual(current["commands"], 15)
        self.assertEqual(baseline["contracts"], current["contracts"])
        self.assertEqual(baseline["aliases"], current["aliases"])
        self.assertEqual(baseline["write_cases"], current["write_cases"])
        self.assertEqual(baseline["boss_item"], current["boss_item"])
        self.assertEqual(baseline["unregistered"]["replies"], current["unregistered"]["replies"])
        self.assertIn("修仙界没有道友的信息", "\n".join(current["unregistered"]["replies"]))
        self.assertFalse(any(call["kind"] == "application.execute" for call in current["unregistered_calls"]))
        self.assertEqual(current["superuser_denied"]["status"], "blocked")
        self.assertEqual(current["superuser_denied_calls"], [])
        self.assertEqual(baseline["rejection"]["replies"], current["rejection"]["replies"])
        self.assertIn({
            "reason": "activity_instance_expired", "subject": "activity",
            "lines": ["活动期次已变更。"],
        }, current["service_rejections"])
        self.assertIn({
            "reason": "request_missing", "subject": "operation",
            "lines": ["未取得真实消息编号，本次操作未开始，请重新发送指令。"],
        }, current["service_rejections"])
        self.assertEqual(current["contexts"][0], {
            "action": "lottery", "message_id": "916000",
            "reference_id": "reference-916000", "event_id": "event-916000",
        })
        self.assertIn("真实消息编号", "\n".join(current["no_message_id"]))
        self.assertEqual(current["duplicate_receipt"]["replayed"], True)
        self.assertEqual(
            current["duplicate_receipt"]["legacy_reply"],
            normalize_onebot_reply(current["duplicate_receipt"]["replay_reply"][0]),
        )


if __name__ == "__main__":
    unittest.main()
