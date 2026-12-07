"""Server runner ownership, process cleanup, cache and release contracts."""
from __future__ import annotations

import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch
import zipfile

import yaml

from scripts import run_server_ci as ci
from scripts.run_server_ci import main as run_server_ci_main


ROOT = Path(__file__).resolve().parents[1]


def resource_zip(path, extra=None):
    with zipfile.ZipFile(path, "w") as archive:
        archive.writestr(ci.FONT, b"font-fixture" * 200)
        archive.writestr("image/example.png", b"fixture")
        for name, content in (extra or {}).items():
            archive.writestr(name, content)


class ServerCITests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory(prefix="server-ci-contract-")
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name) / "ci"
        self.runner = ci.ServerCI(self.root)

    def test_validation_cgroup_requires_bounded_transient_service(self):
        root = Path(self.temporary.name) / "cgroup"
        group = root / "system.slice/xiuxian-validation-unit.service"
        group.mkdir(parents=True)
        for name, value in {
            "cpu.max": "100000 100000",
            "memory.high": str(768 * 1024**2),
            "memory.max": str(1024**3),
            "memory.swap.max": "0",
            "pids.max": "128",
            "memory.current": "0",
            "memory.stat": "file 0\nanon 0\n",
            "memory.events": "oom 0\n",
            "memory.reclaim": "",
            "memory.swap.current": "0",
        }.items():
            (group / name).write_text(value)
        environment = {
            "XIUXIAN_VALIDATION_SUPERVISED": "1",
            "XIUXIAN_VALIDATION_CGROUP": str(group),
        }
        self.assertEqual(
            ci.validate_validation_cgroup(
                environment, "0::/system.slice/xiuxian-validation-unit.service\n", root
            ),
            group,
        )
        with self.assertRaisesRegex(RuntimeError, "transient validation service"):
            ci.validate_validation_cgroup(
                environment, "0::/system.slice/xiuxian-migration.service\n", root
            )
        (group / "memory.swap.max").write_text("134217728")
        with self.assertRaisesRegex(RuntimeError, "approved limits"):
            ci.validate_validation_cgroup(
                environment, "0::/system.slice/xiuxian-validation-unit.service\n", root
            )

    def test_success_and_failed_check_clean_only_owned_work_and_keep_cache_logs(self):
        for exitcode in (0, 7):
            with self.subTest(exitcode=exitcode):
                runner = ci.ServerCI(self.root)

                def execute(*args):
                    runner.create_workspace()
                    (runner.work / "fixture.db").write_bytes(b"temporary")
                    resource_zip(runner.cache)
                    runner.run("example", [sys.executable, "-c", f"print('check'); raise SystemExit({exitcode})"])

                with patch.object(runner, "execute", side_effect=execute), patch.object(ci, "resource_snapshot", return_value={}):
                    self.assertEqual(runner.lifecycle(ROOT, "HEAD", "quick", []), int(exitcode != 0))
                self.assertFalse(runner.work.exists())
                self.assertFalse(runner.ticket.exists())
                self.assertTrue(runner.cache.is_file())
                result = json.loads((runner.logs / "result.json").read_text())
                self.assertEqual(result["status"], "success" if exitcode == 0 else "failure")
                self.assertTrue(result["workspace_cleaned"])
                self.assertIn("check", (runner.logs / "example.log").read_text())

    def test_unowned_replaced_inode_and_symlink_workspaces_are_never_removed(self):
        self.runner.initialize()
        self.runner.work.mkdir()
        with self.assertRaisesRegex(RuntimeError, "unowned"):
            self.runner.cleanup()
        self.runner.work.rmdir()
        self.runner.create_workspace()
        parked = self.root / "keep"
        self.runner.work.rename(parked)
        self.runner.work.mkdir()
        with self.assertRaisesRegex(RuntimeError, "inode"):
            self.runner.cleanup()
        self.runner.work.rmdir()
        self.runner.work.symlink_to(parked, target_is_directory=True)
        with self.assertRaisesRegex(RuntimeError, "symlink"):
            self.runner.cleanup()
        self.assertTrue(parked.is_dir())

    def test_stale_owned_workspace_is_removed_before_next_attempt(self):
        self.runner.initialize()
        self.runner.create_workspace()
        (self.runner.work / "old.db").touch()
        following = ci.ServerCI(self.root)

        def execute(*args):
            self.assertFalse(following.work.exists())
            following.create_workspace()
            self.assertFalse((following.work / "old.db").exists())

        with patch.object(following, "execute", side_effect=execute):
            self.assertEqual(following.lifecycle(ROOT, "HEAD", "quick", []), 0)
        self.assertFalse(following.work.exists())

    def test_exclusive_lock_and_symlink_cache_fail_closed(self):
        self.runner.initialize()
        path = self.root / "lock"
        with ci.lock(path):
            with self.assertRaises(TimeoutError):
                with ci.lock(path, seconds=0):
                    self.fail("second owner acquired the lock")
        keep = self.root / "keep.zip"
        resource_zip(keep)
        self.runner.cache.symlink_to(keep)
        with patch.object(ci, "resource_snapshot", return_value={}):
            with self.assertRaisesRegex(RuntimeError, "symlink"):
                self.runner.ensure_cache("https://github.com/example/data.zip")
        self.assertTrue(keep.is_file())

    def test_download_cache_is_validated_reused_and_extracted_without_runtime_data(self):
        self.runner.initialize()
        self.runner.create_workspace()
        url = ci.resource_url((ROOT / ci.RESOURCE_MODULE).read_text())

        def download(name, command, **kwargs):
            self.assertEqual(command[-1], url)
            resource_zip(self.runner.work / "data.zip.part", {"default.json": b"archive", "player.db": b"private"})

        with patch.object(self.runner, "run", side_effect=download) as run, patch.object(ci, "resource_snapshot", return_value={}):
            downloaded = self.runner.ensure_cache(url)
            self.assertFalse(downloaded["cached"])
            cached = self.runner.ensure_cache(url)
            self.assertTrue(cached["cached"])
            self.assertEqual(cached["sha256"], downloaded["sha256"])
            self.assertEqual(cached["transport_url"], url)
            run.assert_called_once()
        data = self.runner.work / "data/xiuxian"
        data.mkdir(parents=True)
        (data / "default.json").write_bytes(b"repository")
        with patch.object(ci, "resource_snapshot", return_value={}):
            resources = self.runner.extract_resources()
        self.assertEqual((data / "default.json").read_bytes(), b"repository")
        self.assertEqual((resources / "default.json").read_bytes(), b"repository")
        self.assertTrue((resources / ci.FONT).exists())
        self.assertFalse((resources / "player.db").exists())
        self.assertFalse((data / ci.FONT).exists())
        from tests.bootstrap import copy_static_data
        for attempt in range(2):
            fixture = copy_static_data(data, self.runner.work / f"fixture-{attempt}")
            self.assertFalse((fixture / ci.FONT).exists())
            self.assertEqual((fixture / "default.json").read_bytes(), b"repository")
            (fixture / "default.json").write_bytes(b"changed fixture")
        self.assertEqual((resources / "default.json").read_bytes(), b"repository")
        self.runner.cache.write_bytes(b"broken")
        with patch.object(ci, "resource_snapshot", return_value={}):
            with self.assertRaises(zipfile.BadZipFile):
                self.runner.ensure_cache(url)

    def test_archive_traversal_and_symlinks_are_rejected(self):
        self.root.mkdir()
        resource_zip(self.runner.cache, {"../outside": b"bad"})
        with self.assertRaisesRegex(ValueError, "unsafe"):
            ci.validate_archive(self.runner.cache)
        with zipfile.ZipFile(self.runner.cache, "w") as archive:
            entry = zipfile.ZipInfo("link")
            entry.external_attr = 0o120777 << 16
            archive.writestr(entry, "outside")
        with self.assertRaisesRegex(ValueError, "unsafe"):
            ci.validate_archive(self.runner.cache)

    def test_direct_download_failure_uses_only_repository_proxy_once(self):
        self.runner.initialize()
        self.runner.create_workspace()
        source = (ROOT / ci.RESOURCE_MODULE).read_text()
        url, proxy = ci.resource_url(source), ci.resource_proxy(source)

        def download(name, command, **kwargs):
            if name == "download":
                raise subprocess.CalledProcessError(28, command)
            self.assertEqual(name, "download-proxy")
            self.assertEqual(command[-1], proxy + url)
            resource_zip(self.runner.work / "data.zip.part")

        with patch.object(self.runner, "run", side_effect=download) as run, patch.object(
                ci, "resource_snapshot", return_value={}):
            evidence = self.runner.ensure_cache(url, proxy)
            cached = self.runner.ensure_cache(url, proxy)
        self.assertEqual(run.call_count, 2)
        self.assertEqual(evidence["url"], url)
        self.assertEqual(evidence["transport_url"], proxy + url)
        self.assertTrue(cached["cached"])
        self.assertEqual(cached["transport_url"], proxy + url)
        self.assertFalse((self.runner.work / "data.zip.part").exists())

    def test_resource_threshold_prevents_launch_and_keeps_failure_cleanup(self):
        def execute(*args):
            self.runner.create_workspace()
            self.runner.run("never", [sys.executable, "-c", "raise AssertionError('must not run')"])

        with patch.object(self.runner, "execute", side_effect=execute), patch.object(
                ci, "resource_snapshot", side_effect=RuntimeError("resource threshold")):
            self.assertEqual(self.runner.lifecycle(ROOT, "HEAD", "quick", []), 1)
        self.assertFalse(self.runner.work.exists())
        self.assertFalse((self.runner.logs / "never.log").exists())
        self.assertIn("resource threshold", (self.runner.logs / "error.log").read_text())

    def test_term_and_hard_interruption_recovery_stop_children_and_preserve_cache(self):
        for signum in (signal.SIGTERM, signal.SIGKILL):
            with self.subTest(signal=signum):
                root = self.root / str(signum)
                program = '''
from pathlib import Path
import signal, sys
from unittest.mock import patch
from scripts.run_server_ci import ServerCI, Interrupted
runner = ServerCI(Path(sys.argv[1]))
def interrupt(signum, frame):
    raise Interrupted(signum)
signal.signal(signal.SIGTERM, interrupt)
def execute(*args):
    runner.create_workspace()
    runner.cache.write_bytes(b'keep-cache')
    runner.run('wait', ['flock', str(runner.root / 'child.lock'),
        'timeout', '--foreground', '--kill-after=1', '60', sys.executable, '-c',
        "from pathlib import Path; import os, signal, time; signal.signal(signal.SIGTERM, signal.SIG_IGN); Path('ready').write_text(str(os.getpid())); time.sleep(60)"], cwd=runner.work)
runner.execute = execute
with patch('scripts.run_server_ci.resource_snapshot', return_value={}):
    raise SystemExit(runner.lifecycle(Path.cwd(), 'HEAD', 'quick', []))
'''
                process = subprocess.Popen([sys.executable, "-c", program, str(root)], cwd=ROOT,
                                           stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
                try:
                    deadline = time.monotonic() + 10
                    while not (root / "xiuxian/ready").exists():
                        if process.poll() is not None or time.monotonic() > deadline:
                            self.fail("interruption probe did not become ready: " + str(process.communicate(timeout=2)))
                        time.sleep(0.02)
                    child = json.loads((root / ".xiuxian-ci-owner.json").read_text())["child"]
                    leaf_pid = int((root / "xiuxian/ready").read_text())
                    process.send_signal(signum)
                    process.communicate(timeout=10)
                    recovery = ci.ServerCI(root)
                    recovery.cleanup()
                    self.assertFalse(recovery.work.exists())
                    self.assertFalse(recovery.ticket.exists())
                    self.assertEqual(recovery.cache.read_bytes(), b"keep-cache")
                    self.assertFalse(ci.group_members(child["pid"]))
                    leaf = ci.process_identity(leaf_pid)
                    if leaf is not None:
                        self.assertEqual(Path(f"/proc/{leaf_pid}/stat").read_text().rsplit(")", 1)[1].split()[0], "Z")
                    identity = ci.process_identity(child["pid"])
                    if identity is not None:
                        state = Path(f"/proc/{child['pid']}/stat").read_text().rsplit(")", 1)[1].split()[0]
                        self.assertEqual(state, "Z")
                    if signum == signal.SIGTERM:
                        result, = (root / "results").glob("*/result.json")
                        self.assertEqual(json.loads(result.read_text())["status"], "interrupted")
                finally:
                    if process.poll() is None:
                        process.kill()
                        process.communicate(timeout=5)
                    if (root / ".xiuxian-ci-owner.json").exists():
                        ci.ServerCI(root).cleanup()

    def test_full_plan_partitions_pytest_once_without_unittest_replay(self):
        with patch.object(self.runner, "work", ROOT):
            full = self.runner.checks("full", [])
        self.assertEqual([name for name, _ in full[:3]], ["resource-smoke", "compile", "collect-pytest"])
        self.assertEqual([name for name, _ in full[-2:]], ["architecture-inventory", "whitespace"])
        batches = [command[4:] for name, command in full if name.startswith("pytest-")]
        self.assertTrue(all(command[2] == str(self.runner.logs / (name + ".json"))
                            for name, command in full if name.startswith("pytest-")))
        modules = [module for batch in batches for module in batch]
        expected = {str(path.relative_to(ROOT)) for path in (ROOT / "tests").rglob("test_*.py")}
        self.assertEqual(set(modules), expected)
        self.assertEqual(len(modules), len(expected))
        self.assertTrue(all(0 < len(batch) <= ci.PYTEST_BATCH_MODULES for batch in batches))
        self.assertEqual(sum(name == "collect-pytest" for name, _ in full), 1)
        self.assertFalse(any("unittest" in name or "unittest" in command
                             for name, command in full))
        selectors = ["tests/test_paths.py", "tests/test_installer_scripts.py::first", "tests/test_installer_scripts.py::second"]
        affected = self.runner.checks("affected", selectors)
        self.assertEqual([command[4:] for name, command in affected if name.startswith("pytest-")],
                         [selectors[:1], selectors[1:]])
        light = self.runner.checks("light", [])
        self.assertEqual([command[4:] for name, command in light if name.startswith("pytest")],
                         [["tests/test_server_ci.py"]])
        collect = self.runner.checks("collect", [])
        self.assertEqual([name for name, _ in collect], ["collect-pytest"])
        self.assertEqual(collect[0][1][1:3], ["scripts/collect_test_inventory.py",
                                              str(self.runner.logs / "pytest-collection.json")])
        self.assertTrue(all(command[0] in (ci.PYTHON, "git") for _, command in full))

    def test_affected_mode_requires_explicit_selectors(self):
        with patch.object(sys, "argv", ["run_server_ci.py", "--mode", "affected"]):
            with self.assertRaises(SystemExit) as caught:
                run_server_ci_main()
        self.assertEqual(caught.exception.code, 2)


class ReleaseOnlyWorkflowTests(unittest.TestCase):
    def test_tag_manual_only_keep_archive_release_and_no_ci_dependencies(self):
        # BaseLoader keeps the GitHub key 'on' as a string under YAML 1.1 parsers.
        workflow = yaml.load((ROOT / ".github/workflows/main.yml").read_text(), Loader=yaml.BaseLoader)
        self.assertEqual(set(workflow["on"]), {"push", "workflow_dispatch"})
        self.assertEqual(workflow["on"]["push"], {"tags": ["v*.*.*"]})
        self.assertEqual(set(workflow["jobs"]), {"build-and-release"})
        release = workflow["jobs"]["build-and-release"]
        self.assertNotIn("needs", release)
        self.assertEqual(release["permissions"]["contents"], "write")
        commands = "\n".join(step.get("run", "") for step in release["steps"])
        self.assertIn('git archive --format=tar.gz --output=project.tar.gz "$GITHUB_SHA"', commands)
        self.assertIn("tar -tzf project.tar.gz", commands)
        self.assertIn('gh release create "$TAG_NAME" project.tar.gz', commands)
        self.assertIn("workflow_dispatch 必须提供 tag_name", commands)


if __name__ == "__main__":
    unittest.main()
