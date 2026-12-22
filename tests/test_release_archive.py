from __future__ import annotations

import hashlib
import os
import shlex
import subprocess
import sys
import tarfile
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch


ROOT = Path(__file__).resolve().parents[1]
ARCHIVE_REF = os.environ.get("XIUXIAN_ARCHIVE_REF", "HEAD")
EXCLUDED = {"test", "tests", "docs", "scripts", ".github", "doc"}
METADATA = {"AGENTS.md", "CONTRIBUTING.md", "pytest.ini", ".gitattributes", ".gitignore"}


class ReleaseArchiveTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        temporary = tempfile.TemporaryDirectory(prefix="release-archive-")
        cls.addClassCleanup(temporary.cleanup)
        cls.directory = Path(temporary.name)
        cls.archive = cls.directory / "project.tar.gz"
        subprocess.run(
            ["git", "archive", "--format=tar.gz", f"--output={cls.archive}", ARCHIVE_REF],
            cwd=ROOT, check=True, timeout=30,
        )
        with tarfile.open(cls.archive) as archive:
            cls.files = {
                member.name: archive.extractfile(member).read()
                for member in archive.getmembers() if member.isfile()
            }
            cls.members = {member.name.rstrip("/") for member in archive.getmembers()}
        cls.release_tag = cls.files["data/xiuxian/version.txt"].decode("utf-8").strip()
        entries = subprocess.check_output(
            ["git", "ls-tree", "-r", "-z", ARCHIVE_REF], cwd=ROOT,
        ).split(b"\0")
        cls.tree = {}
        for entry in filter(None, entries):
            metadata, name = entry.split(b"\t", 1)
            mode, kind, oid = metadata.split()
            if kind == b"blob":
                cls.tree[name.decode("utf-8")] = (mode, oid.decode("ascii"))

    def test_archive_omits_development_directories_and_metadata(self) -> None:
        self.assertTrue(self.members)
        for member in self.members:
            self.assertNotIn(member.split("/", 1)[0], EXCLUDED | METADATA, member)
        self.assertNotIn("scripts/export_command_path_inventory.py", self.files)
        self.assertNotIn("tests/test_sect_buff_large_material_receipts.py", self.files)

    def test_every_runtime_blob_matches_the_requested_git_tree(self) -> None:
        required = {
            name: oid for name, (_, oid) in self.tree.items()
            if name.startswith(("nonebot_plugin_xiuxian_2/", "data/", "docker/"))
            or name in {"requirements.txt", "requirements.lock", "LICENSE", "README.md"}
        }
        self.assertGreater(len(required), 1000)
        for name, expected in required.items():
            with self.subTest(path=name):
                self.assertIn(name, self.files)
                data = self.files[name]
                actual = hashlib.sha1(b"blob " + str(len(data)).encode() + b"\0" + data).hexdigest()
                self.assertEqual(expected, actual)
        self.assertRegex(self.release_tag, r"^v[0-9]+\.[0-9]+\.[0-9]+$")
        self.assertTrue(any("resources/messages/" in name and name.endswith(".md") for name in required))
        self.assertTrue(any("/vendor/" in name and name.endswith("LICENSE") for name in required))

    def test_tests_scripts_and_public_docs_are_still_in_git(self) -> None:
        for path in (
            "tests/test_sect_buff_large_material_receipts.py",
            "tests/fixtures/refactor_inventory.json",
            "docs/installation.md", "docs/configuration.md", f"docs/releases/{self.release_tag}.md",
            "scripts/install.sh", "scripts/install_termux.sh", "scripts/install.bat",
            "scripts/install_docker.sh", "scripts/build_docker_release.sh",
            "scripts/run_server_ci.py", "CONTRIBUTING.md",
        ):
            self.assertIn(path, self.tree)
        self.assertFalse(any(name.startswith("doc/") for name in self.tree))

    def test_docker_copy_inputs_are_available_in_the_runtime_archive(self) -> None:
        for path in ("docker/Dockerfile", "docker/Dockerfile.base"):
            for line in self.files[path].decode().splitlines():
                if not line.startswith("COPY "):
                    continue
                if "--from=" in line:
                    # Multi-stage build inputs are produced by an earlier
                    # Docker stage, not by the release archive.
                    continue
                for source in shlex.split(line)[1:-1]:
                    if source.startswith("--"):
                        continue
                    self.assertTrue(
                        source in self.members or any(name.startswith(source + "/") for name in self.files),
                        source,
                    )

    def test_windows_extraction_layout_does_not_require_packaged_installers(self) -> None:
        installer = (ROOT / "scripts/install.bat").read_text(encoding="utf-8")
        self.assertIn(r"%DIR%\tmp\nonebot_plugin_xiuxian_2", installer)
        self.assertIn(r"%DIR%\tmp\data", installer)
        self.assertIn(r"%DIR%\tmp\requirements.txt", installer)
        extracted = self.directory / "windows-extracted"
        with tarfile.open(self.archive) as archive:
            archive.extractall(extracted)
        for path in ("nonebot_plugin_xiuxian_2/__init__.py", "data/xiuxian/version.txt", "requirements.txt"):
            self.assertTrue((extracted / path).is_file())
        for directory in EXCLUDED:
            self.assertFalse((extracted / directory).exists())

    def test_real_update_manager_applies_runtime_archive_and_preserves_local_state(self) -> None:
        from nonebot_plugin_xiuxian_2.infrastructure.filesystem import game_resources

        target = self.directory / "updater-target"
        plugin = target / "src/plugins/nonebot_plugin_xiuxian_2"
        boss = plugin / "features/boss/presentation/boss_info.json"
        boss.parent.mkdir(parents=True)
        boss.write_text('{"hp":103}', encoding="ascii")
        stale = plugin / "obsolete.py"
        stale.write_text("obsolete = True\n", encoding="ascii")
        data = target / "data/xiuxian"
        data.mkdir(parents=True)
        database = data / "player.db"
        database.write_bytes(b"isolated database sentinel")
        manager = game_resources.UpdateManager.__new__(game_resources.UpdateManager)
        paths = SimpleNamespace(data_root=target / "data", data=data)
        with (
            patch.object(game_resources, "get_paths", return_value=paths),
            patch.object(game_resources, "Xiu_Plugin", plugin),
        ):
            ok, message = manager.extract_update(self.archive, backup=False, release_tag=self.release_tag)
        self.assertTrue(ok, message)
        self.assertTrue((plugin / "__init__.py").is_file())
        self.assertFalse(stale.exists())
        self.assertEqual('{"hp":103}', boss.read_text())
        self.assertEqual(b"isolated database sentinel", database.read_bytes())
        self.assertEqual(self.release_tag, (data / "version.txt").read_text())
        for directory in EXCLUDED:
            self.assertFalse((target / directory).exists())

    def test_source_mode_installs_from_a_clean_checkout_without_packaged_scripts(self) -> None:
        source = self.directory / "source-checkout"
        source.mkdir()
        index = self.directory / "source.index"
        environment = os.environ | {"GIT_INDEX_FILE": str(index)}
        subprocess.run(["git", "read-tree", ARCHIVE_REF], cwd=ROOT, env=environment, check=True)
        subprocess.run(
            ["git", "checkout-index", "--all", f"--prefix={source}/"],
            cwd=ROOT, env=environment, check=True,
        )
        subprocess.run(["git", "init", "-q", str(source)], check=True)
        subprocess.run(["git", "add", "--force", "--all"], cwd=source, check=True)
        subprocess.run(
            ["git", "-c", "user.name=Archive Fixture", "-c", "user.email=archive@example.invalid",
             "commit", "-qm", "Isolated source-mode fixture"], cwd=source, check=True,
        )
        quote = shlex.quote
        for installer in ("install.sh", "install_termux.sh"):
            with self.subTest(installer=installer):
                target = self.directory / installer / "source-installed"
                script = source / "scripts" / installer
                if installer == "install.sh":
                    text = script.read_text(encoding="utf-8")
                    start = text.index('LOCAL_RELEASE_TEMP_PATH="$DIR/')
                    end = text.index("# 如果是更新模式，应用之前提取的旧配置", start)
                    # Execute the actual source-mode preparation/application block, not system setup.
                    operation = text[start:end]
                else:
                    operation = "install_release_files\n"
                command = (
                    "set -e; export XIUXIAN_INSTALLER_LIBRARY_ONLY=1\n"
                    f"source {quote(str(script))}\n"
                    f"DIR={quote(str(target))}\n"
                    f"SOURCE_DIR={quote(str(source))}\n"
                    "SOURCE_MODE=source\n"
                    f"VENV_PATH={quote(str(Path(sys.executable).parent.parent))}\n"
                    + operation
                )
                result = subprocess.run(
                    ["bash", "-c", command], cwd=source, capture_output=True, text=True, timeout=30,
                )
                self.assertEqual(0, result.returncode, result.stdout + result.stderr)
                for path in ("src/plugins/nonebot_plugin_xiuxian_2/__init__.py", "data/xiuxian/version.txt", "requirements.txt"):
                    self.assertTrue((target / path).is_file())
                for directory in EXCLUDED:
                    self.assertFalse((target / directory).exists())
                self.assertTrue(script.is_file())


if __name__ == "__main__":
    unittest.main()
