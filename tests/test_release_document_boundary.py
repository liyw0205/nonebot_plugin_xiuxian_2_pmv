from __future__ import annotations

import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]


class ReleaseDocumentBoundaryTests(unittest.TestCase):
    def test_development_inputs_stay_in_git_but_not_runtime_archives(self) -> None:
        import subprocess

        attributes = (ROOT / ".gitattributes").read_text(encoding="utf-8")
        for directory in ("test", "tests", "docs", "scripts"):
            self.assertIn(f"/{directory} export-ignore", attributes)
        quality_inputs = {
            "tests/fixtures/refactor_inventory.json",
            "tests/fixtures/refactor_phase2_legacy_paths.json",
            "tests/fixtures/refactor_phase2_legacy_path_items.json",
        }
        for path in quality_inputs:
            with self.subTest(path=path):
                self.assertTrue((ROOT / path).is_file())

        self.assertIn("/doc/", (ROOT / ".gitignore").read_text(encoding="utf-8").splitlines())
        self.assertEqual(subprocess.check_output(["git", "ls-files", "doc/"], cwd=ROOT), b"")
        for path in ("docs/current_project_status.md", "docs/refactor_baseline.md",
                     "docs/full_refactor_progress.md", "docs/refactor_slice_execution_protocol.md"):
            self.assertFalse((ROOT / path).exists(), path)

        for path in (
            "docs/installation.md",
            "docs/configuration.md",
            "docs/gameplay_notes.md",
            "docs/features/messages.md",
            "docs/message_channel.md",
        ):
            with self.subTest(path=path):
                self.assertTrue((ROOT / path).is_file())
                self.assertNotEqual(subprocess.check_output(["git", "ls-files", path], cwd=ROOT), b"")


if __name__ == "__main__":
    unittest.main()
