"""One registry/docs/delegation contract across all operations owners."""
from __future__ import annotations

from importlib import import_module
from pathlib import Path
import unittest

import nonebot

nonebot.init()

from nonebot_plugin_xiuxian_2.plugin import build_registry
from tests.docs_contract import DOCUMENTATION_HEADINGS


GROUPS = (
    (("config_backups", "database_backups", "manual_backups", "plugin_backups"), 30, frozenset()),
    (("scheduler", "updater", "database_console", "terminal"), 16, frozenset({"runtime_web"})),
    (("cache_files", "qq_image_upload", "stickers", "messages"), 7, frozenset()),
)


class OperationsSliceManifestTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.registry = build_registry()
        cls.groups = []
        for names, count, adapters in GROUPS:
            owners = []
            for name in names:
                module = "nonebot_plugin_xiuxian_2.features." + name
                owners.append((import_module(module), import_module(module + ".manifest").FEATURE,
                               import_module(module + ".web").LEGACY_ROUTES))
            cls.groups.append((owners, count, adapters))

    def test_registry_holds_the_same_manifest_objects(self):
        registered = {feature.key: feature for feature in self.registry.features}
        for owners, _, _ in self.groups:
            for _, feature, _ in owners:
                with self.subTest(feature=feature.key):
                    self.assertIs(registered.get(feature.key), feature)

    def test_declared_surface_stays_empty(self):
        command_index = self.registry.command_index()
        job_index = self.registry.job_index()
        route_index = self.registry.route_index()
        for owners, _, adapters in self.groups:
            for _, feature, routes in owners:
                with self.subTest(feature=feature.key):
                    for field in ("commands", "routes", "jobs", "config"):
                        self.assertEqual(getattr(feature, field), ())
                    self.assertIsNone(feature.migration_version)
                    self.assertNotIn(feature.test_tag, job_index)
                    for owner, _ in command_index.values():
                        self.assertNotEqual(owner, feature.key)
                    for _, path, _ in routes:
                        actual = {owner for (declared, _), (owner, _) in route_index.items() if declared == path}
                        self.assertTrue(actual <= adapters, f"{feature.key} double-declares {path}: {actual}")

    def test_documentation_describes_each_slice(self):
        for owners, _, _ in self.groups:
            for _, feature, routes in owners:
                with self.subTest(feature=feature.key):
                    path = Path("docs/features") / (feature.key + ".md")
                    self.assertTrue(path.is_file(), path)
                    text = path.read_text(encoding="utf-8")
                    self.assertIn(feature.title, text)
                    for heading in DOCUMENTATION_HEADINGS:
                        self.assertIn(heading, text, str(path))
                    for _, route, _ in routes:
                        self.assertIn(route, text, str(path))

    def test_every_legacy_delegation_resolves_publicly(self):
        for owners, count, _ in self.groups:
            paths = {}
            for package, feature, routes in owners:
                with self.subTest(feature=feature.key):
                    for _, path, target in routes:
                        name, separator, attribute = target.partition(".")
                        self.assertTrue(separator and attribute, target)
                        self.assertNotIn(".", attribute, target)
                        application = getattr(package, name, None)
                        self.assertIsNotNone(application, target)
                        self.assertTrue(callable(getattr(application, attribute, None)), target)
                        self.assertNotIn(path, paths, f"{path}: {paths.get(path)} and {feature.key}")
                        paths[path] = feature.key
            self.assertEqual(len(paths), count, sorted(paths))
