from __future__ import annotations

import ast
import asyncio
from concurrent.futures import ThreadPoolExecutor
from functools import lru_cache
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Barrier, Event, Lock
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, Mock, patch

from PIL import Image, UnidentifiedImageError


SOURCE = (Path(__file__).resolve().parents[1]
          / "nonebot_plugin_xiuxian_2/features/info/draw_user_info.py")


def _background_namespace(directory):
    names = {"_default_background_image", "_load_default_background", "_cover_resize"}
    tree = ast.parse(SOURCE.read_text(encoding="utf-8"))
    tree.body = [node for node in tree.body if getattr(node, "name", None) in names]
    namespace = {
        "Image": Image, "Path": Path, "lru_cache": lru_cache,
        "_DEFAULT_BACKGROUND_LOCK": Lock(), "TEXT_PATH": Path(directory),
        "BASE_SIZE": (24, 48),
    }
    exec(compile(tree, str(SOURCE), "exec"), namespace)
    return namespace


class UserInfoBackgroundCacheTests(unittest.TestCase):
    def setUp(self):
        self.directory = TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.path = Path(self.directory.name) / "back.png"
        self.namespace = _background_namespace(self.directory.name)
        self.load = self.namespace["_load_default_background"]
        self.cache = self.namespace["_default_background_image"]
        self.addCleanup(self.cache.cache_clear)
        self.write_background((40, 80, 120, 255))

    def write_background(self, color, path=None):
        Image.new("RGBA", (60, 50), color).save(path or self.path)

    def test_exact_pixels_and_independent_copies(self):
        with Image.open(self.path) as image:
            expected = self.namespace["_cover_resize"](
                image.convert("RGBA"), self.namespace["BASE_SIZE"]
            )
        first, second = self.load(), self.load()
        self.assertEqual(first.mode, "RGBA")
        self.assertEqual(first.size, expected.size)
        self.assertEqual(first.tobytes(), expected.tobytes())
        self.assertIsNot(first, second)
        first.paste((255, 0, 0, 255), (0, 0, *first.size))
        self.assertEqual(second.tobytes(), expected.tobytes())
        self.assertEqual(self.load().tobytes(), expected.tobytes())
        self.assertEqual(self.cache.cache_info().misses, 1)

    def test_concurrent_cold_load_decodes_once_and_returns_independent_copies(self):
        barrier, entered, release = Barrier(8), Event(), Event()
        resize = self.namespace["_cover_resize"]

        def observed_resize(*args):
            entered.set()
            if not release.wait(5):
                raise TimeoutError("test resize release")
            return resize(*args)

        def load():
            barrier.wait(timeout=5)
            return self.load()

        with patch.dict(self.namespace, _cover_resize=observed_resize):
            with ThreadPoolExecutor(max_workers=8) as executor:
                futures = [executor.submit(load) for _ in range(8)]
                try:
                    self.assertTrue(entered.wait(5))
                finally:
                    release.set()
                images = [future.result(timeout=5) for future in futures]
        self.assertEqual(self.cache.cache_info().misses, 1)
        self.assertEqual(self.cache.cache_info().hits, 7)
        self.assertEqual(len({id(image) for image in images}), 8)
        original = images[1].tobytes()
        images[0].paste((255, 0, 0, 255), (0, 0, *images[0].size))
        self.assertTrue(all(image.tobytes() == original for image in images[1:]))
        self.assertEqual(self.load().tobytes(), original)

    def test_ctime_change_with_preserved_mtime_and_size_invalidates_cache(self):
        original = self.load().tobytes()
        old_stat = self.path.stat()
        self.write_background((200, 80, 120, 255))
        os.utime(self.path, ns=(old_stat.st_atime_ns, old_stat.st_mtime_ns))
        self.assertEqual(self.path.stat().st_mtime_ns, old_stat.st_mtime_ns)
        self.assertEqual(self.path.stat().st_size, old_stat.st_size)
        version = SimpleNamespace(**{name: getattr(old_stat, name) for name in (
            "st_mtime_ns", "st_ctime_ns", "st_size", "st_dev", "st_ino")})
        # Coarse-timestamp filesystems can report identical ctime within one tick.
        version.st_ctime_ns += 1
        with patch.object(Path, "stat", return_value=version):
            self.assertNotEqual(self.load().getpixel((0, 0)), (40, 80, 120, 255))
            self.assertNotEqual(self.load().tobytes(), original)
        self.assertEqual(self.cache.cache_info().misses, 2)

    def test_each_file_version_field_invalidates_cache(self):
        stat = self.path.stat()
        fields = ("st_mtime_ns", "st_ctime_ns", "st_size", "st_dev", "st_ino")
        for name in fields:
            with self.subTest(field=name):
                self.cache.cache_clear()
                self.load()
                version = SimpleNamespace(**{key: getattr(stat, key) for key in fields})
                setattr(version, name, getattr(version, name) + 1)
                with patch.object(Path, "stat", return_value=version):
                    self.load()
                self.assertEqual(self.cache.cache_info().misses, 2)

    def test_replacement_with_preserved_mtime_and_size_invalidates_cache(self):
        original = self.load().tobytes()
        old_stat = self.path.stat()
        replacement = self.path.with_name("replacement.png")
        self.write_background((80, 40, 120, 255), replacement)
        self.assertEqual(replacement.stat().st_size, old_stat.st_size)
        os.utime(replacement, ns=(old_stat.st_atime_ns, old_stat.st_mtime_ns))
        replacement.replace(self.path)
        self.assertNotEqual(self.path.stat().st_ino, old_stat.st_ino)
        self.assertNotEqual(self.load().tobytes(), original)
        self.assertEqual(self.cache.cache_info().currsize, 1)

    def test_missing_or_corrupt_background_never_uses_stale_cache(self):
        self.load()
        self.path.unlink()
        with self.assertRaises(FileNotFoundError):
            self.load()
        self.path.touch()
        with self.assertRaises(UnidentifiedImageError):
            self.load()
        with patch.object(Path, "stat", side_effect=PermissionError("background stat denied")):
            with self.assertRaises(PermissionError):
                self.load()
        self.write_background((200, 100, 50, 255))
        self.assertEqual(self.load().getpixel((0, 0)), (200, 100, 50, 255))

    def test_path_and_size_changes_invalidate_and_cache_is_bounded(self):
        original = self.load().tobytes()
        for index in range(3):
            directory = Path(self.directory.name) / str(index)
            directory.mkdir()
            self.write_background((index, 20, 30, 255), directory / "back.png")
            self.namespace["TEXT_PATH"] = directory
            self.assertNotEqual(self.load().tobytes(), original)
            self.assertEqual(self.cache.cache_info().currsize, 1)
        self.namespace["BASE_SIZE"] = (12, 12)
        self.assertEqual(self.load().size, (12, 12))
        self.assertEqual(self.cache.cache_info().maxsize, 1)
        self.assertEqual(self.cache.cache_info().misses, 5)


class UserInfoRandomBackgroundCompatibilityTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.directory = TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        directory = Path(self.directory.name)
        Image.new("RGBA", (60, 50), (40, 80, 120, 255)).save(directory / "back.png")
        self.namespace = _background_namespace(directory)
        self.addCleanup(self.namespace["_default_background_image"].cache_clear)
        self.cached = directory / "random.png"
        Image.new("RGBA", (24, 48), (100, 150, 200, 255)).save(self.cached)
        os.utime(self.cached, (1_000_000, 1_000_000))
        self.namespace.update(
            asyncio=asyncio, time=SimpleNamespace(time=Mock(return_value=1_000_000)),
            RANDOM_BG_CACHE=self.cached, BACKGROUND_CACHE_SECONDS=6 * 60 * 60,
            BACKGROUND_TIMEOUT=None, ClientError=ConnectionError,
            UnidentifiedImageError=UnidentifiedImageError, logger=Mock(),
            get_anime_pic=AsyncMock(side_effect=ConnectionError("fixture offline")),
            async_request=AsyncMock(),
        )
        tree = ast.parse(SOURCE.read_text(encoding="utf-8"))
        tree.body = [node for node in tree.body if getattr(node, "name", None) in {
            "_load_random_background", "_load_cached_background"}]
        exec(compile(tree, str(SOURCE), "exec"), self.namespace)

    async def test_fresh_random_cache_and_six_hour_boundary_win_over_warm_default(self):
        self.namespace["_load_default_background"]()
        for age in (0, 6 * 60 * 60):
            with self.subTest(age=age):
                self.namespace["time"].time.return_value = 1_000_000 + age
                image = await self.namespace["_load_random_background"]()
                self.assertEqual(image.getpixel((0, 0)), (100, 150, 200, 255))
        self.namespace["get_anime_pic"].assert_not_awaited()

    async def test_expired_random_cache_still_used_when_download_fails(self):
        self.namespace["time"].time.return_value = 1_000_000 + 6 * 60 * 60 + 1
        image = await self.namespace["_load_random_background"]()
        self.assertEqual(image.getpixel((0, 0)), (100, 150, 200, 255))
        self.namespace["get_anime_pic"].assert_awaited_once()
        self.assertEqual(self.namespace["_default_background_image"].cache_info().misses, 0)

    async def test_failed_download_without_valid_random_cache_returns_default_copy(self):
        default = self.namespace["_load_default_background"]()
        self.cached.unlink()
        self.cached.touch()
        image = await self.namespace["_load_random_background"]()
        self.assertIsNot(image, default)
        self.assertEqual(image.tobytes(), default.tobytes())
        self.namespace["get_anime_pic"].assert_awaited_once()
        self.assertEqual(self.namespace["_default_background_image"].cache_info().misses, 1)


if __name__ == "__main__":
    unittest.main()
