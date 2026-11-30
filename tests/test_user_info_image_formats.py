from __future__ import annotations

import ast
import asyncio
import base64
import io
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch
from urllib.parse import urlparse

from PIL import Image, ImageFont, JpegImagePlugin, features


ROOT = Path(__file__).resolve().parents[1]
PACKAGE = ROOT / "nonebot_plugin_xiuxian_2"


def _load_functions(path, names, namespace, class_name=None):
    """Exercise source functions without starting plugin services or opening databases."""
    tree = ast.parse(path.read_text(encoding="utf-8"))
    if class_name:
        owner = next(node for node in tree.body if isinstance(node, ast.ClassDef)
                     and node.name == class_name)
        owner.body = [node for node in owner.body if getattr(node, "name", None) in names]
        nodes = [owner]
    else:
        nodes = [node for node in tree.body if getattr(node, "name", None) in names]
    module = ast.Module(body=[ast.ImportFrom(module="__future__", names=[
        ast.alias(name="annotations")], level=0), *nodes], type_ignores=[])
    exec(compile(ast.fix_missing_locations(module), str(path), "exec"), namespace)
    return namespace


def _encoder_namespace(image_type="webp"):
    config = SimpleNamespace(img_type=image_type, img_compression_limit=90)
    return _load_functions(
        (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/info/draw_user_info.py', {"_encode_user_info"},
        {"Image": Image, "BytesIO": io.BytesIO, "features": features,
         "XiuConfig": lambda: config, "logger": Mock()},
    )


class UserInfoImageFormatTests(unittest.IsolatedAsyncioTestCase):
    def test_formats_aliases_and_case_decode_as_the_requested_format(self):
        image = Image.new("RGBA", (96, 128), (120, 80, 160, 100))
        for value, expected in (("png", "PNG"), (" PNG ", "PNG"),
                                ("jpeg", "JPEG"), ("JpG", "JPEG"),
                                (" JPEG ", "JPEG"), (" WeBp ", "WEBP")):
            if expected == "WEBP" and not features.check("webp"):
                continue
            with self.subTest(value=value):
                namespace = _encoder_namespace(value)
                raw = namespace["_encode_user_info"](image)
                with Image.open(io.BytesIO(raw)) as decoded:
                    decoded.load()
                    self.assertEqual(decoded.format, expected)
                    self.assertEqual(decoded.size, image.size)
                    self.assertEqual(decoded.mode, "RGB")
                    if expected == "JPEG":
                        self.assertEqual(JpegImagePlugin.get_sampling(decoded), 0)
                    if expected == "PNG":
                        self.assertEqual(decoded.tobytes(), image.convert("RGB").tobytes())

    def test_default_stays_webp_and_invalid_format_uses_the_same_fallback(self):
        tree = ast.parse((PACKAGE / "infrastructure/config/main.py").read_text(encoding="utf-8"))
        default = next(ast.literal_eval(node.value) for node in ast.walk(tree)
                       if isinstance(node, ast.Assign) and any(
                           isinstance(target, ast.Attribute) and target.attr == "img_type"
                           for target in node.targets))
        self.assertEqual(default, "webp")
        for value in (default, "invalid", "", None):
            namespace = _encoder_namespace(value)
            raw = namespace["_encode_user_info"](Image.new("RGB", (32, 32)))
            with Image.open(io.BytesIO(raw)) as decoded:
                self.assertEqual(decoded.format, "WEBP" if features.check("webp") else "JPEG")

    def test_personal_quality_does_not_use_the_legacy_compression_limit(self):
        save = Image.Image.save
        for value in ("jpeg", "webp"):
            namespace = _encoder_namespace(value)
            calls = []

            def record(image, output, **kwargs):
                calls.append(kwargs)
                return save(image, output, **kwargs)

            with patch.object(Image.Image, "save", record):
                namespace["_encode_user_info"](Image.new("RGB", (32, 32)))
            self.assertEqual(calls[0]["quality"], 90)
            if value == "jpeg":
                self.assertEqual(calls[0]["subsampling"], 0)

    def test_webp_unavailable_or_failed_produces_clean_jpeg_bytes(self):
        namespace = _encoder_namespace()
        image = Image.new("RGBA", (32, 32), (40, 80, 120, 255))
        with patch.object(features, "check", return_value=False):
            raw = namespace["_encode_user_info"](image)
        self.assertTrue(raw.startswith(b"\xff\xd8\xff"))
        save = Image.Image.save

        def fail_webp(image, output, **kwargs):
            if kwargs["format"] == "WEBP":
                output.write(b"partial failed output")
                raise OSError("codec failure")
            return save(image, output, **kwargs)

        with patch.object(features, "check", return_value=True), patch.object(
            Image.Image, "save", fail_webp
        ):
            raw = namespace["_encode_user_info"](image)
        with Image.open(io.BytesIO(raw)) as decoded:
            decoded.load()
            self.assertEqual(decoded.format, "JPEG")
            self.assertEqual(JpegImagePlugin.get_sampling(decoded), 0)
        self.assertTrue(raw.startswith(b"\xff\xd8\xff"))
        self.assertEqual(namespace["logger"].warning.call_count, 2)

    async def test_default_and_random_backgrounds_use_the_same_configured_encoder(self):
        namespace = _encoder_namespace("jpg")
        image = Image.new("RGBA", (96, 128))
        namespace.update(
            asyncio=asyncio,
            _load_default_background=Mock(return_value=image),
            _load_random_background=AsyncMock(return_value=image),
            get_avatar_by_user_id_and_save=AsyncMock(return_value="avatar"),
            _render_user_info=Mock(side_effect=lambda img, *_: namespace["_encode_user_info"](img)),
        )
        _load_functions((Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/info/draw_user_info.py', {
            "draw_user_info_img", "draw_user_info_img_with_default_bg", "_draw_user_info_common"
        }, namespace)
        for name in ("draw_user_info_img", "draw_user_info_img_with_default_bg"):
            raw = await namespace[name]("anonymous", {})
            with Image.open(io.BytesIO(raw)) as decoded:
                self.assertEqual(decoded.format, "JPEG")
                self.assertEqual(decoded.size, image.size)
        self.assertEqual(namespace["_render_user_info"].call_count, 2)


class SharedImageFormatCompatibilityTests(unittest.IsolatedAsyncioTestCase):
    async def test_existing_io_and_compressed_paths_accept_the_same_config_values(self):
        with tempfile.TemporaryDirectory() as directory:
            asset = Path(directory) / "background.png"
            Image.new("RGB", (100, 100), "white").save(asset)
            config = SimpleNamespace(img_type="webp", img_send_type="io", img_compression_limit=90)
            namespace = _load_functions(ROOT / "nonebot_plugin_xiuxian_2/infrastructure/messaging/text_image.py", {
                "save", "save_image_with_compression"
            }, {"io": io, "BytesIO": io.BytesIO, "Image": Image, "ImageFont": ImageFont,
                "ImageDraw": __import__("PIL.ImageDraw", fromlist=["ImageDraw"]),
                "math": __import__("math"), "XiuConfig": lambda: config,
                "jsondata": SimpleNamespace(BACKGROUND_FILE=asset, BANNER_FILE=asset),
                "_draw_rectangle_border": lambda *_: None}, class_name="Txt2Img")
            renderer = namespace["Txt2Img"]()
            renderer.__dict__.update(font_family="unused", user_font_size=14, lrc_font_size=14,
                                     share_img_width=240, line_space=2, lrc_line_space=2,
                                     wrap=lambda value: value)
            font = ImageFont.load_default()
            for value, expected in (("PNG", "PNG"), (" jpeg ", "JPEG"),
                                    ("JpG", "JPEG"), ("WEBP", "WEBP")):
                if expected == "WEBP" and not features.check("webp"):
                    continue
                config.img_type = value
                with self.subTest(value=value), patch.object(ImageFont, "truetype", return_value=font):
                    io_result = await renderer.save("Title", "Anonymous text")
                    compressed = renderer.save_image_with_compression(Image.new("RGBA", (48, 64)))
                    for result in (io_result, compressed):
                        self.assertEqual(result.tell(), 0)
                        with Image.open(result) as decoded:
                            decoded.load()
                            self.assertEqual(decoded.format, expected)


class ImageBytesAdapterTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from nonebot.adapters.qq import MessageSegment as QQSegment
        from nonebot.adapters.onebot.v11 import MessageSegment as OBSegment

        namespace = _load_functions(PACKAGE / "adapters/nonebot/event_bridge.py", {
            "image", "_qq_file_image", "_to_bytes", "_is_url"
        }, {"BytesIO": io.BytesIO, "Path": Path, "urlparse": urlparse,
            "HAS_QQ": True, "HAS_OB11": True, "QQMessageSegment": QQSegment,
            "OB11MessageSegment": OBSegment}, class_name="CompatMessageSegment")
        cls.segment = namespace["CompatMessageSegment"]
        cls.segment._is_qq_bot = staticmethod(lambda bot: bot == "qq")
        cls.segment._is_ob11_bot = staticmethod(lambda bot: bot == "onebot")

    def test_qq_names_and_onebot_base64_match_actual_bytes_including_codec_fallback(self):
        for value, suffix in (("png", "png"), ("jpg", "jpg"), ("webp", "webp")):
            namespace = _encoder_namespace(value)
            raw = namespace["_encode_user_info"](Image.new("RGB", (48, 64)))
            expected_suffix = suffix if features.check("webp") or value != "webp" else "jpg"
            for content in (raw, io.BytesIO(raw)):
                qq = self.segment.image("qq", content)
                self.assertEqual(qq.data["content"], raw)
                self.assertEqual(qq.data["file_name"], f"image.{expected_suffix}")
                ob = self.segment.image("onebot", content)
                self.assertTrue(ob.data["file"].startswith("base64://"))
                self.assertEqual(base64.b64decode(ob.data["file"][9:]), raw)
        with patch.object(features, "check", return_value=False):
            raw = _encoder_namespace()["_encode_user_info"](Image.new("RGB", (48, 64)))
        self.assertEqual(self.segment.image("qq", raw).data["file_name"], "image.jpg")

    def test_unknown_content_and_urls_keep_existing_adapter_behavior(self):
        segment = self.segment.image("qq", b"unknown content")
        self.assertIsNone(segment.data.get("file_name"))
        self.assertEqual(segment.data["content"], b"unknown content")
        self.assertEqual(self.segment.image("qq", "https://example.invalid/image").data["url"],
                         "https://example.invalid/image")


if __name__ == "__main__":
    unittest.main()
