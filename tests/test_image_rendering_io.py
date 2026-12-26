from __future__ import annotations

import asyncio
import unittest
from unittest.mock import AsyncMock, MagicMock, patch

import nonebot

nonebot.init()

from nonebot_plugin_xiuxian_2.infrastructure.messaging import text_image as utils


class ImageRenderingIoTests(unittest.IsolatedAsyncioTestCase):
    async def test_get_msg_pic_offloads_base64_rendering(self) -> None:
        image = MagicMock()
        image.sync_draw_to.return_value = "base64://result"

        with (
            patch.object(utils, "Txt2Img", return_value=image),
            patch.object(utils.XiuConfig, "__new__", return_value=MagicMock(img_send_type="base64")),
            patch.object(asyncio, "to_thread", new=AsyncMock(return_value="base64://result")) as to_thread,
        ):
            result = await utils.get_msg_pic("长文本", "boss", False)

        self.assertEqual(result, "base64://result")
        to_thread.assert_awaited_once_with(image.sync_draw_to, "长文本", "boss", False)

    async def test_get_msg_pic_keeps_io_renderer_path(self) -> None:
        image = MagicMock()
        image.io_draw_to = AsyncMock(return_value="buffer")

        with (
            patch.object(utils, "Txt2Img", return_value=image),
            patch.object(utils.XiuConfig, "__new__", return_value=MagicMock(img_send_type="io")),
        ):
            result = await utils.get_msg_pic("长文本")

        self.assertEqual(result, "buffer")
        image.io_draw_to.assert_awaited_once_with("长文本", "", True)

    def test_prepare_does_not_measure_newlines_or_crash_on_raqm_error(self):
        renderer = object.__new__(utils.Txt2Img)

        class RaqmFont:
            def getlength(self, text):
                if text in {"\n", "\r"}:
                    raise RuntimeError("raqm_layout() failed.")
                return 10.0

        renderer.use_font = RaqmFont()
        renderer.img_width = 200
        renderer.left_size = 10
        renderer.right_size = 10
        renderer.font_size = 20
        renderer.line_num = 0

        text, line_num = renderer.prepare("@nick\r\n世界Boss:\n测试", True)

        self.assertIn("\n", text)
        self.assertNotIn("\r", text)
        self.assertGreaterEqual(line_num, 1)


if __name__ == "__main__":
    unittest.main()
