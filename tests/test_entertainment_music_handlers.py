"""Execute the production handler bodies with isolated application and delivery ports."""
from __future__ import annotations

import ast
import types
import unittest
from pathlib import Path
from unittest.mock import AsyncMock
from urllib.parse import quote

from nonebot_plugin_xiuxian_2.features.entertainment.music_sources import MusicSourceError
from tests.test_entertainment_music_sources import NET_URL_V1, QQ_URL, Response, TX, audio, net_url_row, setup


class Finished(Exception):
    pass


async def run_blocking(function, *args, timeout):
    return function(*args)


def handlers(app):
    path = Path(__file__).resolve().parents[1] / "nonebot_plugin_xiuxian_2/features/entertainment/presentation/mod/music.py"
    source = path.read_text()
    functions = [node for node in ast.parse(source).body if isinstance(node, ast.AsyncFunctionDef)
                 and node.name in {"music_search_cmd_", "music_select_cmd_", "_resolve_and_send"}]
    for node in functions:
        node.decorator_list = []
    future = ast.parse("from __future__ import annotations").body
    tree = ast.fix_missing_locations(ast.Module(body=future + functions, type_ignores=[]))
    matcher = types.SimpleNamespace(finish=AsyncMock(side_effect=Finished))
    namespace = {
        "CommandArg": lambda: None, "Command": lambda: None,
        "music_search_cmd": matcher, "music_select_cmd": matcher,
        "entertainment_application": types.SimpleNamespace(music=app),
        "run_blocking_io": run_blocking, "MusicSourceError": MusicSourceError,
        "get_platform_display_name": lambda platform: platform,
        "logger": types.SimpleNamespace(warning=lambda *args: None),
        "handle_send": AsyncMock(), "send_song_rich": AsyncMock(return_value=(True, "sent")),
        "build_song_list_page_text": lambda *args, **kwargs: ("list", 1),
        "quote": quote,
    }
    exec(compile(tree, str(path), "exec"), namespace)
    return types.SimpleNamespace(**namespace)


class MusicHandlerTests(unittest.IsolatedAsyncioTestCase):
    async def test_single_search_resolves_before_delivery_using_parsed_alias_not_raw_prefix(self):
        for raw, command in (("QQ点歌 原曲", "QQ点歌"), ("/QQ点歌 原曲", "QQ点歌"),
                             ("[at] /QQ点歌 原曲", "QQ点歌")):
            with self.subTest(raw=raw):
                app, http = setup([(TX, Response({"code": 200, "data": [{"songid": "12", "title": "原曲",
                                   "author": "原演唱者", "url": "https://cdn.invalid/12"}]})),
                                   ("https://cdn.invalid/12", audio())])
                module = handlers(app)
                event = types.SimpleNamespace(get_message=lambda: raw)
                args = types.SimpleNamespace(extract_plain_text=lambda: "原曲")
                with self.assertRaises(Finished):
                    await module.music_search_cmd_(None, event, args, (command,))
                song = module.send_song_rich.await_args.args[2]
                self.assertEqual((song["id"], song["platform"], song["resolved_source"]), ("12", "qq", "txqq"))
                self.assertEqual(len(http.calls), 2)
                self.assertEqual(http.calls[0][2]["data"]["type"], "qq")

    async def test_multiple_search_saves_metadata_and_selection_resolves_only_selected_song(self):
        app, http = setup([(TX, Response({"data": [{"songid": "11", "mid": "mid11", "title": "A", "lrc": "[00:01]A"},
                           {"songid": "12", "mid": "mid12", "title": "B", "lrc": "[00:01]B", "url": "https://cdn.invalid/12"}]})),
                           (QQ_URL, Response({"code": 0, "req_0": {"code": 0, "data": {
                               "sip": ["https://cdn.invalid/"], "midurlinfo": [{"songmid": "mid12", "purl": "12.m4a"}]}}})),
                           ("https://cdn.invalid/12.m4a", audio())])
        app.set_config("page_size", "1")
        module = handlers(app)
        event = types.SimpleNamespace(get_message=lambda: "/QQ点歌 原曲", get_user_id=lambda: "fixture-user")
        args = types.SimpleNamespace(extract_plain_text=lambda: "原曲")
        with self.assertRaises(Finished):
            await module.music_search_cmd_(None, event, args, ("QQ点歌",))
        module.send_song_rich.assert_not_awaited()
        self.assertEqual(len(http.calls), 1)
        paged = app.set_selection_page("fixture-user", 2)["songs"][1]
        self.assertEqual({key: paged[key] for key in ("source", "song_id", "mid", "keyword", "source_index", "lyrics")},
                         {"source": "txqq", "song_id": "12", "mid": "mid12", "keyword": "原曲", "source_index": "2", "lyrics": "[00:01]B"})
        event.get_message = lambda: "/选歌 2"
        with self.assertRaises(Finished):
            await module.music_select_cmd_(None, event)
        sent = module.send_song_rich.await_args.args[2]
        self.assertEqual((sent["id"], sent["name"], sent["lyrics"]), ("12", "B", "[00:01]B"))
        self.assertEqual(len(http.calls), 3)

    async def test_source_failure_prevents_delivery_and_has_specific_reason(self):
        app, _ = setup([])
        module = handlers(app)
        app.resolve_song = lambda song: (_ for _ in ()).throw(MusicSourceError("restricted"))
        ok, tip = await module._resolve_and_send(None, None, {})
        self.assertFalse(ok)
        self.assertIn("付费或版权限制", tip)
        module.send_song_rich.assert_not_awaited()

    async def test_adapter_failure_is_not_retried_against_sources(self):
        app, http = setup([(NET_URL_V1, Response({"data": [net_url_row("12", url="https://cdn.invalid/12")]})),
                           ("https://cdn.invalid/12", audio())])
        module = handlers(app)
        module.send_song_rich.return_value = (False, "音频发送失败，请检查适配器权限")
        song = {"id": "12", "song_id": "12", "name": "原曲", "platform": "netease", "source": "gd", "keyword": "原曲"}
        result = await module._resolve_and_send(None, None, song)
        self.assertEqual(result, (False, "音频发送失败，请检查适配器权限"))
        self.assertEqual(len(http.calls), 2)


if __name__ == "__main__":
    unittest.main()
