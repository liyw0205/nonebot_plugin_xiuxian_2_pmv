"""Execute the production handler bodies with isolated application and delivery ports."""
from __future__ import annotations

import ast
import types
import unittest
from pathlib import Path
from unittest.mock import AsyncMock
from urllib.parse import quote, unquote

from nonebot.adapters.onebot.v11 import GroupMessageEvent
from nonebot_plugin_xiuxian_2.features.entertainment.music_application import (
    music_selection_command, parse_music_selection,
)
from nonebot_plugin_xiuxian_2.features.entertainment.presentation.mod.music_utils import (
    build_music_selection_scope, build_song_list_page_text,
)
from nonebot_plugin_xiuxian_2.features.entertainment.music_sources import MusicSourceError
from tests.test_entertainment_music_sources import NET_URL_V1, QQ_URL, Response, TX, audio, net_url_row, setup
from tests.test_entertainment_music_application import _songs


class Finished(Exception):
    pass


async def run_blocking(function, *args, timeout):
    return function(*args)


def group_event(user_id=10001, group_id=20001, text="选歌 1"):
    return GroupMessageEvent(time=1000, self_id=30001, post_type="message",
        message_type="group", sub_type="normal", user_id=user_id, group_id=group_id,
        message_id=1, message=text, raw_message=text, font=0,
        sender={"user_id": user_id, "nickname": "fixture"})


def fixture_bot(bot_id="30001", adapter="OneBot V11"):
    return types.SimpleNamespace(self_id=bot_id, adapter=types.SimpleNamespace(get_name=lambda: adapter))


def command_arg(text):
    return types.SimpleNamespace(extract_plain_text=lambda: text)


def handlers(app):
    path = Path(__file__).resolve().parents[1] / "nonebot_plugin_xiuxian_2/features/entertainment/presentation/mod/music.py"
    source = path.read_text()
    functions = [node for node in ast.parse(source).body if isinstance(node, ast.AsyncFunctionDef)
                 and node.name in {"music_search_cmd_", "music_select_cmd_", "music_page_cmd_",
                                   "_music_selection_scope", "_resolve_and_send"}]
    for node in functions:
        node.decorator_list = []
    future = ast.parse("from __future__ import annotations").body
    tree = ast.fix_missing_locations(ast.Module(body=future + functions, type_ignores=[]))
    matcher = types.SimpleNamespace(finish=AsyncMock(side_effect=Finished))
    namespace = {
        "CommandArg": lambda: None, "Command": lambda: None,
        "music_search_cmd": matcher, "music_select_cmd": matcher, "music_page_cmd": matcher,
        "entertainment_application": types.SimpleNamespace(music=app),
        "run_blocking_io": run_blocking, "MusicSourceError": MusicSourceError,
        "get_platform_display_name": lambda platform: platform,
        "logger": types.SimpleNamespace(warning=lambda *args: None),
        "handle_send": AsyncMock(), "send_song_rich": AsyncMock(return_value=(True, "sent")),
        "build_song_list_page_text": build_song_list_page_text,
        "build_music_selection_scope": build_music_selection_scope,
        "music_selection_command": music_selection_command,
        "parse_music_selection": parse_music_selection,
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
        event = group_event(text="/QQ点歌 原曲")
        bot = fixture_bot()
        scope = build_music_selection_scope(bot, event)
        args = types.SimpleNamespace(extract_plain_text=lambda: "原曲")
        with self.assertRaises(Finished):
            await module.music_search_cmd_(bot, event, args, ("QQ点歌",))
        module.send_song_rich.assert_not_awaited()
        self.assertEqual(len(http.calls), 1)
        paged = app.set_selection_page("10001", 2, scope=scope)["songs"][1]
        self.assertEqual({key: paged[key] for key in ("source", "song_id", "mid", "keyword", "source_index", "lyrics")},
                         {"source": "txqq", "song_id": "12", "mid": "mid12", "keyword": "原曲", "source_index": "2", "lyrics": "[00:01]B"})
        with self.assertRaises(Finished):
            await module.music_select_cmd_(bot, event, command_arg("2"))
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

    async def test_shared_selection_uses_clicker_event_and_preserves_both_sessions(self):
        now = [100.0]
        app, _ = setup([], now=now)
        bot, event = fixture_bot(), group_event(user_id=10002)
        scope = build_music_selection_scope(bot, event)
        app.save_selection("10001", [dict(song, type="kuwo") for song in _songs(1, 2)], "kuwo", scope=scope)
        app.save_selection("10002", [dict(song, type="kuwo") for song in _songs(9, 2)], "kuwo", scope=scope)
        owner_before = app.get_selection("10001", scope=scope)
        actor_before = app.get_selection("10002", scope=scope)
        module = handlers(app)
        now[0] = 200.0
        with self.assertRaises(Finished):
            await module.music_select_cmd_(bot, event, command_arg("10001:2"))
        sent_bot, sent_event, song = module.send_song_rich.await_args.args
        self.assertIs(sent_bot, bot)
        self.assertIs(sent_event, event)
        self.assertEqual(song["id"], "2")
        self.assertEqual(app.get_selection("10001", scope=scope), owner_before)
        self.assertEqual(app.get_selection("10002", scope=scope), actor_before)

    async def test_self_selection_accepts_numeric_and_explicit_owner_command_arguments(self):
        for text, argument in [("选歌1", "1"), ("/选歌 1", "1"), ("播放歌曲 10001:1", "10001:1")]:
            app, _ = setup([])
            bot, event = fixture_bot(), group_event(text=text)
            scope = build_music_selection_scope(bot, event)
            app.save_selection("10001", [dict(song, type="kuwo") for song in _songs(1, 2)], "kuwo", scope=scope)
            module = handlers(app)
            with self.subTest(text=text), self.assertRaises(Finished):
                await module.music_select_cmd_(bot, event, command_arg(argument))
            self.assertEqual(module.send_song_rich.await_args.args[2]["id"], "1")

    async def test_invalid_expired_and_other_scope_selections_never_deliver(self):
        for argument, other_group, now_value, expected in [("10001:0", False, 100, "序号超出范围"),
                ("10001:3", False, 100, "序号超出范围"), ("10001:１", False, 100, "格式错误"),
                ("10001:1", True, 100, "当前会话没有"), ("10001:1", False, 220, "已超时")]:
            now = [100.0]
            app, _ = setup([], now=now)
            bot, owner = fixture_bot(), group_event()
            scope = build_music_selection_scope(bot, owner)
            app.save_selection("10001", _songs(1, 2), "kuwo", scope=scope)
            event = group_event(user_id=10002, group_id=20002 if other_group else 20001)
            module = handlers(app)
            now[0] = now_value
            with self.subTest(argument=argument, other_group=other_group, time=now_value):
                with self.assertRaises(Finished):
                    await module.music_select_cmd_(bot, event, command_arg(argument))
                module.send_song_rich.assert_not_awaited()
                self.assertIn(expected, module.handle_send.await_args.args[2])
                if "序号" in expected:
                    kwargs = module.handle_send.await_args.kwargs
                    self.assertEqual(unquote(kwargs["v1"]), "选歌 10001:1")
                    self.assertEqual(unquote(kwargs["v2"]), "选歌 10001:2")

    async def test_search_and_paging_links_keep_owner_and_use_actor_current_scope(self):
        app, _ = setup([(TX, Response({"data": [dict(song, type="qq") for song in _songs(1, 3)]}))])
        app.set_config("page_size", "1")
        bot, event = fixture_bot(), group_event(text="QQ点歌 原曲")
        scope = build_music_selection_scope(bot, event)
        module = handlers(app)
        with self.assertRaises(Finished):
            await module.music_search_cmd_(bot, event, command_arg("原曲"), ("QQ点歌",))
        self.assertIn("选歌 10001:1", unquote(module.handle_send.await_args.args[2]))
        self.assertEqual(module.handle_send.await_args.kwargs["keyboard_rows"][0][0], ("选歌1", "选歌 10001:1"))
        page_event = group_event(text="点歌下一页")
        with self.assertRaises(Finished):
            await module.music_page_cmd_(bot, page_event)
        self.assertIn("选歌 10001:2", unquote(module.handle_send.await_args.args[2]))
        self.assertEqual(app.get_selection("10001", scope=scope)["page"], 2)
        for actor, group in [(10002, 20001), (10001, 20002)]:
            with self.assertRaises(Finished):
                await module.music_page_cmd_(bot, group_event(actor, group, "点歌下一页"))
            self.assertIn("当前没有可翻页", module.handle_send.await_args.args[2])
            self.assertEqual(app.get_selection("10001", scope=scope)["page"], 2)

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
