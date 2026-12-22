from __future__ import annotations

import asyncio
import json
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from nonebot_plugin_xiuxian_2.adapters.nonebot import event_bridge, message_helpers
from nonebot_plugin_xiuxian_2.adapters.nonebot.delivery_transport import (
    configure_default_delivery_transport,
)
from nonebot_plugin_xiuxian_2.features.entertainment import music_sources
from nonebot_plugin_xiuxian_2.features.entertainment.music_sources import (
    GD, NET_DETAIL, NET_SEARCH, NET_URL_V1, MusicSourceRouter, _Budget,
)
from nonebot_plugin_xiuxian_2.features.entertainment.presentation.mod.music_utils import (
    build_song_list_page_text, build_song_markdown_text,
)
from nonebot_plugin_xiuxian_2.infrastructure.messaging.delivery import MessageDeliveryService
from tests.test_entertainment_music_sources import Response, audio, net_row, setup

configure_default_delivery_transport()


def _rows(count):
    return [{**net_row(str(i), cover=""), "pic_id": str(109951163699673300 + i),
             "name": f"原曲{i}", "url": f"https://audio.invalid/{i}"}
            for i in range(1, count + 1)]


def _detail(song_id, cover=None):
    return {"id": song_id, "name": "详情标题不参与匹配",
            "album": {"picUrl": cover if cover is not None else f"https://img.invalid/{song_id}.jpg"}}


class MusicListCoverTests(unittest.TestCase):
    def test_thirty_and_fifty_share_one_metadata_call_and_survive_saved_pages(self):
        for count in (30, 50):
            with self.subTest(count=count):
                rows = _rows(count)
                app, http = setup([(GD, Response(rows)), (NET_DETAIL, Response({
                    "code": 200, "songs": [_detail(i) for i in range(count, 0, -1)]}))])
                app.set_config("song_limit", str(count))
                songs = app.search("原曲")
                self.assertEqual(len(http.calls), 2)
                method, url, options = http.calls[1]
                self.assertEqual((method, url), ("GET", NET_DETAIL))
                self.assertEqual(json.loads(options["params"]["ids"]), [str(i) for i in range(1, count + 1)])
                self.assertEqual(options["headers"], {"Referer": "https://music.163.com/"})
                self.assertLessEqual(sum(options["timeout"]), 1.5)
                self.assertTrue(options["stream"])
                self.assertFalse(options["allow_redirects"])
                expected = [app._song_dto(MusicSourceRouter._candidate(
                    row, "gd", "netease", "原曲", i), "netease") for i, row in enumerate(rows, 1)]
                for i, song in enumerate(songs, 1):
                    self.assertEqual(song["cover_url"], f"https://img.invalid/{i}.jpg")
                    self.assertEqual({k: v for k, v in song.items() if k != "cover_url"},
                                     {k: v for k, v in expected[i - 1].items() if k != "cover_url"})
                app.save_selection("fixture-list", songs, "netease")
                for page in range(1, count // 10 + 1):
                    app.set_selection_page("fixture-list", page)
                    session = app.get_selection("fixture-list")
                    text, pages = build_song_list_page_text("网易云音乐", session["songs"],
                        session["page"], session["page_size"], markdown=True)
                    self.assertEqual(pages, count // 10)
                    for i in range((page - 1) * 10 + 1, page * 10 + 1):
                        self.assertIn(f"{i}. ![img #30px #30px](https://img.invalid/{i}.jpg)|[原曲{i}](mqqapi://", text)
                    session["songs"][0]["cover_url"] = "mutated fixture copy"
                    self.assertEqual(app.get_selection("fixture-list")["songs"][0]["cover_url"],
                                     "https://img.invalid/1.jpg")
                self.assertEqual(len(http.calls), 2)
                self.assertTrue(all(response.closed for response in http.responses))
                self.assertFalse(http.steps)

    def test_missing_mismatched_and_invalid_detail_rows_cannot_shift_covers(self):
        rows = _rows(6)
        invalid = ("javascript:alert(1)", "//img.invalid/x", "https://user:secret@img.invalid/x",
                   "https://img.invalid:bad/x", "https://img.invalid/a\n.jpg", ["https://img.invalid/x"])
        for cover in invalid:
            with self.subTest(cover=cover):
                detail = [_detail(6), _detail(99), _detail(2, cover), _detail(True),
                          _detail(3.0), _detail("４"), None, _detail("1")]
                app, http = setup([(GD, Response(rows)), (NET_DETAIL, Response({"songs": detail}))])
                songs = app.search("原曲")
                self.assertEqual([song["id"] for song in songs], [str(i) for i in range(1, 7)])
                self.assertEqual([song["cover_url"] for song in songs],
                    ["https://img.invalid/1.jpg", "", "", "", "", "https://img.invalid/6.jpg"])
                self.assertEqual(len(http.calls), 2)

    def test_only_missing_numeric_ids_are_requested_and_existing_cover_is_reused(self):
        rows = [{**net_row("1"), "pic": "https://img.invalid/existing.jpg"},
                *[{**net_row(value, cover=""), "pic_id": "123"}
                  for value in ("2", "bad", "１２", "-3", "0", "1" * 21)]]
        app, http = setup([(GD, Response(rows)), (NET_DETAIL, Response({"songs": [_detail(2)]}))])
        songs = app.search("原曲")
        self.assertEqual(json.loads(http.calls[1][2]["params"]["ids"]), ["2"])
        self.assertEqual(songs[0]["cover_url"], "https://img.invalid/existing.jpg")
        self.assertEqual(songs[1]["cover_url"], "https://img.invalid/2.jpg")
        self.assertTrue(all(not song["cover_url"] for song in songs[2:]))

    def test_existing_covers_need_no_metadata_and_qq_never_uses_netease_details(self):
        app, http = setup([(GD, Response([net_row("1"), net_row("2")]))])
        self.assertEqual(len(app.search("原曲")), 2)
        self.assertEqual(len(http.calls), 1)
        app, http = setup([(music_sources.TX, Response({"data": [
            {"songid": "1", "title": "QQ原曲", "pic": "https://img.invalid/qq.jpg"}]}))])
        self.assertEqual(app.search("原曲", "qq")[0]["cover_url"], "https://img.invalid/qq.jpg")
        self.assertEqual(len(http.calls), 1)

    def test_optional_failures_keep_search_success_without_retry_or_audio_requests(self):
        cases = [TimeoutError(), Response(status=429), Response(status=503), Response(body=b"bad"),
                 Response([]), Response({"songs": {}}), Response({"code": 500, "songs": []}),
                 Response({}, headers={"Content-Length": str(256 * 1024 + 1)}),
                 Response(body=b" " * (256 * 1024 + 1))]
        for broken in cases:
            with self.subTest(response=type(broken).__name__):
                app, http = setup([(GD, Response(_rows(30))), (NET_DETAIL, broken)])
                songs = app.search("原曲")
                self.assertEqual(len(songs), 30)
                self.assertTrue(all(not song["cover_url"] for song in songs))
                self.assertEqual([call[1] for call in http.calls], [GD, NET_DETAIL])
                self.assertFalse(http.steps)
                self.assertTrue(all(response.closed for response in http.responses))

    def test_short_cover_deadline_and_remaining_search_budget_are_enforced(self):
        now = [0.0]

        class SlowDetail(Response):
            def iter_content(self, chunk_size):
                now[0] += 1.6
                yield self.body

        app, http = setup([(GD, Response(_rows(2))),
                           (NET_DETAIL, SlowDetail({"songs": [_detail(1), _detail(2)]}))], now=now)
        self.assertTrue(all(not song["cover_url"] for song in app.search("原曲")))
        self.assertTrue(http.responses[-1].closed)
        now[0] = 0
        app, http = setup([(GD, Response(_rows(2)))], now=now, advance=17.9)
        self.assertEqual(len(app.search("原曲")), 2)
        self.assertEqual(len(http.calls), 1)
        app, http = setup([], now=now)
        budget = _Budget(lambda: now[0])
        budget.calls = 10
        app._sources._optional_list_covers([MusicSourceRouter._candidate(
            _rows(1)[0], "gd", "netease", "原曲", 1)], budget)
        self.assertEqual(len(http.calls), 0)

    def test_cache_reuse_expiry_and_capacity_are_bounded_without_http_under_lock(self):
        now = [0.0]
        rows = _rows(2)
        app, http = setup([(GD, Response(rows)), (NET_DETAIL, Response({"songs": [_detail(1), _detail(2)]})),
                           (GD, Response(rows)), (GD, Response(rows)),
                           (NET_DETAIL, Response({"songs": [_detail(1), _detail(2)]}))], now=now)
        request = http.request

        def unlocked_request(method, url, **kwargs):
            acquired = app._sources._lock.acquire(blocking=False)
            self.assertTrue(acquired, "HTTP must not hold the shared state lock")
            if acquired:
                app._sources._lock.release()
            return request(method, url, **kwargs)

        http.request = unlocked_request
        first = app.search("原曲")
        self.assertEqual(app.search("不同用户相同歌"), [dict(song, keyword="不同用户相同歌") for song in first])
        self.assertEqual(len(http.calls), 3)
        now[0] = 901
        self.assertEqual(len(app.search("原曲")), 2)
        self.assertEqual(len(http.calls), 5)
        self.assertFalse(http.steps)
        with patch.object(music_sources, "_COVER_CACHE_SIZE", 3):
            http.steps.extend([(GD, Response(_rows(5))), (NET_DETAIL, Response({
                "songs": [_detail(i) for i in range(3, 6)]}))])
            self.assertEqual(len(app.search("原曲")), 5)
            self.assertEqual(list(app._sources._cover_cache), ["3", "4", "5"])

    def test_missing_cover_cache_and_failure_cooldown_expire_independently(self):
        now = [0.0]
        app, http = setup([(GD, Response(_rows(2))), (NET_DETAIL, Response({"songs": [_detail(1)]})),
                           (GD, Response(_rows(2))), (GD, Response(_rows(2))),
                           (NET_DETAIL, TimeoutError()), (GD, Response(_rows(2))),
                           (GD, Response(_rows(2))), (NET_DETAIL, Response({"songs": [_detail(2)]}))], now=now)
        app.search("原曲")
        app.search("原曲")
        self.assertEqual(len(http.calls), 3)
        now[0] = 46
        app.search("原曲")
        app.search("原曲")
        self.assertEqual(len(http.calls), 6)
        now[0] = 92
        songs = app.search("原曲")
        self.assertEqual([song["cover_url"] for song in songs],
                         ["https://img.invalid/1.jpg", "https://img.invalid/2.jpg"])
        self.assertEqual(json.loads(http.calls[-1][2]["params"]["ids"]), ["2"])
        self.assertFalse(http.steps)

    def test_official_search_missing_cover_uses_details_and_selected_big_cover_skips_gd_pic(self):
        app, http = setup([(GD, TimeoutError()),
            (NET_SEARCH, Response({"result": {"songs": _rows(2)}})),
            (NET_DETAIL, Response({"songs": [_detail(2), _detail(1)]})),
            (NET_URL_V1, Response({"data": [{"id": 2, "url": "https://audio.invalid/full"}]})),
            ("https://audio.invalid/full", audio())])
        songs = app.search("原曲")
        app.save_selection("fixture-list", songs, "netease")
        result = app.resolve_song(app.select_song("fixture-list", 2))
        self.assertEqual((result["id"], result["cover_url"], result["resolved_source"]),
                         ("2", "https://img.invalid/2.jpg", "official"))
        self.assertIn("![img #120px #120px](https://img.invalid/2.jpg)", build_song_markdown_text(
            result["name"], result["artists"], cover_url=result["cover_url"]))
        self.assertEqual(len(http.calls), 5)

    def test_saved_list_markdown_reaches_real_qq_segment_in_mock_delivery(self):
        app, http = setup([(GD, Response(_rows(30))), (NET_DETAIL, Response({
            "songs": [_detail(i) for i in range(30, 0, -1)]}))])
        app.save_selection("fixture-list", app.search("原曲"), "netease")
        app.set_selection_page("fixture-list", 2)
        session = app.get_selection("fixture-list")
        markdown, _ = build_song_list_page_text("网易云音乐", session["songs"], 2, 10, markdown=True)
        plain, _ = build_song_list_page_text("网易云音乐", session["songs"], 2, 10)
        bot = SimpleNamespace(self_id="fixture-bot", adapter=SimpleNamespace(get_name=lambda: "QQ"))
        event = SimpleNamespace(get_user_id=lambda: "fixture-user")
        config = SimpleNamespace(markdown_status=True, markdown_button_status=True,
                                 at_sender=False, message_optimization=False)
        delivery = MessageDeliveryService()
        captured = AsyncMock()
        with (patch.object(message_helpers, "XiuConfig", return_value=config),
              patch.object(message_helpers, "get_chat_scene", return_value="group"),
              patch.object(message_helpers, "get_real_id_async", new=AsyncMock(return_value="fixture-open")),
              patch.object(message_helpers, "delivery_service", delivery),
              patch.object(delivery, "reply", captured),
              patch("nonebot_plugin_xiuxian_2.adapters.nonebot.delivery_transport.is_qq_bot", return_value=True),
              patch.object(event_bridge.CompatMessageSegment, "_is_qq_bot", return_value=True)):
            result = asyncio.run(message_helpers.handle_send(bot, event, markdown, native_markdown=True,
                fallback_msg=plain, keyboard_rows=[[("选歌12", "选歌 12"), ("点歌帮助", "点歌帮助")]]))
        self.assertTrue(result)
        captured.assert_awaited_once()
        segments = captured.call_args.args[2]
        segment = next(segment for segment in segments if segment.type == "markdown")
        self.assertIsInstance(segment, event_bridge.QQMessageSegment)
        payload = segment.data["markdown"].model_dump(exclude_none=True)
        content = payload["content"]
        for i in range(11, 21):
            self.assertIn(f"{i}. ![img #30px #30px](https://img.invalid/{i}.jpg)|[原曲{i}](mqqapi://", content)
        self.assertEqual(content.count("![img #30px #30px]"), 10)
        self.assertNotIn("![img", plain)
        self.assertEqual(len(http.calls), 2)
        print("MUSIC_LIST_QQ_PAYLOAD " + json.dumps(payload, ensure_ascii=False))


if __name__ == "__main__":
    unittest.main()
