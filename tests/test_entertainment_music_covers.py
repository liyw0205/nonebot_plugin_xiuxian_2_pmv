from __future__ import annotations

import unittest

from nonebot_plugin_xiuxian_2.features.entertainment.music_sources import NET_DETAIL, MusicSourceRouter
from nonebot_plugin_xiuxian_2.features.entertainment.presentation.mod.music_utils import build_song_markdown_text
from tests.test_entertainment_music_sources import (
    GD, NET_SEARCH, NET_URL_V1, VKEYS, Response, audio, net_row as source_row, setup,
)


def net_row(song_id="478507889"):
    return source_row(song_id, cover="")


class MusicCoverTests(unittest.TestCase):
    def test_gd_pic_id_survives_search_session_page_and_selected_resolution(self):
        rows = [{**net_row(str(i)), "pic_id": str(109951163699673300 + i)} for i in range(1, 31)]
        app, http = setup([(GD, Response(rows)),
                           (NET_DETAIL, Response({"code": 200, "songs": []})),
                           (NET_URL_V1, Response({"data": [{"id": 12, "code": 404, "url": None}]})),
                           (GD, Response({"url": "https://cdn.invalid/12.mp3"})),
                           ("https://cdn.invalid/12.mp3", audio()),
                           (GD, Response({"url": "https://img.invalid/12.jpg"}))])
        songs = app.search("起风了")
        self.assertEqual(len(songs), 30)
        self.assertEqual(len(http.calls), 2)
        app.save_selection("fixture-user", songs, "netease")
        self.assertEqual(app.set_selection_page("fixture-user", 2)["page"], 2)
        selected = app.select_song("fixture-user", 12)
        self.assertEqual(selected["pic_id"], rows[11]["pic_id"])
        result = app.resolve_song(selected)
        self.assertEqual((result["id"], result["source"], result["cover_url"]),
                         ("12", "gd", "https://img.invalid/12.jpg"))
        self.assertEqual(http.calls[-1][2]["params"],
                         {"types": "pic", "source": "netease", "id": rows[11]["pic_id"], "size": 300})
        self.assertLessEqual(sum(http.calls[-1][2]["timeout"]), 1.5)
        self.assertIn("https://img.invalid/12.jpg", build_song_markdown_text(
            result["name"], result["artists"], cover_url=result["cover_url"]))
        self.assertEqual(len(http.calls), 6)
        self.assertFalse(http.steps)
        self.assertTrue(all(response.closed for response in http.responses))

    def test_existing_gd_cover_skips_optional_request_even_with_pic_id(self):
        app, http = setup([(GD, Response([{**net_row(), "pic_id": "123", "pic": "https://img.invalid/existing.jpg"}])),
                           (NET_URL_V1, Response({"data": [{"id": 478507889, "code": 404, "url": None}]})),
                           (GD, Response({"url": "https://cdn.invalid/full"})),
                           ("https://cdn.invalid/full", audio())])
        result = app.resolve_song(app.search("卡农")[0])
        self.assertEqual(result["cover_url"], "https://img.invalid/existing.jpg")
        self.assertEqual(len(http.calls), 4)

    def test_missing_or_invalid_pic_id_does_not_request_or_invent_cover(self):
        for value in (None, "", "bad", "12/34", "1" * 129):
            with self.subTest(pic_id=value):
                app, http = setup([(GD, Response([{**net_row(), "pic_id": value}])),
                                   (NET_DETAIL, Response({"songs": []})),
                                   (NET_URL_V1, Response({"data": [{"id": 478507889, "code": 404, "url": None}]})),
                                   (GD, Response({"url": "https://cdn.invalid/full"})),
                                   ("https://cdn.invalid/full", audio())])
                result = app.resolve_song(app.search("卡农")[0])
                self.assertEqual(result["audio_url"], "https://cdn.invalid/full")
                self.assertEqual(result["cover_url"], "")
                self.assertEqual(len(http.calls), 5)

    def test_optional_cover_failures_never_retry_or_discard_verified_audio(self):
        cases = [TimeoutError(), Response({}), Response({"url": ""}),
                 Response({"url": "javascript:alert(1)"}), Response({"url": "//img.invalid/1.jpg"}),
                 Response({"url": "https://user:secret@img.invalid/1.jpg"}),
                 Response({"url": "https://img.invalid:bad/1.jpg"}),
                 Response({"url": "https://img.invalid/a\n.jpg"}), Response({"url": ["https://img.invalid/1.jpg"]}),
                 Response([]), Response(body=b"<html>error</html>"), Response(status=429),
                 Response(status=503), Response({"code": 500, "url": "https://img.invalid/1.jpg"}),
                 Response({}, headers={"Content-Length": str(16 * 1024 + 1)})]
        for response in cases:
            with self.subTest(response=type(response).__name__):
                app, http = setup([(GD, Response([{**net_row(), "pic_id": "123"}])),
                                   (NET_DETAIL, Response({"songs": []})),
                                   (NET_URL_V1, Response({"data": [{"id": 478507889, "code": 404, "url": None}]})),
                                   (GD, Response({"url": "https://cdn.invalid/full"})),
                                   ("https://cdn.invalid/full", audio()), (GD, response)])
                result = app.resolve_song(app.search("卡农")[0])
                self.assertEqual((result["audio_url"], result["cover_url"], result["resolved_source"]),
                                 ("https://cdn.invalid/full", "", "gd"))
                self.assertEqual(len(http.calls), 6)
                self.assertTrue(all(item.closed for item in http.responses))

    def test_official_album_variants_and_vkeys_cover_are_mapped_without_extra_io(self):
        for field in ("album", "al"):
            with self.subTest(field=field):
                app, http = setup([(GD, TimeoutError()), (NET_SEARCH, Response({"code": 200, "result": {
                    "songs": [{**net_row(), field: {"picUrl": "https://img.invalid/album.jpg"}}]}})),
                    (NET_URL_V1, Response({"data": [{"id": 478507889, "url": "https://cdn.invalid/full"}]})),
                    ("https://cdn.invalid/full", audio())])
                songs = app.search("卡农")
                app.save_selection("fixture-user", songs, "netease")
                result = app.resolve_song(app.select_song("fixture-user", 1))
                self.assertEqual(result["cover_url"], "https://img.invalid/album.jpg")
                self.assertEqual(len(http.calls), 4)
        for platform in ("netease", "qq"):
            self.assertEqual(MusicSourceRouter._candidate(
                {"id": "12", "cover": "https://img.invalid/vkeys.jpg"}, "vkeys", platform, "原曲", 1
            )["cover_url"], "https://img.invalid/vkeys.jpg")

    def test_fallback_merges_matching_resolver_or_catalog_cover(self):
        for cover_stage in ("catalog", "resolve"):
            with self.subTest(stage=cover_stage):
                row = {**net_row(), "cover": "https://img.invalid/fallback.jpg"}
                app, http = setup([(GD, Response([{**net_row(), "pic_id": "123"}])),
                    (NET_DETAIL, Response({"songs": []})),
                    (NET_URL_V1, TimeoutError()), (GD, TimeoutError()),
                    (VKEYS + "netease", Response({"data": [row if cover_stage == "catalog" else net_row()]})),
                    (VKEYS + "netease", Response({"data": {
                        **(row if cover_stage == "resolve" else net_row()), "url": "https://cdn.invalid/full"}})),
                    ("https://cdn.invalid/full", audio())])
                result = app.resolve_song(app.search("卡农")[0])
                self.assertEqual((result["id"], result["resolved_source"], result["cover_url"]),
                                 ("478507889", "vkeys", "https://img.invalid/fallback.jpg"))
                self.assertEqual(len(http.calls), 7)

    def test_optional_cover_shares_remaining_audio_deadline(self):
        now = [0.0]
        app, http = setup([(GD, Response([{**net_row(), "pic_id": "123"}])),
                           (NET_DETAIL, Response({"songs": []})),
                           (NET_URL_V1, Response({"data": [{"id": 478507889, "code": 200, "url": "https://cdn.invalid/full"}]})),
                           ("https://cdn.invalid/full", audio())], now=now, advance=0)
        song = app.search("卡农")[0]
        http.advance = 8.95
        result = app.resolve_song(song)
        self.assertEqual(result["audio_url"], "https://cdn.invalid/full")
        self.assertEqual(result["cover_url"], "")
        self.assertEqual(len(http.calls), 4)


if __name__ == "__main__":
    unittest.main()
