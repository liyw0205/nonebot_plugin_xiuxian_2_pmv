from __future__ import annotations

import unittest

from nonebot_plugin_xiuxian_2.features.entertainment.music_duration import (
    duration_progress, source_duration, valid_duration_seconds,
)
from nonebot_plugin_xiuxian_2.features.entertainment.presentation.mod.music_utils import (
    build_song_markdown_text, build_song_plain_text,
)
from tests.test_entertainment_music_sources import GD, NET_SEARCH, NET_URL_V1, Response, audio, setup


class MusicDurationTests(unittest.TestCase):
    def test_verified_field_units_and_vkeys_dates_are_not_durations(self):
        self.assertEqual(source_duration({"interval": 50}, "official", "qq"), 50)
        self.assertEqual(source_duration({"duration": 300751}, "official", "netease"), 300)
        self.assertEqual(source_duration({"time": 300751}, "official", "netease", stage="resolve"), 300)
        for platform in ("qq", "netease"):
            with self.subTest(platform=platform):
                self.assertEqual(source_duration({"interval": "5分12秒", "time": "2017-03-23"}, "vkeys", platform), 312)
                self.assertIsNone(source_duration({"time": "2017-03-23"}, "vkeys", platform))
        self.assertIsNone(source_duration({"url": "audio", "br": 128, "size": 5000000}, "gd", "netease"))
        self.assertIsNone(source_duration({"lrc": "[05:00.00]end"}, "txqq", "qq"))
        self.assertIsNone(source_duration({"time": "2026-12-01 02:46:54"}, "official", "netease", stage="resolve"))

    def test_missing_nonfinite_negative_and_malformed_values_are_omitted(self):
        bad = (None, 0, -1, float("nan"), float("inf"), True, "205", {}, [], 10**1000)
        for value in bad:
            with self.subTest(value_type=type(value).__name__):
                self.assertIsNone(valid_duration_seconds(value))
                self.assertEqual(duration_progress(value), "")
                self.assertIsNone(source_duration({"duration": value}, "official", "netease"))
        for value in ("", "NaN", "5分99秒", "-1分0秒", "2017-03-23", "5:00", "9999分0秒", 300):
            with self.subTest(interval=value):
                self.assertIsNone(source_duration({"interval": value}, "vkeys", "qq"))

    def test_duration_survives_actual_search_dto_session_page_selection_and_resolution(self):
        rows = [{"id": i, "name": "卡农", "duration": 300751,
                 "album": {"picUrl": "https://img.invalid/album.jpg"}} for i in range(1, 22)]
        app, http = setup([(GD, TimeoutError()), (NET_SEARCH, Response({"code": 200, "result": {"songs": rows}})),
                           (NET_URL_V1, Response({"code": 200, "data": [{"id": 12, "code": 200, "url": "https://cdn.invalid/12", "time": 300751, "freeTrialInfo": None}]})),
                           ("https://cdn.invalid/12", audio())])
        app.set_config("song_limit", "21")
        songs = app.search("卡农")
        app.save_selection("fixture-user", songs, "netease")
        page = app.set_selection_page("fixture-user", 2)
        selected = app.select_song("fixture-user", 12)
        self.assertEqual(page["page"], 2)
        self.assertEqual((selected["id"], selected["duration_seconds"]), ("12", 300))
        resolved = app.resolve_song(selected)
        self.assertEqual((resolved["id"], resolved["duration_seconds"]), ("12", 300))
        self.assertEqual(len(http.calls), 4)
        self.assertEqual(http.calls[2][2]["params"]["ids"], "[12]")

    def test_plain_and_markdown_progress_is_fixed_after_artist_only_with_valid_duration(self):
        expected = "00:00 ───────── 03:25"
        for builder, artist_line in ((build_song_plain_text, "歌手：原演唱者"),
                                     (build_song_markdown_text, "> **歌手**：原演唱者")):
            with self.subTest(builder=builder.__name__):
                rendered = builder("原曲", "原演唱者", duration_seconds=205)
                lines = rendered.splitlines()
                self.assertEqual(lines[lines.index(artist_line) + 1], expected)
                self.assertEqual(rendered.count(expected), 1)
                for value in (None, 0, -1, float("nan"), "2017-03-23"):
                    self.assertNotIn("─────────", builder("原曲", "原演唱者", duration_seconds=value))


if __name__ == "__main__":
    unittest.main()
