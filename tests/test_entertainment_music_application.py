from __future__ import annotations

import unittest

from nonebot_plugin_xiuxian_2.features.entertainment.external_query import EntertainmentExternalQueryProvider
from nonebot_plugin_xiuxian_2.features.entertainment.music_application import (
    MUSIC_SEARCH_RESPONSE_MAX_BYTES,
    MUSIC_SEARCH_TOTAL_BUDGET_SECONDS,
    EntertainmentMusicApplication,
    MusicSelectionScope, music_selection_command, parse_music_selection,
)


def _songs(start: int, count: int) -> list[dict[str, object]]:
    return [
        {
            "songid": str(index),
            "title": f"Song {index}",
            "author": f"Artist {index}",
            "url": f"https://cdn.invalid/{index}.mp3",
            "pic": f"http://img.invalid/{index}.jpg",
            "link": f"https://music.invalid/{index}",
            "type": "netease",
            "lrc": f"[00:01.00]line {index}",
        }
        for index in range(start, start + count)
    ]


class _ExternalQueries:
    def __init__(self, responses, *, now=None, advance=0.0):
        self.responses = list(responses)
        self.now = now
        self.advance = advance
        self.calls: list[tuple[str, dict, dict]] = []

    def post_form_json(self, url, data, **kwargs):
        self.calls.append((url, data, kwargs))
        if self.now is not None:
            self.now[0] += self.advance
        return self.responses.pop(0)


class EntertainmentMusicApplicationTests(unittest.TestCase):
    def test_search_is_paged_deduplicated_and_returns_bounded_song_dtos(self):
        queries = _ExternalQueries(
            [
                {"data": _songs(1, 10)},
                {"data": _songs(11, 10)},
                {"data": _songs(21, 2)},
            ]
        )
        app = EntertainmentMusicApplication(queries)  # type: ignore[arg-type]
        app.set_config("song_limit", "21")

        # Legacy platforms retain their existing paging contract.
        songs = app.search("track", "kuwo")

        self.assertEqual(len(songs), 21)
        self.assertEqual([call[1]["page"] for call in queries.calls], [1, 2, 3])
        self.assertTrue(
            all(call[2]["max_bytes"] == MUSIC_SEARCH_RESPONSE_MAX_BYTES for call in queries.calls)
        )
        self.assertTrue(all(call[2]["timeout"] <= 5 for call in queries.calls))
        self.assertTrue(
            all(call[2]["total_timeout"] <= MUSIC_SEARCH_TOTAL_BUDGET_SECONDS for call in queries.calls)
        )
        self.assertEqual(songs[0]["cover_url"], "https://img.invalid/1.jpg")
        self.assertNotIn("raw", songs[0])

    def test_search_stops_starting_pages_after_total_budget(self):
        now = [0.0]
        queries = _ExternalQueries(
            [{"data": _songs(1 + page * 10, 10)} for page in range(5)],
            now=now,
            advance=11.0,
        )
        app = EntertainmentMusicApplication(queries, clock=lambda: now[0])  # type: ignore[arg-type]

        songs = app.search("track", "kuwo")

        self.assertEqual(len(songs), 20)
        self.assertEqual(len(queries.calls), 2)
        self.assertEqual(queries.calls[-1][2]["timeout"], 5.0)
        self.assertEqual(queries.calls[-1][2]["total_timeout"], 9.0)
        self.assertLessEqual(len(queries.calls) * 11, MUSIC_SEARCH_TOTAL_BUDGET_SECONDS + 2)

    def test_config_is_bounded_and_platform_aliases_are_preserved(self):
        app = EntertainmentMusicApplication(_ExternalQueries([]))  # type: ignore[arg-type]

        self.assertEqual(app.detect_platform("网易云点歌"), "netease")
        self.assertEqual(app.detect_platform("QQ点歌"), "qq")
        self.assertEqual(app.detect_platform("全民K歌"), "kg")
        self.assertEqual(app.detect_platform("点歌", fallback="qq"), "qq")
        self.assertEqual(app.set_config("song_limit", "51")[0], False)
        self.assertEqual(app.set_config("page_size", "0")[0], False)
        self.assertEqual(app.set_config("default_platform", "unknown")[0], False)
        self.assertEqual(app.set_config("api_base", "file:///tmp/music")[0], False)
        self.assertEqual(app.set_config("api_base", "https://example.invalid/api/")[0], True)
        self.assertEqual(app.load_config()["api_base"], "https://example.invalid/api/")

    def test_selection_cache_is_bounded_and_pages_are_clamped(self):
        now = [100.0]
        app = EntertainmentMusicApplication(
            _ExternalQueries([]),  # type: ignore[arg-type]
            clock=lambda: now[0],
            max_sessions=2,
        )
        app.set_config("page_size", "1")
        songs = _songs(1, 2)

        app.save_selection("u1", songs, "netease")
        app.save_selection("u2", songs, "netease")
        self.assertIsNotNone(app.get_selection("u1"))
        app.save_selection("u3", songs, "netease")

        self.assertIsNone(app.get_selection("u2"))
        page = app.set_selection_page("u1", 99)
        self.assertEqual(page["page"], 2)
        page["songs"].clear()
        self.assertEqual(len(app.get_selection("u1")["songs"]), 2)

    def test_selection_expires_lazily_and_selecting_refreshes_ttl(self):
        now = [100.0]
        app = EntertainmentMusicApplication(
            _ExternalQueries([]),  # type: ignore[arg-type]
            clock=lambda: now[0],
        )
        app.save_selection("u1", _songs(1, 2), "netease")
        now[0] = 200.0

        selected = app.select_song("u1", 1)
        self.assertEqual(selected["name"], "Song 1")
        now[0] = 300.0
        self.assertIsNotNone(app.get_selection("u1"))
        now[0] = 321.0
        self.assertIsNone(app.get_selection("u1"))

    def test_owner_openid_and_legacy_numeric_arguments_are_compatible_and_bounded(self):
        for owner in ("123456", "A1b_opaque-OPENID"):
            with self.subTest(owner=owner):
                self.assertEqual(music_selection_command(owner, 1), f"选歌 {owner}:1")
                self.assertEqual(parse_music_selection(f" {owner}:1 ", "actor"), (owner, 1))
                self.assertEqual(parse_music_selection("1", owner), (owner, 1))
                self.assertEqual(parse_music_selection("001", owner), (owner, 1))
        for argument in ("", ":1", "a:b:1", "a b:1", "a\n:1", "a:１", "a:-1",
                         "a:1.0", "a:1 extra", "a:1000", "a" * 513 + ":1"):
            with self.subTest(argument=argument):
                with self.assertRaises(ValueError):
                    parse_music_selection(argument, "actor")

    def test_same_owner_sessions_are_isolated_by_transport_conversation_and_legacy_scope(self):
        app = EntertainmentMusicApplication(_ExternalQueries([]))
        scopes = [MusicSelectionScope("OneBot V11", "bot", "group", "group"),
                  MusicSelectionScope("QQ", "bot", "group", "group"),
                  MusicSelectionScope("OneBot V11", "other-bot", "group", "group"),
                  MusicSelectionScope("OneBot V11", "bot", "group", "other-group"),
                  MusicSelectionScope("OneBot V11", "bot", "private", "owner", "owner"),
                  MusicSelectionScope("OneBot V11", "bot", "channel_group", "group"),
                  MusicSelectionScope("OneBot V11", "bot", "channel_private", "guild", "owner"),
                  None]
        for index, scope in enumerate(scopes, 1):
            app.save_selection("owner", _songs(index, 1), "netease", scope=scope)
        for index, scope in enumerate(scopes, 1):
            self.assertEqual(app.select_song("owner", 1, scope=scope)["id"], str(index))
        unknown = MusicSelectionScope("QQ", "unknown", "group", "group")
        self.assertIsNone(app.get_selection("owner", scope=unknown))
        self.assertIsNone(app.set_selection_page("owner", 2, scope=unknown))
        self.assertIsNone(app.select_song("actor", 1, scope=unknown, owner_id="owner"))

    def test_group_shared_selection_preserves_owner_page_ttl_and_actor_results(self):
        now = [100.0]
        app = EntertainmentMusicApplication(_ExternalQueries([]), clock=lambda: now[0])
        scope = MusicSelectionScope("QQ", "bot", "group", "group-openid")
        app.set_config("page_size", "1")
        app.save_selection("owner-openid", _songs(1, 2), "netease", scope=scope)
        app.save_selection("actor-openid", _songs(9, 2), "netease", scope=scope)
        before = app.set_selection_page("owner-openid", 2, scope=scope)
        actor_before = app.get_selection("actor-openid", scope=scope)
        now[0] = 200.0
        selected = app.select_song("actor-openid", 1, scope=scope, owner_id="owner-openid")
        self.assertEqual(selected["id"], "1")
        selected["name"] = "changed copy"
        self.assertEqual(app.get_selection("owner-openid", scope=scope), before)
        self.assertEqual(app.get_selection("actor-openid", scope=scope), actor_before)
        for index in (0, -1, 3, 999):
            self.assertIsNone(app.select_song("owner-openid", index, scope=scope))
            self.assertEqual(app.get_selection("owner-openid", scope=scope), before)
        now[0] = 220.0
        self.assertIsNone(app.select_song("actor-openid", 1, scope=scope, owner_id="owner-openid"))
        self.assertIsNone(app.set_selection_page("owner-openid", 1, scope=scope))
        self.assertIsNone(app.get_selection("owner-openid", scope=scope))

    def test_private_and_legacy_selection_never_allow_another_actor_or_owner(self):
        app = EntertainmentMusicApplication(_ExternalQueries([]))
        for scene in ("private", "channel_private"):
            scope = MusicSelectionScope("QQ", "bot", scene, "chat", "owner")
            app.save_selection("owner", _songs(1, 2), "netease", scope=scope)
            self.assertIsNone(app.select_song("actor", 1, scope=scope, owner_id="owner"))
            self.assertIsNone(app.get_selection("actor", scope=scope))
            with self.assertRaises(ValueError):
                app.save_selection("actor", _songs(1, 2), "netease", scope=scope)
            self.assertEqual(app.select_song("owner", 2, scope=scope)["id"], "2")
        app.save_selection("owner", _songs(1, 2), "netease")
        self.assertIsNone(app.select_song("actor", 1, owner_id="owner"))


if __name__ == "__main__":
    unittest.main()
