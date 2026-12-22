from __future__ import annotations

import io
import json
import unittest

from nonebot_plugin_xiuxian_2.features.entertainment.external_query import EntertainmentExternalQueryProvider
from nonebot_plugin_xiuxian_2.features.entertainment.music_application import EntertainmentMusicApplication
from nonebot_plugin_xiuxian_2.features.entertainment.music_sources import (
    GD, NET_SEARCH, NET_URL_V1, QQ_SEARCH, QQ_URL, TX, VKEYS,
    MUSIC_BUDGET_SECONDS, MusicSourceError, MusicSourceRouter, _Budget,
)


class Response:
    def __init__(self, payload=None, *, status=200, body=None, mime="application/json", headers=None):
        self.status_code = status
        self.body = json.dumps(payload).encode() if body is None else body
        self.headers = {"Content-Type": mime, **(headers or {})}
        self.raw = io.BytesIO(self.body)
        self.closed = False

    def iter_content(self, chunk_size):
        yield self.body

    def close(self):
        self.closed = True


def audio(*, status=206, mime="audio/mpeg", body=b"ID3" + b"x" * 4096):
    return Response(status=status, body=body, mime=mime)


class Transport:
    def __init__(self, steps, *, now=None, advance=0):
        self.steps = list(steps)
        self.calls = []
        self.responses = []
        self.now, self.advance = now, advance

    def request(self, method, url, **kwargs):
        assert kwargs.get("check_status") is False, "router must own HTTP status and response closure"
        self.calls.append((method, url, kwargs))
        if self.now is not None:
            self.now[0] += self.advance
        expected, result = self.steps.pop(0)
        assert url == expected, (url, expected)
        if isinstance(result, Exception):
            raise result
        self.responses.append(result)
        return result


def setup(steps, **kwargs):
    transport = Transport(steps, **kwargs)
    clock = (lambda: kwargs["now"][0]) if "now" in kwargs else __import__("time").monotonic
    app = EntertainmentMusicApplication(EntertainmentExternalQueryProvider(http_client=transport), clock=clock)
    return app, transport


def net_row(song_id="478507889", *, cover="https://img.invalid/search.jpg"):
    return {"id": song_id, "name": "卡农", "artist": ["原演奏者"], "pic": cover}


def net_url_row(song_id="12", *, url="https://cdn.invalid/2.mp3", code=200, trial=None, time=300751):
    return {"id": int(song_id), "url": url, "code": code, "freeTrialInfo": trial, "time": time}


def qq_row(song_id="12", mid="mid12"):
    return {"id": song_id, "mid": mid, "song": "起风了", "singer": "原演唱者"}


class MusicSourceTests(unittest.TestCase):
    def test_netease_search_does_not_use_broken_txqq_or_resolve_candidates(self):
        app, http = setup([(GD, Response([net_row()]))])
        songs = app.search("卡农")
        self.assertEqual((songs[0]["platform"], songs[0]["source"]), ("netease", "gd"))
        self.assertEqual(songs[0]["audio_url"], "")
        self.assertEqual(http.calls[0][2]["params"]["types"], "search")
        self.assertLessEqual(http.calls[0][2]["timeout"][1], 5.0)
        self.assertEqual(len(http.calls), 1)
        self.assertEqual(http.retries, 0)

    def test_qq_business_failure_falls_back_to_vkeys_search_only(self):
        app, http = setup([(TX, Response({"code": 404, "data": "", "error": "not found"})),
                           (VKEYS + "tencent", Response({"code": 200, "data": [qq_row()]}))])
        songs = app.search("起风了", "qq")
        self.assertEqual(songs[0]["mid"], "mid12")
        self.assertEqual(http.calls[0][2]["data"]["type"], "qq")
        self.assertNotIn("choose", http.calls[1][2]["params"])

    def test_custom_api_failure_cannot_disable_builtin_fallback(self):
        app, http = setup([("https://custom.invalid/", TimeoutError()), (GD, Response([net_row()]))])
        app.set_config("api_base", "https://custom.invalid/")
        self.assertEqual(app.search("卡农")[0]["source"], "gd")
        self.assertEqual(len(http.calls), 2)

    def test_empty_catalog_queries_backup_but_all_failures_are_not_empty(self):
        app, http = setup([(GD, Response([])),
                           (NET_SEARCH, Response({"code": 200, "result": {"songs": [net_row()]}}))])
        self.assertEqual(app.search("卡农")[0]["source"], "official")
        self.assertEqual(len(http.calls), 2)
        app, _ = setup([(GD, TimeoutError()), (NET_SEARCH, Response({"code": 503})),
                        (VKEYS + "netease", Response(body=b"<html>broken</html>"))])
        with self.assertRaises(MusicSourceError) as raised:
            app.search("卡农")
        self.assertEqual(raised.exception.reason, "unavailable")

    def test_genuinely_empty_search_is_empty_after_all_catalogs(self):
        app, http = setup([(GD, Response([])), (NET_SEARCH, Response({"result": {"songs": []}})),
                           (VKEYS + "netease", Response({"code": 200, "data": []}))])
        self.assertEqual(app.search("不存在的歌"), [])
        self.assertEqual(len(http.calls), 3)

    def test_source_errors_are_bounded_and_cooldown_is_thread_safe_state(self):
        now = [0.0]
        app, http = setup([(GD, TimeoutError()), (NET_SEARCH, TimeoutError()),
                           (VKEYS + "netease", TimeoutError()), (GD, Response([net_row()]))], now=now)
        for _ in range(2):
            with self.assertRaises(MusicSourceError):
                app.search("卡农")
        self.assertEqual(len(http.calls), 3)
        now[0] = 46
        self.assertTrue(app.search("卡农"))
        self.assertEqual(len(http.calls), 4)

    def test_json_http_429_5xx_oversize_wrong_type_and_malformed_fallback(self):
        cases = [Response(status=429), Response(status=503), Response(body=b"bad json"),
                 Response("wrong root"), Response([{}]), Response([None, "bad row"]),
                 Response({}, headers={"Content-Length": str(600 * 1024)})]
        for broken in cases:
            with self.subTest(status=broken.status_code, body=broken.body[:20]):
                app, http = setup([(GD, broken), (NET_SEARCH, Response({"result": {"songs": [net_row()]}}))])
                self.assertEqual(app.search("卡农")[0]["source"], "official")
                self.assertTrue(all(response.closed for response in http.responses))

    def test_wrong_platform_response_never_becomes_a_requested_platform_song(self):
        app, http = setup([(TX, Response({"data": [{"type": "netease", "songid": "12", "title": "同名歌"}]})),
                           (VKEYS + "tencent", Response({"data": [qq_row()]}))])
        result = app.search("同名歌", "qq")
        self.assertEqual((result[0]["platform"], result[0]["source"]), ("qq", "vkeys"))
        self.assertEqual(len(http.calls), 2)

    def test_all_sources_share_deadline_no_call_starts_after_budget(self):
        now = [0.0]
        app, http = setup([(GD, TimeoutError()), (NET_SEARCH, TimeoutError())], now=now,
                          advance=MUSIC_BUDGET_SECONDS / 2 + 1)
        with self.assertRaises(MusicSourceError) as raised:
            app.search("卡农")
        self.assertEqual(raised.exception.reason, "budget")
        self.assertEqual(len(http.calls), 2)
        for _, _, options in http.calls:
            self.assertLessEqual(sum(options["timeout"]), MUSIC_BUDGET_SECONDS)
            self.assertTrue(options["stream"])

    def test_public_source_timeout_allows_slow_read_within_shared_budget(self):
        connect, read = _Budget(lambda: 0.0).timeout()
        self.assertLessEqual(connect, 3.0)
        self.assertGreaterEqual(read, 9.5)
        self.assertLessEqual(connect + read, MUSIC_BUDGET_SECONDS)

    def test_selected_identity_survives_dto_pages_and_ttl_then_only_it_is_resolved(self):
        sample = audio()
        app, http = setup([(GD, Response([net_row("1"), net_row("2")])),
                           (NET_URL_V1, Response({"data": [net_url_row("2")]})),
                           ("https://cdn.invalid/2.mp3", sample)])
        songs = app.search("卡农")
        app.set_config("page_size", "1")
        app.save_selection("isolated-user", songs, "netease")
        page = app.set_selection_page("isolated-user", 2)
        selected = app.select_song("isolated-user", 2)
        self.assertEqual(selected, page["songs"][1])
        self.assertEqual((selected["source"], selected["keyword"], selected["song_id"]), ("gd", "卡农", "2"))
        resolved = app.resolve_song(selected)
        self.assertEqual((resolved["id"], resolved["name"], resolved["artists"]),
                         (selected["id"], selected["name"], selected["artists"]))
        self.assertEqual(http.calls[1][2]["params"]["ids"], "[2]")
        self.assertEqual(http.calls[1][2]["params"]["level"], "standard")
        self.assertEqual(sample.raw.tell(), 512)
        self.assertTrue(sample.closed)
        self.assertEqual(http.calls[2][2]["headers"]["Range"], "bytes=0-511")

    def test_more_than_ten_results_keep_song_limit_and_only_resolve_page_two_selection(self):
        app, http = setup([(GD, Response([net_row(str(i)) for i in range(1, 22)])),
                           (NET_URL_V1, Response({"data": [net_url_row("12", url="https://cdn.invalid/12")]})),
                           ("https://cdn.invalid/12", audio())])
        app.set_config("song_limit", "21")
        songs = app.search("卡农")
        self.assertEqual(len(songs), 21)
        self.assertEqual(http.calls[0][2]["params"]["count"], 21)
        app.save_selection("fixture-user", songs, "netease")
        page = app.set_selection_page("fixture-user", 2)
        self.assertEqual((page["page"], page["page_size"]), (2, 10))
        selected = app.select_song("fixture-user", 12)
        self.assertEqual(selected["id"], "12")
        self.assertEqual(app.resolve_song(selected)["id"], "12")
        self.assertEqual(http.calls[1][2]["params"]["ids"], "[12]")
        self.assertEqual(len(http.calls), 3)

    def test_txqq_paging_preserves_default_thirty_and_deduplicates(self):
        rows = lambda start, end: [{"songid": str(i), "title": f"Song {i}"} for i in range(start, end)]
        app, http = setup([(TX, Response({"data": rows(1, 11)})),
                           (TX, Response({"data": rows(11, 21)})),
                           (TX, Response({"data": rows(21, 31)}))])
        songs = app.search("原曲", "qq")
        self.assertEqual(len(songs), 30)
        self.assertEqual([call[2]["data"]["page"] for call in http.calls], [1, 2, 3])
        self.assertEqual(songs[11]["source_index"], "12")
        app, http = setup([(TX, Response({"data": rows(1, 11)})),
                           (TX, Response({"data": rows(6, 16)})), (TX, Response({"data": []}))])
        self.assertEqual(len(app.search("原曲", "qq")), 15)
        self.assertEqual(len(http.calls), 3)

    def test_vkeys_backup_matches_twelfth_song_and_rechecks_choose_identity(self):
        catalog = [qq_row(str(i), f"mid{i}") for i in range(1, 26)]
        app, http = setup([(TX, TimeoutError()), (VKEYS + "tencent", Response({"data": catalog})),
                           (QQ_URL, Response({"req_0": {"data": {"midurlinfo": [{"songmid": "mid12", "purl": ""}]}}})),
                           (TX, TimeoutError()),
                           (VKEYS + "tencent", Response({"data": catalog})),
                           (VKEYS + "tencent", Response({"data": {**catalog[11], "url": "https://cdn.invalid/12"}})),
                           ("https://cdn.invalid/12", audio())])
        app.set_config("song_limit", "25")
        songs = app.search("原曲", "qq")
        self.assertEqual(len(songs), 25)
        app.save_selection("fixture-user", songs, "qq")
        self.assertEqual(app.set_selection_page("fixture-user", 2)["page"], 2)
        result = app.resolve_song(app.select_song("fixture-user", 12))
        self.assertEqual((result["id"], result["mid"]), ("12", "mid12"))
        self.assertEqual(http.calls[5][2]["params"]["choose"], 12)
        self.assertEqual(len(http.calls), 7)

    def test_official_searches_receive_configured_limit_and_fifty_is_respected(self):
        net_catalog = [net_row(str(i)) for i in range(1, 55)]
        app, http = setup([(GD, TimeoutError()), (NET_SEARCH, Response({"result": {"songs": net_catalog}}))])
        app.set_config("song_limit", "50")
        self.assertEqual(len(app.search("原曲", "netease")), 50)
        self.assertEqual(http.calls[1][2]["params"]["limit"], 50)
        qq_catalog = [{"songid": str(i), "songmid": f"mid{i}", "songname": "原曲"} for i in range(1, 55)]
        app, http = setup([(TX, TimeoutError()), (VKEYS + "tencent", TimeoutError()),
                           (QQ_SEARCH, Response({"data": {"song": {"list": qq_catalog}}}))])
        app.set_config("song_limit", "50")
        self.assertEqual(len(app.search("原曲", "qq")), 50)
        self.assertEqual(http.calls[2][2]["params"]["n"], 50)

    def test_qq_broken_audio_researches_choose_and_verifies_mid(self):
        app, http = setup([(TX, Response({"code": 200, "data": [{"songid": "12", "title": "起风了",
                            "author": "原演唱者", "url": "https://cdn.invalid/dead"}]})),
                           ("https://cdn.invalid/dead", audio(status=404)),
                           (VKEYS + "tencent", Response({"code": 200, "data": [qq_row("99", "other"), qq_row()]})),
                           (VKEYS + "tencent", Response({"code": 200, "data": {**qq_row(), "url": "https://cdn.invalid/good"}})),
                           ("https://cdn.invalid/good", audio(mime="audio/mp4", body=b"\x00\x00\x00\x20ftypM4A " + b"x" * 512))])
        selected = app.search("起风了", "qq")[0]
        result = app.resolve_song(selected)
        self.assertEqual(result["id"], "12")
        self.assertEqual(result["resolved_source"], "vkeys")
        params = http.calls[3][2]["params"]
        self.assertEqual(params, {"word": "起风了", "choose": 2, "quality": 2})
        self.assertFalse(any("netease" in call[1] for call in http.calls))

    def test_changed_vkeys_order_never_plays_different_id_even_with_same_title(self):
        app, http = setup([(TX, Response({"data": [{"songid": "12", "title": "起风了", "url": "https://cdn.invalid/dead"}]})),
                           ("https://cdn.invalid/dead", audio(status=404)),
                           (VKEYS + "tencent", Response({"data": [qq_row()]})),
                           (VKEYS + "tencent", Response({"data": {**qq_row("99", "other"), "url": "https://cdn.invalid/wrong"}})),
                           (QQ_SEARCH, Response({"data": {"song": {"list": [{"songid": "99", "songmid": "other", "songname": "起风了"}]}}}))])
        with self.assertRaises(MusicSourceError) as raised:
            app.resolve_song(app.search("起风了", "qq")[0])
        self.assertEqual(raised.exception.reason, "identity")
        self.assertFalse(any(call[1] == "https://cdn.invalid/wrong" for call in http.calls))

    def test_official_qq_vkey_checks_selected_mid_and_does_not_use_testfilewifi(self):
        song = MusicSourceRouter._candidate({"songid": "12", "songmid": "mid12", "songname": "原曲"},
                                            "official", "qq", "原曲", 1)
        app, http = setup([(QQ_URL, Response({"code": 0, "req_0": {"code": 0, "data": {
            "sip": ["https://cdn.invalid/"], "midurlinfo": [{"songmid": "mid12", "purl": "real.m4a"}]}}})),
            ("https://cdn.invalid/real.m4a", audio())])
        result = app.resolve_song(song)
        self.assertEqual(result["id"], "12")
        request = json.loads(http.calls[0][2]["params"]["data"])
        self.assertEqual(request["req_0"]["param"]["songmid"], ["mid12"])
        self.assertNotIn("testfilewifi", str(http.calls))

    def test_free_trial_and_empty_official_purl_are_restricted_not_playable(self):
        for platform in ("qq", "netease"):
            with self.subTest(platform=platform):
                row = {"songid": "12", "mid": "mid12", "id": "12"}
                song = MusicSourceRouter._candidate(row, "official", platform, "原曲", 1)
                if platform == "qq":
                    steps = [(QQ_URL, Response({"req_0": {"data": {"midurlinfo": [{"songmid": "mid12", "purl": ""}]}}})),
                             (TX, TimeoutError()), (VKEYS + "tencent", TimeoutError())]
                else:
                    steps = [(NET_URL_V1, Response({"data": [net_url_row("12", url="https://cdn.invalid/trial",
                                                                       trial={"start": 0})]})),
                             (GD, TimeoutError()), (VKEYS + "netease", TimeoutError())]
                app, http = setup(steps)
                with self.assertRaises(MusicSourceError) as raised:
                    app.resolve_song(song)
                self.assertEqual(raised.exception.reason, "restricted")
                self.assertFalse(any("cdn.invalid" in call[1] for call in http.calls))

    def test_official_v1_resolves_free_song_before_catalog_fallbacks(self):
        song = MusicSourceRouter._candidate(net_row("12"), "official", "netease", "卡农", 1)
        app, http = setup([(NET_URL_V1, Response({"data": [net_url_row("12")]})),
                           ("https://cdn.invalid/2.mp3", audio())])
        resolved = app.resolve_song(song)
        self.assertEqual(resolved["resolved_source"], "official")
        self.assertEqual(resolved["duration_seconds"], 300)
        self.assertEqual(http.calls[0][1], NET_URL_V1)
        self.assertEqual(http.calls[0][2]["params"], {
            "ids": "[12]", "level": "standard", "encodeType": "mp3",
        })
        self.assertEqual(len(http.calls), 2)

    def test_restricted_official_v1_and_null_vkeys_url_never_resolve_wrong_song(self):
        song = MusicSourceRouter._candidate({"id": "12", "name": "原曲"}, "vkeys", "netease", "原曲", 1)
        app, http = setup([(NET_URL_V1, Response({"data": [net_url_row("12", url=None, code=404)]})),
                           (GD, Response({"url": ""})),
                           (VKEYS + "netease", Response({"data": [{"id": 12, "song": "原曲"}]})),
                           (VKEYS + "netease", Response({"code": 200, "data": {"id": 12, "song": "原曲", "url": None}}))])
        with self.assertRaises(MusicSourceError) as raised:
            app.resolve_song(song)
        self.assertEqual(raised.exception.reason, "restricted")
        self.assertEqual(len(http.calls), 4)

    def test_audio_html_bad_magic_and_redirect_loop_are_bounded(self):
        cases = [audio(mime="text/html", body=b"<html>error</html>"),
                 audio(body=b'{"errorcode":-46628,"errormsg":"file not exist"}'),
                 audio(body=b"not audio"), audio(status=404), audio(status=429), audio(status=503)]
        for broken in cases:
            with self.subTest(mime=broken.headers["Content-Type"]):
                song = MusicSourceRouter._candidate(net_row(), "gd", "netease", "卡农", 1)
                app, http = setup([(NET_URL_V1, Response({"data": [net_url_row(
                    "478507889", url=None, code=404)]})),
                                   (GD, Response({"url": "https://cdn.invalid/bad"})),
                                   ("https://cdn.invalid/bad", broken),
                                   (VKEYS + "netease", TimeoutError())])
                with self.assertRaises(MusicSourceError):
                    app.resolve_song(song)
                self.assertTrue(broken.closed)
        song = MusicSourceRouter._candidate(net_row(), "gd", "netease", "卡农", 1)
        steps = [(NET_URL_V1, Response({"data": [net_url_row("478507889", url=None, code=404)]})),
                 (GD, Response({"url": "https://cdn.invalid/loop"}))]
        steps += [("https://cdn.invalid/loop", Response(status=302, headers={"Location": "/loop"}))] * 3
        steps += [(VKEYS + "netease", TimeoutError())]
        app, http = setup(steps)
        with self.assertRaises(MusicSourceError):
            app.resolve_song(song)
        self.assertEqual(len(http.calls), 6)
        self.assertTrue(all(response.closed for response in http.responses))

    def test_legacy_kugou_default_smoothly_uses_netease_but_is_not_supported(self):
        app, _ = setup([(GD, Response([net_row()]))])
        app._config["default_platform"] = "kugou"
        self.assertEqual(app.load_config()["default_platform"], "netease")
        self.assertEqual(app.search("卡农")[0]["platform"], "netease")
        self.assertTrue(app.set_config("default_platform", "kugou")[0])
        self.assertEqual(app.load_config()["default_platform"], "netease")


if __name__ == "__main__":
    unittest.main()
