"""Public, credential-free music sources; fallback never changes song identity."""
from __future__ import annotations

import json
import logging
import math
import threading
import time
import traceback
from collections import OrderedDict
from typing import Any
from urllib.parse import urljoin, urlsplit

from .external_query import EntertainmentExternalQueryProvider, _read_bounded_response
from .music_duration import source_duration

_LOG = logging.getLogger(__name__)
TX = "https://music.txqq.pro/"
GD = "https://music-api.gdstudio.xyz/api.php"
VKEYS = "https://api.vkeys.cn/v2/music/"
QQ_SEARCH = "https://c.y.qq.com/soso/fcgi-bin/search_for_qq_cp"
QQ_URL = "https://u.y.qq.com/cgi-bin/musicu.fcg"
NET_SEARCH = "https://music.163.com/api/search/get/web"
NET_DETAIL = "https://music.163.com/api/song/detail"
NET_URL_V1 = "https://music.163.com/api/song/enhance/player/url/v1"
MUSIC_BUDGET_SECONDS = 18.0
_MAX_JSON = 512 * 1024
_LIST_COVER_TIMEOUT = 1.5
_LIST_COVER_MAX_BYTES = 256 * 1024
_COVER_CACHE_SIZE = 1024
_COVER_CACHE_TTL = 15 * 60
_COVER_MISS_TTL = 45
_REASONS = {
    "unavailable": "音乐接口暂时不可用，请稍后重试",
    "budget": "点歌接口响应超时，请稍后重试",
    "restricted": "该歌曲受付费或版权限制，暂无可用完整音频",
    "identity": "备用接口未返回所选歌曲，已停止播放以避免选错歌曲",
    "audio": "所选歌曲的音频链接暂时不可用，请稍后重试",
    "invalid": "音乐接口返回格式异常，请稍后重试",
}


class MusicSourceError(RuntimeError):
    def __init__(self, reason: str, source: str = "", stage: str = "") -> None:
        self.reason, self.source, self.stage = reason, source, stage
        super().__init__(_REASONS[reason])


class _Budget:
    def __init__(self, clock):
        self.clock = clock
        self.deadline = clock() + MUSIC_BUDGET_SECONDS
        self.calls = 0

    def timeout(self, *, max_seconds=None, read_cap=10.0):
        remaining = self.deadline - self.clock()
        if max_seconds is not None:
            remaining = min(remaining, max_seconds)
        if remaining < 0.2 or self.calls >= 10:
            raise MusicSourceError("budget")
        self.calls += 1
        # Public fallback APIs can take several seconds before the first byte.
        # Keep connect bounded, but let a slow-but-working source finish.
        connect = min(3.0, remaining / 4)
        read = min(read_cap, max(0.2, remaining - connect - 0.2))
        return (connect, read)


def _url(value: Any) -> str:
    value = str(value or "")
    parsed = urlsplit(value)
    if (len(value) > 4096 or parsed.scheme not in {"http", "https"}
            or not parsed.hostname or parsed.username or parsed.password):
        raise MusicSourceError("audio")
    return value


def _business(payload: Any) -> Any:
    if isinstance(payload, dict) and payload.get("code") not in (None, 0, 200, "0", "200"):
        raise MusicSourceError("unavailable")
    return payload


def _cover_url(value: Any) -> str:
    if not isinstance(value, str) or len(value) > 2048 or any(char.isspace() or ord(char) < 32 for char in value):
        return ""
    try:
        result = _url(value)
        _ = urlsplit(result).port
        return result
    except (MusicSourceError, ValueError):
        return ""


def _cover(row, source, platform):
    values = [row.get("pic"), row.get("cover")]
    if source == "official" and platform == "netease":
        for field in ("album", "al"):
            album = row.get(field)
            if isinstance(album, dict):
                values.append(album.get("picUrl"))
    return next((url for value in values if (url := _cover_url(value))), "")


def _netease_id(value):
    if isinstance(value, bool) or not isinstance(value, (str, int)):
        return ""
    value = str(value)
    if not value.isascii() or not value.isdigit() or len(value) > 20:
        return ""
    return str(int(value)) if int(value) > 0 else ""


class MusicSourceRouter:
    def __init__(self, queries: EntertainmentExternalQueryProvider, *, clock=time.monotonic):
        self.queries, self.clock = queries, clock
        self._lock = threading.Lock()
        self._cooldowns: dict[tuple[str, str], float] = {}
        self._cover_cache: OrderedDict[str, tuple[str, float]] = OrderedDict()

    def _sources(self, platform, api_base):
        sources = ["txqq", "vkeys", "official"] if platform == "qq" else ["gd", "official", "vkeys"]
        if api_base.rstrip("/") != TX.rstrip("/"):
            sources.insert(0, "custom")
        return sources

    def _resolve_sources(self, song, api_base):
        """Prefer the authoritative URL endpoint before re-searching catalogs."""
        sources = self._sources(song["platform"], api_base)
        if sources and sources[0] == "custom":
            return sources
        platform = song["platform"]
        if (platform == "netease" or (platform == "qq" and song.get("mid"))) and "official" in sources:
            sources.remove("official")
            sources.insert(0, "official")
        elif song.get("source") in sources:
            sources.remove(song["source"])
            sources.insert(0, song["source"])
        return sources

    def _ready(self, platform, source, stage):
        with self._lock:
            return self._cooldowns.get((platform + ":" + source, stage), 0) <= self.clock()

    def _failure(self, platform, source, stage, exc):
        reason = exc.reason if isinstance(exc, MusicSourceError) else "unavailable"
        if reason not in {"restricted", "identity"}:
            with self._lock:
                self._cooldowns[(platform + ":" + source, stage)] = self.clock() + 45
        # Exception text may contain signed URLs. Log only safe metadata.
        _LOG.warning("music source=%s platform=%s stage=%s reason=%s error_type=%s",
                     source, platform, stage, reason, type(exc).__name__)
        if not isinstance(exc, (MusicSourceError, ValueError, TimeoutError, OSError)):
            # Keep diagnostic frames without the exception's potentially signed URL.
            _LOG.warning("music source=%s stage=%s traceback=%s", source, stage,
                         "; ".join(f"{frame.filename}:{frame.lineno}:{frame.name}"
                                   for frame in traceback.extract_tb(exc.__traceback__)))
        return reason

    def _json(self, url, budget, *, params=None, form=None, headers=None,
              max_bytes=_MAX_JSON, timeout_cap=None, read_cap=10.0):
        deadline = budget.deadline if timeout_cap is None else min(budget.deadline, self.clock() + timeout_cap)
        response = self.queries.http_client.request(
            "POST" if form is not None else "GET", url,
            **({"data": form} if form is not None else {"params": params}),
            headers=headers or {},
            timeout=budget.timeout(max_seconds=timeout_cap, read_cap=read_cap), stream=True,
            allow_redirects=False, check_status=False,
        )
        try:
            if response.status_code != 200:
                raise MusicSourceError("unavailable")
            payload = json.loads(_read_bounded_response(
                response, max_bytes, deadline=deadline, clock=self.clock,
            ))
            if not isinstance(payload, (dict, list)):
                raise MusicSourceError("invalid")
            return _business(payload)
        finally:
            response.close()

    @staticmethod
    def _tx_headers(base):
        parsed = urlsplit(base)
        origin = f"{parsed.scheme}://{parsed.netloc}"
        return {"X-Requested-With": "XMLHttpRequest", "Referer": origin + "/",
                "Origin": origin, "User-Agent": "Mozilla/5.0"}

    def _catalog(self, source, platform, keyword, limit, budget, api_base):
        limit = max(1, min(50, int(limit)))
        if source in {"txqq", "custom"}:
            base = api_base if source == "custom" else TX
            songs, seen = [], set()
            for page in range(1, min(5, math.ceil(limit / 10)) + 1):
                payload = self._json(base, budget, form={"input": keyword, "filter": "name",
                                     "type": platform, "page": page}, headers=self._tx_headers(base))
                rows = payload.get("data", payload.get("songs"))
                if not isinstance(rows, list):
                    raise MusicSourceError("invalid")
                before = len(songs)
                for index, row in enumerate(rows[:10], (page - 1) * 10 + 1):
                    if not isinstance(row, dict):
                        continue
                    song = self._candidate(row, source, platform, keyword, index)
                    if song["id"] and song["id"] not in seen:
                        seen.add(song["id"])
                        songs.append(song)
                    if len(songs) >= limit:
                        return songs
                if len(rows) < 10 or len(songs) == before:
                    if rows and not songs:
                        raise MusicSourceError("invalid")
                    break
            return songs
        elif source == "gd":
            rows = self._json(GD, budget, params={"types": "search", "source": "netease",
                              "name": keyword, "count": limit, "pages": 1}, read_cap=5.0)
        elif source == "vkeys":
            payload = self._json(VKEYS + ("tencent" if platform == "qq" else "netease"),
                                 budget, params={"word": keyword})
            rows = payload.get("data")
        elif platform == "qq":
            payload = self._json(QQ_SEARCH, budget, params={"w": keyword, "n": limit,
                                 "p": 1, "format": "json"}, headers={"Referer": "https://y.qq.com/"})
            rows = payload.get("data", {}).get("song", {}).get("list")
        else:
            payload = self._json(NET_SEARCH, budget, params={"s": keyword, "type": 1,
                                 "offset": 0, "limit": limit}, headers={"Referer": "https://music.163.com/"})
            rows = payload.get("result", {}).get("songs", [])
        if not isinstance(rows, list):
            raise MusicSourceError("invalid")
        songs, seen = [], set()
        for index, row in enumerate(rows[:50], 1):
            if not isinstance(row, dict):
                continue
            song = self._candidate(row, source, platform, keyword, index)
            if song["id"] and song["id"] not in seen:
                seen.add(song["id"])
                songs.append(song)
            if len(songs) >= limit:
                break
        if rows and not songs:
            raise MusicSourceError("invalid")
        return songs

    @staticmethod
    def _candidate(row, source, platform, keyword, index):
        if source in {"txqq", "custom"} and row.get("type") not in (None, "", platform):
            raise MusicSourceError("identity")
        if source == "gd" and row.get("source") not in (None, "", platform):
            raise MusicSourceError("identity")
        song_id = str(row.get("songid") or row.get("id") or "")
        mid = str(row.get("songmid") or row.get("mid") or "")
        # txqq may use a QQ mid as songid rather than a numeric song ID.
        if platform == "qq" and song_id and not song_id.isdigit():
            mid, song_id = song_id, ""
        artists = row.get("author") or row.get("singer") or row.get("artist") or row.get("artists") or []
        if isinstance(artists, list):
            artists = ", ".join(str(item.get("name", "")) if isinstance(item, dict) else str(item)
                                for item in artists[:8])
        song = {"id": song_id or mid, "song_id": song_id, "mid": mid,
                "name": str(row.get("title") or row.get("songname") or row.get("song") or row.get("name") or "未知歌曲")[:256],
                "artists": str(artists or "未知歌手")[:256], "platform": platform,
                "source": source, "keyword": keyword, "source_index": str(index),
                "audio_url": str(row.get("url") or "")[:4096],
                "cover_url": _cover(row, source, platform),
                "page_url": str(row.get("link") or "")[:2048],
                "lyrics": str(row.get("lrc") or "")[:8192]}
        if source == "gd" and platform == "netease":
            pic_id = str(row.get("pic_id") or "")
            if pic_id.isascii() and pic_id.isdigit() and len(pic_id) <= 128:
                song["pic_id"] = pic_id
        duration = source_duration(row, source, platform)
        if duration is not None:
            song["duration_seconds"] = duration
        return song

    def search(self, keyword, platform, limit, api_base):
        budget = _Budget(self.clock)
        errors, empty = [], 0
        for source in self._sources(platform, api_base):
            if not self._ready(platform, source, "search"):
                errors.append("unavailable")
                continue
            try:
                songs = self._catalog(source, platform, keyword, limit, budget, api_base)
                songs = [song for song in songs if song["id"]]
                if songs:
                    if platform == "netease":
                        self._optional_list_covers(songs, budget)
                    return songs
                empty += 1
            except Exception as exc:
                errors.append(self._failure(platform, source, "search", exc))
        if empty >= 2:
            return []
        if errors:
            raise MusicSourceError("budget" if "budget" in errors else "unavailable", stage="search")
        if empty:
            return []
        raise MusicSourceError("unavailable", stage="search")

    def _optional_list_covers(self, songs, budget):
        pending = {}
        now = self.clock()
        with self._lock:
            for song in songs:
                song_id = _netease_id(song.get("song_id"))
                if _cover_url(song.get("cover_url")) or not song_id:
                    continue
                cached = self._cover_cache.get(song_id)
                if cached is not None and cached[1] > now:
                    song["cover_url"] = cached[0]
                else:
                    self._cover_cache.pop(song_id, None)
                    pending.setdefault(song_id, []).append(song)
        if not pending or not self._ready("netease", "official", "list_cover"):
            return
        try:
            # One metadata request for the whole list, sharing the search deadline.
            payload = self._json(
                NET_DETAIL, budget, params={"ids": json.dumps(list(pending), separators=(",", ":"))},
                headers={"Referer": "https://music.163.com/"},
                max_bytes=_LIST_COVER_MAX_BYTES, timeout_cap=_LIST_COVER_TIMEOUT,
            )
            rows = payload.get("songs") if isinstance(payload, dict) else None
            if not isinstance(rows, list):
                raise MusicSourceError("invalid")
            covers = {}
            for row in rows[:50]:
                if not isinstance(row, dict):
                    continue
                song_id = _netease_id(row.get("id"))
                if song_id in pending:
                    covers[song_id] = _cover(row, "official", "netease")
            now = self.clock()
            with self._lock:
                for song_id, candidates in pending.items():
                    cover = covers.get(song_id, "")
                    ttl = _COVER_CACHE_TTL if cover else _COVER_MISS_TTL
                    self._cover_cache[song_id] = (cover, now + ttl)
                    self._cover_cache.move_to_end(song_id)
                    for song in candidates:
                        song["cover_url"] = cover
                while len(self._cover_cache) > _COVER_CACHE_SIZE:
                    self._cover_cache.popitem(last=False)
        except Exception as exc:
            self._failure("netease", "official", "list_cover", exc)

    @staticmethod
    def _same(selected, candidate):
        for key in ("song_id", "mid"):
            if selected.get(key) and candidate.get(key) and selected[key] != candidate[key]:
                return False
        return any(selected.get(key) and selected[key] == candidate.get(key) for key in ("song_id", "mid"))

    def _match_catalog(self, source, song, budget, api_base):
        candidates = self._catalog(source, song["platform"], song["keyword"], 50, budget, api_base)
        for candidate in candidates:
            if self._same(song, candidate):
                return candidate
        raise MusicSourceError("identity")

    def _resolve(self, source, song, budget, api_base):
        platform = song["platform"]
        if source in {"txqq", "custom"}:
            candidate = song if song["source"] == source else self._match_catalog(source, song, budget, api_base)
            return _url(candidate.get("audio_url")), candidate.get("duration_seconds"), candidate.get("cover_url", "")
        if source == "gd":
            payload = self._json(GD, budget, params={"types": "url", "source": "netease",
                                 "id": song["song_id"], "br": 128})
            if not payload.get("url"):
                raise MusicSourceError("restricted")
            return _url(payload["url"]), None, ""
        if source == "vkeys":
            # Re-search and verify after choose: an index is never a song identity.
            candidate = self._match_catalog(source, song, budget, api_base)
            payload = self._json(VKEYS + ("tencent" if platform == "qq" else "netease"), budget,
                                 params={"word": song["keyword"], "choose": int(candidate["source_index"]), "quality": 2})
            data = payload.get("data")
            if not isinstance(data, dict):
                raise MusicSourceError("invalid")
            resolved = self._candidate(data, source, platform, song["keyword"], 1)
            if not self._same(candidate, resolved) or not self._same(song, resolved):
                raise MusicSourceError("identity")
            if data.get("freeTrialInfo") or data.get("trial"):
                raise MusicSourceError("restricted")
            if not data.get("url"):
                raise MusicSourceError("audio")
            return (_url(data["url"]), resolved.get("duration_seconds"),
                    resolved.get("cover_url") or candidate.get("cover_url", ""))
        if platform == "qq":
            candidate = song if song.get("mid") else self._match_catalog("official", song, budget, api_base)
            if not candidate.get("mid"):
                raise MusicSourceError("identity")
            data = {"req_0": {"module": "vkey.GetVkeyServer", "method": "CgiGetVkey",
                    "param": {"guid": "10000", "songmid": [candidate["mid"]], "songtype": [0],
                              "uin": "0", "loginflag": 1, "platform": "20"}},
                    "comm": {"uin": 0, "format": "json", "ct": 24, "cv": 0}}
            payload = self._json(QQ_URL, budget, params={"data": json.dumps(data, separators=(",", ":"))},
                                 headers={"Referer": "https://y.qq.com/"})
            result = _business(payload.get("req_0", {})).get("data", {})
            rows, hosts = result.get("midurlinfo", []), result.get("sip", [])
            row = next((row for row in rows if row.get("songmid") == candidate["mid"]), None)
            if row is None:
                raise MusicSourceError("identity")
            if not row.get("purl"):
                raise MusicSourceError("restricted")
            if not hosts:
                raise MusicSourceError("invalid")
            return (_url(urljoin(_url(hosts[0]), row["purl"])), candidate.get("duration_seconds"),
                    candidate.get("cover_url", ""))
        payload = self._json(NET_URL_V1, budget, params={
            "ids": json.dumps([int(song["song_id"])]),
            "level": "standard",
            "encodeType": "mp3",
        },
                             headers={"Referer": "https://music.163.com/"})
        row = next((row for row in payload.get("data", []) if str(row.get("id")) == song["song_id"]), None)
        if row is None:
            raise MusicSourceError("identity")
        code = row.get("code")
        if code in {-110, 404}:
            raise MusicSourceError("restricted")
        if code not in (None, 0, 200):
            raise MusicSourceError("unavailable")
        if row.get("freeTrialInfo") or not row.get("url"):
            raise MusicSourceError("restricted")
        return (_url(row["url"]), source_duration(row, "official", "netease", stage="resolve"),
                _cover(row, "official", "netease"))

    def _optional_cover(self, song, budget):
        if (song.get("source") != "gd" or song["platform"] != "netease"
                or not song.get("pic_id") or not self._ready("netease", "gd", "cover")):
            return ""
        try:
            payload = self._json(GD, budget, params={"types": "pic", "source": "netease",
                                 "id": song["pic_id"], "size": 300},
                                 max_bytes=16 * 1024, timeout_cap=1.5)
            cover = _cover_url(payload.get("url")) if isinstance(payload, dict) else ""
            if not cover:
                raise MusicSourceError("invalid")
            return cover
        except Exception as exc:
            self._failure("netease", "gd", "cover", exc)
            return ""

    def _probe(self, url, budget):
        for _ in range(3):
            response = self.queries.http_client.request(
                "GET", _url(url), headers={"Range": "bytes=0-511"}, stream=True,
                timeout=budget.timeout(), allow_redirects=False, check_status=False,
            )
            try:
                if response.status_code in {301, 302, 303, 307, 308}:
                    url = urljoin(url, response.headers.get("Location", ""))
                    continue
                if response.status_code not in {200, 206}:
                    raise MusicSourceError("audio")
                mime = response.headers.get("Content-Type", "").split(";", 1)[0].lower()
                data = response.raw.read(512)
                if self.clock() > budget.deadline:
                    raise MusicSourceError("budget")
                magic = (data.startswith((b"ID3", b"fLaC", b"OggS", b"RIFF"))
                         or (len(data) >= 8 and data[4:8] == b"ftyp")
                         or (len(data) >= 2 and data[0] == 255 and data[1] & 224 == 224))
                if not magic or not (mime.startswith("audio/") or mime in {"application/octet-stream", "video/mp4"}):
                    raise MusicSourceError("audio")
                return url
            finally:
                response.close()
        raise MusicSourceError("audio")

    def resolve(self, song, api_base):
        song = dict(song)
        platform = song["platform"]
        budget, errors = _Budget(self.clock), []
        sources = self._resolve_sources(song, api_base)
        for source in sources:
            if not self._ready(platform, source, "resolve"):
                errors.append("unavailable")
                continue
            try:
                url, duration, cover = self._resolve(source, song, budget, api_base)
                song.update(audio_url=self._probe(url, budget), resolved_source=source)
                if duration is not None:
                    song["duration_seconds"] = duration
                # Optional art cannot turn a successfully verified song into audio fallback.
                song["cover_url"] = (_cover_url(song.get("cover_url")) or _cover_url(cover)
                                     or self._optional_cover(song, budget))
                return song
            except Exception as exc:
                errors.append(self._failure(platform, source, "resolve", exc))
        reason = ("restricted" if "restricted" in errors else "identity" if "identity" in errors
                  else "budget" if "budget" in errors else "audio")
        raise MusicSourceError(reason, stage="resolve")
