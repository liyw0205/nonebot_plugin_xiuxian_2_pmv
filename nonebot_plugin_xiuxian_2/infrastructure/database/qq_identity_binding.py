"""QQ openid <-> QQ number identity binding and avatar verification.

Binding scope is ``(appid, openid)`` because different official bots receive
different openids for the same QQ user. Once an openid is bound to a QQ number,
gameplay resolves that openid to the selected primary user ID (QQ number by
default). Sending replies still uses the bot event's original ``author.id``.
"""

from __future__ import annotations

import hashlib
import io
import json
import os
import shutil
import sqlite3
from dataclasses import dataclass
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import Any, Callable

import requests
from PIL import Image

from ..clock_parsing import business_now
from . import backend as db_backend
from .uow import DatabaseUnitOfWork


QQ_NUMBER_MAX = 10**11
QQ_NUMBER_MIN = 10000
# Some bots' author.user_openid differs from author.id; both can exist in payload.
AVATAR_TIMEOUT_SECONDS = 10
AVATAR_MAX_BYTES = 4 * 1024 * 1024
PIXEL_AVATAR_MD5_SIZE = 64
PIXEL_AVATAR_MAX_MEAN_DIFF = 2.0  # 0..255 per channel, tolerant of JPEG re-encoding


def qq_openid_avatar_url(appid: str, openid: str) -> str:
    return f"https://q.qlogo.cn/qqapp/{appid.strip()}/{openid.strip()}/0"


def qq_number_avatar_url(qq: str) -> str:
    return f"https://q1.qlogo.cn/g?b=qq&nk={qq.strip()}&s=640"


def parse_qq_number(text: Any) -> str | None:
    value = str(text or "").strip()
    if not value.isdigit():
        return None
    number = int(value)
    if number < QQ_NUMBER_MIN or number >= QQ_NUMBER_MAX or len(value) > 11:
        return None
    return str(number)


@dataclass(frozen=True)
class AvatarProbe:
    ok: bool
    md5: str
    last_modified: str
    last_modified_ts: float
    pixel_digest: str
    pixels: bytes
    is_default: bool
    reason: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "ok": self.ok,
            "md5": self.md5,
            "last_modified": self.last_modified,
            "last_modified_ts": self.last_modified_ts,
            "pixel_digest": self.pixel_digest,
            "is_default": self.is_default,
            "reason": self.reason,
        }


def _parse_last_modified_ts(value: str) -> float:
    text = str(value or "").strip()
    if not text:
        return 0.0
    try:
        return parsedate_to_datetime(text).timestamp()
    except (TypeError, ValueError, OverflowError):
        return 0.0


def fetch_avatar_probe(url: str, *, get: Callable[..., Any] = requests.get) -> AvatarProbe:
    response = get(url, timeout=AVATAR_TIMEOUT_SECONDS, stream=True)
    status = int(getattr(response, "status_code", 0))
    if status != 200:
        return AvatarProbe(False, "", "", 0.0, "", b"", True, f"HTTP {status}")
    content = bytearray()
    iterator = getattr(response, "iter_content", None)
    chunks = iterator(chunk_size=64 * 1024) if callable(iterator) else [getattr(response, "content", b"")]
    for chunk in chunks:
        if not chunk:
            continue
        content.extend(chunk)
        if len(content) > AVATAR_MAX_BYTES:
            return AvatarProbe(False, "", "", 0.0, "", b"", True, "头像文件过大")
    raw = bytes(content)
    headers = {str(k).lower(): str(v) for k, v in dict(getattr(response, "headers", {}) or {}).items()}
    last_modified = headers.get("last-modified", "")
    x_info = headers.get("x-info", "").lower()
    last_ts = _parse_last_modified_ts(last_modified)
    # Tencent CDN returns Last-Modified 1990-01-01 + X-Info notexist for non-existent/default avatars.
    is_default = (
        not raw
        or "notexist" in x_info
        or (last_ts > 0 and last_ts < 946684800)  # before 2000-01-01
    )
    try:
        image = Image.open(io.BytesIO(raw)).convert("RGB")
        resized = image.resize((PIXEL_AVATAR_MD5_SIZE, PIXEL_AVATAR_MD5_SIZE), Image.Resampling.LANCZOS)
        pixels = resized.tobytes()
    except Exception:
        return AvatarProbe(False, "", last_modified, last_ts, "", b"", True, "头像不是有效图片")
    pixel_digest = hashlib.sha256(pixels).hexdigest()
    return AvatarProbe(
        True,
        hashlib.md5(raw).hexdigest(),
        last_modified,
        last_ts,
        pixel_digest,
        pixels,
        is_default,
    )


def _pixel_bytes_and_distance(a: bytes, b: bytes) -> float:
    if len(a) != len(b) or not a:
        return 999.0
    return sum(abs(x - y) for x, y in zip(a, b)) / len(a)


def fetch_avatar_signature(url: str, *, get: Callable[..., Any] = requests.get) -> dict[str, Any]:
    probe = fetch_avatar_probe(url, get=get)
    return {**probe.to_dict(), "_pixels": probe.pixels}


def verify_avatar_match(
    openid_probe: dict[str, Any],
    qq_probe: dict[str, Any],
) -> tuple[bool, str]:
    if not openid_probe.get("ok") or not qq_probe.get("ok"):
        return False, f"获取头像失败（{openid_probe.get('reason') or qq_probe.get('reason') or '网络异常'}），请稍后再试。"
    if openid_probe.get("is_default") or qq_probe.get("is_default"):
        return False, "检测到默认/未设置头像（上传时间异常或头像不存在），无法用于校验身份，请先设置QQ头像后再绑定。"
    # 1. Raw byte MD5 exact match.
    if openid_probe["md5"] and openid_probe["md5"] == qq_probe["md5"]:
        return True, "头像文件 MD5 一致"
    # 2. Upload timestamp (Last-Modified) match.
    if openid_probe["last_modified_ts"] and openid_probe["last_modified_ts"] == qq_probe["last_modified_ts"]:
        return True, "头像上传时间（Last-Modified）一致"
    # 3. Decoded pixel digest / mean distance (handles CDN re-encoding).
    pa, pb = openid_probe.get("_pixels") or b"", qq_probe.get("_pixels") or b""
    if pa and pb:
        dist = _pixel_bytes_and_distance(pa, pb)
        if dist <= PIXEL_AVATAR_MAX_MEAN_DIFF:
            return True, "头像图像内容一致"
    return False, "两边头像不一致（文件、上传时间和图像内容均不匹配），请确认填写的QQ号是你本人的QQ号。"


class QqIdentityBindingStore:
    """Persist per-appid openid bindings and candidate resolution in game.db."""

    TABLE = "qq_identity_bindings"

    def __init__(self, game_database: str | Path) -> None:
        self.database = Path(game_database)

    def _ensure_ready(self, uow: DatabaseUnitOfWork) -> bool:
        row = uow.query_one(
            "SELECT 1 AS present FROM sqlite_master WHERE type='table' AND name=?",
            (self.TABLE,),
        )
        return row is not None

    def get_by_openid(self, appid: str, openid: str) -> dict[str, Any] | None:
        appid, openid = str(appid or "").strip(), str(openid or "").strip()
        if not appid or not openid or not self.database.is_file():
            return None
        try:
            with DatabaseUnitOfWork(self.database, read_only=True) as uow:
                if not self._ensure_ready(uow):
                    return None
                return uow.query_one(
                    f"SELECT * FROM {self.TABLE} WHERE appid=? AND openid=? LIMIT 1",
                    (appid, openid),
                )
        except sqlite3.DatabaseError:
            return None

    def get_by_qq(self, appid: str, qq_id: str) -> list[dict[str, Any]]:
        appid, qq_id = str(appid or "").strip(), str(qq_id or "").strip()
        if not appid or not qq_id or not self.database.is_file():
            return []
        with DatabaseUnitOfWork(self.database, read_only=True) as uow:
            if not self._ensure_ready(uow):
                return []
            return uow.query_all(
                f"SELECT * FROM {self.TABLE} WHERE appid=? AND qq_id=? ORDER BY created_at",
                (appid, qq_id),
            )

    def upsert_binding(
        self, appid: str, openid: str, qq_id: str, active_user_id: str, *, verified_lm: str = ""
    ) -> None:
        now = datetime.now(timezone.utc).isoformat()
        with DatabaseUnitOfWork(self.database, immediate=True) as uow:
            uow.execute(
                f"INSERT INTO {self.TABLE} (appid,openid,qq_id,active_user_id,avatar_last_modified,created_at,updated_at) "
                "VALUES(?,?,?,?,?,?,?) "
                "ON CONFLICT(appid,openid) DO UPDATE SET "
                "qq_id=excluded.qq_id,active_user_id=excluded.active_user_id,"
                "avatar_last_modified=excluded.avatar_last_modified,updated_at=excluded.updated_at",
                (appid, openid, qq_id, active_user_id, verified_lm, now, now),
            )

    def set_active_user_id(self, appid: str, openid: str, active_user_id: str) -> None:
        now = datetime.now(timezone.utc).isoformat()
        with DatabaseUnitOfWork(self.database, immediate=True) as uow:
            uow.execute(
                f"UPDATE {self.TABLE} SET active_user_id=?, updated_at=? WHERE appid=? AND openid=?",
                (active_user_id, now, appid, openid),
            )


def default_game_databases(game_database: str | Path, player_database: str | Path,
                           impart_database: str | Path, trade_database: str | Path) -> dict[str, Path]:
    return {
        "game_db": Path(game_database),
        "player_db": Path(player_database),
        "impart_db": Path(impart_database),
        "trade_db": Path(trade_database),
    }


class PlayerDataInspector:
    """Read which candidate IDs actually have user_xiuxian profiles."""

    def __init__(self, databases: dict[str, Path]) -> None:
        self.databases = databases

    def profile_summary(self, user_id: str) -> dict[str, Any] | None:
        db = self.databases["game_db"]
        if not db.is_file() or not str(user_id or "").strip():
            return None
        try:
            with DatabaseUnitOfWork(db, read_only=True) as uow:
                row = uow.query_one(
                    "SELECT user_id,user_name,level,exp,stone FROM user_xiuxian WHERE user_id=? LIMIT 1",
                    (str(user_id),),
                )
                return dict(row) if row is not None else None
        except sqlite3.DatabaseError:
            return None

    def _collect_owned_avatar_ids(self, uid: str, protected: set[str]) -> list[str]:
        """Return avatar IDs owned by ``uid`` that are not other players' main IDs."""
        player_db = self.databases.get("player_db")
        if player_db is None or not player_db.is_file():
            return []
        try:
            with DatabaseUnitOfWork(player_db, read_only=True) as uow:
                exists = uow.query_one(
                    "SELECT 1 AS present FROM sqlite_master WHERE type='table' AND name='avatar'"
                )
                if not exists:
                    return []
                rows = uow.query_all(
                    "SELECT avatar_id FROM avatar "
                    "WHERE CAST(user_id AS TEXT)=? OR CAST(main_id AS TEXT)=?",
                    (uid, uid),
                )
                main_rows = uow.query_all("SELECT CAST(user_id AS TEXT) AS uid FROM avatar")
                main_ids = {str(r["uid"]) for r in main_rows}
        except sqlite3.DatabaseError:
            return []
        result: list[str] = []
        for row in rows:
            avatar_id = str(row["avatar_id"] or "").strip()
            if not avatar_id or avatar_id == uid or avatar_id in protected:
                continue
            if avatar_id in main_ids:
                continue  # Never cascade into another main identity's avatar mapping.
            if avatar_id not in result:
                result.append(avatar_id)
        return result

    def delete_player_profile(
        self,
        user_id: str,
        protected_ids: tuple[str, ...] = (),
        *,
        _cascade_avatars: bool = True,
    ) -> int:
        """Remove a discarded candidate ID from all four databases and its JSON directory.

        Only used after the player explicitly confirmed the strongly-worded
        deletion prompt. Foreign keys are kept safe by clearing child tables first.
        Other players' ``partner`` rows are unbound (NULL defaults) rather than
        deleted, shared ``group_id`` columns are never matched by user ID, and
        orphaned avatar characters owned by the discarded ID are cleaned up too.
        """
        uid = str(user_id or "").strip()
        protected = {str(x).strip() for x in protected_ids if str(x or "").strip()}
        protected.add(uid)
        if not uid or uid in {str(x) for x in protected_ids}:
            return 0

        # Bound main identities (QQ numbers / openids) are never collateral damage.
        game_db = self.databases.get("game_db")
        if game_db is not None and game_db.is_file():
            try:
                with DatabaseUnitOfWork(game_db, read_only=True) as uow:
                    if uow.query_one(
                        "SELECT 1 AS present FROM sqlite_master WHERE type='table' AND name=?",
                        (QqIdentityBindingStore.TABLE,),
                    ):
                        for row in uow.query_all(
                            f"SELECT qq_id, openid, active_user_id FROM {QqIdentityBindingStore.TABLE}"
                        ):
                            for field in ("qq_id", "openid", "active_user_id"):
                                value = str(row[field] or "").strip()
                                if value and value != uid:
                                    protected.add(value)
            except sqlite3.DatabaseError:
                pass

        avatar_ids = (
            self._collect_owned_avatar_ids(uid, protected) if _cascade_avatars else []
        )

        removed_tables = 0
        for key, db in self.databases.items():
            if not db.is_file():
                continue
            with DatabaseUnitOfWork(db, immediate=True) as uow:
                tables = [
                    str(r["name"])
                    for r in uow.query_all(
                        "SELECT name FROM sqlite_master WHERE type='table' "
                        "AND name NOT LIKE 'sqlite_%' AND name NOT LIKE 'admin_id_%'"
                    )
                ]
                # Only per-player ownership columns are deleted. group_id is a
                # shared group/team ID, active_id/partner_id reference other rows.
                columns_to_clean = {"user_id"}
                if key == "player_db":
                    columns_to_clean.add("main_id")
                if key == "game_db":
                    columns_to_clean.add("sect_owner")
                plan: list[tuple[str, str]] = []
                table_columns: dict[str, set[str]] = {}
                for table in tables:
                    cols = {
                        str(c["name"])
                        for c in uow.query_all(f'PRAGMA table_info("{table.replace(chr(34), chr(34) * 2)}")')
                    }
                    table_columns[table] = cols
                    for col in sorted(cols & columns_to_clean):
                        if col == "main_id" and table != "avatar":
                            continue
                        if table == "user_xiuxian" and col == "user_id":
                            continue  # delete main profile row last
                        plan.append((table, col))
                # Reset other players' partner rows to official unbind defaults
                # instead of deleting the counterpart's whole partner row.
                if "partner" in table_columns and "partner_id" in table_columns["partner"]:
                    try:
                        uow.execute(
                            "UPDATE partner SET partner_id=NULL, bind_time=NULL, affection=0 "
                            "WHERE CAST(partner_id AS TEXT)=?",
                            (uid,),
                        )
                    except sqlite3.DatabaseError:
                        pass
                for table, col in plan:
                    try:
                        cur = uow.execute(
                            f'DELETE FROM "{table.replace(chr(34), chr(34) * 2)}" '
                            f'WHERE CAST("{col}" AS TEXT)=?',
                            (uid,),
                        )
                        removed_tables += 1 if (cur.rowcount or 0) else 0
                    except sqlite3.DatabaseError:
                        continue
                if "user_xiuxian" in tables:
                    try:
                        uow.execute("DELETE FROM user_xiuxian WHERE CAST(user_id AS TEXT)=?", (uid,))
                    except sqlite3.DatabaseError:
                        pass
                # Clear QQ binding rows pointing at the discarded ID so stale rows never resurrect it.
                try:
                    uow.execute(f"DELETE FROM {QqIdentityBindingStore.TABLE} WHERE active_user_id=?", (uid,))
                except sqlite3.DatabaseError:
                    pass

        # Cascade only after the main row's avatar mapping is gone, and re-check
        # protected identities before deleting each avatar character.
        for avatar_id in avatar_ids:
            peer_avatars = (set(avatar_ids) - {avatar_id})
            removed_tables += self.delete_player_profile(
                avatar_id,
                protected_ids=tuple(sorted((protected - {uid}) | peer_avatars)),
                _cascade_avatars=False,
            )

        players_root = self.databases["game_db"].parent / "players"
        target_dir = players_root / uid
        if target_dir.is_dir() and not target_dir.is_symlink():
            shutil.rmtree(target_dir, ignore_errors=True)
        return removed_tables


__all__ = [
    "AvatarProbe",
    "QqIdentityBindingStore",
    "PlayerDataInspector",
    "default_game_databases",
    "fetch_avatar_probe",
    "fetch_avatar_signature",
    "parse_qq_number",
    "qq_number_avatar_url",
    "qq_openid_avatar_url",
    "verify_avatar_match",
]
