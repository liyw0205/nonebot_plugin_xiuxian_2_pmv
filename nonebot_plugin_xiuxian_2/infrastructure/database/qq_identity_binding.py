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
import shutil
import stat
import uuid
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import Any, Callable

import requests
from PIL import Image

from ...core.result import OperationOutcome
from ..clock_parsing import business_now
from .ledger import OperationLedger, request_hash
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
        with DatabaseUnitOfWork(self.database, read_only=True) as uow:
            if not self._ensure_ready(uow):
                return None
            return uow.query_one(
                f"SELECT * FROM {self.TABLE} WHERE appid=? AND openid=? LIMIT 1",
                (appid, openid),
            )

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
        with DatabaseUnitOfWork(self.database, immediate=True) as uow:
            self.write_binding(uow, appid, openid, qq_id, active_user_id, verified_lm)

    @classmethod
    def write_binding(cls, uow, appid, openid, qq_id, active_user_id, verified_lm="") -> None:
        now = business_now().isoformat()
        uow.execute(
            f"INSERT INTO {cls.TABLE} (appid,openid,qq_id,active_user_id,avatar_last_modified,created_at,updated_at) "
            "VALUES(?,?,?,?,?,?,?) "
            "ON CONFLICT(appid,openid) DO UPDATE SET "
            "qq_id=excluded.qq_id,active_user_id=excluded.active_user_id,"
            "avatar_last_modified=excluded.avatar_last_modified,updated_at=excluded.updated_at",
            (appid, openid, qq_id, active_user_id, verified_lm, now, now),
        )
        row = uow.query_one(f"SELECT qq_id,active_user_id FROM {cls.TABLE} WHERE appid=? AND openid=?",
                            (appid, openid))
        if not row or row["qq_id"] != qq_id or row["active_user_id"] != active_user_id:
            raise RuntimeError("binding write was not applied")

    def set_active_user_id(self, appid: str, openid: str, active_user_id: str) -> None:
        now = business_now().isoformat()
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


class BindingConflict(Exception):
    """A specific ownership or recovery conflict safe to show to the player."""


_ACTION = "info.qq-binding"
_MIGRATION_ACTION = "admin.id-update"
_DATABASES = ("game_db", "player_db", "impart_db", "trade_db")


def _directory_id(path: Path) -> list[int] | None:
    try:
        entry = path.lstat()
    except FileNotFoundError:
        return None
    if not stat.S_ISDIR(entry.st_mode):
        raise BindingConflict("玩家目录不是普通目录，请联系管理员核对。")
    return [entry.st_dev, entry.st_ino, entry.st_ctime_ns]


def _profile(game, uid):
    # The role's identity, not its balance or level, is being confirmed.
    row = game.query_one("SELECT rowid AS rid, * FROM user_xiuxian WHERE user_id=?", (uid,))
    if not row:
        return None
    return [row.get(key) for key in ("rid", "user_name", "create_time")]


def _check_map_battles(player, user_ids):
    # Old installations can lack the map table. Any other read failure must
    # stop the binding rather than allow an unverified cleanup.
    if not player.query_one("SELECT 1 FROM sqlite_master WHERE type='table' "
                            "AND name='map_combat_settlement' COLLATE NOCASE"):
        return
    ids = tuple(dict.fromkeys(uid for uid in user_ids if uid))
    if not ids:
        return
    placeholders = ','.join('?' for _ in ids)
    rows = player.query_all(f"SELECT snapshot FROM map_combat_settlement WHERE user_id IN ({placeholders})", ids)
    if any(str(row["snapshot"] or "").strip() for row in rows):
        raise BindingConflict("相关身份或化身还有未结算的地图节点战斗，已暂停绑定。请先完成结算，"
                              "或按提示明确放弃并核对后，再重发原指令。")


def _tables(uow):
    for row in uow.query_all("SELECT name FROM sqlite_master WHERE type='table' "
                             "AND name NOT LIKE 'sqlite_%' AND name NOT LIKE 'admin_id_%' "
                             "ORDER BY name='user_xiuxian', name"):
        table = str(row["name"])
        quoted = '"' + table.replace('"', '""') + '"'
        yield table, quoted, {c["name"] for c in uow.query_all(f"PRAGMA table_info({quoted})")}


def _delete_owned_reports(player, user_ids):
    """Delete owned reports before generic user_id cleanup revokes other memberships."""
    columns = {row["name"] for row in player.query_all("PRAGMA table_info(battle_reports)")}
    if not columns:
        return 0
    if not {"owner_user_id", "report_id"}.issubset(columns):
        raise RuntimeError("battle report ownership schema is incomplete")
    placeholders = ",".join("?" for _ in user_ids)
    owner = f"owner_user_id IN ({placeholders})"
    owned = f"report_id IN (SELECT report_id FROM battle_reports WHERE {owner})"
    changed = 0
    for table in ("battle_report_nodes", "battle_report_participants", "battle_report_operations", "battle_reports"):
        if table == "battle_report_operations":
            # The indexed link was introduced in battle_report.003.
            if not any(row["name"] == "report_id" for row in player.query_all("PRAGMA table_info(battle_report_operations)")):
                continue
        elif table != "battle_reports" and not player.query_one(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)
        ):
            continue
        where = owner if table == "battle_reports" else owned
        cursor = player.execute(f"DELETE FROM {table} WHERE {where}", user_ids)
        changed += int(cursor.rowcount > 0)
        if player.query_one(f"SELECT 1 FROM {table} WHERE {where} LIMIT 1", user_ids):
            raise RuntimeError("battle report cleanup was not applied")
    return changed


def _owned_avatars(player, uid: str, protected: set[str]) -> list[str]:
    if not player.query_one("SELECT 1 FROM sqlite_master WHERE name='avatar' AND type='table'"):
        return []
    owned = set()
    for row in player.query_all("SELECT user_id,main_id,avatar_id,active_id FROM avatar"):
        owner, main, avatar, active = (str(row[field] or "").strip() for field in
                                       ("user_id", "main_id", "avatar_id", "active_id"))
        if owner == uid:
            if main and main != uid:
                raise BindingConflict("待清理角色的化身归属不一致，请联系管理员核对。")
            if avatar and avatar != uid:
                owned.add(avatar)
        else:
            if uid in (main, avatar, active):
                raise BindingConflict("待清理角色被其他身份的化身引用，请先核对归属。")
            protected.update((owner, main, avatar, active))
    return sorted(owned - protected)


class PlayerDataInspector:
    """Freeze a confirmed cleanup, then roll it forward using local commit receipts."""

    def __init__(self, databases: dict[str, Path], players_dir: Path | None = None) -> None:
        self.databases = databases
        self.game = databases["game_db"]
        self.players = players_dir if players_dir is not None else self.game.parent / "players"
        self.archive = self.players.parent / "qq_bind_archived_dirs"
        self.ledger = OperationLedger()

    def profile_summary(self, user_id: str) -> dict[str, Any] | None:
        with DatabaseUnitOfWork(self.game, read_only=True) as uow:
            return uow.query_one("SELECT user_id,user_name,level,exp,stone FROM user_xiuxian "
                                 "WHERE user_id=? LIMIT 1", (str(user_id),))

    def identities(self, *uids):
        with DatabaseUnitOfWork(self.game, read_only=True) as game:
            return {uid: _profile(game, uid) for uid in uids}

    def check_map_battles(self, *uids):
        with DatabaseUnitOfWork(self.databases["player_db"], read_only=True) as player:
            _check_map_battles(player, uids)

    @staticmethod
    def _pending_id_update(game):
        if game.query_one("SELECT 1 FROM admin_id_swap_operations "
                          "WHERE status IN ('started','needs_reconcile') LIMIT 1"):
            raise BindingConflict("角色交换尚未完成，请先恢复原操作。")
        row = game.query_one("SELECT operation_id FROM admin_id_update_operations "
                             "WHERE status IN ('started','needs_reconcile') LIMIT 1")
        return row["operation_id"] if row else None

    def pending_migration(self, appid, owner, qq):
        with DatabaseUnitOfWork(self.game, read_only=True) as game:
            op = self._pending_id_update(game)
            old = f"qq-bind-migrate:{appid}:{owner}:{qq}"
            if op and op != old and not op.startswith(old + ":"):
                raise BindingConflict("原身份迁移尚未完成，请先恢复原操作。")
            return op

    def migration_operation_id(self, plan) -> str:
        """Retry only pre-plan contention. Never rotate the cleanup or a started migration."""
        digest = request_hash({"old_id": plan["owner"], "new_id": plan["qq"]})
        op = plan["op"]
        attempt = 0
        with self._locked_databases() as db:
            game = db["game_db"]
            while (receipt := self.ledger.get(game, op, _MIGRATION_ACTION)) is not None:
                if receipt.request_hash != digest:
                    raise BindingConflict("身份迁移参数不一致，请联系管理员核对。")
                if receipt.status != "rejected":
                    return op
                outcome = receipt.outcome()
                if not outcome or outcome.code != "reconcile_pending":
                    return op
                if game.query_one("SELECT 1 FROM admin_id_update_operations WHERE operation_id=?", (op,)):
                    raise BindingConflict("身份迁移计划与回执不一致，请联系管理员核对。")
                # A restart follows the same receipt chain, including a retry that
                # has already committed one database or is waiting to switch IDs.
                attempt += 1
                op = f"{plan['op']}:migration:{attempt}"
            if self._pending_id_update(game):
                raise BindingConflict("其他身份迁移尚未完成，请等待恢复后重发原绑定指令。")
            self._validate(db, plan)
            return op

    def bind_without_cleanup(self, appid, owner, qq, active, binding):
        with DatabaseUnitOfWork(self.game, immediate=True, require_exists=True) as game:
            for plan in self._pending(game):
                if {owner, qq, active}.intersection([plan["keep"], *plan["ids"]]):
                    raise BindingConflict("存档有未完成的绑定任务，请先恢复原操作。")
            previous = game.query_one("SELECT qq_id,active_user_id FROM qq_identity_bindings "
                                      "WHERE appid=? AND openid=?", (appid, owner))
            if (list(previous.values()) if previous else None) != binding:
                raise BindingConflict("当前绑定已切换，请重新查询绑定状态。")
            if owner != qq and _profile(game, owner):
                raise BindingConflict("当前身份已有存档，请重新绑定。")
            QqIdentityBindingStore.write_binding(game, appid, owner, qq, active)

    @contextmanager
    def _locked_databases(self):
        # Commit game last. A commit failure rolls back the remaining handles;
        # each already committed database carries its own durable step receipt.
        with ExitStack() as stack:
            yield {key: stack.enter_context(DatabaseUnitOfWork(self.databases[key], immediate=True,
                                                               require_exists=True)) for key in _DATABASES}

    @staticmethod
    def _pending(game):
        rows = game.query_all("SELECT operation_id,request_hash,result_json FROM operation_ledger "
                              "WHERE operation_id GLOB 'qq-bind:*' AND action=? AND status='started'", (_ACTION,))
        for row in rows:
            plan = json.loads(row["result_json"])["data"]
            if request_hash(plan) != row["request_hash"] or plan["op"] != row["operation_id"]:
                raise BindingConflict("绑定恢复记录损坏，请联系管理员核对。")
            yield plan

    def pending(self, appid: str, openid: str) -> dict | None:
        with DatabaseUnitOfWork(self.game, read_only=True) as game:
            return next((p for p in self._pending(game) if (p["app"], p["owner"]) == (appid, openid)), None)

    @staticmethod
    def _check_bindings(game, plan):
        protected = set(plan["protected"])
        own = None
        for row in game.query_all("SELECT appid,openid,qq_id,active_user_id FROM qq_identity_bindings"):
            if (row["appid"], row["openid"]) == (plan["app"], plan["owner"]):
                own = [row["qq_id"], row["active_user_id"]]
            else:
                protected.update((row["openid"], row["qq_id"], row["active_user_id"]))
        if own != plan["binding"]:
            raise BindingConflict("当前绑定已切换，请重新核对绑定状态。")
        if protected.intersection(plan["ids"]) or (plan["migrate"] and plan["owner"] in protected):
            raise BindingConflict("待处理角色仍关联其他绑定，请先联系管理员核对。")
        return protected

    def freeze(self, *, appid, owner, qq, keep, drop, binding, migrate=False, protected=()) -> dict:
        plan = dict(op="qq-bind:" + uuid.uuid4().hex, app=appid, owner=owner, qq=qq, keep=keep,
                    ids=[drop], protected=list(protected), migrate=migrate, binding=binding,
                    players=str(self.players.resolve()))
        with self._locked_databases() as db:
            game = db["game_db"]
            protected_ids = self._check_bindings(game, plan)
            protected_ids.add(keep)
            avatars = _owned_avatars(db["player_db"], drop, protected_ids)
            if migrate and avatars:
                raise BindingConflict("目标QQ已有化身关系，请联系管理员核对。")
            plan["ids"].extend(avatars)
            plan["profiles"] = {uid: _profile(game, uid) for uid in [keep, *plan["ids"]] if uid}
            if (keep and not plan["profiles"][keep]) or bool(plan["profiles"][drop]) == migrate:
                raise BindingConflict("保留或清理的角色已不存在，或目标QQ已有存档，请重新查询。")
            for uid in [*plan["ids"], keep]:
                if uid and (uid in (".", "..") or any(c in uid for c in "/\\:\x00") or len(uid.encode()) > 210):
                    raise BindingConflict("玩家目录名称无效，请联系管理员核对。")
            _directory_id(self.players)
            plan["directories"] = {uid: _directory_id(self.players / uid) for uid in plan["ids"]}
            self._validate(db, plan)
        return plan

    def _done(self, uow, plan, step):
        receipt = self.ledger.get(uow, plan["op"], f"{_ACTION}.{step}")
        if receipt is None:
            return False
        if receipt.request_hash != request_hash(plan) or receipt.status != "applied":
            raise BindingConflict("绑定步骤回执不一致，请联系管理员核对。")
        return True

    def _mark(self, uow, plan, step):
        action = f"{_ACTION}.{step}"
        self.ledger.begin(uow, plan["op"], action, plan)
        self.ledger.finish(uow, OperationOutcome.applied(plan["op"], action, data={"step": step}))

    def _validate(self, db, plan):
        game, player = db["game_db"], db["player_db"]
        _check_map_battles(player, [plan["keep"], *plan["ids"]])
        protected = self._check_bindings(game, plan)
        protected.add(plan["keep"])
        avatars = _owned_avatars(player, plan["ids"][0], protected)
        expected = [] if self._done(player, plan, "player_db") else plan["ids"][1:]
        if avatars != expected or protected.intersection(plan["ids"]):
            raise BindingConflict("化身归属已改变，请核对原存档和化身后重新绑定。")
        for uid, identity in plan["profiles"].items():
            if _profile(game, uid) != identity:
                raise BindingConflict("保留或清理的角色已被更换，请核对存档后重新绑定。")
        for _, table, columns in _tables(game):
            if "sect_owner" in columns:
                for uid in plan["ids"]:
                    if game.query_one(f"SELECT 1 FROM {table} WHERE CAST(sect_owner AS TEXT)=?", (uid,)):
                        raise BindingConflict("待清理角色仍是宗主，请先转让宗主后重新绑定。")
        if str(self.players.resolve()) != plan["players"]:
            raise BindingConflict("玩家目录位置已改变，请联系管理员核对。")

    def _start(self, plan):
        with self._locked_databases() as db:
            game = db["game_db"]
            for other in self._pending(game):
                if other == plan:
                    return
                if set(filter(None, [plan["keep"], *plan["ids"]])).intersection([other["keep"], *other["ids"]]):
                    raise BindingConflict("该角色已有绑定任务待恢复，请先完成原操作。")
            self._validate(db, plan)
            for uid, identity in plan["directories"].items():
                if _directory_id(self.players / uid) != identity:
                    raise BindingConflict("待清理目录已更换，请先核对存档后重新绑定。")
            if self.ledger.begin(game, plan["op"], _ACTION, plan):
                raise BindingConflict("这次绑定已处理，请查询绑定状态。")
            payload = dict(status="started", action=_ACTION, operation_id=plan["op"], data=plan)
            changed = game.execute("UPDATE operation_ledger SET result_json=? WHERE operation_id=? AND action=?",
                                   (json.dumps(payload, ensure_ascii=False), plan["op"], _ACTION))
            if changed.rowcount != 1:
                raise RuntimeError("binding plan was not saved")

    def _isolate(self, plan, *, purging=False):
        _directory_id(self.players)
        _directory_id(self.archive)
        for uid, identity in plan["directories"].items():
            source = self.players / uid
            target = self.archive / f"{uid}_{plan['op'].split(':')[-1]}"
            original, isolated = _directory_id(source), _directory_id(target)
            if original is not None:
                if purging or original != identity or isolated is not None:
                    raise BindingConflict("原位置发现新玩家目录，已停止清理，请联系管理员核对。")
                self.archive.mkdir(mode=0o700, parents=True, exist_ok=True)
                source.rename(target)
                isolated = _directory_id(target)
            if isolated is not None:
                if identity is None or isolated[:2] != identity[:2]:
                    raise BindingConflict("隔离目录不属于此次绑定，请联系管理员核对。")
                if purging and not plan["migrate"]:
                    shutil.rmtree(target)
            elif identity and (not purging or plan["migrate"]):
                raise BindingConflict("原玩家目录及隔离目录均未找到，请联系管理员核对。")

    @staticmethod
    def _clean(uow, key, plan):
        changed = _delete_owned_reports(uow, plan["ids"]) if key == "player_db" else 0
        for name, table, columns in _tables(uow):
            if "user_id" not in columns or (plan["migrate"] and key == "game_db" and name == "user_xiuxian"):
                continue
            user_column = ("user_id" if name in {"map_combat_settlement", "battle_report_participants"}
                           else "CAST(user_id AS TEXT)")
            for uid in plan["ids"]:
                if name == "partner" and "partner_id" in columns:
                    uow.execute("UPDATE partner SET partner_id=NULL,bind_time=NULL,affection=0 "
                                "WHERE CAST(partner_id AS TEXT)=?", (uid,))
                    if uow.query_one("SELECT 1 FROM partner WHERE CAST(partner_id AS TEXT)=?", (uid,)):
                        raise RuntimeError("partner unbind was not applied")
                cursor = uow.execute(f"DELETE FROM {table} WHERE {user_column}=?", (uid,))
                changed += int(cursor.rowcount > 0)
                if uow.query_one(f"SELECT 1 FROM {table} WHERE {user_column}=?", (uid,)):
                    raise RuntimeError("player cleanup was not applied")
        return changed

    def clean(self, plan) -> int:
        self._start(plan)
        changed = 0
        with self._locked_databases() as db:
            game = db["game_db"]
            if self._done(game, plan, "game_db"):
                return 0
            self._validate(db, plan)
            self._isolate(plan)
            self._mark(game, plan, "isolated")
            for key in reversed(_DATABASES):
                if not self._done(db[key], plan, key):
                    changed += self._clean(db[key], key, plan)
                    self._mark(db[key], plan, key)
        return changed

    def finish(self, plan):
        with self._locked_databases() as db:
            game = db["game_db"]
            if not all(self._done(db[key], plan, key) for key in _DATABASES):
                raise BindingConflict("绑定清理步骤尚未完成，请重试。")
            self._check_bindings(game, plan)
            keep = plan["keep"]
            active = plan["qq"] if plan["migrate"] else keep
            if keep and _profile(game, active) != plan["profiles"][keep]:
                raise BindingConflict("未找到原保留存档，请联系管理员核对。")
            discarded = [keep] if plan["migrate"] else plan["ids"]
            if any(_profile(game, uid) for uid in discarded):
                raise BindingConflict("原角色位置已有新存档，请联系管理员核对。")
            if not plan["migrate"]:
                self._isolate(plan, purging=True)
            self._mark(game, plan, "directories")
            if plan["app"]:
                QqIdentityBindingStore.write_binding(game, plan["app"], plan["owner"], plan["qq"], active)
            self.ledger.finish(game, OperationOutcome.applied(plan["op"], _ACTION, data={"active": active}))

    def delete_player_profile(self, user_id: str, protected_ids: tuple[str, ...] = ()) -> int:
        uid = str(user_id or "").strip()
        if not uid or uid in protected_ids:
            return 0
        plan = self.pending("", uid) or self.freeze(appid="", owner=uid, qq="", keep="", drop=uid,
                                                    binding=None, protected=protected_ids)
        count = self.clean(plan)
        self.finish(plan)
        return count


__all__ = [
    "AvatarProbe",
    "BindingConflict",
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
