"""Application service for 修仙绑定QQ号 command and runtime ID resolution."""

from __future__ import annotations

import shutil
import time
from pathlib import Path
from typing import Any, Callable

from ...infrastructure.database import DatabaseUnitOfWork
from ...infrastructure.clock import SystemClock
from ...infrastructure.database.qq_identity_binding import (
    PlayerDataInspector,
    QqIdentityBindingStore,
    default_game_databases,
    fetch_avatar_signature,
    parse_qq_number,
    qq_number_avatar_url,
    qq_openid_avatar_url,
    verify_avatar_match,
)
from ...paths import get_paths

STORE_TTL_SECONDS = 60.0
_runtime_cache: dict[str, Any] = {"ts": 0.0, "map": {}}


class QqIdentityService:
    def __init__(
        self,
        *,
        databases: dict[str, Path] | None = None,
        players_dir: str | Path | None = None,
        store: QqIdentityBindingStore | None = None,
        inspector: PlayerDataInspector | None = None,
        avatar_fetcher: Callable[..., dict[str, Any]] = fetch_avatar_signature,
        id_migrator_factory: Callable[[], Any] | None = None,
        clock: Any | None = None,
    ) -> None:
        paths = get_paths()
        self.databases = databases or default_game_databases(
            paths.game_db, paths.player_db, paths.impart_db, paths.trade_db
        )
        self.store = store or QqIdentityBindingStore(self.databases["game_db"])
        self.inspector = inspector or PlayerDataInspector(self.databases)
        self.avatar_fetcher = avatar_fetcher
        self.players_dir = Path(players_dir) if players_dir is not None else paths.players
        self._id_migrator_factory = id_migrator_factory
        self.clock = clock or SystemClock()

    def _id_migrator(self):
        if self._id_migrator_factory is not None:
            return self._id_migrator_factory()
        from ..admin.id_update_repository import AdminIdUpdateSqlRepository
        from ...infrastructure.database.player_data_access import invalidate_player_data_cache
        from ...infrastructure.database.game_storage import invalidate_all_user_id_cache_if_initialized

        return AdminIdUpdateSqlRepository(
            {
                "game_db": self.databases["game_db"],
                "impart_db": self.databases["impart_db"],
                "trade_db": self.databases["trade_db"],
                "player_db": self.databases["player_db"],
            },
            self.players_dir,
            invalidate_user_id_cache=invalidate_all_user_id_cache_if_initialized,
            invalidate_player_data_cache=invalidate_player_data_cache,
        )

    def _clear_residual_without_profile(self, target_qq: str) -> int:
        """Remove residual non-profile rows under ``target_qq`` and archive its players dir.

        Only called when target_qq has NO row in user_xiuxian (verified by caller).
        Directory is moved to a non-watched archive directory outside players/.
        """
        cleaned = 0
        for key, db in self.databases.items():
            if not db.is_file():
                continue
            # Only per-user rows are residual for a target QQ with no profile;
            # group_id / partner_id reference shared groups or other players.
            target_cols = frozenset({"user_id"})
            with DatabaseUnitOfWork(db, immediate=True) as uow:
                tables = [
                    str(r["name"])
                    for r in uow.query_all(
                        "SELECT name FROM sqlite_master WHERE type='table' "
                        "AND name NOT LIKE 'sqlite_%' AND name NOT LIKE 'admin_id_%'"
                    )
                ]
                targets: list[tuple[str, str]] = []
                for table in tables:
                    cols = {
                        str(c["name"])
                        for c in uow.query_all(f'PRAGMA table_info("{table.replace(chr(34), chr(34) * 2)}")')
                    }
                    for col in sorted(cols & target_cols):
                        targets.append((table, col))
                # Non-primary tables first; user_xiuxian last just in case.
                targets.sort(key=lambda item: (item[0] == "user_xiuxian", item[0], item[1]))
                for table, col in targets:
                    try:
                        cur = uow.execute(
                            f'DELETE FROM "{table.replace(chr(34), chr(34) * 2)}" '
                            f'WHERE CAST("{col}" AS TEXT)=?',
                            (target_qq,),
                        )
                        cleaned += max(0, int(cur.rowcount or 0))
                    except Exception:
                        continue

        old_dir = self.players_dir / target_qq
        if old_dir.exists() or old_dir.is_symlink():
            archive_root = old_dir.parent.parent / "qq_bind_archived_dirs"
            archive_root.mkdir(parents=True, exist_ok=True)
            stamp = str(int(time.time()))
            archive_target = archive_root / f"{target_qq}_{stamp}"
            shutil.move(str(old_dir), str(archive_target))
        return cleaned

    def handle(self, *, raw_openid: str, appid: str, argument: str, sender_qq_id: str = "") -> tuple[bool, str]:
        text = str(argument or "").strip()
        appid = str(appid or "").strip()
        openid = str(raw_openid or "").strip()
        if not openid:
            return False, "未能识别你当前平台身份，请在官方QQ机器人私聊或群聊中发送本指令。"
        if not appid:
            return False, "当前机器人不是官方QQ机器人（缺少 appid），无法使用QQ号头像校验绑定。"

        # 1. Cancel any pending confirmation by simply not confirming.
        if text.startswith("确认删除") or text.startswith("选择"):
            return self._handle_choice_or_confirm(openid, appid, text)

        # 2. Query current binding when argument empty.
        if not text:
            return True, self._status_text(appid, openid)

        target_qq = parse_qq_number(text)
        if target_qq is None:
            return False, "指令格式：修仙绑定QQ号 <QQ号>\n查询绑定状态：修仙绑定QQ号\n绑定不会把QQ号展示给群内其他成员以外的接口使用。"

        binding = self.store.get_by_openid(appid, openid)
        if binding and str(binding["qq_id"]) == target_qq and str(binding["active_user_id"]) == target_qq:
            return True, f"你已经绑定了 QQ号 {target_qq}，当前修仙身份就是 QQ号存档，无需重复绑定。"

        # Avatar verification.
        openid_probe = self.avatar_fetcher(qq_openid_avatar_url(appid, openid))
        qq_probe = self.avatar_fetcher(qq_number_avatar_url(target_qq))
        ok, detail = verify_avatar_match(openid_probe, qq_probe)
        if not ok:
            return False, f"绑定校验未通过：{detail}"

        # Determine candidates with existing gameplay data among current openid and target QQ.
        # If current user_id came via OneBot/another mapping (rare here), only include openid + QQ.
        candidates = []
        for candidate_id, kind_label in ((openid, "当前机器人身份(openid)"), (target_qq, "QQ号")):
            summary = self.inspector.profile_summary(candidate_id)
            if summary is not None and not any(c[0] == candidate_id for c in candidates):
                candidates.append((candidate_id, kind_label, summary))

        if len(candidates) >= 2:
            # Multiple IDs hold profiles: do NOT delete automatically; ask player to choose.
            lines = [
                f"头像校验已通过（{detail}），但你的当前身份和 QQ号 {target_qq} 下都存在修仙存档：",
            ]
            for idx, (cid, label, info) in enumerate(candidates, start=1):
                masked = cid if len(cid) < 12 else f"{cid[:6]}…{cid[-4:]}"
                lines.append(
                    f"{idx}. {label}（{masked}）：{info.get('user_name') or '道友'}｜{info.get('level') or '未知境界'}｜灵石 {info.get('stone')}"
                )
            lines.append(
                "请选择要继续使用的存档：\n"
                "· 保留 QQ号 存档请发送：修仙绑定QQ号 选择QQ\n"
                f"· 保留当前旧身份存档请发送：修仙绑定QQ号 选择当前\n"
                "⚠️ 重要警告：确认选择后，未选中的那份存档数据将被永久删除（不可恢复），另一个ID后续将合并使用你选中的ID！"
            )
            # Store a short-lived pending intent in memory (not persisted) keyed by appid+openid.
            _PENDING_CHOICES[(appid, openid)] = {
                "qq_id": target_qq,
                "candidates": [c[0] for c in candidates],
                "expires": time.time() + 180,
            }
            return True, "\n".join(lines)

        # Only one side has a profile (or neither):
        # Default active_user_id is QQ号. If only openid has profile, migrate it to QQ号 so player keeps their progress.
        active_id = target_qq
        migrated_note = ""
        openid_summary = self.inspector.profile_summary(openid)
        qq_summary = self.inspector.profile_summary(target_qq)
        if openid_summary is not None and qq_summary is None and openid != target_qq:
            cleaned = self._clear_residual_without_profile(target_qq)
            migration_op_id = f"qq-bind-migrate:{appid}:{openid}:{target_qq}"
            result = self._id_migrator().update(
                migration_op_id, openid, target_qq
            )
            if not result.ok and result.code == "user_id_conflict":
                # A concurrent/rebuilt plan or idempotency replay conflict on the same operation_id:
                # fall back to a fresh operation id once residuals are clean.
                cleaned += self._clear_residual_without_profile(target_qq)
                result = self._id_migrator().update(
                    f"{migration_op_id}:{int(time.time())}", openid, target_qq
                )
            if not result.ok:
                return False, f"头像已验证通过，但将原身份数据迁移到 QQ号 {target_qq} 时失败：{result.message or result.code}。数据未丢失，请稍后重试。"
            migrated_note = f"\n已把原身份存档（境界：{openid_summary.get('level')}）完整迁移到 QQ号 {target_qq} 下。"
        elif binding and str(binding["active_user_id"]) not in {target_qq, openid}:
            active_id = str(binding["active_user_id"])

        self.store.upsert_binding(appid, openid, target_qq, active_id)
        _invalidate_runtime_map_cache()
        return True, (
            f"绑定成功！已校验{detail}。\n"
            f"你的 QQ号：{target_qq}\n"
            f"此后你在本机器人下的修仙身份将统一使用 QQ号（{active_id}）。{migrated_note}\n"
            "提示：不同官方机器人的 openid 各不相同，换官方机器人时需在新机器人处再执行一次绑定。"
        )

    def _handle_choice_or_confirm(self, openid: str, appid: str, text: str) -> tuple[bool, str]:
        pending = _PENDING_CHOICES.get((appid, openid))
        if text in {"选择QQ", "选择qq", "选择 QQ"}:
            choice = "qq"
        elif text in {"选择当前", "选择原ID", "选择旧身份"}:
            choice = "current"
        else:
            choice = None
        if pending and pending["expires"] > time.time() and choice is not None:
            keep_id = pending["qq_id"] if choice == "qq" else next(
                c for c in pending["candidates"] if c != pending["qq_id"]
            )
            drop_ids = [c for c in pending["candidates"] if c != keep_id]
            # Require explicit confirmation token so a stray tap cannot delete.
            _PENDING_CHOICES[(appid, openid)]["keep"] = keep_id
            _PENDING_CHOICES[(appid, openid)]["drop"] = drop_ids
            return True, (
                f"已选择保留 ID：{keep_id[:6]}…{keep_id[-4:] if len(keep_id) > 12 else keep_id}。\n"
                f"⚠️ 最后确认：即将永久删除另外 {len(drop_ids)} 份身份的全部存档数据（修为、背包、物品、道侣师徒等）！此操作不可撤销！\n"
                "如果你完全确认删除其他ID的数据，请在 2 分钟内发送：\n"
                f"修仙绑定QQ号 确认删除 {keep_id[-6:] if len(keep_id) >= 6 else keep_id}"
            )
        if text.startswith("确认删除") and pending and pending["expires"] > time.time() and "keep" in pending:
            parts = text.split()
            tail = parts[1] if len(parts) >= 2 else ""
            expected_tail = pending["keep"][-6:] if len(pending["keep"]) >= 6 else pending["keep"]
            if tail != expected_tail:
                return False, f"确认口令不正确（请输入 {expected_tail}），本次未删除任何数据。"
            keep_id = str(pending["keep"])
            for drop_id in pending.get("drop", ()):
                self.inspector.delete_player_profile(drop_id, protected_ids=(keep_id,))
                # Ensure no lingering binding row still maps openid to deleted profile.
                for row in self.store.get_by_qq(appid, pending["qq_id"]):
                    if str(row["active_user_id"]) == str(drop_id):
                        self.store.set_active_user_id(appid, str(row["openid"]), keep_id)
            self.store.upsert_binding(appid, openid, pending["qq_id"], keep_id)
            _PENDING_CHOICES.pop((appid, openid), None)
            _invalidate_runtime_map_cache()
            return True, (
                f"已永久清理未选中的身份数据，你后续将统一使用存档 ID：{keep_id}。\n"
                "切换官方机器人时，请在新机器人上重新执行 修仙绑定QQ号 <你的QQ号>。"
            )
        return False, "没有待确认的绑定选择或选择已超时。请重新发送：修仙绑定QQ号 <QQ号> 获取选项。"

    def _status_text(self, appid: str, openid: str) -> str:
        binding = self.store.get_by_openid(appid, openid)
        summary = self.inspector.profile_summary(openid)
        lines = ["【QQ绑定状态】"]
        if binding:
            active_id = str(binding["active_user_id"])
            lines.append(f"本机器人 QQ绑定：已绑定 QQ号 {binding['qq_id']}")
            lines.append(f"当前生效修仙ID：{active_id}")
        else:
            lines.append("本机器人 QQ绑定：未绑定（仍使用当前平台身份ID）")
        if summary:
            lines.append(f"当前身份存档：{summary.get('user_name') or '道友'}｜{summary.get('level') or ''}｜灵石 {summary.get('stone')}")
        else:
            lines.append("当前身份存档：尚未在修仙界注册")
        lines.append("绑定指令：修仙绑定QQ号 <你的QQ号>（会校验QQ头像是否一致）")
        return "\n".join(lines)


_PENDING_CHOICES: dict[tuple[str, str], dict[str, Any]] = {}


def _invalidate_runtime_map_cache() -> None:
    _runtime_cache["ts"] = 0.0
    _runtime_cache["map"] = {}


def resolve_bound_active_id(appid: str, raw_id: str) -> str | None:
    """Fast cached lookup used by event/user_id resolution.

    Returns ``active_user_id`` only when ``raw_id`` matches a bound openid row
    under ``appid``. Different official bots have different appids, so bindings
    never leak across bots. The cache only stores rows loaded from the local DB.
    """
    appid = str(appid or "").strip()
    raw_id = str(raw_id or "").strip()
    if not appid or not raw_id:
        return None
    now = time.time()
    if now - float(_runtime_cache["ts"]) > STORE_TTL_SECONDS:
        store = QqIdentityBindingStore(get_paths().game_db)
        if store.database.is_file():
            with _runtime_cache_lock():
                if time.time() - float(_runtime_cache["ts"]) > STORE_TTL_SECONDS:
                    from ...infrastructure.database import DatabaseUnitOfWork

                    mapping: dict[tuple[str, str], str] = {}
                    try:
                        with DatabaseUnitOfWork(store.database, read_only=True) as uow:
                            tables = {
                                str(r["name"])
                                for r in uow.query_all(
                                    "SELECT name FROM sqlite_master WHERE type='table' AND name=?",
                                    (QqIdentityBindingStore.TABLE,),
                                )
                            }
                            rows = (
                                uow.query_all(
                                "SELECT appid,openid,active_user_id FROM qq_identity_bindings"
                                )
                                if QqIdentityBindingStore.TABLE in tables
                                else []
                            )
                            for row in rows:
                                mapping[(str(row["appid"]), str(row["openid"]))] = str(row["active_user_id"])
                    except Exception:
                        mapping = {}
                    _runtime_cache["map"] = mapping
                    _runtime_cache["ts"] = time.time()
    return _runtime_cache["map"].get((appid, raw_id))


from threading import Lock

_CACHE_LOCK = Lock()


def _runtime_cache_lock() -> Lock:
    return _CACHE_LOCK


__all__ = ["QqIdentityService", "resolve_bound_active_id"]
