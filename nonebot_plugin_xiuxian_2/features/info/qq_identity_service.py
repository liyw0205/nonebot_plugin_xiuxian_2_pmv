"""Application service for 修仙绑定QQ号 command and runtime ID resolution."""

from __future__ import annotations

import logging
import sqlite3
import time
import uuid
from pathlib import Path
from threading import Lock
from typing import Any, Callable

from ...infrastructure.database import DatabaseUnitOfWork
from ...infrastructure.clock import SystemClock
from ...infrastructure.database.qq_identity_binding import (
    BindingConflict,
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
_CHOICE_LOCK = Lock()
_PENDING_CHOICES: dict[tuple[str, str], dict[str, Any]] = {}
_CONFIRM_SECONDS = 120
_LOGGER = logging.getLogger(__name__)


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
        self.avatar_fetcher = avatar_fetcher
        self.players_dir = Path(players_dir) if players_dir is not None else paths.players
        self.inspector = inspector or PlayerDataInspector(self.databases, self.players_dir)
        self._id_migrator_factory = id_migrator_factory
        self.clock = clock or SystemClock()

    def _id_migrator(self):
        if self._id_migrator_factory is not None:
            return self._id_migrator_factory()
        from ..admin.id_update_repository import AdminIdUpdateSqlRepository
        from ...infrastructure.database.player_data_access import invalidate_player_data_cache
        from ...infrastructure.database.game_storage import invalidate_all_user_id_cache_if_initialized

        class BindingIdUpdate(AdminIdUpdateSqlRepository):
            @staticmethod
            def _id_table_targets(uow, database_key):
                # Team and chat IDs are shared. Only avatar has the secondary
                # identity columns that must follow a player's main profile.
                for table, column in AdminIdUpdateSqlRepository._id_table_targets(uow, database_key):
                    if column == "group_id" or (column in {"active_id", "main_id"} and table != "avatar"):
                        continue
                    yield table, column

        return BindingIdUpdate(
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

    def handle(self, *, raw_openid: str, appid: str, argument: str, sender_qq_id: str = "") -> tuple[bool, str]:
        text = str(argument or "").strip()
        appid = str(appid or "").strip()
        openid = str(raw_openid or "").strip()
        if not openid:
            return False, "未能识别你当前平台身份，请在官方QQ机器人私聊或群聊中发送本指令。"
        if not appid:
            return False, "当前机器人不是官方QQ机器人（缺少 appid），无法使用QQ号头像校验绑定。"

        try:
            return self._handle(openid, appid, text)
        except BindingConflict as exc:
            return False, str(exc)
        except (OSError, sqlite3.DatabaseError, RuntimeError, ValueError) as exc:
            ref = uuid.uuid4().hex[:10]
            _LOGGER.error("QQ binding interrupted ref=%s error=%s", ref, type(exc).__name__)
            return False, (f"绑定处理未完成，请勿操作相关存档。请重发原指令或查询绑定状态继续处理，"
                           f"若仍失败请联系管理员（定位号 {ref}）。")

    def _handle(self, openid, appid, text):
        if not text:
            return True, self._status_text(appid, openid)

        if text.startswith(("确认删除", "选择")):
            with _CHOICE_LOCK:
                return self._handle_choice_or_confirm(openid, appid, text)

        with _CHOICE_LOCK:
            _PENDING_CHOICES.pop((appid, openid), None)

        target_qq = parse_qq_number(text)
        if target_qq is None:
            return False, "指令格式：修仙绑定QQ号 <QQ号>\n查询绑定状态：修仙绑定QQ号\n绑定不会把QQ号展示给群内其他成员以外的接口使用。"

        with _CHOICE_LOCK:
            recovering = self.inspector.pending(appid, openid)
            if recovering:
                if recovering["migrate"] and recovering["qq"] == target_qq:
                    return self._complete(recovering)
                return False, self._recovery_hint(recovering)
            binding = self.store.get_by_openid(appid, openid)
            if binding and str(binding["qq_id"]) == target_qq:
                return True, f"你已经绑定了 QQ号 {target_qq}，当前生效修仙ID：{binding['active_user_id']}，无需重复绑定。"

        # Avatar verification.
        openid_probe = self.avatar_fetcher(qq_openid_avatar_url(appid, openid))
        qq_probe = self.avatar_fetcher(qq_number_avatar_url(target_qq))
        ok, detail = verify_avatar_match(openid_probe, qq_probe)
        if not ok:
            return False, f"绑定校验未通过：{detail}"

        with _CHOICE_LOCK:
            recovering = self.inspector.pending(appid, openid)
            if recovering:
                return False, self._recovery_hint(recovering)
            if self.store.get_by_openid(appid, openid) != binding:
                return False, "绑定已切换，请重新查询绑定状态。"
            return self._verified(openid, appid, target_qq, binding, detail)

    _PENDING_MAP_HINT = (
        "你的旧身份还有未结算的地图节点战斗。请先完成该场战斗的结算，或按提示明确放弃并核对后，再重新绑定。\n"
        "本次未迁移、未删除任何存档。"
    )

    def _pending_map_battles(self, user_ids) -> list[str]:
        """返回仍持有未结算地图节点战斗计划的候选ID（快照为空的已结算行不算）。"""
        player_db = self.databases.get("player_db")
        if player_db is None:
            return []
        wanted = {str(x) for x in user_ids}
        try:
            with DatabaseUnitOfWork(player_db, read_only=True) as uow:
                rows = uow.query_all("SELECT user_id, snapshot FROM map_combat_settlement")
        except sqlite3.Error:
            return []  # 旧库没有地图模块时视为无待结算。
        return [str(r["user_id"]) for r in rows
                if str(r["user_id"]) in wanted and str(r["snapshot"] or "").strip()]

    def _verified(self, openid, appid, target_qq, binding, detail):
        if self._pending_map_battles((openid, target_qq)):
            return False, self._PENDING_MAP_HINT
        existing = [binding["qq_id"], binding["active_user_id"]] if binding else None
        legacy = self.inspector.pending_migration(appid, openid, target_qq)
        if legacy:
            result = self._id_migrator().update(legacy, openid, target_qq)
            if not result.ok:
                return False, "原有身份迁移仍待恢复，请重发原绑定指令，勿操作相关存档。"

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
                "请在 3 分钟内操作。请选择要继续使用的存档：\n"
                "· 保留 QQ号 存档请发送：修仙绑定QQ号 选择QQ\n"
                f"· 保留当前旧身份存档请发送：修仙绑定QQ号 选择当前\n"
                "⚠️ 重要警告：确认选择后，未选中的那份存档数据将被永久删除（不可恢复），另一个ID后续将合并使用你选中的ID！"
            )
            # Store a short-lived pending intent in memory (not persisted) keyed by appid+openid.
            _PENDING_CHOICES[(appid, openid)] = {
                "qq_id": target_qq,
                "candidates": [c[0] for c in candidates],
                "expires": self.clock.now().timestamp() + 180,
                "binding": existing,
                "profiles": self.inspector.identities(openid, target_qq),
            }
            return True, "\n".join(lines)

        # Only one side has a profile (or neither):
        # Default active_user_id is QQ号. If only openid has profile, migrate it to QQ号 so player keeps their progress.
        if candidates and candidates[0][0] == openid and openid != target_qq:
            plan = self.inspector.freeze(appid=appid, owner=openid, qq=target_qq, keep=openid,
                                         drop=target_qq, binding=existing, migrate=True)
            return self._complete(plan)
        active_id = target_qq
        if binding and str(binding["active_user_id"]) not in {target_qq, openid}:
            active_id = str(binding["active_user_id"])
        self.inspector.bind_without_cleanup(appid, openid, target_qq, active_id, existing)
        _invalidate_runtime_map_cache()
        return True, (
            f"绑定成功！已校验{detail}。\n"
            f"你的 QQ号：{target_qq}\n"
            f"此后你在本机器人下的修仙身份将统一使用存档（{active_id}）。\n"
            "提示：不同官方机器人的 openid 各不相同，换官方机器人时需在新机器人处再执行一次绑定。"
        )

    @staticmethod
    def _recovery_hint(plan):
        command = plan["qq"] if plan["migrate"] else f"确认删除 {plan['keep'][-6:]}"
        return f"你有未完成的绑定，请勿操作相关存档。继续处理请发送：修仙绑定QQ号 {command}"

    def _complete(self, plan):
        from ..admin.id_mutation_lock import exclusive_id_mutation_lock
        from ...infrastructure.database.game_storage import invalidate_all_user_id_cache_if_initialized

        with exclusive_id_mutation_lock(self.databases["game_db"]):
            self.inspector.clean(plan)
        invalidate_all_user_id_cache_if_initialized()
        if plan["migrate"]:
            # Admin updates acquire their own interprocess lock. Always replay
            # this operation even when only the game.db step was committed.
            result = self._id_migrator().update(plan["op"], plan["owner"], plan["qq"])
            if not result.ok:
                if result.code == "user_id_conflict":
                    return False, "目标QQ存档或目录已被占用，已停止迁移，请联系管理员核对。"
                return False, self._recovery_hint(plan)
        with exclusive_id_mutation_lock(self.databases["game_db"]):
            self.inspector.finish(plan)
        _invalidate_runtime_map_cache()
        _PENDING_CHOICES.pop((plan["app"], plan["owner"]), None)
        if plan["migrate"]:
            return True, f"绑定成功！已把原身份存档完整迁移到 QQ号 {plan['qq']} 下。"
        return True, (f"已永久清理未选中的身份数据，你后续将统一使用存档 ID：{plan['keep']}。\n"
                      "切换官方机器人时，请在新机器人上重新执行 修仙绑定QQ号 <你的QQ号>。")

    def _handle_choice_or_confirm(self, openid: str, appid: str, text: str) -> tuple[bool, str]:
        recovering = self.inspector.pending(appid, openid)
        if recovering:
            if not recovering["migrate"] and text.split() == ["确认删除", recovering["keep"][-6:]]:
                return self._complete(recovering)
            return False, self._recovery_hint(recovering)
        pending = _PENDING_CHOICES.get((appid, openid))
        now = self.clock.now().timestamp()
        if pending and pending["expires"] <= now:
            _PENDING_CHOICES.pop((appid, openid), None)
            pending = None
        if text in {"选择QQ", "选择qq", "选择 QQ"}:
            choice = "qq"
        elif text in {"选择当前", "选择原ID", "选择旧身份"}:
            choice = "current"
        else:
            choice = None
        if pending and choice is not None:
            keep_id = pending["qq_id"] if choice == "qq" else next(
                c for c in pending["candidates"] if c != pending["qq_id"]
            )
            drop_ids = [c for c in pending["candidates"] if c != keep_id]
            # 未结算战斗快照按旧 user_id 寻址：删除候选会让待结计划永远无法结算，先停止且不删除。
            if self._pending_map_battles(drop_ids):
                return False, self._PENDING_MAP_HINT
            pending.pop("plan", None)
            plan = self.inspector.freeze(appid=appid, owner=openid, qq=pending["qq_id"], keep=keep_id,
                                         drop=drop_ids[0], binding=pending["binding"])
            if any(plan["profiles"][uid] != identity for uid, identity in pending["profiles"].items()):
                return False, "候选存档已被更换，请重新绑定。"
            pending.update(plan=plan, expires=now + _CONFIRM_SECONDS)
            return True, (
                f"已选择保留 ID：{keep_id if len(keep_id) <= 12 else keep_id[:6] + '…' + keep_id[-4:]}。\n"
                f"⚠️ 最后确认：即将永久删除另一份存档及其 {len(plan['ids']) - 1} 个化身（修为、背包、物品、道侣师徒等）！此操作不可撤销！\n"
                "如果你完全确认删除其他ID的数据，请在 2 分钟内发送：\n"
                f"修仙绑定QQ号 确认删除 {keep_id[-6:] if len(keep_id) >= 6 else keep_id}"
            )
        if text.startswith("确认删除") and pending and "plan" in pending:
            expected_tail = pending["plan"]["keep"][-6:]
            if text.split() != ["确认删除", expected_tail]:
                return False, f"确认口令不正确（请输入 {expected_tail}），本次未删除任何数据。"
            return self._complete(pending["plan"])
        return False, "没有待确认的绑定选择或选择已超时。请重新发送：修仙绑定QQ号 <QQ号> 获取选项。"

    def _status_text(self, appid: str, openid: str) -> str:
        from .avatar_application import PlayerAvatarApplication

        binding = self.store.get_by_openid(appid, openid)
        active_id = str(binding["active_user_id"]) if binding else openid
        effective = PlayerAvatarApplication(self.databases["player_db"]).get_active_user_id(active_id)
        summary = self.inspector.profile_summary(effective)
        lines = ["【QQ绑定状态】"]
        if binding:
            lines.append(f"本机器人 QQ绑定：已绑定 QQ号 {binding['qq_id']}")
            lines.append(f"当前生效修仙ID：{effective}")
        else:
            lines.append("本机器人 QQ绑定：未绑定（仍使用当前平台身份ID）")
        if summary:
            lines.append(f"当前身份存档：{summary.get('user_name') or '道友'}｜{summary.get('level') or ''}｜灵石 {summary.get('stone')}")
        else:
            lines.append("当前身份存档：尚未在修仙界注册")
        recovering = self.inspector.pending(appid, openid)
        if recovering:
            lines.append(self._recovery_hint(recovering))
        else:
            lines.append("绑定指令：修仙绑定QQ号 <你的QQ号>（会校验QQ头像是否一致）")
        return "\n".join(lines)


def _invalidate_runtime_map_cache() -> None:
    with _runtime_cache_lock():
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


_CACHE_LOCK = Lock()


def _runtime_cache_lock() -> Lock:
    return _CACHE_LOCK


__all__ = ["QqIdentityService", "resolve_bound_active_id"]
