"""玩家的跨库资产总览（只读）。

玩家的「身家」分散在两个数据库、五张表里，此前只能靠 5 条以上命令各自拼：
`灵石`（base）、`灵庄`（bank）、`我的宗门`（sect）、`我的背包`（back）、
`我的竞技场`（arena）。本模块给出一次调用的合计视图。

只读：复用上述既有表与索引，不建表、不补列、不写请求期 DDL。可选段的旧库缺表、
缺列、缺行只省略该段；角色主表结构缺失或读取故障与真实未注册分别报告。
"""

from __future__ import annotations

import logging
from pathlib import Path
from threading import RLock
from typing import Any, Mapping
from uuid import uuid4

from ...core.numeric import as_int_like
from ...infrastructure.database import DatabaseUnitOfWork

logger = logging.getLogger(__name__)


def _int(value: Any) -> int:
    try:
        return as_int_like(value or 0)
    except (TypeError, ValueError):
        return 0


class PlayerAssetsOverviewApplication:
    """Compose one player's assets from the existing per-feature tables."""

    _SCHEMA_TABLES = {
        "main": ("user_xiuxian", "sects", "bank_accounts", "back"),
        "player_data": ("arena",),
    }

    def __init__(self, game_database: str | Path, player_database: str | Path) -> None:
        self.game_database = str(game_database)
        self.player_database = str(player_database)
        self._schema_cache: dict[
            tuple[str, str, int, int, int], dict[str, frozenset[str]]
        ] = {}
        self._schema_cache_lock = RLock()

    # -- schema probing ---------------------------------------------------
    def _schema(self, uow: DatabaseUnitOfWork, schema: str, database: str | Path):
        version_row = uow.query_one(f"PRAGMA {schema}.schema_version")
        schema_version = int(version_row["schema_version"]) if version_row else -1
        try:
            stat = Path(database).stat()
            identity = (stat.st_dev, stat.st_ino)
        except OSError:
            identity = (0, 0)
        database_key = str(Path(database).resolve())
        key = (database_key, schema, schema_version, *identity)
        with self._schema_cache_lock:
            cached = self._schema_cache.get(key)
            if cached is not None:
                return cached

        tables = self._SCHEMA_TABLES[schema]
        placeholders = ",".join("?" for _ in tables)
        present = {
            str(row["name"])
            for row in uow.query_all(
                f"SELECT name FROM {schema}.sqlite_master "
                f"WHERE type='table' AND name IN ({placeholders})",
                tables,
            )
        }
        metadata = {
            table: frozenset(
                str(row["name"])
                for row in uow.query_all(f'PRAGMA {schema}.table_info("{table}")')
            )
            for table in tables
            if table in present
        }
        with self._schema_cache_lock:
            self._schema_cache = {
                cache_key: value
                for cache_key, value in self._schema_cache.items()
                if cache_key[:2] != key[:2]
            }
            self._schema_cache[key] = metadata
        return metadata

    def _read_game(
        self,
        uow: DatabaseUnitOfWork,
        user_id: str,
        schema: Mapping[str, frozenset[str]],
        profile: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        result: dict[str, Any] = {
            "found": False,
            "stone": None,
            "sect_name": None,
            "sect_contribution": None,
            "bank_saved": None,
            "bank_level": None,
            "bag_kinds": None,
            "bag_items": None,
        }
        columns = schema.get("user_xiuxian", frozenset())
        if "user_id" not in columns or "stone" not in columns:
            result.update(
                reason="schema_missing", subject="user_xiuxian",
                notice="角色数据结构不完整，请联系管理员检查。",
            )
            return result
        use_profile = (
            profile is not None
            and str(profile.get("user_id", "")) == user_id
            and "stone" in profile
            and ("sect_id" not in columns or "sect_id" in profile)
            and (
                "sect_contribution" not in columns
                or "sect_contribution" in profile
            )
        )
        if use_profile:
            row = profile
        else:
            sect_id_sql = "sect_id" if "sect_id" in columns else "NULL AS sect_id"
            contribution_sql = (
                "sect_contribution"
                if "sect_contribution" in columns
                else "NULL AS sect_contribution"
            )
            row = uow.query_one(
                f"SELECT stone, {sect_id_sql}, {contribution_sql} "
                "FROM user_xiuxian WHERE user_id=?",
                (user_id,),
            )
        if row is None:
            result.update(reason="user_missing", subject="actor")
            return result
        result["found"] = True
        result["stone"] = _int(row["stone"])

        # 宗门归属与贡献
        sect_id = row.get("sect_id") if "sect_id" in columns else None
        if sect_id not in (None, "", 0):
            sect_columns = schema.get("sects", frozenset())
            if {"sect_id", "sect_name"} <= sect_columns:
                sect = uow.query_one(
                    "SELECT sect_name FROM sects WHERE sect_id=?", (_int(sect_id),)
                )
                if sect is not None and str(sect["sect_name"] or "").strip():
                    result["sect_name"] = str(sect["sect_name"]).strip()
                    if "sect_contribution" in columns:
                        result["sect_contribution"] = _int(
                            row.get("sect_contribution")
                        )

        # 灵庄存款
        bank_columns = schema.get("bank_accounts", frozenset())
        if {"user_id", "saved_stone"} <= bank_columns:
            level_sql = "bank_level" if "bank_level" in bank_columns else "NULL AS bank_level"
            bank = uow.query_one(
                f"SELECT saved_stone,{level_sql} FROM bank_accounts WHERE user_id=?",
                (user_id,),
            )
            if bank is not None:
                result["bank_saved"] = _int(bank["saved_stone"])
                result["bank_level"] = str(bank["bank_level"] or "").strip() or None

        # 背包规模
        back_columns = schema.get("back", frozenset())
        if {"user_id", "goods_id", "goods_num"} <= back_columns:
            bag = uow.query_one(
                "SELECT COUNT(*) AS kinds,COALESCE(SUM(goods_num),0) AS items FROM back "
                "WHERE user_id=? AND COALESCE(goods_num,0)>0",
                (user_id,),
            )
            if bag is not None and _int(bag["kinds"]) > 0:
                result["bag_kinds"] = _int(bag["kinds"])
                result["bag_items"] = _int(bag["items"])
        return result

    def _read_player(
        self, uow: DatabaseUnitOfWork, user_id: str, schema: Mapping[str, frozenset[str]]
    ) -> dict[str, Any]:
        result: dict[str, Any] = {
            "arena_rank": None,
            "arena_score": None,
            "arena_honor": None,
        }
        columns = schema.get("arena", frozenset())
        if "user_id" not in columns:
            return result
        selected = ", ".join(
            f"{name}" if name in columns else f"NULL AS {name}"
            for name in ("rank", "score", "honor_points")
        )
        row = uow.query_one(
            f"SELECT {selected} FROM player_data.arena WHERE user_id=?", (user_id,)
        )
        if row is None:
            return result
        result["arena_rank"] = str(row["rank"] or "").strip() or None
        result["arena_score"] = _int(row["score"]) if "score" in columns else None
        result["arena_honor"] = (
            _int(row["honor_points"]) if "honor_points" in columns else None
        )
        return result

    # -- public -----------------------------------------------------------
    @staticmethod
    def _read_failure(subject: str) -> dict[str, Any]:
        reference = uuid4().hex[:12]
        logger.error(
            "assets overview read failed reason=assets_read_failed subject=%s reference=%s",
            subject, reference, exc_info=True,
        )
        return {
            "reason": "assets_read_failed",
            "subject": subject,
            "diagnostic_id": reference,
            "notice": (
                "竞技场资产暂时无法读取，请稍后再试。"
                if subject == "arena" else "暂时无法读取资产总览，请稍后再试。"
            ),
        }

    def overview(
        self, user_id: str, *, profile: Mapping[str, Any] | None = None
    ) -> dict[str, Any]:
        user_id = str(user_id or "").strip()
        payload: dict[str, Any] = {
            "found": False,
            "reason": None,
            "subject": None,
            "diagnostic_id": None,
            "notice": None,
            "stone": None,
            "sect_name": None,
            "sect_contribution": None,
            "bank_saved": None,
            "bank_level": None,
            "bag_kinds": None,
            "bag_items": None,
            "arena_rank": None,
            "arena_score": None,
            "arena_honor": None,
        }
        if not user_id:
            payload.update(reason="user_missing", subject="actor")
            return payload
        try:
            with DatabaseUnitOfWork(self.game_database, read_only=True) as uow:
                game_schema = self._schema(uow, "main", self.game_database)
                payload.update(self._read_game(uow, user_id, game_schema, profile))
                if payload["found"]:
                    try:
                        uow.attach_database(self.player_database, "player_data", read_only=True)
                        player_schema = self._schema(uow, "player_data", self.player_database)
                        payload.update(self._read_player(uow, user_id, player_schema))
                    except Exception:
                        payload.update(self._read_failure("arena"))
        except Exception:
            payload["found"] = False
            payload.update(self._read_failure("assets"))
        return payload


def _line(label: str, value: str) -> str:
    return f"{label}：{value}"


def format_assets_overview(payload: Mapping[str, Any], *, format_number=None) -> str:
    """Render the personal asset overview. Pure: no I/O, no NoneBot."""
    notice = str(payload.get("notice") or "")
    if payload.get("diagnostic_id"):
        notice += f"（定位号：{payload['diagnostic_id']}）"
    if not payload.get("found"):
        if payload.get("reason") not in (None, "user_missing"):
            return notice or "暂时无法读取资产总览，请稍后再试。"
        return "未找到角色数据，请先发送【我要修仙】。"

    fmt = format_number or (lambda value: f"{int(value):,}")
    lines = ["【我的资产总览】", _line("灵石", fmt(int(payload.get("stone") or 0)))]

    if payload.get("bank_saved") is not None:
        level = payload.get("bank_level")
        amount = fmt(int(payload["bank_saved"]))
        lines.append(_line("灵庄存款", f"{amount}（{level}）" if level else amount))

    if payload.get("sect_name"):
        contribution = payload.get("sect_contribution")
        name = str(payload["sect_name"])
        lines.append(
            _line("宗门", f"{name}（贡献 {fmt(int(contribution or 0))}）")
            if contribution is not None
            else _line("宗门", name)
        )

    if payload.get("bag_kinds") is not None:
        lines.append(
            _line(
                "背包",
                f"{fmt(int(payload['bag_kinds']))} 种 / 共 {fmt(int(payload.get('bag_items') or 0))} 个",
            )
        )

    if payload.get("arena_rank") is not None or payload.get("arena_score") is not None:
        parts = []
        if payload.get("arena_rank"):
            parts.append(str(payload["arena_rank"]))
        if payload.get("arena_score") is not None:
            parts.append(f"{fmt(int(payload['arena_score']))} 分")
        if payload.get("arena_honor") is not None:
            parts.append(f"荣誉 {fmt(int(payload['arena_honor']))}")
        if parts:
            lines.append(_line("竞技场", " · ".join(parts)))
    if notice:
        lines.append(notice)
    return "\n".join(lines)


__all__ = ["PlayerAssetsOverviewApplication", "format_assets_overview"]
