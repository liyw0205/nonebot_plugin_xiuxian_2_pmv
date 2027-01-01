"""Admin read-only aggregated player inspection (no schema creation or writes)."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from ...infrastructure.database import DatabaseUnitOfWork
from ...infrastructure.database.attached_uow import AttachedDatabaseUnitOfWork


def mask_identifier(value: Any) -> str:
    text = str(value or "")
    if not text:
        return ""
    if len(text) <= 6:
        return text[:1] + "***"
    return text[:2] + "***" + text[-4:]


def _tables(uow: DatabaseUnitOfWork, schema: str = "main") -> set[str]:
    return {str(r["name"]) for r in uow.query_all(f"SELECT name FROM {schema}.sqlite_master WHERE type='table'")}


def _cols(uow: DatabaseUnitOfWork, table: str, schema: str = "main") -> set[str]:
    return {str(r["name"]) for r in uow.query_all(f'PRAGMA {schema}.table_info("{table}")')}


def _paths(context: Any) -> tuple[Path, Path]:
    database = getattr(context, "database", None)
    if database is not None and hasattr(database, "path"):
        return Path(database.path("game_db")), Path(database.path("player_db"))
    if isinstance(context, dict):
        return Path(context["game_db"]), Path(context["player_db"])
    raise ValueError("context database paths are unavailable")


def _profile(row: dict[str, Any]) -> dict[str, Any]:
    return {
        "user_id": str(row.get("user_id") or ""),
        "user_name": str(row.get("user_name") or ""),
        "level": str(row.get("level") or ""),
        "stone": int(row.get("stone") or 0),
        "hp": int(row["hp"]) if row.get("hp") is not None else None,
        "mp": int(row["mp"]) if row.get("mp") is not None else None,
        "sect_id": row.get("sect_id"),
    }


def search_players(context: Any, query: str, page: int = 1, page_size: int = 20) -> dict[str, Any]:
    page, page_size = int(page), int(page_size)
    if page < 1 or not (1 <= page_size <= 100):
        raise ValueError("分页参数超出范围")
    query = str(query or "").strip()
    if len(query) > 64:
        raise ValueError("搜索内容过长")
    game_db, _ = _paths(context)
    missing: list[str] = []
    items: list[dict[str, Any]] = []
    total = 0
    if not game_db.is_file():
        missing.append("game_db")
    else:
        with DatabaseUnitOfWork(game_db, read_only=True) as uow:
            uow.execute("PRAGMA query_only=ON")
            if "user_xiuxian" not in _tables(uow):
                missing.append("user_xiuxian")
            else:
                cols = _cols(uow, "user_xiuxian")
                name_col = "user_name" if "user_name" in cols else "user_id"
                where, params = "", []
                if query:
                    escaped = query.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
                    pattern = f"%{escaped}%"
                    where = f"WHERE user_id LIKE ? ESCAPE '\\' OR CAST({name_col} AS TEXT) LIKE ? ESCAPE '\\'"
                    params = [pattern, pattern]
                total = int(uow.query_one(f"SELECT COUNT(*) AS n FROM user_xiuxian {where}", tuple(params))["n"])
                select_cols = list(dict.fromkeys(
                    [c for c in ("user_id", "level", "stone", "hp", "mp", "sect_id", name_col) if c in cols]
                ))
                offset = (page - 1) * page_size
                rows = uow.query_all(
                    f"SELECT {','.join(select_cols)} FROM user_xiuxian {where} ORDER BY user_id LIMIT ? OFFSET ?",
                    (*params, page_size, offset),
                )
                items = [_profile(dict(r)) for r in rows]
    return {
        "items": items, "page": page, "page_size": page_size, "total": total,
        "has_more": page * page_size < total, "missing": missing,
    }


def inspect_player(context: Any, user_id: str) -> dict[str, Any]:
    user_id = str(user_id or "").strip()
    if not user_id:
        raise ValueError("角色标识不能为空")
    game_db, player_db = _paths(context)
    missing: list[str] = []
    if not game_db.is_file():
        return {
            "profile": None, "exists": False, "qq_bindings": [], "equipment": {}, "accessories": [],
            "inventory": {"summary": {"distinct": 0, "total_count": 0}, "items": []},
            "relationships": {}, "tasks": {}, "battle": {}, "missing": ["game_db"],
        }
    has_player = player_db.is_file()
    if not has_player:
        missing.append("player_db")
    attachments = {"player_data": player_db} if has_player else {}
    with AttachedDatabaseUnitOfWork(game_db, attachments=attachments, read_only=True) as uow:
        uow.execute("PRAGMA query_only=ON")
        gt, pt = _tables(uow, "main"), (_tables(uow, "player_data") if has_player else set())
        profile = None
        if "user_xiuxian" in gt:
            cols = _cols(uow, "user_xiuxian")
            sel = list(dict.fromkeys(c for c in ("user_id", "level", "stone", "hp", "mp", "sect_id", "user_name", "root", "exp") if c in cols))
            row = uow.query_one(f"SELECT {','.join(sel)} FROM user_xiuxian WHERE user_id=?", (user_id,))
            if row:
                profile = _profile(dict(row))
                profile["root"] = row["root"] if "root" in row.keys() else None
                profile["exp"] = row["exp"] if "exp" in row.keys() else None
        else:
            missing.append("user_xiuxian")

        bindings = []
        if "qq_identity_bindings" in gt:
            for r in uow.query_all(
                "SELECT appid,openid,qq_id,active_user_id,updated_at FROM qq_identity_bindings "
                "WHERE qq_id=? OR active_user_id=? LIMIT 10", (user_id, user_id)
            ):
                bindings.append({
                    "appid": mask_identifier(r["appid"]), "openid": mask_identifier(r["openid"]),
                    "qq_id": mask_identifier(r["qq_id"]), "active_user_id": mask_identifier(r["active_user_id"]),
                    "updated_at": str(r["updated_at"] or ""),
                })
        else:
            missing.append("qq_identity_bindings")

        bag_items, bag_summary = [], {"distinct": 0, "total_count": 0}
        if "back" in gt:
            bcols = _cols(uow, "back")
            if {"user_id", "goods_id", "goods_num"} <= bcols:
                for r in uow.query_all(
                    "SELECT goods_id, COALESCE(goods_name,'') AS name, COALESCE(goods_num,0) AS num "
                    "FROM back WHERE user_id=? ORDER BY goods_num DESC, goods_id LIMIT 50", (user_id,)
                ):
                    bag_items.append({"goods_id": r["goods_id"], "name": str(r["name"] or ""), "count": int(r["num"])})
                agg = uow.query_one("SELECT COUNT(*) AS kinds, COALESCE(SUM(goods_num),0) AS total FROM back WHERE user_id=?", (user_id,))
                bag_summary = {"distinct": int(agg["kinds"]), "total_count": int(agg["total"])}
        else:
            missing.append("back")

        equipment = {}
        if "BuffInfo" in gt or "buffinfo" in gt:
            btable = "BuffInfo" if "BuffInfo" in gt else "buffinfo"
            binfo_cols = _cols(uow, btable)
            equip_cols = [c for c in ("main_buff", "sub_buff", "faqi_buff", "armor_buff", "skill_0", "skill_1", "skill_2", "skill_3") if c in binfo_cols]
            if equip_cols:
                r = uow.query_one(f'SELECT {",".join(equip_cols)} FROM "{btable}" WHERE user_id=?', (user_id,))
                if r:
                    equipment = {c: r[c] for c in equip_cols}
        else:
            missing.append("BuffInfo")

        accessories = []
        if "player_accessory" in pt and "equipped" in _cols(uow, "player_accessory", "player_data"):
            r = uow.query_one('SELECT equipped FROM player_data.player_accessory WHERE user_id=?', (user_id,))
            if r:
                try:
                    decoded = json.loads(r["equipped"]) if isinstance(r["equipped"], str) else r["equipped"]
                except Exception:
                    decoded = {}
                if isinstance(decoded, dict):
                    accessories = [{"slot": k, "value": str(v)[:120]} for k, v in decoded.items()]
        elif has_player:
            missing.append("player_accessory")

        relationships: dict[str, Any] = {"partner": None, "mentor": None, "sect": None, "avatars": []}
        if "partner" in pt:
            pcols = _cols(uow, "partner", "player_data")
            if "partner_id" in pcols:
                sel = "partner_id, affection" if "affection" in pcols else "partner_id, NULL AS affection"
                r = uow.query_one(f'SELECT {sel} FROM player_data.partner WHERE user_id=?', (user_id,))
                if r:
                    other = uow.query_one('SELECT partner_id FROM player_data.partner WHERE user_id=?', (str(r["partner_id"] or ""),))
                    relationships["partner"] = {
                        "partner_id": str(r["partner_id"] or ""), "affection": r["affection"],
                        "mutual": bool(other and str(other["partner_id"] or "") == user_id),
                    }
        if "mentor" in pt and "mentor_id" in _cols(uow, "mentor", "player_data"):
            r = uow.query_one('SELECT mentor_id FROM player_data.mentor WHERE user_id=?', (user_id,))
            if r:
                relationships["mentor"] = {"mentor_id": str(r["mentor_id"] or "")}
        if profile and profile.get("sect_id") and "sects" in gt:
            scols = _cols(uow, "sects")
            ssel = "sect_id, sect_name" + (", sect_owner" if "sect_owner" in scols else ", NULL AS sect_owner")
            sr = uow.query_one(f'SELECT {ssel} FROM sects WHERE sect_id=?', (profile["sect_id"],))
            if sr:
                relationships["sect"] = {
                    "sect_id": sr["sect_id"], "sect_name": sr["sect_name"],
                    "is_owner": str(sr["sect_owner"]) == user_id,
                }
        if "avatar" in pt and "user_id" in _cols(uow, "avatar", "player_data"):
            for r in uow.query_all(
                'SELECT user_id,main_id,avatar_id,active_id FROM player_data.avatar WHERE user_id=? OR main_id=? LIMIT 20',
                (user_id, user_id),
            ):
                relationships["avatars"].append({k: r[k] for k in r.keys()})

        tasks = {}
        if "xiuxian_tasks" in pt and "daily_period" in _cols(uow, "xiuxian_tasks", "player_data"):
            r = uow.query_one(
                'SELECT daily_period,daily_progress,weekly_period,weekly_progress FROM player_data.xiuxian_tasks WHERE user_id=?',
                (user_id,),
            )
            if r:
                tasks = dict(r)

        pending = {"pending_map_battle": False}
        if "map_combat_settlement" in pt:
            r = uow.query_one('SELECT snapshot FROM player_data.map_combat_settlement WHERE user_id=?', (user_id,))
            pending["pending_map_battle"] = bool(r and str(r["snapshot"] or "").strip())

        battle = {"pending": pending, "report_count": None}
        if "battle_report_participants" in pt:
            r = uow.query_one('SELECT COUNT(*) AS n FROM player_data.battle_report_participants WHERE user_id=?', (user_id,))
            battle["report_count"] = int(r["n"]) if r else 0

        return {
            "profile": profile, "exists": profile is not None, "qq_bindings": bindings,
            "equipment": equipment, "accessories": accessories,
            "inventory": {"summary": bag_summary, "items": bag_items},
            "relationships": relationships, "tasks": tasks, "battle": battle,
            "missing": sorted(set(missing)),
        }
