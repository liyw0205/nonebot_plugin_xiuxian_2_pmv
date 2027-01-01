"""Read-only consistency inspection and isolated backup restore rehearsal."""

from __future__ import annotations

import hashlib
import shutil
from ...infrastructure.database import DatabaseUnitOfWork
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable

from ...infrastructure.database.attached_uow import AttachedDatabaseUnitOfWork
from ...infrastructure.clock_parsing import business_now

ALL_CHECKS = (
    "sect_reference", "partner_mutual", "sect_owner", "avatar_consistency",
    "inventory_bounds", "stale_pending_tasks", "failed_receipts",
)


def _issue(code, severity, entity_id, table, reason, sample_ids, count):
    return {
        "code": code, "severity": severity, "entity_id": str(entity_id),
        "table": table, "reason": reason, "sample_ids": [str(x) for x in sample_ids][:20], "count": int(count),
    }


def run_inspection(context: Any, checks: Iterable[str] | None = None, sample_limit: int = 50) -> dict[str, Any]:
    started = time.monotonic()
    selected = tuple(ALL_CHECKS if checks is None else [c for c in ALL_CHECKS if c in set(checks)])
    sample_limit = max(1, min(200, int(sample_limit)))
    database = getattr(context, "database", None)
    game_db = Path(database.path("game_db")) if database is not None else Path(context["game_db"])
    player_db = Path(database.path("player_db")) if database is not None else Path(context["player_db"])
    try:
        from ...infrastructure.config.main import XiuConfig
        max_goods_num = int(getattr(XiuConfig(), "max_goods_num", 99) or 99)
    except Exception:
        max_goods_num = 99

    issues: list[dict[str, Any]] = []
    missing: list[str] = []
    now_ts = business_now().timestamp()

    def has(g_tables, p_tables, db, table):
        target = g_tables if db == "game" else p_tables
        if table not in target:
            missing.append(table)
            return False
        return True

    with AttachedDatabaseUnitOfWork(game_db, attachments={"player_data": player_db}, read_only=True) as uow:
        g_tables = {r["name"] for r in uow.query_all("SELECT name FROM main.sqlite_master WHERE type='table'")}
        p_tables = {r["name"] for r in uow.query_all("SELECT name FROM player_data.sqlite_master WHERE type='table'")}
        uow.execute("PRAGMA query_only=ON")

        if "sect_reference" in selected:
            if has(g_tables, p_tables, "game", "user_xiuxian") and has(g_tables, p_tables, "game", "sects"):
                rows = uow.query_all(
                    "SELECT u.user_id, u.sect_id FROM user_xiuxian u LEFT JOIN sects s ON s.sect_id=u.sect_id "
                    "WHERE COALESCE(u.sect_id,0)<>0 AND s.sect_id IS NULL LIMIT ?",
                    (sample_limit,),
                )
                if rows:
                    issues.append(_issue("missing_sect", "warning", "multiple", "user_xiuxian.sect_id",
                                         "角色所属宗门在宗门表中不存在", [r["user_id"] for r in rows], len(rows)))

        if "partner_mutual" in selected and has(g_tables, p_tables, "player", "partner"):
            rows = uow.query_all(
                "SELECT p.user_id, p.partner_id FROM player_data.partner p "
                "LEFT JOIN player_data.partner q ON q.user_id=p.partner_id "
                "WHERE p.partner_id IS NOT NULL AND p.partner_id<>'' "
                "AND (q.user_id IS NULL OR COALESCE(q.partner_id,'')<>p.user_id) LIMIT ?",
                (sample_limit,),
            )
            if rows:
                issues.append(_issue("partner_asymmetric", "warning", "multiple", "partner",
                                     "道侣关系非双向对称", [r["user_id"] for r in rows], len(rows)))

        if "sect_owner" in selected:
            if has(g_tables, p_tables, "game", "sects") and "user_xiuxian" in g_tables:
                scols = {c["name"] for c in uow.query_all('PRAGMA table_info("sects")')}
                ucols = {c["name"] for c in uow.query_all('PRAGMA table_info("user_xiuxian")')}
                if "sect_owner" in scols and "sect_id" in ucols:
                    rows = uow.query_all(
                        "SELECT s.sect_id, s.sect_owner FROM sects s LEFT JOIN user_xiuxian u "
                        "ON u.user_id=CAST(s.sect_owner AS TEXT) AND u.sect_id=s.sect_id "
                        "WHERE COALESCE(s.sect_owner,0)<>0 AND u.user_id IS NULL LIMIT ?", (sample_limit,)
                    )
                    if rows:
                        issues.append(_issue("sect_owner_invalid", "critical", "multiple", "sects.sect_owner",
                                             "宗主角色不属于该宗门", [r["sect_id"] for r in rows], len(rows)))

        if "avatar_consistency" in selected and has(g_tables, p_tables, "player", "avatar"):
            acols = {c["name"] for c in uow.query_all('PRAGMA player_data.table_info("avatar")')}
            if {"user_id", "active_id"} <= acols and "user_xiuxian" in g_tables:
                rows = uow.query_all(
                    "SELECT a.user_id, a.active_id FROM player_data.avatar a "
                    "LEFT JOIN user_xiuxian u ON u.user_id=a.active_id "
                    "WHERE a.active_id IS NOT NULL AND a.active_id<>'' AND u.user_id IS NULL LIMIT ?",
                    (sample_limit,),
                )
                if rows:
                    issues.append(_issue("avatar_target_missing", "warning", "multiple", "avatar",
                                         "化身激活目标不存在角色档案", [r["user_id"] for r in rows], len(rows)))

        if "inventory_bounds" in selected and has(g_tables, p_tables, "game", "back"):
            bcols = {c["name"] for c in uow.query_all('PRAGMA table_info("back")')}
            if {"user_id", "goods_id", "goods_num"} <= bcols:
                rows = uow.query_all(
                    "SELECT user_id, SUM(COALESCE(goods_num,0)) AS total FROM back "
                    "WHERE goods_num<0 OR goods_num>? GROUP BY user_id,goods_id LIMIT ?",
                    (max_goods_num, sample_limit),
                )
                if rows:
                    issues.append(_issue("inventory_out_of_range", "warning", "multiple", "back",
                                         f"背包物品数量为负或超过上限 {max_goods_num}",
                                         [r["user_id"] for r in rows], len(rows)))

        if "stale_pending_tasks" in selected:
            if has(g_tables, p_tables, "game", "operation_ledger"):
                lcols = {c["name"] for c in uow.query_all('PRAGMA table_info("operation_ledger")')}
                ts_col = "updated_at" if "updated_at" in lcols else ("created_at" if "created_at" in lcols else None)
                if ts_col:
                    rows = uow.query_all(
                        f"SELECT operation_id FROM operation_ledger WHERE status='started' "
                        f"AND datetime({ts_col}) < datetime('now','-1 hour') LIMIT ?", (sample_limit,)
                    )
                    if rows:
                        issues.append(_issue("stale_ledger_started", "warning", "multiple", "operation_ledger",
                                             "操作台账长时间处于 started 未完成状态", [r["operation_id"] for r in rows], len(rows)))
            if has(g_tables, p_tables, "player", "map_combat_settlement"):
                rows = uow.query_all(
                    "SELECT user_id FROM player_data.map_combat_settlement "
                    "WHERE snapshot IS NOT NULL AND snapshot<>'' LIMIT ?", (sample_limit,)
                )
                if rows:
                    issues.append(_issue("map_pending_battles", "info", "multiple", "map_combat_settlement",
                                         "存在尚未结算的地图节点战斗（供核对，不会自动清理）",
                                         [r["user_id"] for r in rows], len(rows)))

        if "failed_receipts" in selected and "operation_ledger" in g_tables:
            lcols = {c["name"] for c in uow.query_all('PRAGMA table_info("operation_ledger")')}
            statuses = [s for s in ("needs_reconcile", "failed") if s in {"failed", "needs_reconcile"}]
            if "status" in lcols:
                rows = uow.query_all(
                    f"SELECT operation_id, status FROM operation_ledger WHERE status IN ('failed','needs_reconcile') "
                    f"LIMIT ?", (sample_limit,)
                )
                if rows:
                    issues.append(_issue("attention_receipts", "warning", "multiple", "operation_ledger",
                                         "存在 failed 或 needs_reconcile 回执",
                                         [r["operation_id"] for r in rows], len(rows)))

    critical = sum(1 for i in issues if i["severity"] == "critical")
    warnings = sum(1 for i in issues if i["severity"] == "warning")
    return {
        "sampled_at": datetime.fromtimestamp(now_ts, timezone.utc).isoformat(),
        "scope": list(selected),
        "summary": {"checks": len(selected), "issues": len(issues), "critical": critical, "warnings": warnings},
        "issues": issues,
        "duration_ms": round((time.monotonic() - started) * 1000, 2),
        "missing": sorted(set(missing)),
    }


def rehearse_backup_restore(source_dir: str | Path, target_dir: str | Path) -> dict[str, Any]:
    """Copy SQLite files from source_dir to an EMPTY target_dir and verify integrity.

    Intended for operator dry-runs and tests using temporary directories.
    """
    src, dst = Path(source_dir).resolve(), Path(target_dir).resolve()
    if not src.is_dir():
        raise ValueError("源备份目录不存在")
    if dst == src or src in dst.parents:
        raise ValueError("目标目录不能与源目录重叠")
    if dst.exists():
        if not dst.is_dir() or any(dst.iterdir()):
            raise ValueError("目标目录必须为空，拒绝覆盖已有数据")
    else:
        dst.mkdir(parents=True, mode=0o700)
    copied = []
    for file in sorted(src.iterdir()):
        if not file.is_file() or file.suffix not in {".db", ".sqlite3", ".sqlite"} or file.name.startswith("message.db"):
            continue
        dest = dst / file.name
        shutil.copyfile(file, dest)
        with DatabaseUnitOfWork(dest, read_only=True) as uow:
            row = uow.query_one("PRAGMA integrity_check")
            ok = bool(row and str(next(iter(row.values()))) == "ok")
        if not ok:
            raise RuntimeError(f"副本完整性校验失败: {file.name}")
        digest = hashlib.sha256(dest.read_bytes()).hexdigest()
        if digest != hashlib.sha256(file.read_bytes()).hexdigest():
            raise RuntimeError(f"副本摘要与源不一致: {file.name}")
        copied.append({"name": file.name, "bytes": dest.stat().st_size, "sha256": digest})
    if not copied:
        raise ValueError("源目录中没有可演练的 SQLite 数据库文件")
    return {"verified": True, "restored_files": len(copied), "files": copied}
