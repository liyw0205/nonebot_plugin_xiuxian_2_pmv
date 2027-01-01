"""SQL repository for persisted battle reports (single SQLite file, player_db)."""

from __future__ import annotations

import json
import time
from pathlib import Path
from typing import Any, Iterable

from ...infrastructure.database import DatabaseUnitOfWork
from ...infrastructure.database.ledger import request_hash
from .schemas import ReportRetention


class BattleReportRepository:
    def __init__(self, database: str | Path, *, retention: ReportRetention | None = None) -> None:
        self.database = str(database)
        self.retention = retention or ReportRetention()

    def insert_nodes(self, uow: DatabaseUnitOfWork, report_id: str, nodes: list[dict[str, Any]]) -> None:
        for row in nodes:
            cur = uow.execute(
                "INSERT INTO battle_report_nodes (report_id, seq, round, speaker, uin, kind, content) "
                "VALUES (?,?,?,?,?,?,?)",
                (report_id, row["seq"], row["round"], row["speaker"], row["uin"], row["kind"], row["content"]),
            )
            if cur.rowcount != 1:
                raise RuntimeError("battle report node insert rejected")

    def store_report(
        self,
        *,
        operation_id: str,
        payload: dict[str, Any],
        report_id: str,
        owner_user_id: str,
        gameplay: str,
        title: str,
        outcome: str,
        summary: dict[str, Any],
        stats: dict[str, Any],
        nodes: list[dict[str, Any]],
        total_node_count: int,
        truncated: bool,
        round_count: int,
        participants: Iterable[str],
        now: float,
        occurred_at: str,
    ) -> tuple[bool, dict[str, Any], str]:
        payload_hash = request_hash(payload)
        with DatabaseUnitOfWork(self.database, immediate=True) as uow:
            prior = uow.query_one(
                "SELECT payload, result_json FROM battle_report_operations WHERE operation_id=?",
                (operation_id,),
            )
            if prior is not None:
                if str(prior["payload"]) != payload_hash:
                    return False, {}, "battle_report_receipt_conflict"
                saved = json.loads(str(prior["result_json"]))
                saved["replayed"] = True
                return True, saved, ""

            keep_hours = float(self.retention.keep_hours)
            expires_at = now + keep_hours * 3600.0 if keep_hours > 0 else now + 10 * 365 * 86400.0
            cur = uow.execute(
                "INSERT INTO battle_reports ("
                "report_id, owner_user_id, gameplay, title, outcome, summary_json, stats_json, "
                "node_count, stored_count, round_count, truncated, occurred_at, created_at, expires_at"
                ") VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    report_id, owner_user_id, gameplay, title, outcome,
                    json.dumps(summary or {}, ensure_ascii=False),
                    json.dumps(stats or {}, ensure_ascii=False),
                    total_node_count, len(nodes), round_count,
                    1 if truncated else 0, occurred_at, now, expires_at,
                ),
            )
            if cur.rowcount != 1:
                raise RuntimeError("battle report insert rejected")
            self.insert_nodes(uow, report_id, nodes)
            seen = {owner_user_id}
            for uid in participants:
                if isinstance(uid, str) and uid.strip():
                    seen.add(uid.strip())
            for uid in seen:
                uow.execute(
                    "INSERT INTO battle_report_participants (report_id, user_id, role, created_at) VALUES (?,?,?,?)",
                    (report_id, uid, "owner" if uid == owner_user_id else "participant", now),
                )

            stats_prune = self._prune_in(uow, now, owner_user_id=owner_user_id)
            result_data = {
                "report_id": report_id,
                "gameplay": gameplay,
                "owner_user_id": owner_user_id,
                "title": title,
                "outcome": outcome,
                "node_count": total_node_count,
                "stored_count": len(nodes),
                "round_count": round_count,
                "truncated": truncated,
                "occurred_at": occurred_at,
                "pruned": stats_prune["deleted"],
                "participants": sorted(seen),
                "replayed": False,
            }
            uow.execute(
                "INSERT INTO battle_report_operations (operation_id, payload, result_json, created_at) VALUES (?,?,?,?)",
                (operation_id, payload_hash, json.dumps(result_data, ensure_ascii=False), now),
            )
        return False, result_data, ""

    def _prune_in(self, uow: DatabaseUnitOfWork, now: float, owner_user_id: str | None = None) -> dict[str, int]:
        expired_ids: list[str] = []
        over_limit_ids: list[str] = []
        limit = max(1, int(self.retention.batch_limit))

        def remove(rid: str) -> None:
            uow.execute("DELETE FROM battle_report_nodes WHERE report_id=?", (rid,))
            uow.execute("DELETE FROM battle_report_participants WHERE report_id=?", (rid,))
            uow.execute("DELETE FROM battle_reports WHERE report_id=?", (rid,))

        if self.retention.keep_hours > 0:
            rows = uow.query_all(f"SELECT report_id FROM battle_reports WHERE expires_at<=? LIMIT {limit}", (now,))
            for row in rows:
                expired_ids.append(str(row["report_id"]))

        if owner_user_id:
            cap_total = int(self.retention.max_reports)
            if cap_total > 0:
                rows = uow.query_all(
                    f"SELECT report_id FROM battle_reports WHERE owner_user_id=? "
                    f"ORDER BY created_at DESC, rowid DESC LIMIT -1 OFFSET {cap_total}", (owner_user_id,)
                )
                over_limit_ids.extend(str(r["report_id"]) for r in rows)
            cap_gp = int(self.retention.max_reports_per_gameplay)
            if cap_gp > 0:
                games = uow.query_all(
                    "SELECT DISTINCT gameplay FROM battle_reports WHERE owner_user_id=?", (owner_user_id,)
                )
                for g in games:
                    rows = uow.query_all(
                        f"SELECT report_id FROM battle_reports WHERE owner_user_id=? AND gameplay=? "
                        f"ORDER BY created_at DESC, rowid DESC LIMIT -1 OFFSET {cap_gp}",
                        (owner_user_id, str(g["gameplay"])),
                    )
                    over_limit_ids.extend(str(r["report_id"]) for r in rows)

        unique_expired = list(dict.fromkeys(expired_ids))
        expired_set = set(unique_expired)
        unique_over = [rid for rid in dict.fromkeys(over_limit_ids) if rid not in expired_set]
        for rid in unique_expired + unique_over:
            remove(rid)
        total_deleted = len(unique_expired) + len(unique_over)
        return {"deleted": total_deleted, "expired": len(unique_expired), "over_limit": len(unique_over)}

    def prune(self, now: float) -> dict[str, int]:
        with DatabaseUnitOfWork(self.database, immediate=True) as uow:
            data = self._prune_in(uow, now)
            after = int(uow.query_one("SELECT COUNT(*) AS c FROM battle_reports")["c"])
        data["remaining"] = after
        return data

    def list_visible(self, viewer_user_id: str, *, gameplay: str = "", limit: int = 10, before: float | None = None) -> tuple[list[dict[str, Any]], int]:
        limit = max(1, min(100, int(limit)))
        skipped_corrupt = 0
        with DatabaseUnitOfWork(self.database, read_only=True) as uow:
            sql = (
                "SELECT r.* FROM battle_reports r WHERE (r.owner_user_id=? OR EXISTS (SELECT 1 FROM battle_report_participants p "
                "WHERE p.report_id=r.report_id AND p.user_id=?))"
            )
            params: list[Any] = [viewer_user_id, viewer_user_id]
            if gameplay:
                sql += " AND r.gameplay=?"
                params.append(gameplay)
            if before is not None:
                sql += " AND r.created_at < ?"
                params.append(float(before))
            sql += f" ORDER BY r.created_at DESC, r.rowid DESC LIMIT {limit * 4 + 10}"
            rows = uow.query_all(sql, tuple(params))
        result = []
        for r in rows:
            item = dict(r)
            try:
                json.loads(str(item["summary_json"] or "{}"))
                json.loads(str(item["stats_json"] or "{}"))
            except (TypeError, ValueError):
                skipped_corrupt += 1
                continue
            item["access"] = "owner" if str(item["owner_user_id"]) == str(viewer_user_id) else "participant"
            item["truncated"] = bool(item["truncated"])
            result.append(item)
            if len(result) >= limit:
                break
        return result, skipped_corrupt

    def recent_for_admin(self, *, gameplay: str = "", limit: int = 20) -> list[dict[str, Any]]:
        limit = max(1, min(100, int(limit)))
        with DatabaseUnitOfWork(self.database, read_only=True) as uow:
            if gameplay:
                rows = uow.query_all(
                    f"SELECT report_id, owner_user_id, gameplay, title, outcome, occurred_at, round_count, node_count, truncated "
                    f"FROM battle_reports WHERE gameplay=? ORDER BY created_at DESC LIMIT {limit}", (gameplay,)
                )
            else:
                rows = uow.query_all(
                    f"SELECT report_id, owner_user_id, gameplay, title, outcome, occurred_at, round_count, node_count, truncated "
                    f"FROM battle_reports ORDER BY created_at DESC LIMIT {limit}"
                )
        return [dict(r) for r in rows]

    def can_access(self, viewer_user_id: str, report_id: str) -> tuple[bool, dict[str, Any] | None]:
        with DatabaseUnitOfWork(self.database, read_only=True) as uow:
            row = uow.query_one("SELECT * FROM battle_reports WHERE report_id=?", (report_id,))
            if row is None:
                return False, None
            row = dict(row)
            if not viewer_user_id:
                return False, row
            if str(row["owner_user_id"]) == str(viewer_user_id):
                return True, row
            member = uow.query_one(
                "SELECT 1 FROM battle_report_participants WHERE report_id=? AND user_id=? LIMIT 1",
                (report_id, viewer_user_id),
            )
            return member is not None, row

    def get_nodes(self, report_id: str) -> list[dict[str, Any]]:
        with DatabaseUnitOfWork(self.database, read_only=True) as uow:
            rows = uow.query_all(
                "SELECT seq, round, speaker, uin, kind, content FROM battle_report_nodes WHERE report_id=? ORDER BY seq",
                (report_id,),
            )
        return [dict(r) for r in rows]
