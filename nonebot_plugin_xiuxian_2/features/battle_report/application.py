"""Battle report application: store once after settlement, read-only replay/statistics."""

from __future__ import annotations

import json
import logging
import uuid
from datetime import datetime
from pathlib import Path
from typing import Any

from ...core.player_reasons import reason_text
from ...infrastructure.clock import SystemClock
from ...infrastructure.clock_parsing import BUSINESS_TZ
from .domain import GAMEPLAYS, compute_statistics, normalize_gameplay, normalize_node
from .repository import BattleReportRepository
from .schemas import BattleReportResult, ReportRetention

logger = logging.getLogger(__name__)


class BattleReportApplication:
    def __init__(self, database: str | Path, *, retention: ReportRetention | None = None, clock=None) -> None:
        self.database = str(database)
        self.retention = retention or ReportRetention()
        self.clock = clock or SystemClock()
        self.repository = BattleReportRepository(self.database, retention=self.retention, now=self._now)

    def _now(self) -> float:
        value = self.clock.now() if callable(getattr(self.clock, "now", None)) else self.clock()
        return float(value.timestamp()) if hasattr(value, "timestamp") else float(value)

    @staticmethod
    def _reject(action: str, reason: str, subject: str = "", extra: dict[str, Any] | None = None) -> BattleReportResult:
        subject = subject or "report"
        data: dict[str, Any] = {"reason": reason, "subject": subject}
        if extra:
            data.update(extra)
        return BattleReportResult(
            ok=False, action=action, data=data,
            reason=reason, subject=subject or "report", message=reason_text(reason) or "战报操作未完成。",
        )

    def store(
        self,
        *,
        operation_id: str,
        owner_user_id: str,
        gameplay: str,
        nodes,
        title: str = "",
        outcome: str = "",
        participants=(),
        summary: dict[str, Any] | None = None,
        occurred_at: str | None = None,
    ) -> BattleReportResult:
        action = "battle_report.store"
        owner = str(owner_user_id or "").strip()
        if not owner:
            return self._reject(action, "battle_report_owner_invalid", "owner")
        gp_raw = str(gameplay or "").strip()
        if not gp_raw:
            return self._reject(action, "battle_report_gameplay_invalid", "gameplay")
        gp = normalize_gameplay(gp_raw)
        if not str(operation_id or '').strip():
            return self._reject(action, 'battle_report_receipt_conflict', 'operation_id')
        if isinstance(nodes, (str, bytes, dict)):
            return self._reject(action, 'battle_report_nodes_invalid', title or gp)
        raw_nodes = list(nodes or ())
        if not raw_nodes:
            return self._reject(action, "battle_report_nodes_empty", title or gp)
        cap = int(self.retention.max_nodes)
        truncated = len(raw_nodes) > cap
        kept = raw_nodes[:cap]
        normalized = []
        current_round = 0
        try:
            for seq, item in enumerate(kept):
                node, current_round = normalize_node(item, seq, current_round)
                normalized.append(node)
        except (TypeError, ValueError):
            return self._reject(action, "battle_report_nodes_invalid", title or "nodes")
        if not any(node['content'].strip() for node in normalized):
            return self._reject(action, 'battle_report_nodes_empty', title or gp)
        try:
            stats = compute_statistics(gp, normalized)
        except Exception as exc:
            logger.warning('[battle_report] stats unavailable ref=%s error=%s', uuid.uuid4().hex[:10], type(exc).__name__)
            stats = {"gameplay_label": GAMEPLAYS[gp]["label"], "available": [], "missing": ["伤害来源", "技能", "灵宠", "法宝"]}
        summary_data = dict(summary or {})
        summary_data["max_round"] = current_round
        summary_data["truncated"] = truncated
        report_id = uuid.uuid4().hex[:12]
        now = self._now()
        occurred = occurred_at if occurred_at is not None else datetime.fromtimestamp(now, BUSINESS_TZ).strftime("%Y-%m-%d %H:%M:%S")
        part_list = [uid for uid in (participants or ()) if isinstance(uid, str) and uid.strip()]
        payload = {
            "owner_user_id": owner, "gameplay": gp, "title": title, "outcome": outcome,
            # Generated timestamps and retention settings do not identify a battle.
            "summary": summary or {}, "occurred_at": occurred_at,
            "participants": sorted({owner, *(uid.strip() for uid in part_list)}), "nodes": raw_nodes,
        }
        try:
            replayed, data, reject = self.repository.store_report(
                operation_id=str(operation_id), payload=payload, report_id=report_id,
                owner_user_id=owner, gameplay=gp, title=title or GAMEPLAYS[gp]["label"],
                outcome=outcome, summary=summary_data, stats=stats, nodes=normalized,
                total_node_count=len(raw_nodes), truncated=truncated, round_count=current_round,
                participants=part_list, now=now, occurred_at=occurred,
            )
        except Exception as exc:
            ref = uuid.uuid4().hex[:10]
            logger.warning("[battle_report] store failed ref=%s error=%s", ref, type(exc).__name__)
            return self._reject(action, "battle_report_write_rejected", str(operation_id), {'reference': ref})
        if reject:
            return self._reject(action, reject, str(operation_id))
        return BattleReportResult(ok=True, action=action, data=data, replayed=replayed)

    def lookup_report_id(self, operation_id: str, owner_id: str, gameplay: str) -> str | None:
        return self.repository.lookup_report_id(operation_id, owner_id, normalize_gameplay(gameplay))

    def list_reports(
        self, viewer_user_id: str, *, gameplay: str = "", limit: int = 10, before: float | None = None, offset: int = 0
    ) -> BattleReportResult:
        viewer = str(viewer_user_id or "").strip()
        if not viewer:
            return self._reject("battle_report.list", "battle_report_forbidden", "viewer")
        if int(limit) <= 0 or int(limit) > 100 or int(offset) < 0:
            return self._reject("battle_report.list", "battle_report_limit_invalid", "limit")
        gp_key = str(gameplay or "").strip()
        if gp_key:
            known_labels = {v["label"] for v in GAMEPLAYS.values()}
            if gp_key.lower() in GAMEPLAYS:
                gp = gp_key.lower()
            elif gp_key in known_labels:
                gp = normalize_gameplay(gp_key)
            else:
                return self._reject("battle_report.list", "battle_report_gameplay_invalid", gp_key[:24])
        else:
            gp = ""
        rows, skipped = self.repository.list_visible(viewer, gameplay=gp, limit=int(limit), before=before, offset=int(offset))
        clean_rows = []
        for row in rows:
            row.pop("summary_json", None)
            row.pop("stats_json", None)
            row["gameplay_label"] = GAMEPLAYS.get(row["gameplay"], GAMEPLAYS["other"])["label"]
            clean_rows.append(row)
        return BattleReportResult(
            ok=True, action="battle_report.list",
            data={"reports": clean_rows, "count": len(clean_rows), "skipped_corrupt": skipped},
        )

    def _load_authorized(self, viewer_user_id: str, report_id: str, *, admin: bool, action: str) -> tuple[dict[str, Any] | None, BattleReportResult | None]:
        viewer = str(viewer_user_id or "").strip()
        rid = str(report_id or "").strip()
        if rid == "最新":
            rows, _ = self.repository.list_visible(viewer, limit=1) if viewer else ([], 0)
            if rows:
                rid = str(rows[0]["report_id"])
            else:
                recent = self.repository.recent_for_admin(limit=1) if admin else []
                rid = str(recent[0]["report_id"]) if recent else ""
        # Permission is checked before parsing stored payload so unauthorized viewers
        # never learn whether a specific report is corrupt.
        allowed, row = self.repository.can_access(viewer, rid)
        if row is None:
            return None, self._reject(action, "battle_report_missing", rid)
        if not admin and (not viewer or not allowed):
            return None, self._reject(action, "battle_report_forbidden", rid)
        try:
            row["summary"] = json.loads(str(row.get("summary_json") or "{}"))
            row["stats"] = json.loads(str(row.get("stats_json") or "{}"))
            if not isinstance(row["summary"], dict) or not isinstance(row["stats"], dict):
                raise ValueError("summary/stats must be objects")
        except (TypeError, ValueError):
            return None, self._reject(action, "battle_report_corrupt", rid)
        row["gameplay_label"] = GAMEPLAYS.get(row["gameplay"], GAMEPLAYS["other"])["label"]
        row["truncated"] = bool(row["truncated"])
        return row, None

    def read(
        self, viewer_user_id: str, report_id: str, *, round_no: int | None = None,
        page: int = 1, page_size: int = 8, admin: bool = False,
    ) -> BattleReportResult:
        action = "battle_report.read"
        page, page_size = max(1, int(page)), max(1, min(50, int(page_size)))
        row, err = self._load_authorized(viewer_user_id, report_id, admin=admin, action=action)
        if err is not None:
            return err
        nodes = self.repository.get_nodes(row["report_id"])
        if not nodes or len(nodes) != row['stored_count'] or any(n['seq'] != i for i, n in enumerate(nodes)):
            return self._reject(action, "battle_report_corrupt", row["report_id"])
        if round_no is not None:
            selected = [n for n in nodes if int(n["round"]) == int(round_no)]
            if not selected:
                return self._reject(action, "battle_report_page_missing", str(round_no), {"pages": 0})
            pages = max(1, (len(selected) + page_size - 1) // page_size)
            if page > pages:
                return self._reject(action, "battle_report_page_missing", str(page), {"pages": pages})
            start = (page - 1) * page_size
            shown = selected[start:start + page_size]
            total = len(selected)
        else:
            pages = max(1, (len(nodes) + page_size - 1) // page_size)
            if page > pages:
                return self._reject(action, "battle_report_page_missing", str(page), {"pages": pages})
            start = (page - 1) * page_size
            shown = nodes[start:start + page_size]
            total = len(nodes)
        rounds_map: dict[int, int] = {}
        for n in nodes:
            rounds_map[int(n["round"])] = rounds_map.get(int(n["round"]), 0) + 1
        round_index = [{"round": r, "nodes": c} for r, c in sorted(rounds_map.items())]
        card = {k: v for k, v in row.items() if k not in {"summary_json", "stats_json"}}
        card.update({
            "nodes": shown,
            "page": page,
            "pages": pages,
            "has_more": page < pages,
            "page_size": page_size,
            "total_nodes": total,
            "round_index": round_index,
            "summary": row["summary"],
            "stats_available": row["stats"].get("available", []),
            "stats_missing": row["stats"].get("missing", []),
            "round_no": round_no,
        })
        return BattleReportResult(ok=True, action=action, data=card)

    def stats(self, viewer_user_id: str, report_id: str, *, admin: bool = False) -> BattleReportResult:
        row, err = self._load_authorized(viewer_user_id, report_id, admin=admin, action="battle_report.stats")
        if err is not None:
            return err
        data = dict(row["stats"])
        data["report_id"] = row["report_id"]
        data["gameplay"] = row["gameplay"]
        data["gameplay_label"] = row["gameplay_label"]
        return BattleReportResult(ok=True, action="battle_report.stats", data=data)

    def prune(self, *, now=None) -> BattleReportResult:
        ts = float(now) if now is not None else self._now()
        data = self.repository.prune(ts)
        return BattleReportResult(ok=True, action="battle_report.prune", data=data)


__all__ = ["BattleReportApplication"]
