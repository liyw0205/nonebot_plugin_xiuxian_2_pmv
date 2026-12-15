'玩家自己的宗门贡献收支（只读）。\n\n宗门贡献是玩家实际付出灵石换来的个人额度：`宗门捐献` 加、`宗门商店兑换` 减、\n宗门设施升级等也走同一列。`economy_log.sect_contribution_delta` 由这些真实写路径\n持续记录（`features/sect/presentation/sect_commands.py` 的 `donate` / `shop_exchange` /\n`fairyland_upgrade` / `elixir_room_upgrade`），但玩家此前只能看到\n`user_xiuxian.sect_contribution` 这一个当前余额，看不到"最近怎么变的"。\n\n本模块给出一条只读聚合视图：近 7 天获得/消耗/净额、主要来源与去向各前 3、\n最近 5 笔明细，以及当前贡献余额与所属宗门。\n\n时间窗**只用下界**：`economy_log.created_at` 由各写入方提供，UTC 与本地时区混用，\n加上界会把「刚刚发生」的本地时间行误判为未来而丢弃（灵石流水切片已实测过该陷阱）。\n'

from __future__ import annotations

import logging
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Mapping
from uuid import uuid4

from ...infrastructure.database import DatabaseUnitOfWork
from ...core.numeric import as_int_like
from .flow_expressions import flow_delta_expressions
from .schemas import (
    CONTRIBUTION_FLOW_DAYS,
    CONTRIBUTION_FLOW_RECENT,
    CONTRIBUTION_FLOW_TOP_N,
)

FIELD = "sect_contribution_delta"
_UNAVAILABLE_REASON = "sect_contribution_flow_unavailable"
_logger = logging.getLogger(__name__)

# 已知的宗门贡献动作 → 玩家可读文案；未知动作回退为 `source·action`。
ACTION_LABELS = {
    "donate": "宗门捐献",
    "task_complete": "宗门任务",
    "shop_exchange": "宗门商店兑换",
    "fairyland_upgrade": "宗门洞天升级",
    "elixir_room_upgrade": "宗门炼丹房升级",
}


def _int(value: Any) -> int:
    return as_int_like(value)


class ContributionFlowApplication:
    """近 N 天宗门贡献收支，只读。"""

    def __init__(self, game_database: str | Path, *, clock=None) -> None:
        self.game_database = str(game_database)
        self._clock = clock

    # -- helpers ---------------------------------------------------------
    def _now(self):
        return self._clock.now() if self._clock is not None else datetime.now()

    @staticmethod
    def _table_exists(uow: DatabaseUnitOfWork, table: str) -> bool:
        return (
            uow.query_one(
                "SELECT 1 AS present FROM sqlite_master WHERE type='table' AND name=?",
                (table,),
            )
            is not None
        )

    @staticmethod
    def _columns(uow: DatabaseUnitOfWork, table: str) -> set[str]:
        return {str(row["name"]) for row in uow.query_all(f'PRAGMA table_info("{table}")')}

    def _empty(
        self,
        notice: str | None = None,
        *,
        reason: str | None = None,
        subject: str | None = None,
        diagnostic_id: str | None = None,
    ) -> dict[str, Any]:
        return {
            "ok": notice is None,
            "notice": notice,
            "reason": reason,
            "subject": subject,
            "diagnostic_id": diagnostic_id,
            "balance": None,
            "sect_name": None,
            "gained": 0,
            "spent": 0,
            "net": 0,
            "records": 0,
            "sources": [],
            "uses": [],
            "recent": [],
        }

    def _balance(self, uow: DatabaseUnitOfWork, user_id: str) -> tuple[int | None, str | None]:
        if not self._table_exists(uow, "user_xiuxian"):
            return None, None
        columns = self._columns(uow, "user_xiuxian")
        if "user_id" not in columns:
            return None, None
        balance_sql = (
            '"sect_contribution"' if "sect_contribution" in columns else "NULL"
        )
        row = uow.query_one(
            f"SELECT {balance_sql} AS balance,sect_id FROM user_xiuxian WHERE user_id=?",
            (user_id,),
        ) if "sect_id" in columns else uow.query_one(
            f"SELECT {balance_sql} AS balance,NULL AS sect_id FROM user_xiuxian WHERE user_id=?",
            (user_id,),
        )
        if row is None:
            return None, None
        balance = _int(row["balance"]) if "sect_contribution" in columns else None
        sect_id = row["sect_id"]
        sect_name = None
        if sect_id not in (None, "", 0) and self._table_exists(uow, "sects"):
            if {"sect_id", "sect_name"} <= self._columns(uow, "sects"):
                sect = uow.query_one(
                    "SELECT sect_name FROM sects WHERE sect_id=?", (_int(sect_id),)
                )
                if sect is not None and str(sect["sect_name"] or "").strip():
                    sect_name = str(sect["sect_name"]).strip()
        return balance, sect_name

    # -- public ----------------------------------------------------------
    def summary(self, user_id: str) -> dict[str, Any]:
        user_id = str(user_id or "").strip()
        if not user_id:
            return self._empty("缺少玩家身份，无法查询宗门贡献流水。")
        since = (self._now() - timedelta(days=CONTRIBUTION_FLOW_DAYS)).strftime(
            "%Y-%m-%d %H:%M:%S"
        )
        try:
            with DatabaseUnitOfWork(self.game_database, read_only=True) as uow:
                if not self._table_exists(uow, "economy_log"):
                    return self._empty("暂无宗门贡献流水记录。")
                columns = self._columns(uow, "economy_log")
                if not {"user_id", FIELD} <= columns:
                    # 旧库没有该列：没有可聚合的数据，但不报错。
                    balance, sect_name = self._balance(uow, user_id)
                    payload = self._empty("暂无宗门贡献流水记录。")
                    payload["balance"], payload["sect_name"] = balance, sect_name
                    return payload

                balance, sect_name = self._balance(uow, user_id)
                where = f'WHERE user_id=? AND created_at>=?'
                params = (user_id, since)
                expressions = flow_delta_expressions(columns, asset="contribution", scope="base")
                payload = self._empty()
                payload["balance"], payload["sect_name"] = balance, sect_name
                if not {"source", "action"} <= columns:
                    # Legacy empty ledgers returned before reading group columns.
                    record = uow.query_one(
                        f'SELECT 1 FROM "economy_log" {where} '
                        f'AND xiuxian_int_cmp(COALESCE("{FIELD}",0),0)<>0 LIMIT 1',
                        params,
                    )
                    if record is None:
                        return payload
                groups = uow.query_all(
                    f'SELECT COALESCE(source,\'\') AS source,COALESCE(action,\'\') AS action,'
                    f'COUNT(*) AS records,'
                    f'{expressions["in"]} AS gained,'
                    f'{expressions["out"]} AS spent '
                    f'FROM "economy_log" {where} AND xiuxian_int_cmp(COALESCE("{FIELD}",0),0)<>0 '
                    f'GROUP BY COALESCE(source,\'\'),COALESCE(action,\'\')',
                    params,
                )
                groups = [{**row, "gained": _int(row["gained"]), "spent": _int(row["spent"])} for row in groups]
                # The untruncated groups partition the same nonzero rows as totals.
                payload["records"] = sum(_int(row["records"]) for row in groups)
                # Retain the aggregate's decimal conversion and size-limit failure.
                payload["gained"] = _int(str(sum(row["gained"] for row in groups)))
                payload["spent"] = _int(str(sum(row["spent"] for row in groups)))
                payload["net"] = _int(str(payload["gained"] - payload["spent"]))
                if payload["records"] <= 0:
                    return payload

                payload["sources"] = sorted(
                    (dict(row) for row in groups if _int(row["gained"]) > 0),
                    key=lambda row: (-_int(row["gained"]), -_int(row["records"])),
                )[:CONTRIBUTION_FLOW_TOP_N]
                payload["uses"] = sorted(
                    (dict(row) for row in groups if _int(row["spent"]) > 0),
                    key=lambda row: (-_int(row["spent"]), -_int(row["records"])),
                )[:CONTRIBUTION_FLOW_TOP_N]

                recent = uow.query_all(
                    f'SELECT source,action,"{FIELD}" AS delta,created_at,detail '
                    f'FROM "economy_log" {where} AND xiuxian_int_cmp(COALESCE("{FIELD}",0),0)<>0 '
                    f"ORDER BY created_at DESC,id DESC LIMIT ?",
                    (*params, CONTRIBUTION_FLOW_RECENT),
                )
                payload["recent"] = [{**row, "delta": _int(row["delta"])} for row in recent]
                return payload
        except Exception:
            reference = uuid4().hex[:12]
            _logger.exception(
                "sect contribution flow read failed; diagnostic_id=%s", reference
            )
            return self._empty(
                "暂时无法读取宗门贡献流水，请稍后再试。",
                reason=_UNAVAILABLE_REASON,
                subject="database",
                diagnostic_id=reference,
            )


def _label(row: Mapping[str, Any]) -> str:
    source = str(row.get("source") or "").strip()
    action = str(row.get("action") or "").strip()
    label = ACTION_LABELS.get(action)
    if label:
        return label
    if action:
        return f"{source}·{action}" if source else action
    return source or "未知来源"


def _time(row: Mapping[str, Any]) -> str:
    raw = str(row.get("created_at") or "").strip()
    if len(raw) >= 16 and raw[4] == "-" and raw[7] == "-":
        return raw[5:16]
    return raw or "未知时间"


def format_contribution_flow(payload: Mapping[str, Any], *, format_number=None) -> str:
    """渲染宗门贡献流水。纯函数：无 I/O、无 NoneBot。"""
    fmt = format_number or (lambda value: f"{int(value):,}")
    if not payload.get("ok") and not payload.get("records"):
        base = str(payload.get("notice") or "暂无宗门贡献流水记录。")
        balance = payload.get("balance")
        if balance is not None:
            base += f"\n当前宗门贡献：{fmt(int(balance))}"
        if payload.get("diagnostic_id"):
            base += f"\n定位号：{payload['diagnostic_id']}"
        return base

    balance = payload.get("balance")
    sect_name = payload.get("sect_name")
    header = f"【我的宗门贡献流水】近{CONTRIBUTION_FLOW_DAYS}天"
    lines = [header]
    if sect_name:
        lines.append(
            f"宗门：{sect_name}"
            + (f"（贡献 {fmt(int(balance))}）" if balance is not None else "")
        )
    elif balance is not None:
        lines.append(f"当前宗门贡献：{fmt(int(balance))}")

    if int(payload.get("records") or 0) <= 0:
        lines.append("近7天没有宗门贡献收支记录。")
        return "\n".join(lines)

    gained = int(payload.get("gained") or 0)
    spent = int(payload.get("spent") or 0)
    net = int(payload.get("net") or 0)
    lines.append(f"获得：+{fmt(gained)}")
    lines.append(f"消耗：-{fmt(spent)}")
    lines.append(f"净变化：{'+' if net >= 0 else '-'}{fmt(abs(net))}")
    lines.append(f"记录：{int(payload.get('records') or 0)} 笔")

    sources = list(payload.get("sources") or [])
    if gained > 0 and sources:
        lines.append("")
        lines.append("主要来源：")
        for row in sources:
            lines.append(
                f"· {_label(row)} +{fmt(_int(row.get('gained')))}"
                f"（{_int(row.get('records'))}笔）"
            )

    uses = list(payload.get("uses") or [])
    if spent > 0 and uses:
        lines.append("")
        lines.append("主要去向：")
        for row in uses:
            lines.append(
                f"· {_label(row)} -{fmt(_int(row.get('spent')))}"
                f"（{_int(row.get('records'))}笔）"
            )

    recent = list(payload.get("recent") or [])
    if recent:
        lines.append("")
        lines.append(f"最近 {len(recent)} 笔：")
        for row in recent:
            delta = _int(row.get("delta"))
            lines.append(
                f"· {_time(row)} {_label(row)} "
                f"{'+' if delta >= 0 else '-'}{fmt(abs(delta))}"
            )
    return "\n".join(lines)


__all__ = ["ContributionFlowApplication", "format_contribution_flow"]
