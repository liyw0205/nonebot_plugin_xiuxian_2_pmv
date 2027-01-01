"""只读经济分析：按日与来源汇总灵石收支、转账拆分和物品趋势。

数据源为 ``game_db``（xiuxian.db）中的共享账本 ``economy_log``，真实列为
``source / action / stone_delta / item_delta / detail / created_at``（没有独立的
``reason`` 列，备注/原因存放在 ``detail`` JSON 与 ``source``/``action`` 中）。

口径约定：
- 系统产出 ``income`` = 非转账行中 ``stone_delta > 0`` 的合计；
- 系统消耗 ``expense`` = 非转账行中 ``stone_delta < 0`` 的绝对值合计（正数）；
- 净变化 ``net`` = ``income - expense``（仅统计系统口径；含转账的总净变动另存于
  ``totals.all_net``）；
- 转账/赠送单独识别 ``action``/``source``/``detail`` 中的 transfer/gift/转账/赠送 等
  关键字，按每笔 ``stone_delta`` 正负拆分为 ``transfer_out``（正数支出）与
  ``transfer_in``（正数收入），不混入 ``income``/``expense``，并聚合到返回顶层
  的 ``transfer`` 字段；
- 交易笔数 ``transactions`` 为该日/该来源的非转账变动笔数（``stone_delta != 0`` 或
  物品变动笔数，不含零变动纯日志），另附 ``transfer_count`` 记录转账笔数；
- 日期窗口按闭区间 ``[start_date, end_date]`` 自然日对齐，最多 90 天；``days``
  返回实际窗口天数（与 ``end - start + 1`` 一致）。
"""

from __future__ import annotations

import json
import re
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any, Mapping

from ...core.numeric import as_int_like
from ...infrastructure.clock_parsing import business_now
from ...infrastructure.database import DatabaseUnitOfWork
from .item_delta import parse_item_delta

DEFAULT_DAYS = 14
MAX_SPAN_DAYS = 90
MAX_ITEM_TRENDS = 20
TOP_ITEM_KINDS = 12

_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_TRANSFER_RE = re.compile(
    r"(transfer|stone_gift|stonegift|give_stone|gift_stone|stone_transfer"
    r"|赠送|转账|转赠|送礼|红包)",
    re.IGNORECASE,
)
def _is_transfer(action: Any, source: Any, detail: Any = "") -> bool:
    """按 action / source 识别转账；detail 中的用户自由文本不参与匹配以防误判。"""
    haystack = f"{action or ''} {source or ''}"
    return bool(_TRANSFER_RE.search(haystack))


def _day_part(value: Any) -> str:
    text = str(value or "").strip()
    if len(text) >= 10 and text[4:5] == "-" and text[7:8] == "-":
        head = text[:10]
        try:
            date.fromisoformat(head)
            return head
        except ValueError:
            return ""
    return ""


def _parse_iso_date(raw: Any, field_name: str) -> date:
    text = str(raw).strip()
    if not _DATE_RE.fullmatch(text):
        raise ValueError(f"{field_name} 必须为 YYYY-MM-DD 格式")
    try:
        return date.fromisoformat(text)
    except ValueError as exc:
        raise ValueError(f"{field_name} 不是有效日期：{text}") from exc


def _resolve_window(
    start_date: Any, end_date: Any, days: Any
) -> tuple[date, date]:
    """解析日期窗口；参数非法抛 ValueError，跨度 1..90 天（含首尾）。"""
    has_start = start_date is not None and str(start_date).strip() != ""
    has_end = end_date is not None and str(end_date).strip() != ""

    try:
        days_value = int(days)
    except (TypeError, ValueError) as exc:
        raise ValueError("days 必须是 1..90 的整数") from exc
    if isinstance(days, bool) or days_value < 1 or days_value > MAX_SPAN_DAYS:
        raise ValueError(f"days 必须在 1..{MAX_SPAN_DAYS} 之间")

    end = _parse_iso_date(end_date, "end_date") if has_end else None
    start = _parse_iso_date(start_date, "start_date") if has_start else None

    if start is None and end is None:
        today = business_now().date()
        span = days_value
        start = today - timedelta(days=span - 1)
        end = today
    elif start is None:
        # 只给 end_date：向前推 days 天
        start = end - timedelta(days=days_value - 1)
    elif end is None:
        # 只给 start_date：向后推 days 天，不越过今天则对齐今天
        candidate_end = start + timedelta(days=days_value - 1)
        today = business_now().date()
        end = min(candidate_end, today) if candidate_end > today else candidate_end
        if end < start:
            end = start

    span_days = (end - start).days + 1
    if span_days < 1:
        raise ValueError("start_date 不能晚于 end_date")
    if span_days > MAX_SPAN_DAYS:
        raise ValueError(f"日期跨度不能超过 {MAX_SPAN_DAYS} 天")
    return start, end


def _resolve_game_database(context: Any) -> Path | None:
    """从 RuntimeContext / 字典 / 路径字符串中解析 game_db（xiuxian.db）位置。"""
    if context is None:
        return None
    if isinstance(context, (str, Path)):
        p = Path(context)
        # 若传的是目录，默认取其下 xiuxian.db
        return p / "xiuxian.db" if p.is_dir() else p

    getter = getattr(context, "get", None)
    if isinstance(context, Mapping) and callable(getter):
        for key in ("game_db", "database", "game_database", "db_path"):
            if context.get(key):
                return _resolve_game_database(context[key])
        db = context.get("database")
        if db is not None and db is not context:
            return _resolve_game_database(db)
        return None

    database = getattr(context, "database", None)
    if database is not None and database is not context:
        if isinstance(database, (str, Path)):
            p = Path(database)
            return p / "xiuxian.db" if p.suffix == "" and p.is_dir() else p
        path_fn = getattr(database, "path", None)
        if callable(path_fn):
            try:
                return Path(path_fn("game_db"))
            except Exception:
                pass
        spec_getter = getattr(database, "get", None)
        if callable(spec_getter):
            try:
                spec = spec_getter("game_db")
                path = getattr(spec, "path", None)
                if path:
                    return Path(path)
            except Exception:
                pass

    for attr in ("game_db", "game_database", "database_path"):
        value = getattr(context, attr, None)
        if value:
            return Path(value)
    paths = getattr(context, "paths", None)
    if paths is not None and getattr(paths, "game_db", None):
        return Path(paths.game_db)
    return None


def _table_exists(uow: Any, name: str) -> bool:
    row = uow.query_one(
        "SELECT name FROM sqlite_master WHERE type='table' AND name=?", (name,)
    )
    return bool(row)


def _columns(uow: Any, table: str) -> set[str]:
    rows = uow.query_all(f'PRAGMA table_info("{table}")')
    return {str(row["name"]).casefold() for row in rows}


def _new_bucket() -> dict[str, int]:
    return {
        "income": 0,
        "expense": 0,
        "net": 0,
        "transactions": 0,
        "transfer_in": 0,
        "transfer_out": 0,
        "transfer_count": 0,
        "transfer_net": 0,
    }


def _add_row_to_bucket(bucket: dict[str, int], stone: int, is_transfer: bool) -> None:
    if is_transfer:
        bucket["transfer_count"] += 1
        if stone > 0:
            bucket["transfer_in"] += stone
        elif stone < 0:
            bucket["transfer_out"] += -stone
        bucket["transfer_net"] = bucket["transfer_in"] - bucket["transfer_out"]
        return
    if stone > 0:
        bucket["income"] += stone
        bucket["transactions"] += 1
    elif stone < 0:
        bucket["expense"] += -stone
        bucket["transactions"] += 1
    bucket["net"] = bucket["income"] - bucket["expense"]


def _date_range_days(start: date, end: date) -> list[str]:
    count = (end - start).days + 1
    return [(start + timedelta(days=i)).isoformat() for i in range(max(count, 0))]


def _parse_row_items(raw: Any) -> list[dict[str, Any]]:
    """解析 item_delta，保留正负号（weekly_report 的 parse_item_delta 不取绝对值）。"""
    parsed = parse_item_delta(raw, view="item_flow")
    if parsed:
        # 对原始 JSON 中 string 类型的负数（如 "-3"），parse_item_delta 已 int() 处理。
        return parsed
    # 兼容非标准包装（如 {"items": [...]}），尽力解析，不抛错。
    if raw is None:
        return []
    text = str(raw).strip()
    if not text or text in ("[]", "{}", "null"):
        return []
    try:
        data = json.loads(text)
    except (TypeError, ValueError):
        return []
    if isinstance(data, Mapping) and isinstance(data.get("items"), list):
        data = data["items"]
    if not isinstance(data, list):
        return []
    result = []
    for entry in data:
        if not isinstance(entry, Mapping):
            continue
        try:
            amount = int(entry.get("amount", entry.get("num", 0)) or 0)
        except (TypeError, ValueError):
            amount = 0
        if amount:
            name = str(entry.get("name") or entry.get("item_name") or "").strip()
            result.append({"name": name or f"物品#{entry.get('id', '?')}", "amount": amount})
    return result


def analyze_economy(
    context: Any,
    start_date: Any = None,
    end_date: Any = None,
    days: int = DEFAULT_DAYS,
) -> dict[str, Any]:
    """汇总指定时间窗内的灵石与物品流水（同步、只读）。

    参数错误抛 ``ValueError``；缺库/缺表/缺字段记入 ``gaps``（及物品缺失时的
    ``data_gaps``），不向外抛异常。
    """
    start, end = _resolve_window(start_date, end_date, days)
    start_str = start.isoformat()
    end_str = end.isoformat()
    span = (end - start).days + 1
    sampled_at = business_now().strftime("%Y-%m-%d %H:%M:%S")

    day_keys = _date_range_days(start, end)
    daily_map: dict[str, dict[str, int]] = {day: _new_bucket() for day in day_keys}
    source_map: dict[str, dict[str, Any]] = {}
    item_map: dict[tuple[str, str], dict[str, Any]] = {}
    gaps: list[str] = []

    db_path = _resolve_game_database(context)
    ledger_ok = False
    has_item_column = False

    if db_path is None or not db_path.is_file():
        gaps.append(
            f"未找到经济账本数据库文件：{str(db_path) if db_path else 'context 未提供 game_db 路径'}"
        )
    else:
        try:
            with DatabaseUnitOfWork(db_path, read_only=True, query_only=True) as uow:
                if not _table_exists(uow, "economy_log"):
                    gaps.append("缺少 economy_log 表，无法统计灵石与物品流水。")
                else:
                    columns = _columns(uow, "economy_log")
                    has_item_column = "item_delta" in columns
                    required_missing = [
                        col for col in ("stone_delta", "created_at") if col not in columns
                    ]
                    for col in required_missing:
                        gaps.append(f"economy_log 缺少字段 {col}，相关统计不可用。")
                    if "item_delta" not in columns:
                        gaps.append("economy_log 缺少 item_delta 字段，无法统计物品产出/消耗趋势。")
                    if "action" not in columns and "source" not in columns:
                        gaps.append("economy_log 缺少 action 与 source 字段，转账与来源识别能力受限。")

                    if "created_at" in columns and "stone_delta" in columns:
                        stone_expr = '"stone_delta"'
                        select_cols = [
                            f"{stone_expr} AS stone_delta",
                            'created_at AS created_at',
                            '"action" AS action' if "action" in columns else "'' AS action",
                            '"source" AS source' if "source" in columns else "'' AS source",
                            '"item_delta" AS item_delta' if "item_delta" in columns else "'[]' AS item_delta",
                            '"detail" AS detail' if "detail" in columns else "'{}' AS detail",
                        ]
                        where_sql = 'WHERE substr("created_at", 1, 10) >= ? AND substr("created_at", 1, 10) <= ?'
                        params: tuple[Any, ...] = (start_str, end_str)
                        rows = uow.query_all(
                            f'SELECT {", ".join(select_cols)} FROM "economy_log" {where_sql}',
                            params,
                        )
                        ledger_ok = True
                        for row in rows:
                            day = _day_part(row["created_at"])
                            if not day or day < start_str or day > end_str:
                                continue
                            try:
                                stone = as_int_like(row["stone_delta"])
                            except (TypeError, ValueError):
                                stone = 0
                            action = str(row["action"] or "")
                            source = str(row["source"] or "").strip() or "未知来源"
                            detail_raw = row.get("detail") if "detail" in columns else ""
                            # 先按 action/source 匹配；若两者都为空再参考 detail 中的 reason/action 键
                            is_transfer = _is_transfer(action, source)
                            if not is_transfer and not action and not str(row["source"] or "").strip() and detail_raw:
                                try:
                                    detail_obj = json.loads(str(detail_raw))
                                    if isinstance(detail_obj, Mapping):
                                        is_transfer = _is_transfer(
                                            detail_obj.get("action") or detail_obj.get("reason") or "",
                                            detail_obj.get("type") or "",
                                        )
                                except (TypeError, ValueError):
                                    pass

                            bucket = daily_map[day]
                            _add_row_to_bucket(bucket, stone, is_transfer)

                            src_key = f"{source}|{action}" if action else source
                            src = source_map.get(src_key)
                            if src is None:
                                src = {
                                    "source": source,
                                    "action": action,
                                    "label": f"{source}·{action}" if action else source,
                                    "is_transfer": is_transfer,
                                    **_new_bucket(),
                                }
                                source_map[src_key] = src
                            # 单笔可能同时含物品，但按整笔方向归类（与周/日视图一致）
                            _add_row_to_bucket(src, stone, is_transfer)

                            # 物品趋势：如实汇总所有非零物品变动；独立物品流水表另在下方补查
                            items = _parse_row_items(row["item_delta"])
                            for item in items:
                                name = item["name"]
                                amount = int(item["amount"])
                                entry = item_map.get((name, day))
                                if entry is None:
                                    entry = {"date": day, "name": name, "income": 0, "expense": 0, "net": 0}
                                    item_map[(name, day)] = entry
                                if amount > 0:
                                    entry["income"] += amount
                                else:
                                    entry["expense"] += -amount
                                entry["net"] = entry["income"] - entry["expense"]
                    # 兜底：若 economy_log 无 item_delta 但存在独立物品流水表，尝试补查
                    if not has_item_column:
                        for alt_table in ("item_log", "item_flow", "item_ledger"):
                            if not _table_exists(uow, alt_table):
                                continue
                            alt_cols = _columns(uow, alt_table)
                            amount_col = next(
                                (c for c in ("delta", "amount", "item_delta", "num", "count") if c in alt_cols),
                                None,
                            )
                            name_col = next(
                                (c for c in ("item_name", "name", "item_id") if c in alt_cols),
                                None,
                            )
                            time_col = "created_at" if "created_at" in alt_cols else None
                            if not (amount_col and time_col):
                                continue
                            name_expr = f'"{name_col}"' if name_col else "'未知物品'"
                            alt_rows = uow.query_all(
                                f'SELECT {name_expr} AS item_name, "{amount_col}" AS amount, '
                                f'"{time_col}" AS created_at FROM "{alt_table}" '
                                f'WHERE "{time_col}" >= ? AND substr("{time_col}", 1, 10) <= ?',
                                (f"{start_str} 00:00:00", end_str),
                            )
                            for ar in alt_rows:
                                day = _day_part(ar["created_at"])
                                if not day or day < start_str or day > end_str:
                                    continue
                                try:
                                    amount = int(ar["amount"] or 0)
                                except (TypeError, ValueError):
                                    amount = 0
                                if not amount:
                                    continue
                                name = str(ar["item_name"] or "未知物品")
                                entry = item_map.get((name, day))
                                if entry is None:
                                    entry = {"date": day, "name": name, "income": 0, "expense": 0, "net": 0}
                                    item_map[(name, day)] = entry
                                if amount > 0:
                                    entry["income"] += amount
                                else:
                                    entry["expense"] += -amount
                                entry["net"] = entry["income"] - entry["expense"]
                            has_item_column = True
                            gaps = [g for g in gaps if "缺少 item_delta 字段" not in g]
                            gaps.append(f"economy_log 无 item_delta，物品趋势改由 {alt_table} 表汇总。")
                            break
        except Exception as exc:
            gaps.append(f"读取经济账本失败：{type(exc).__name__}: {exc}"[:240])

    # 组装 daily（补齐零值日期）
    daily: list[dict[str, Any]] = []
    for day in day_keys:
        b = daily_map[day]
        daily.append(
            {
                "date": day,
                "income": int(b["income"]),
                "expense": int(b["expense"]),
                "net": int(b["income"] - b["expense"]),
                "transactions": int(b["transactions"]),
                "transfer_in": int(b["transfer_in"]),
                "transfer_out": int(b["transfer_out"]),
            }
        )

    # 组装 by_source（转账来源单列，前端与 totals 明确区分）
    by_source: list[dict[str, Any]] = []
    for src in source_map.values():
        by_source.append(
            {
                "source": src["source"],
                "action": src["action"],
                "label": src["label"],
                "is_transfer": bool(src["is_transfer"]),
                "income": int(src["income"]),
                "expense": int(src["expense"]),
                "net": int(src["income"] - src["expense"]),
                "transactions": int(src["transactions"]),
                "transfer_in": int(src["transfer_in"]),
                "transfer_out": int(src["transfer_out"]),
                "transfer_net": int(src["transfer_net"]),
                "transfer_count": int(src["transfer_count"]),
            }
        )
    by_source.sort(key=lambda r: (-(r["income"] + r["expense"] + r["transfer_in"] + r["transfer_out"]), r["label"]))

    # 物品趋势：按物品汇总并挑选变动最大的若干物品，每个物品给出完整日序列与合计
    totals_by_item: dict[str, dict[str, int]] = {}
    for (name, day), entry in item_map.items():
        agg = totals_by_item.setdefault(name, {"income": 0, "expense": 0})
        agg["income"] += entry["income"]
        agg["expense"] += entry["expense"]
    ranked_items = sorted(
        totals_by_item.items(),
        key=lambda kv: (-(kv[1]["income"] + kv[1]["expense"]), kv[0]),
    )

    item_trends: list[dict[str, Any]] = []
    item_daily_series: list[dict[str, Any]] = []
    for name, agg in ranked_items[:MAX_ITEM_TRENDS]:
        series = []
        for day in day_keys:
            cell = item_map.get((name, day))
            inc = cell["income"] if cell else 0
            exp = cell["expense"] if cell else 0
            series.append({"date": day, "income": inc, "expense": exp, "net": inc - exp})
        item_trends.append(
            {
                "name": name,
                "income": int(agg["income"]),
                "expense": int(agg["expense"]),
                "net": int(agg["income"] - agg["expense"]),
                "series": series,
                "daily": series,
            }
        )
    # 额外提供按日聚合的所有物品产出/消耗（不受 TOP N 截断，供前端按日趋势展示）
    day_item_totals: dict[str, list[int]] = {day: [0, 0, 0] for day in day_keys}
    for (name, day), entry in item_map.items():
        if day in day_item_totals:
            cell = day_item_totals[day]
            cell[0] += entry["income"]
            cell[1] += entry["expense"]
            if entry["income"] or entry["expense"]:
                cell[2] += 1
    for day in day_keys:
        inc_sum, exp_sum, kinds = day_item_totals[day]
        item_daily_series.append(
            {"date": day, "income": inc_sum, "expense": exp_sum, "net": inc_sum - exp_sum, "item_kinds": kinds}
        )

    # 顶层 transfer 汇总字段（金额单位灵石，正数）
    transfer_in_total = sum(r["transfer_in"] for r in daily)
    transfer_out_total = sum(r["transfer_out"] for r in daily)
    transfer_count_total = sum(
        int(src["transfer_count"]) for src in by_source if src["is_transfer"]
    )
    transfer_summary: dict[str, Any] = {
        "income": transfer_in_total,
        "expense": transfer_out_total,
        "net": transfer_in_total - transfer_out_total,
        "transfer_in": transfer_in_total,
        "transfer_out": transfer_out_total,
        "transfer_net": transfer_in_total - transfer_out_total,
        "transactions": transfer_count_total,
        "transfer_count": transfer_count_total,
    }

    income_total = sum(r["income"] for r in daily)
    expense_total = sum(r["expense"] for r in daily)
    transactions_total = sum(r["transactions"] for r in daily)
    item_income_total = sum(r["income"] for r in item_daily_series)
    item_expense_total = sum(r["expense"] for r in item_daily_series)

    totals: dict[str, Any] = {
        "income": income_total,
        "expense": expense_total,
        "net": income_total - expense_total,
        "transactions": transactions_total,
        "transfer_in": transfer_summary["transfer_in"],
        "transfer_out": transfer_summary["transfer_out"],
        "transfer_net": transfer_summary["transfer_net"],
        "transfer_count": transfer_summary["transfer_count"],
        "all_net": income_total - expense_total + transfer_summary["transfer_net"],
        "item_income": item_income_total,
        "item_expense": item_expense_total,
        "active_days": sum(1 for r in daily if r["transactions"] or r["income"] or r["expense"]),
    }

    # data_gaps：物品数据源缺失时显式说明；同时保持为空列表当物品字段可用时
    data_gaps: list[str] = []
    if not has_item_column:
        data_gaps.append(
            "缺少物品流水数据源（economy_log.item_delta 不存在或账本不可用），无法统计物品产出/消耗趋势。"
        )
        if "物品" not in " ".join(gaps):
            gaps.append(data_gaps[0])
    elif not item_trends:
        # 有字段但窗口内无记录：不算 schema 缺口，仅给提示性 data_gaps 说明
        data_gaps.append("所选时间范围内暂无物品变动记录（economy_log.item_delta 均为空）。")

    # 无数据提示（非 schema 错误）
    if ledger_ok and transactions_total == 0 and transfer_summary["transfer_count"] == 0:
        gaps.append(f"{start_str} 至 {end_str} 期间账本内暂无灵石变动记录。")

    return {
        "start_date": start_str,
        "end_date": end_str,
        "days": span,
        "sampled_at": sampled_at,
        "daily": daily,
        "by_source": by_source,
        "item_trends": item_trends,
        "item_daily": item_daily_series,
        "data_gaps": data_gaps,
        "totals": totals,
        "transfer": transfer_summary,
        "gaps": gaps,
    }


__all__ = ["DEFAULT_DAYS", "MAX_SPAN_DAYS", "analyze_economy"]
