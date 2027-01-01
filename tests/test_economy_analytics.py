"""经济分析只读汇总回归（隔离临时库，不依赖线上数据）。"""

from __future__ import annotations

import json
import sqlite3
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest

from nonebot_plugin_xiuxian_2.features.economy_ledger.analytics import analyze_economy
from nonebot_plugin_xiuxian_2.infrastructure.database.economy import ECONOMY_LOG_DDL


def _make_db(tmp_path: Path) -> Path:
    db = tmp_path / "xiuxian.db"
    with sqlite3.connect(db) as conn:
        for stmt in ECONOMY_LOG_DDL:
            conn.execute(stmt)
    return db


def _ctx(db: Path) -> SimpleNamespace:
    return SimpleNamespace(database=SimpleNamespace(path=lambda key: db))


def _insert(db: Path, rows: list[tuple]) -> None:
    with sqlite3.connect(db) as conn:
        conn.executemany(
            "INSERT INTO economy_log(user_id,source,action,stone_delta,item_delta,detail,created_at) "
            "VALUES(?,?,?,?,?,?,?)",
            rows,
        )


class _FixedClockContext(SimpleNamespace):
    pass


def test_daily_and_source_split_transfer_and_items(tmp_path):
    db = _make_db(tmp_path)
    _insert(db, [
        ("u1", "sign_in", "sign_in", 100, "[]", "{}", "2026-12-10 08:00:00"),
        ("u1", "shop", "buy_item", -40, json.dumps([{"name": "聚灵丹", "amount": 2}]), "{}", "2026-12-10 09:00:00"),
        ("u1", "shop", "sell_item", 30, json.dumps([{"name": "灵草", "amount": -4}]), "{}", "2026-12-10 09:30:00"),
        ("u1", "boss", "reward", 50, json.dumps([{"name": "灵草", "amount": 5}]), "{}", "2026-12-11 10:00:00"),
        # 转账支出与收入必须移出系统收支
        ("u1", "base", "transfer_stone", -200, "[]", "{}", "2026-12-11 11:00:00"),
        ("u2", "stone_gift", "gift_receive", 180, "[]", "{}", "2026-12-11 11:00:01"),
        ("u2", "xiangyuan", "赠送灵石", -500, "[]", "{}", "2026-12-11 11:05:00"),
    ])
    report = analyze_economy(_ctx(db), start_date="2026-12-10", end_date="2026-12-11")
    assert report["start_date"] == "2026-12-10"
    assert report["end_date"] == "2026-12-11"
    assert report["days"] == 2
    assert len(report["daily"]) == 2

    d1, d2 = report["daily"]
    assert (d1["income"], d1["expense"], d1["net"], d1["transactions"]) == (130, 40, 90, 3)
    assert (d1["transfer_in"], d1["transfer_out"]) == (0, 0)

    assert (d2["income"], d2["expense"], d2["net"], d2["transactions"]) == (50, 0, 50, 1)
    assert (d2["transfer_out"], d2["transfer_in"]) == (700, 180)

    totals = report["totals"]
    assert (totals["income"], totals["expense"], totals["net"], totals["transactions"]) == (180, 40, 140, 4)
    assert totals["transfer_out"] == 700 and totals["transfer_in"] == 180
    assert report["transfer"]["transfer_out"] == 700 and report["transfer"]["transfer_in"] == 180

    # 来源表按 source/action 拆分，系统口径合计与 totals 一致
    non_transfer_sources = [s for s in report["by_source"] if not s["is_transfer"]]
    assert sum(s["income"] for s in non_transfer_sources) == 180
    assert sum(s["expense"] for s in non_transfer_sources) == 40
    assert any(s["is_transfer"] for s in report["by_source"])

    # 物品趋势（正 amount 为获得/产出，负 amount 为消耗）
    names = {it["name"]: it for it in report["item_trends"]}
    assert names["聚灵丹"]["income"] == 2 and names["聚灵丹"]["expense"] == 0
    assert names["灵草"]["income"] == 5 and names["灵草"]["expense"] == 4
    assert report["gaps"] == [] or all("暂无" not in g for g in report["gaps"])


def test_default_window_and_validation(tmp_path):
    db = _make_db(tmp_path)
    today = datetime.now(timezone.utc).astimezone().date()
    report = analyze_economy(_ctx(db))
    assert report["days"] == 14 and len(report["daily"]) == 14

    for kwargs in (
        {"start_date": "2026/12/01"},
        {"start_date": "2026-02-30"},
        {"start_date": "2026-01-01", "end_date": "2026-04-05"},  # 95 天
        {"start_date": "2026-12-10", "end_date": "2026-12-09"},
        {"days": 0},
        {"days": 91},
        {"days": "abc"},
    ):
        with pytest.raises(ValueError):
            analyze_economy(_ctx(db), **kwargs)

    # 恰好 90 天合法
    end = datetime.now().date()
    start = end - timedelta(days=89)
    ok = analyze_economy(_ctx(db), start_date=start.isoformat(), end_date=end.isoformat())
    assert ok["days"] == 90 and len(ok["daily"]) == 90


def test_missing_table_columns_or_db_reported_in_gaps(tmp_path):
    empty_db = tmp_path / "empty.db"
    sqlite3.connect(empty_db).close()
    res = analyze_economy(_ctx(empty_db), start_date="2026-12-01", end_date="2026-12-02")
    assert res["totals"]["income"] == 0 and res["gaps"]
    assert res["data_gaps"]

    partial_db = tmp_path / "partial.db"
    with sqlite3.connect(partial_db) as conn:
        conn.execute("CREATE TABLE economy_log(id INTEGER PRIMARY KEY, created_at TEXT)")
    res2 = analyze_economy(_ctx(partial_db), start_date="2026-12-01", end_date="2026-12-02")
    assert res2["totals"]["income"] == 0
    assert any("stone_delta" in g for g in res2["gaps"])
    assert res2["data_gaps"]

    missing_db = tmp_path / "not_exist.db"
    res3 = analyze_economy(_ctx(missing_db), start_date="2026-12-01", end_date="2026-12-02")
    assert res3["gaps"] and res3["totals"]["net"] == 0


def test_template_renders_without_external_cdn():
    from pathlib import Path as _P

    tpl = (
        _P(__file__).resolve().parents[1]
        / "nonebot_plugin_xiuxian_2/adapters/web/panel_templates/economy_analytics.html"
    ).read_text(encoding="utf-8")
    assert '{% extends "ops_shell.html" %}' in tpl
    assert "https://" not in tpl and "http://" not in tpl
    assert "/api/v1/admin/economy-analytics" in tpl
