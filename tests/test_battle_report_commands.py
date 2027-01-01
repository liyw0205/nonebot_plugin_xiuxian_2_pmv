"""Unit tests for battle report command dispatch, jobs and read-only web helpers."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field as dc_field
from typing import Any

import pytest

from nonebot_plugin_xiuxian_2.features.battle_report.commands import dispatch_battle_report
from nonebot_plugin_xiuxian_2.features.battle_report.jobs import prune_old_reports
from nonebot_plugin_xiuxian_2.features.battle_report.web import (
    query_recent_reports,
    query_report_detail,
    query_report_statistics,
)


@dataclass(frozen=True)
class FakeBattleReportResult:
    """Mirrors report37 schemas.BattleReportResult."""

    ok: bool
    action: str = ""
    data: dict[str, Any] = dc_field(default_factory=dict)
    reason: str = ""
    subject: str = ""
    message: str = ""
    replayed: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "ok": self.ok,
            "action": self.action,
            "data": self.data,
            "reason": self.reason,
            "subject": self.subject,
            "message": self.message,
            "replayed": self.replayed,
        }


class FakeRejection(Exception):
    def __init__(self, reason: str, subject: str = "") -> None:
        self.reason = reason
        self.subject = subject
        super().__init__(reason)


class FakeApplication:
    def __init__(self) -> None:
        self.calls: list[tuple[str, tuple[Any, ...], dict[str, Any]]] = []
        self.reports = [
            {"report_id": 101, "gameplay": "arena", "title": "竞技场切磋", "outcome": "win", "occurred_at": 1767200400, "round_count": 4, "node_count": 20},
            {"report_id": 102, "gameplay": "tower", "title": "通天塔", "outcome": "lose", "occurred_at": 1767200300, "round_count": 6, "node_count": 30},
        ]
        self.stats_payload: dict[str, Any] = {
            "report_id": 101,
            "gameplay": "arena",
            "available": ["damage_by_source", "damage_by_skill", "pets", "natal_treasures"],
            "missing": [],
            "totals": {"damage": 15000, "hits": 12, "rounds": 4, "nodes": 20},
            "damage_by_source": [{"name": "本体攻击", "amount": 10000, "hits": 8}, {"name": "灵宠", "amount": 5000, "hits": 4}],
            "damage_by_skill": [{"name": "御剑术", "amount": 9000, "hits": 5}],
            "pets": [{"name": "灵狐", "owner": "云澈", "amount": 5000, "hits": 4}],
            "natal_treasures": [{"name": "青莲剑", "owner": "云澈", "amount": 3000, "hits": 2}],
        }
        self.forbid_detail = False
        self.raise_on_read = False
        self.prune_calls: list[Any] = []

    def list_reports(self, viewer_user_id, *, gameplay="", limit=10, before=None, offset=0):
        self.calls.append(("list_reports", (viewer_user_id,), {"gameplay": gameplay, "limit": limit, "before": before, "offset": offset}))
        reports = [r for r in self.reports if not gameplay or gameplay in (r["gameplay"], r["title"])]
        rows = reports[offset:offset + limit]
        return FakeBattleReportResult(ok=True, action="list_reports", data={"reports": rows, "count": len(rows)})

    def read(self, viewer_user_id, report_id, *, round_no=None, page=1, page_size=8, admin=False):
        self.calls.append(("read", (viewer_user_id, report_id), {"round_no": round_no, "page": page, "page_size": page_size, "admin": admin}))
        if self.raise_on_read:
            raise FakeRejection("battle_report_forbidden", str(report_id))
        if self.forbid_detail:
            return FakeBattleReportResult(ok=False, action="read", reason="battle_report_forbidden", subject=str(report_id), message="只有本场参与者或管理员可以查看该战报。")
        if str(report_id) in ("最新", "latest", "last"):
            report_id = self.reports[0]["report_id"]
        if str(report_id) not in ("101", "102"):
            return FakeBattleReportResult(ok=False, action="read", reason="battle_report_missing", subject=str(report_id), message="未找到该战报记录。")
        all_nodes = [{"seq": i, "round": (i - 1) // 3 + 1, "speaker": "云澈", "uin": "1001", "kind": "attack", "content": f"第{ (i - 1) // 3 + 1 }回合云澈挥剑造成{i*100}伤害"} for i in range(1, 21)]
        total_pages = (len(all_nodes) + page_size - 1) // page_size
        if page > total_pages:
            return FakeBattleReportResult(ok=False, action="read", data={"reason": "battle_report_page_missing", "subject": str(page), "pages": total_pages}, reason="battle_report_page_missing", subject=str(page), message="没有这一页战报内容，请换一个页码。")
        slice_nodes = all_nodes[(page - 1) * page_size: page * page_size]
        return FakeBattleReportResult(
            ok=True,
            action="read",
            data={
                "report_id": int(report_id),
                "gameplay": "arena",
                "gameplay_label": "竞技场",
                "outcome": "win",
                "occurred_at": 1767200400,
                "round_count": 7,
                "total_nodes": len(all_nodes),
                "nodes": slice_nodes,
                "page": page,
                "page_size": page_size,
                "pages": total_pages,
                "truncated": False,
            },
        )

    def stats(self, viewer_user_id, report_id, *, admin=False):
        self.calls.append(("stats", (viewer_user_id, report_id), {"admin": admin}))
        if str(report_id) not in ("101", "102"):
            return FakeBattleReportResult(ok=False, action="stats", reason="battle_report_missing", subject=str(report_id), message="未找到该战报记录。")
        return FakeBattleReportResult(ok=True, action="stats", data=dict(self.stats_payload))

    def prune(self, *, now=None):
        self.prune_calls.append(now)
        return FakeBattleReportResult(ok=True, action="prune", data={"deleted": 7, "expired": 4, "over_limit": 3, "remaining": 50})


def test_empty_argument_and_help_return_usage():
    app = FakeApplication()
    empty = asyncio.run(dispatch_battle_report(app, "1001", ""))
    help_msg = asyncio.run(dispatch_battle_report(app, "1001", "帮助"))
    assert "战报" in empty and "列表" in empty and "回放" in empty and "统计" in empty
    assert "列表" in help_msg and "统计" in help_msg
    assert not app.calls


def test_list_and_gameplay_filter_and_recent_alias():
    app = FakeApplication()
    text = asyncio.run(dispatch_battle_report(app, "1001", "列表"))
    assert "[101]" in text and "[102]" in text and "竞技场" in text
    assert "mqqapi://" not in text

    filtered = asyncio.run(dispatch_battle_report(app, "1001", "列表 tower"))
    assert app.calls[-1][2]["gameplay"] == "tower"
    assert "[102]" in filtered and "[101]" not in filtered

    bad_gp = asyncio.run(dispatch_battle_report(app, "1001", "列表 完全不存在的玩法xyz"))
    assert "无法识别" in bad_gp and "battle_report_gameplay_invalid" in bad_gp

    alias = asyncio.run(dispatch_battle_report(app, "1001", "最近战报"))
    full_alias = asyncio.run(dispatch_battle_report(app, "1001", "战斗回放"))
    assert "最近战报" in alias and alias == full_alias
    assert app.calls[-1][0] == "list_reports"
    assert app.calls[-1][1][0] == "1001"


def test_filtered_list_travels_one_page_at_a_time_and_keeps_the_filter():
    app = FakeApplication()
    app.reports.extend(dict(app.reports[1], report_id=n) for n in range(103, 113))
    first = asyncio.run(dispatch_battle_report(app, "1001", "最近战报 通天塔"))
    assert "[102]" in first and "[112]" not in first and "[101]" not in first
    assert "战报 列表 tower 2" in first
    last = asyncio.run(dispatch_battle_report(app, "1001", "战报 列表 tower 2"))
    assert "[112]" in last and "[111]" not in last
    assert "战报 列表 tower 1" in last and "下一页" not in last


@pytest.mark.parametrize("argument", ["回合 101", "回合 101 -1", "回合 101 2 0", "回合 101 1 2 3", "列表 0"])
def test_invalid_round_or_page_shows_help_without_query(argument):
    app = FakeApplication()
    text = asyncio.run(dispatch_battle_report(app, "1001", argument))
    assert "战报 回合" in text and not app.calls


def test_replay_view_and_numeric_shorthand_pagination():
    app = FakeApplication()
    page1 = asyncio.run(dispatch_battle_report(app, "1001", "回放 101"))
    assert "【战报 · 竞技场】" in page1
    assert "第1/3页" in page1
    assert "第1回合" in page1 and "第3回合" in page1 and "第4回合" not in page1  # 8 nodes/page, 3 nodes/round -> rounds 1-3
    assert "战报 回放 101 2" in page1

    page2 = asyncio.run(dispatch_battle_report(app, "1001", "回放 101 2"))
    assert "第2/" in page2 and "战报 回放 101 1" in page2 and "战报 回放 101 3" in page2

    view = asyncio.run(dispatch_battle_report(app, "1001", "查看 101"))
    assert view == page1

    shorthand = asyncio.run(dispatch_battle_report(app, "1001", "101 2"))
    assert shorthand == page2

    full_cmd = asyncio.run(dispatch_battle_report(app, "1001", "战报 回放 101 2"))
    assert full_cmd == page2


def test_replay_latest_resolves_via_read():
    app = FakeApplication()
    text = asyncio.run(dispatch_battle_report(app, "1001", "回放 最新"))
    assert "101" in text and "云澈" in text
    assert app.calls[-1][0] == "read" and app.calls[-1][1][1] == "最新"


def test_replay_out_of_range_page_shows_total_pages():
    app = FakeApplication()
    text = asyncio.run(dispatch_battle_report(app, "1001", "回放 101 99"))
    assert "共3页" in text
    assert "battle_report_page_missing" in text and "Traceback" not in text
    # Only one read() call: no extra page-1 lookup is needed when data.pages is present.
    assert [c for c in app.calls if c[0] == "read"] == [( "read", ("1001", "101"), app.calls[-1][2])]


def test_stats_renders_sections_and_missing_fields_explicitly():
    app = FakeApplication()
    text = asyncio.run(dispatch_battle_report(app, "1001", "统计 101"))
    assert "伤害来源" in text and "技能" in text and "灵宠" in text and "法宝" in text
    assert "御剑术" in text and "灵狐" in text and "青莲剑" in text

    app.stats_payload = {
        "report_id": 101,
        "gameplay": "void_realm",
        "available": ["伤害来源"],
        "missing": ["技能", "灵宠", "法宝"],
        "damage_by_source": [{"name": "棘药客", "amount": 300, "hits": 2}],
        "damage_by_skill": [],
        "pets": [],
        "natal_treasures": [],
    }
    sparse = asyncio.run(dispatch_battle_report(app, "1001", "统计 101"))
    assert "本场无此项记录" in sparse and "该玩法未记录" in sparse and "依据战报文本推算" in sparse


def test_authorization_rejection_preserves_reason_and_subject():
    app = FakeApplication()
    app.forbid_detail = True
    text = asyncio.run(dispatch_battle_report(app, "2002", "回放 101"))
    assert "battle_report_forbidden" in text and "101" in text
    assert "权限" in text or "参与者" in text
    assert "Traceback" not in text

    missing_text = asyncio.run(dispatch_battle_report(app, "2002", "统计 999"))
    assert "battle_report_missing" in missing_text or "999" in missing_text


def test_rejection_exception_and_unknown_error_do_not_raise():
    app = FakeApplication()
    app.raise_on_read = True
    text = asyncio.run(dispatch_battle_report(app, "1001", "回放 101"))
    assert "battle_report_forbidden" in text
    assert "Traceback" not in text


def test_admin_flag_and_invalid_arguments():
    app = FakeApplication()
    asyncio.run(dispatch_battle_report(app, "9999", "回放 101", is_admin=True))
    assert app.calls[-1][2]["admin"] is True

    bad_page = asyncio.run(dispatch_battle_report(app, "1001", "回放 101 第零页"))
    assert "页码" in bad_page and "战报 回放" in bad_page

    missing_id = asyncio.run(dispatch_battle_report(app, "1001", "回放"))
    assert "编号" in missing_id and "可用指令" in missing_id

    unknown = asyncio.run(dispatch_battle_report(app, "1001", "乱写一气"))
    assert "乱写一气" in unknown and "列表" in unknown and "统计" in unknown


def test_web_helpers_and_jobs_with_fake_application():
    app = FakeApplication()
    recent = asyncio.run(query_recent_reports(app, "1001", gameplay="arena", limit=5))
    assert recent["ok"] is True and recent["count"] == 1 and recent["reports"][0]["report_id"] == 101
    first = asyncio.run(query_recent_reports(app, "1001", page=1, limit=1))
    second = asyncio.run(query_recent_reports(app, "1001", page=2, limit=1))
    assert first["has_more"] is True and first["reports"][0]["report_id"] == 101
    assert second["has_more"] is False and second["reports"][0]["report_id"] == 102

    detail = asyncio.run(query_report_detail(app, "1001", "101", page=1, page_size=8))
    assert detail["ok"] is True and len(detail["nodes"]) == 8 and detail["total_nodes"] == 20

    stats = asyncio.run(query_report_statistics(app, "1001", "101"))
    assert stats["ok"] is True and stats["damage_by_skill"][0]["name"] == "御剑术"

    app.forbid_detail = True
    denied = asyncio.run(query_report_detail(app, "2002", "101"))
    assert denied["ok"] is False and denied["reason"] == "battle_report_forbidden"

    assert prune_old_reports(app, now=1767200400) == 7
    assert app.prune_calls == [1767200400]
    assert prune_old_reports(object()) == 0


def test_manifest_declares_expected_contract():
    from nonebot_plugin_xiuxian_2.features.battle_report.manifest import FEATURE

    command_names = {c.name for c in FEATURE.commands}
    aliases = {a for c in FEATURE.commands for a in c.aliases}
    assert "战报" in command_names
    assert {"最近战报", "战斗回放"} <= aliases
    assert not FEATURE.jobs  # 不在 manifest 声明定时任务
    config_names = {c.name for c in FEATURE.config}
    for expected in ("battle_report_enabled", "battle_report_max_reports", "battle_report_max_per_gameplay", "battle_report_keep_hours", "battle_report_max_nodes"):
        assert expected in config_names
