"""Unit tests for plain-text battle report rendering."""

from __future__ import annotations

from nonebot_plugin_xiuxian_2.features.battle_report.presentation.battle_report_messages import (
    STAT_EMPTY_TEXT,
    node_text,
    render_rejection,
    render_replay,
    render_report_list,
    render_statistics,
)


def _sample_payload():
    return {
        "report_id": 55,
        "gameplay": "arena",
        "title": "竞技场第12场",
        "outcome": "win",
        "occurred_at": 1767200400,
        "round_count": 5,
        "total_nodes": 5,
        "nodes": [
            {"seq": 1, "round": 1, "speaker": "甲", "uin": "1", "kind": "attack", "content": "甲出剑造成100点伤害"},
            {"seq": 2, "round": 1, "speaker": "乙", "uin": "2", "kind": "attack", "content": "乙反击造成80点伤害"},
            {"seq": 3, "round": 2, "speaker": "甲", "uin": "1", "kind": "skill", "content": "甲施展雷法"},
            {"seq": 4, "round": 3, "speaker": "乙", "uin": "2", "kind": "heal", "content": "乙服用丹药"},
            {"seq": 5, "round": 5, "speaker": "系统", "uin": "", "kind": "end", "content": "甲获胜"},
        ],
        "page": 1,
        "page_size": 8,
        "pages": 1,
    }


def test_replay_summary_first_line_and_plain_text():
    payload = _sample_payload()
    # Inject mqqapi links into content to ensure they are stripped.
    payload["nodes"][0]["content"] = "甲点击 mqqapi://native.miniprogram?appid=123 后出剑"
    text = render_replay(payload, page=1, page_size=8)
    first_line = text.splitlines()[0]
    assert "竞技场" in first_line and "胜利" in first_line and "202" in first_line
    assert ("5回合" in first_line or "5条记录" in first_line)
    assert "mqqapi://" not in text and "appid=123" not in text
    assert "战报编号：55" in text


def test_replay_local_list_pagination_slices_nodes():
    payload = {
        "report_id": 9,
        "gameplay": "tower",
        "outcome": "lose",
        "nodes": [f"第{i}条战斗记录" for i in range(1, 21)],
    }
    page2 = render_replay(payload, page=2, page_size=8)
    assert "第9条战斗记录" in page2 and "第16条战斗记录" in page2
    assert "第1条战斗记录" not in page2 and "第17条战斗记录" not in page2
    assert "共20" in page2 or "/20" in page2


def test_round_navigation_uses_recorded_rounds_and_preserves_the_current_round():
    payload = _sample_payload()
    payload.update(
        round_no=3, round_index=[{"round": 0}, {"round": 3}, {"round": 5}],
        nodes=[payload["nodes"][3]], page=2, page_size=1, pages=3, total_nodes=3,
    )
    text = render_replay(payload)
    assert "第3回合" in text and "第2/3页" in text
    assert "战报 回合 55 3 1" in text and "战报 回合 55 3 3" in text
    assert "战报 回合 55 0" in text and "战报 回合 55 5" in text
    assert "战报 回合 55 4" not in text
    assert "mqqapi://" not in node_text({"content": "点击mqqapi://example/path 继续"})


def test_report_list_handles_report37_shape_and_empty():
    data = {
        "reports": [
            {"report_id": 7, "gameplay": "impart_pk", "title": "传承PK", "outcome": "draw", "occurred_at": 1767200400, "round_count": 10, "node_count": 40},
        ],
        "count": 1,
    }
    text = render_report_list(data, page=1)
    assert "[7]" in text and "传承PK" in text and "平局" in text and "10回合" in text
    empty = render_report_list({"reports": [], "count": 0})
    assert "暂无" in empty


def test_statistics_missing_sections_and_uris_sanitized():
    payload = {
        "report_id": 8,
        "gameplay": "arena",
        "damage_by_source": [{"name": "普攻", "amount": 1200, "hits": 3}],
        "pets": [{"name": "小狐狸 https://example.com/x", "amount": 300, "hits": 1}],
        # skills and natal_treasures missing
    }
    text = render_statistics(payload)
    assert "普攻" in text and ("1,200" in text or "1200" in text or "1.2万" in text)
    assert STAT_EMPTY_TEXT in text
    assert text.count(STAT_EMPTY_TEXT) >= 2  # 技能统计与法宝统计缺失
    assert "依据战报文本推算" in text
    assert "http://" not in text and "https://" not in text


def test_node_text_and_rejection_fallbacks():
    assert "云澈" in node_text({"round": 2, "speaker": "云澈", "content": "施展剑诀"})
    rej = render_rejection("battle_report_forbidden", "88", "")
    assert "battle_report_forbidden" in rej and "88" in rej and ("权限" in rej or "自己参与或拥有" in rej)
