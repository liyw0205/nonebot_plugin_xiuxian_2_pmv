from types import SimpleNamespace

from nonebot_plugin_xiuxian_2.features.title.auto_unlock import (
    build_title_achievement_records,
)


def test_achievement_projection_keeps_numeric_progress_and_unlocked_season_rows():
    levels = ("炼气初期", "炼气中期", "筑基初期", "筑基圆满")
    snapshot = SimpleNamespace(
        profile={"level": "炼气初期"},
        statistics={"修仙签到": 2},
        tower={},
    )
    catalog = {
        "season_0_gold": {
            "name": "赛季称号",
            "desc": "赛季奖励",
            "condition": "境界>=筑基初期",
        },
        "2": {
            "name": "签到修士",
            "desc": "累计签到",
            "condition": "修仙签到>=4",
        },
        "unconditional": {"name": "无条件称号", "condition": ""},
    }

    records = build_title_achievement_records(
        catalog, snapshot, {"season_0_gold"}, levels
    )

    assert [record["id"] for record in records] == ["2", "season_0_gold"]
    assert records[0] == {
        "id": "2",
        "name": "签到修士",
        "desc": "累计签到",
        "condition": "修仙签到>=4",
        "category": "生活修行",
        "progress": [{
            "key": "修仙签到",
            "operator": ">=",
            "actual": "2",
            "expected": "4",
            "display": "2 / 4",
            "ratio": 0.5,
            "satisfied": False,
        }],
        "ratio": 0.5,
        "satisfied": False,
        "unlocked": False,
    }
    season = records[1]
    assert season["category"] == "境界突破"
    assert season["unlocked"] is True
    assert season["ratio"] == 1
    assert season["satisfied"] is False
    assert season["progress"] == [{
        "key": "境界",
        "operator": ">=",
        "actual": "炼气初期",
        "expected": "筑基初期",
        "display": "炼气初期 / 筑基初期",
        "ratio": 0,
        "satisfied": False,
    }]
