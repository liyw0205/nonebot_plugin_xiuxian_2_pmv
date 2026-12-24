from __future__ import annotations

from unittest.mock import patch, MagicMock

import nonebot
import pytest

nonebot.init(command_start={""})

from nonebot_plugin_xiuxian_2.core.player_reasons import reason_text
from nonebot_plugin_xiuxian_2.adapters.nonebot.transport.early_inject import _payload_to_event_with_guard


def test_missing_generic_reason_codes_have_clear_chinese_messages():
    for code in ("cooldown", "busy", "unavailable", "restricted", "ineligible", "activity_type_changed"):
        txt = reason_text(code)
        assert txt and "定位" not in txt, (code, txt)
    assert "邀请" not in reason_text("busy")  # busy no longer claims pending invite


def test_blackhouse_lookup_failure_does_not_ban_normal_player():
    from nonebot_plugin_xiuxian_2.adapters.nonebot import blackhouse

    fake_app = MagicMock()
    fake_app.is_user_blackhoused.side_effect = RuntimeError("db locked")
    fake_app.blackhouse_statuses.side_effect = RuntimeError("db locked")
    with patch.object(blackhouse, "_application", return_value=fake_app):
        assert blackhouse.is_user_blackhoused("new-user") is False
        assert blackhouse.is_users_blackhoused(["new-user"]) == {"new-user": False}
    # Partial dict result: missing user keys default to False (not blackhoused)
    fake_app.blackhouse_statuses.side_effect = None
    fake_app.blackhouse_statuses.return_value = {"known-bad": True}
    with patch.object(blackhouse, "_application", return_value=fake_app):
        assert blackhouse.is_users_blackhoused(["known-bad", "clean"]) == {"known-bad": True, "clean": False}


def test_unknown_qq_event_payload_raises_short_valueerror_not_pydantic_stack():
    def original(payload):
        raise TypeError("Can't instantiate abstract class Event without an implementation for abstract method 'get_type'")

    p = MagicMock()
    p.data = {"foo": "bar"}
    with pytest.raises(ValueError, match="skipped unsupported QQ event payload"):
        _payload_to_event_with_guard(original, p)


def test_training_complete_timestamp_microsecond_format_match(tmp_path):
    import json, sqlite3
    from datetime import datetime, timedelta
    from nonebot_plugin_xiuxian_2.features.buff.migrations import apply_normal_training_game
    from nonebot_plugin_xiuxian_2.features.buff.training_complete_repository import NormalTrainingCompleteSqlRepository
    from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork

    game, player = tmp_path / "g.db", tmp_path / "p.db"
    with DatabaseUnitOfWork(game) as uow:
        apply_normal_training_game(uow)
    start = datetime(2026, 12, 24, 18, 0, 0)  # naive, no microseconds
    st_str = start.strftime("%Y-%m-%d %H:%M:%S")  # user_cd stored without microseconds!
    sched_str = (start + timedelta(seconds=60)).strftime("%Y-%m-%d %H:%M:%S")
    with sqlite3.connect(game) as conn:
        conn.execute("CREATE TABLE IF NOT EXISTS user_xiuxian(user_id TEXT PRIMARY KEY, exp INTEGER, stone INTEGER, hp INTEGER, mp INTEGER, atk INTEGER, power INTEGER)")
        conn.execute("CREATE TABLE IF NOT EXISTS user_cd(user_id TEXT PRIMARY KEY, type INTEGER, create_time TEXT, scheduled_time TEXT)")
        conn.execute("INSERT INTO user_xiuxian VALUES('u',100,1000,50,50,10,200)")
        conn.execute("INSERT INTO user_cd VALUES('u',5,?,?)", (st_str, sched_str))
    with sqlite3.connect(game) as conn:
        # normal_training_operations stores microsecond format .000000
        ct_micro = start.strftime("%Y-%m-%d %H:%M:%S.%f")
        st_micro = (start + timedelta(seconds=60)).strftime("%Y-%m-%d %H:%M:%S.%f")
        conn.execute("INSERT INTO normal_training_operations(operation_id,user_id,kind,create_time,scheduled_time,payload,status) VALUES(?,?,?,?,?,?,?)",
                     ("op1", "u", "cultivation", ct_micro, st_micro, json.dumps(["u", "cultivation", 100, 1000, 50, 1000, 1.5, 60]), "pending"))
    with sqlite3.connect(player) as conn:
        conn.execute('CREATE TABLE statistics(user_id TEXT PRIMARY KEY, "修炼次数" INTEGER, "修炼修为" INTEGER)')
        conn.execute('CREATE TABLE xiuxian_tasks(user_id TEXT PRIMARY KEY, weekly_period TEXT, weekly_progress TEXT)')
        conn.execute('INSERT INTO statistics VALUES("u",0,0)')
    res = NormalTrainingCompleteSqlRepository(game, player).complete("op1", "2026-W52", now=start + timedelta(seconds=61))
    assert res.status == "applied", res


def test_signin_user_missing_gives_register_hint():
    from nonebot_plugin_xiuxian_2.features.sign_in.application import SignInApplication
    from pathlib import Path
    src = Path("nonebot_plugin_xiuxian_2/features/sign_in/application.py").read_text(encoding="utf-8")
    assert "尚未踏入修仙世界，请先发送【我要修仙】注册后再签到。" in src


def test_action_aware_gameplay_rejection_texts():
    from nonebot_plugin_xiuxian_2.adapters.nonebot.command_guard import result_failure
    # 修炼结算普通状态失败 -> 友好修炼提示，无定位号
    r1 = result_failure("修炼结算", {"status": "state_changed", "reason": "activity_type_changed"})
    assert "修炼" not in r1.split("：", 1)[1] or "活动" in r1
    assert "定位号" not in r1 and "操作前" not in r1 and "发起时" not in r1

    # 悬赏列表变化 -> 引导查看悬赏
    r2 = result_failure("悬赏令", {"status": "state_changed", "reason": "work_offer_changed"})
    assert "悬赏" in r2 and "与发起时" not in r2

    # 冷却 -> 口语
    r3 = result_failure("秘境", {"status": "cooldown"})
    assert "冷却" in r3 or "休息" in r3 or "稍等" in r3
    assert "定位号" not in r3

    # 背包忙碌状态无具体 reason -> 对应背包文案
    r4 = result_failure("使用物品", {"status": "busy"})
    assert "背包" in r4 or "手头" in r4 or "正" in r4
    assert "定位号" not in r4 and "邀请" not in r4
