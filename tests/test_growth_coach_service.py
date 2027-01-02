from __future__ import annotations

import json
import sqlite3
from datetime import datetime, timezone
from zoneinfo import ZoneInfo
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from nonebot_plugin_xiuxian_2.core.periods import get_daily_key, get_weekly_key
from nonebot_plugin_xiuxian_2.features.daily.overview import DailyOverviewApplication
from nonebot_plugin_xiuxian_2.features.daily.overview_sources import (
    read_demon, read_dongfu, read_map, read_pet, read_sect, read_tasks, read_work,
)
from nonebot_plugin_xiuxian_2.features.growth.application import GrowthGuideApplication
from nonebot_plugin_xiuxian_2.features.growth.migrations import apply_growth_game, apply_growth_player
from nonebot_plugin_xiuxian_2.features.growth_coach.service import (
    GrowthCoachService,
    VERIFIED_COMMANDS,
    advise_for_user,
    format_advice_text,
)
from nonebot_plugin_xiuxian_2.infrastructure.clock import SystemClock
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork


class FixedClock:
    def __init__(self, moment: datetime):
        self._moment = moment

    def now(self) -> datetime:
        return self._moment


NOW = datetime(2027, 1, 2, 4, 0, tzinfo=timezone.utc)


def _make_overview(game: Path, player: Path, clock: FixedClock) -> DailyOverviewApplication:
    from nonebot_plugin_xiuxian_2.features.daily.overview import OverviewReadError
    from nonebot_plugin_xiuxian_2.features.daily.overview_domain import OVERVIEW_SOURCES

    def disabled_activity(req):
        raise OverviewReadError("source_disabled", "activity")

    providers = dict(zip(OVERVIEW_SOURCES, (read_tasks, read_sect, read_pet, disabled_activity, read_demon, read_work, read_map, read_dongfu)))
    app = DailyOverviewApplication({"game_db": str(game), "player_db": str(player)}, providers, clock=lambda: clock.now(), enabled=lambda s: s != "activity")
    app.item_reader = lambda item_id: {"name": "青灵草种"}
    app.activity_config_loader = lambda: {}
    return app


def _seed_dbs(tmp_path: Path, *, hp: int = 25000, exp: int = 50000, level: str = "感气境中期", stone: int = 200000, stamina: int = 300, is_sign: int = 0, back_items=(), user_id: str = "u1"):
    game, player = tmp_path / "game.db", tmp_path / "player.db"
    clock = FixedClock(NOW)
    with DatabaseUnitOfWork(game, immediate=True) as u:
        u.execute(
            "CREATE TABLE user_xiuxian(user_id TEXT PRIMARY KEY, level TEXT, exp INTEGER, stone INTEGER, "
            "hp INTEGER, mp INTEGER, root TEXT, root_type TEXT, sect_id INTEGER, user_stamina INTEGER, "
            "is_sign INTEGER, level_up_cd TEXT, level_up_rate INTEGER)"
        )
        u.execute(
            "INSERT INTO user_xiuxian VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (user_id, level, exp, stone, hp, exp, "单灵根", "普通灵根", None, stamina, is_sign, None, 0),
        )
        u.execute(
            "CREATE TABLE back(user_id TEXT, goods_id INTEGER, goods_name TEXT, goods_type TEXT, "
            "goods_num INTEGER, state INTEGER)"
        )
        for item in back_items:
            u.execute("INSERT INTO back VALUES(?,?,?,?,?,?)", (user_id, *item))
        u.execute("CREATE TABLE user_cd(user_id TEXT PRIMARY KEY, type INTEGER, create_time TEXT)")
        apply_growth_game(u)
    with DatabaseUnitOfWork(player, immediate=True) as u:
        u.execute("CREATE TABLE statistics(user_id TEXT PRIMARY KEY)")
        u.execute(
            "CREATE TABLE xiuxian_tasks(user_id TEXT PRIMARY KEY, daily_period TEXT, daily_progress TEXT, "
            "daily_claimed TEXT, weekly_period TEXT, weekly_progress TEXT, weekly_claimed TEXT)"
        )
        # Periods follow the business timezone rather than the host timezone.
        business_now = NOW.astimezone(ZoneInfo("Asia/Shanghai"))
        day = get_daily_key(business_now)
        week = get_weekly_key(business_now)
        # daily_sign done & unclaimed (target 1)
        u.execute(
            "INSERT INTO xiuxian_tasks VALUES(?,?,?,?,?,?,?)",
            (user_id, day, json.dumps({"daily_sign": 1}), json.dumps([]), week, "{}", "[]"),
        )
        apply_growth_player(u)
    growth = GrowthGuideApplication(player, game, clock=clock)
    overview = _make_overview(game, player, clock)
    return game, player, growth, overview


def _snapshot_db(path: Path):
    with DatabaseUnitOfWork(path, read_only=True, require_exists=True) as u:
        tables = sorted(r["name"] for r in u.query_all("SELECT name FROM sqlite_master WHERE type='table'"))
        rows = {}
        for table in tables:
            rows[table] = [tuple(r.values()) for r in u.query_all(f'SELECT * FROM "{table}" ORDER BY rowid')]
    stat = path.stat()
    sidecars = {p.name: p.read_bytes() for p in path.parent.glob(path.name + "*")}
    return rows, stat.st_mtime_ns, stat.st_size, sidecars


def _assert_whitelist(advice):
    assert 3 <= len(advice) <= 5
    for idx, item in enumerate(advice, 1):
        assert item["priority"] == idx
        assert item["title"] and item["reason"]
        assert item["actionable"] is True
        cmd = item["command"]
        assert cmd
        assert cmd in VERIFIED_COMMANDS or any(cmd.startswith(base + " ") for base in VERIFIED_COMMANDS), cmd


def test_low_hp_prioritizes_real_recovery(tmp_path):
    # hp=500, exp=50000 -> max_hp=25000, hp <= exp/10 and <30%
    game, player, growth, overview = _seed_dbs(
        tmp_path, hp=500, exp=50000,
        back_items=[(1101, "生骨丹", "丹药", 3, 0)],
    )
    svc = GrowthCoachService(game, player, growth, overview, clock=FixedClock(NOW))
    result = svc.advise("u1")
    assert result["ok"] is True
    _assert_whitelist(result["advice"])
    first = result["advice"][0]
    assert first["category"] == "恢复"
    assert first["command"] == "使用 生骨丹"
    assert "500" in first["reason"]
    # No fake claim about having healed, text clean
    text = format_advice_text(result)
    assert "mqqapi://" not in text
    assert "建议指令：" in text
    assert len(text) <= 1200


def test_injured_with_only_low_rank_unusable_pill_suggests_closing(tmp_path):
    # 化瘀丹 rank 53 -> goods_rank=72 < 感气境中期 user_rank=74 -> game rejects with 使用境界不足.
    game, player, growth, overview = _seed_dbs(
        tmp_path, hp=500, exp=50000,
        back_items=[(1102, "化瘀丹", "丹药", 3, 0)],
    )
    svc = GrowthCoachService(game, player, growth, overview, clock=FixedClock(NOW))
    result = svc.advise("u1")
    _assert_whitelist(result["advice"])
    assert result["advice"][0]["command"] == "闭关"
    assert all(a["command"] != "使用 化瘀丹" for a in result["advice"])


def test_injured_without_pill_suggests_closing_or_exit(tmp_path):
    game, player, growth, overview = _seed_dbs(tmp_path, hp=400, exp=50000)
    with DatabaseUnitOfWork(game, immediate=True) as u:
        u.execute("INSERT INTO user_cd(user_id,type,create_time) VALUES('u1',1,'2027-01-02 03:00:00')")
    svc = GrowthCoachService(game, player, growth, overview, clock=FixedClock(NOW))
    result = svc.advise("u1")
    assert result["advice"][0]["command"] == "出关"
    assert result["advice"][0]["category"] == "恢复"


def test_breakthrough_ready_recommends_real_breakthrough_command(tmp_path):
    # 感气境中期 -> 感气境圆满 need power=3000 from data/xiuxian/境界.json (or fallback)
    game, player, growth, overview = _seed_dbs(tmp_path, hp=25000, exp=500000, level="感气境中期")
    svc = GrowthCoachService(game, player, growth, overview, clock=FixedClock(NOW))
    result = svc.advise("u1")
    _assert_whitelist(result["advice"])
    commands = [a["command"] for a in result["advice"]]
    assert any(c in ("直接突破", "渡厄突破") for c in commands)
    # Must not emit bare preview command '突破' when ready to execute
    assert "突破" not in commands


def test_breakthrough_shortfall_is_numeric_and_does_not_suggest_breakthrough(tmp_path):
    game, player, growth, overview = _seed_dbs(tmp_path, hp=25000, exp=2000, level="感气境中期")
    svc = GrowthCoachService(game, player, growth, overview, clock=FixedClock(NOW))
    result = svc.advise("u1")
    _assert_whitelist(result["advice"])
    training = next(item for item in result["advice"] if item["command"] == "修炼")
    assert "还差 1000 修为" in training["reason"]
    assert not any(item["command"] in ("直接突破", "渡厄突破", "开始渡劫") for item in result["advice"])


def test_tribulation_realm_recommends_tribulation(tmp_path):
    game, player, growth, overview = _seed_dbs(
        tmp_path, hp=10**12, exp=10**30, level="祭道境圆满",
    )
    svc = GrowthCoachService(game, player, growth, overview, clock=FixedClock(NOW))
    result = svc.advise("u1")
    _assert_whitelist(result["advice"])
    assert any(a["command"] == "开始渡劫" for a in result["advice"])


def test_normal_state_uninitialized_growth_and_daily_claim(tmp_path):
    game, player, growth, overview = _seed_dbs(tmp_path, hp=25000, exp=20000)
    svc = GrowthCoachService(game, player, growth, overview, clock=FixedClock(NOW))
    result = svc.advise("u1")
    _assert_whitelist(result["advice"])
    cmds = [a["command"] for a in result["advice"]]
    assert "修行目标 开启" in cmds
    assert "修行领取" in cmds or "修炼" in cmds
    # Verify uninitialized player was NOT initialized in growth_profiles
    with DatabaseUnitOfWork(player, read_only=True) as u:
        cnt = u.query_one("SELECT COUNT(*) AS n FROM growth_profiles WHERE user_id='u1'")["n"]
    assert cnt == 0


def test_unfinished_sign_and_claimable_daily_task_are_actionable(tmp_path):
    game, player, growth, overview = _seed_dbs(tmp_path, hp=25000, exp=20000, is_sign=0)
    # Exercise the explicit SQL fallback: the overview fixture intentionally marks
    # several unrelated sources unavailable and should not fabricate claimable data.
    svc = GrowthCoachService(game, player, growth, None, clock=FixedClock(NOW))
    result = svc.advise("u1")
    _assert_whitelist(result["advice"])
    commands = [item["command"] for item in result["advice"]]
    assert "修仙签到" in commands
    assert "修行领取" in commands


def test_advice_is_not_padded_with_generic_repeated_commands(tmp_path):
    game, player, growth, overview = _seed_dbs(tmp_path, hp=25000, exp=500000, level="感气境中期", is_sign=1)
    svc = GrowthCoachService(game, player, growth, overview, clock=FixedClock(NOW))
    result = svc.advise("u1")
    commands = [item["command"] for item in result["advice"]]
    assert len(commands) == len(set(commands))
    assert not any(command in {"今日修行", "我的状态", "我的修仙信息", "修行目标"} for command in commands)
    assert all(item["reason"] for item in result["advice"])


def test_equipment_upgrade_reports_actual_grade_and_panel_bonus_delta(monkeypatch):
    import nonebot_plugin_xiuxian_2.features.growth_coach.service as coach_module

    catalog = {
        7001: {"name": "旧符剑", "item_type": "法器", "rank": 54, "level": "下品符器", "atk_buff": 0.08, "def_buff": 0, "mp_buff": 0},
        7004: {"name": "新符剑", "item_type": "法器", "rank": 48, "level": "中品符器", "atk_buff": 0.12, "def_buff": 0, "mp_buff": 0},
    }
    monkeypatch.setattr(coach_module, "_item_catalog", lambda: catalog)
    monkeypatch.setattr(coach_module, "convert_rank", lambda _level: (0, ()))
    ctx = SimpleNamespace(
        profile={"level": "感气境中期", "root_type": "普通灵根"},
        back_rows=[
            {"goods_id": 7001, "goods_type": "装备", "goods_num": 1, "state": 1},
            {"goods_id": 7004, "goods_type": "装备", "goods_num": 1, "state": 0},
        ],
    )
    svc = GrowthCoachService("", "")
    item = svc._equipment_advice(ctx)
    assert item is not None
    assert item["command"] == "快速对比 旧符剑 新符剑"
    assert "中品符器" in item["reason"] and "下品符器" in item["reason"]
    assert "+4%" in item["reason"]


def test_initialized_growth_claimable_goal(tmp_path):
    game, player, growth, overview = _seed_dbs(tmp_path, hp=25000, exp=20000, is_sign=1)
    growth.initialize(SimpleNamespace(user_id="u1", namespace="test"), "init-op-1")
    with DatabaseUnitOfWork(player, immediate=True) as u:
        u.execute("INSERT INTO growth_progress(user_id,goal_key,amount) VALUES('u1','sign_once',1) ON CONFLICT(user_id,goal_key) DO UPDATE SET amount=1")
    svc = GrowthCoachService(game, player, growth, overview, clock=FixedClock(NOW))
    result = svc.advise("u1")
    _assert_whitelist(result["advice"])
    cmds = [a["command"] for a in result["advice"]]
    assert "领取成长奖励 初次签到" in cmds or "修行领取" in cmds


def test_completely_read_only_and_mtime_unchanged(tmp_path):
    game, player, growth, overview = _seed_dbs(
        tmp_path, hp=300, exp=50000, back_items=[(1101, "生骨丹", "丹药", 2, 0)]
    )
    svc = GrowthCoachService(game, player, growth, overview, clock=FixedClock(NOW))
    before_game = _snapshot_db(game)
    before_player = _snapshot_db(player)

    write_calls = []
    original_execute = DatabaseUnitOfWork.execute

    def guard_execute(self, sql, params=()):
        head = sql.lstrip().upper()
        if head.startswith(("INSERT", "UPDATE", "DELETE", "CREATE", "ALTER", "DROP", "REPLACE")):
            write_calls.append(sql)
        return original_execute(self, sql, params)

    with patch.object(DatabaseUnitOfWork, "execute", guard_execute):
        result = svc.advise("u1")
    assert result["ok"] is True
    assert write_calls == []
    assert _snapshot_db(game) == before_game
    assert _snapshot_db(player) == before_player


def test_missing_profile_returns_user_missing(tmp_path):
    game, player, growth, overview = _seed_dbs(tmp_path)
    svc = GrowthCoachService(game, player, growth, overview, clock=FixedClock(NOW))
    result = svc.advise("nobody")
    assert result["ok"] is False
    assert result["reason"] == "user_missing"
    assert result["subject"] == "profile"
    assert "我要修仙" in result["text"]


def test_degrades_gracefully_on_missing_tables_and_uninitialized_modules(tmp_path):
    game, player = tmp_path / "game.db", tmp_path / "player.db"
    with DatabaseUnitOfWork(game, immediate=True) as u:
        u.execute("CREATE TABLE user_xiuxian(user_id TEXT PRIMARY KEY, level TEXT, exp INTEGER, hp INTEGER, stone INTEGER)")
        u.execute("INSERT INTO user_xiuxian VALUES('u1','练气境初期',10000,5000,500)")
        # Deliberately no back, no user_cd, no growth tables; player.db exists but has no tables.
    with DatabaseUnitOfWork(player, immediate=True) as u:
        u.execute("CREATE TABLE dummy(id INTEGER)")

    # Pass growth_application=None so it tries lazy app against missing tables -> must catch and record gap.
    svc = GrowthCoachService(game, player, None, None, clock=FixedClock(NOW))
    result = svc.advise("u1")
    assert result["ok"] is True
    _assert_whitelist(result["advice"])
    assert result["data_gaps"], "expected non-empty data_gaps for missing tables"
    joined = "；".join(result["data_gaps"])
    assert "背包暂时翻不开" in joined or "看不全你此刻正在忙什么" in joined
    assert "user_cd" not in joined and "back" not in joined

    # Also test completely missing game_db file
    missing = GrowthCoachService(tmp_path / "no_game.db", player, clock=FixedClock(NOW)).advise("u1")
    assert missing["ok"] is False
    assert missing["data_gaps"]


def test_advise_for_user_integration_and_disabled_switch(tmp_path, monkeypatch):
    from nonebot_plugin_xiuxian_2.paths import get_paths, configure_paths as _cp

    old_paths = get_paths()
    try:
        _cp(tmp_path)
        # Copy needed static JSON links or point configure_paths to real data? Use symlink for static json dirs.
        real_data = Path(old_paths.data)
        for name in ("境界.json", "丹药", "装备"):
            src = real_data / name
            if src.exists():
                (tmp_path / name).symlink_to(src)
        game, player, growth, overview = _seed_dbs(tmp_path, hp=25000, exp=500000)
        # configure_paths points paths.game_db to tmp_path/xiuxian.db and player.db to tmp_path/player.db
        import shutil
        shutil.move(str(game), str(tmp_path / "xiuxian.db"))

        res = advise_for_user("u1")
        assert res["ok"] is True
        _assert_whitelist(res["advice"])
        from nonebot_plugin_xiuxian_2.core.messaging import TextReply
        assert res["text"] and "下面的建议只是给你参考" in res["text"]
        assert "mqqapi://" not in res["text"]
        assert isinstance(res["reply"], TextReply)
        assert res["reply"].buttons
        assert "去" in res["text"] or "看" in res["text"]
        assert "rank" not in res["text"].lower() and "重伤线" not in res["text"]

        # Test missing user message exact contract
        missing = advise_for_user("no-such-player")
        assert missing["ok"] is False
        assert missing["reason"] == "user_missing"
        assert missing["subject"] == "profile"
        assert "还没在仙途上留下你的名字" in missing["text"]
        assert missing["reply"].buttons and missing["reply"].buttons[0][1] == "我要修仙"

        # Test growth_coach_enabled=False in config.json
        (tmp_path / "config.json").write_text(json.dumps({"growth_coach_enabled": False}), encoding="utf-8")
        off = advise_for_user("u1")
        assert off["ok"] is False
        assert off["reason"] == "feature_disabled"
    finally:
        _cp(old_paths.data)
