from __future__ import annotations

import json
import sqlite3
from pathlib import Path

import pytest

from nonebot_plugin_xiuxian_2.features.combat_settlement.application import CombatSettlementApplication
from nonebot_plugin_xiuxian_2.features.combat_settlement.repository import CombatSettlementSqlRepository
from nonebot_plugin_xiuxian_2.features.combat_settlement.migrations import apply_combat_settlement_operations
from nonebot_plugin_xiuxian_2.features.map.migrations import apply_map_player_state_schema, apply_map_combat_player, apply_map_combat_player
from nonebot_plugin_xiuxian_2.features.world_events.attack_application import DemonAttackApplication
from nonebot_plugin_xiuxian_2.features.world_events.migrations import apply_world_events_player
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork
from nonebot_plugin_xiuxian_2.plugin import apply_platform_schema


def _map_dbs(root: Path):
    game, player = root / "game.db", root / "player.db"
    with DatabaseUnitOfWork(game) as uow:
        apply_platform_schema(uow)
        apply_combat_settlement_operations(uow)
    with DatabaseUnitOfWork(player) as uow:
        apply_platform_schema(uow)
        apply_map_player_state_schema(uow)
        apply_map_combat_player(uow)
    with DatabaseUnitOfWork(game, immediate=True) as uow:
        uow.execute("CREATE TABLE IF NOT EXISTS user_xiuxian (user_id TEXT PRIMARY KEY, stone INTEGER, hp INTEGER, mp INTEGER)")
        uow.execute("CREATE TABLE IF NOT EXISTS back (user_id TEXT, goods_id INTEGER, goods_name TEXT, goods_type TEXT, goods_num INTEGER, create_time TEXT, update_time TEXT, bind_num INTEGER, UNIQUE(user_id, goods_id))")
        uow.execute("INSERT INTO user_xiuxian (user_id, stone, hp, mp) VALUES (?,?,?,?)", ("u1", 10, 9000, 4000))
    daily = {"date": "2027-01-01", "combat_count": "0", "resource_total_count": "0"}
    with DatabaseUnitOfWork(player, immediate=True) as uow:
        uow.execute("INSERT INTO map_daily_limit (user_id, date, combat_count, resource_total_count) VALUES (?,?,?,?)", ("u1", "2027-01-01", 0, 0))
        uow.execute("INSERT INTO map_combat_settlement (user_id, snapshot) VALUES (?,?)", ("u1", "snap1"))
    return game, player, daily


def test_map_vitals_written_atomically_on_success_and_rolled_back_on_reject(tmp_path):
    game, player, daily = _map_dbs(tmp_path)
    app = CombatSettlementApplication(game, player, repository=CombatSettlementSqlRepository(game, player))
    vitals = {"u1": {"hp": 4000, "mp": 1000, "expected_hp": 9000, "expected_mp": 4000}}

    item = {"id": 123456, "name": "测试丹", "type": "丹药", "amount": 1}
    rejected = app.settle(operation_id="m-full", user_id="u1", expected_daily=daily, snapshot="snap1", daily_limit=5, stone=50, items=(item,), max_goods_num=0, final_vitals=vitals)
    assert not rejected.ok
    with sqlite3.connect(game) as conn:
        assert conn.execute("SELECT hp,mp,stone FROM user_xiuxian WHERE user_id='u1'").fetchone() == (9000, 4000, 10)

    ok = app.settle(operation_id="m-ok", user_id="u1", expected_daily=daily, snapshot="snap1", daily_limit=5, stone=50, items=(), max_goods_num=99, final_vitals=vitals)
    assert ok.ok
    with sqlite3.connect(game) as conn:
        assert conn.execute("SELECT hp,mp,stone FROM user_xiuxian WHERE user_id='u1'").fetchone() == (4000, 1000, 60)

    # duplicate 不重复扣血或写不同血蓝
    replay = app.settle(operation_id="m-ok", user_id="u1", expected_daily=daily, snapshot="snap1", daily_limit=5, stone=50, items=(), max_goods_num=99, final_vitals=vitals)
    assert replay.ok and replay.replayed

    # 并发 HP 已变化 -> 拒绝且不写血蓝
    with DatabaseUnitOfWork(player, immediate=True) as uow:
        uow.execute("UPDATE map_combat_settlement SET snapshot=? WHERE user_id=?", ("snap2", "u1"))
        uow.execute("UPDATE map_daily_limit SET combat_count=0,resource_total_count=0 WHERE user_id=?", ("u1",))
    vitals2 = {"u1": {"hp": 2000, "mp": 100, "expected_hp": 9999, "expected_mp": 4000}}
    stale = app.settle(operation_id="m-stale", user_id="u1", expected_daily=daily, snapshot="snap2", daily_limit=5, stone=50, items=(), max_goods_num=99, final_vitals=vitals2)
    assert not stale.ok and stale.data.get("reason") == "hp_changed"
    with sqlite3.connect(game) as conn:
        assert conn.execute("SELECT hp,mp FROM user_xiuxian WHERE user_id='u1'").fetchone() == (4000, 1000)


def test_demon_attack_vitals_only_applied_when_counted(tmp_path):
    player, game = tmp_path / "player.db", tmp_path / "game.db"
    boss = {"wave": 1, "boss_hp": 1000, "boss_max_hp": 1000, "battle_hp": 100, "battle_max_hp": 100, "reward_multiplier": 1.0}
    with DatabaseUnitOfWork(player, immediate=True) as uow:
        apply_world_events_player(uow)
        uow.execute(
            "INSERT INTO world_event_state(user_id,status,event_id,bosses,participants,claimed) VALUES(?,?,?,?,?,?)",
            ("global", "active", "event-1", json.dumps({"练气境": boss}), "{}", "{}"),
        )
    with sqlite3.connect(game) as conn:
        conn.execute("CREATE TABLE user_xiuxian (user_id TEXT PRIMARY KEY, hp INTEGER, mp INTEGER)")
        conn.execute("INSERT INTO user_xiuxian VALUES ('u1', 9000, 4000)")
        conn.commit()

    app = DemonAttackApplication(player, game_database=game)
    common = dict(event_key="global", user_id="u1", user_name="道友", realm="练气境", total_damage=1,
                  expected_event={"status": "active", "event_id": "event-1"}, expected_boss=boss,
                  expected_participants={}, attack_limit=1, real_hp_multiplier=1.0, max_damage_ratio=0.2, max_pursuit_ratio=0.1)
    v = {"u1": {"hp": 5000, "mp": 3000, "expected_hp": 9000, "expected_mp": 4000}}
    r1 = app.settle(operation_id="d1", final_vitals=v, **common)
    assert r1.status == "applied"
    with sqlite3.connect(game) as conn:
        assert conn.execute("SELECT hp,mp FROM user_xiuxian WHERE user_id='u1'").fetchone() == (5000, 3000)

    # 次数用尽：战斗未计入贡献，血蓝保持 5000/3000 不变
    with DatabaseUnitOfWork(player) as uow:
        row_state = uow.query_one("SELECT bosses,participants FROM world_event_state WHERE user_id=?", ("global",))
    cur_boss = json.loads(row_state["bosses"])["练气境"]
    cur_parts = json.loads(row_state["participants"])
    common2 = dict(common, expected_boss=cur_boss, expected_participants=cur_parts)
    r2 = app.settle(operation_id="d2", final_vitals={"u1": {"hp": 1, "mp": 1, "expected_hp": 5000, "expected_mp": 3000}}, **common2)
    assert r2.status == "already_settled"
    with sqlite3.connect(game) as conn:
        assert conn.execute("SELECT hp,mp FROM user_xiuxian WHERE user_id='u1'").fetchone() == (5000, 3000)
