"""Real-panel tests for equipment_compare.service against isolated SQLite files."""

from __future__ import annotations

import hashlib
import sqlite3
from pathlib import Path
from types import SimpleNamespace

import pytest
import tests  # Ensures isolated static data directory before plugin imports.

from nonebot_plugin_xiuxian_2.features.equipment_compare import service as svc
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork
from nonebot_plugin_xiuxian_2.infrastructure.database.game_storage import items
from nonebot_plugin_xiuxian_2.paths import configure_paths, reset_paths_for_test


def _fingerprint(path: Path):
    if not path.exists():
        return None
    st = path.stat()
    return (st.st_mtime_ns, st.st_size, hashlib.sha256(path.read_bytes()).hexdigest())


@pytest.fixture
def isolated_env(tmp_path, monkeypatch):
    data_dir = tmp_path / "xiuxian"
    data_dir.mkdir(parents=True, exist_ok=True)
    configure_paths(data_dir)
    game_db, player_db, impart_db = data_dir / "xiuxian.db", data_dir / "player.db", data_dir / "impart.db"
    with sqlite3.connect(game_db) as conn:
        conn.execute(
            "CREATE TABLE user_xiuxian (user_id TEXT PRIMARY KEY, user_name TEXT, level TEXT, "
            "exp INTEGER, stone INTEGER, hp INTEGER, mp INTEGER, atk INTEGER, "
            "hppractice INTEGER DEFAULT 0, mppractice INTEGER DEFAULT 0, atkpractice INTEGER DEFAULT 0)"
        )
        conn.execute(
            "CREATE TABLE buffinfo (user_id TEXT PRIMARY KEY, main_buff INTEGER DEFAULT 0, "
            "sub_buff INTEGER DEFAULT 0, sec_buff INTEGER DEFAULT 0, effect1_buff INTEGER DEFAULT 0, "
            "effect2_buff INTEGER DEFAULT 0, faqi_buff INTEGER DEFAULT 0, armor_buff INTEGER DEFAULT 0)"
        )
        conn.execute(
            "INSERT INTO user_xiuxian(user_id,user_name,level,exp,stone,hp,mp,atk) "
            "VALUES('u_test','测试剑修','感气境初期',500000,100000,5000,3000,200)"
        )
        # 7001 精铁符剑, 7002 / 7003 法器
        conn.execute("INSERT INTO buffinfo(user_id,faqi_buff) VALUES('u_test',7001)")
        conn.commit()
    with sqlite3.connect(player_db) as conn:
        conn.execute("CREATE TABLE player_accessory (user_id TEXT PRIMARY KEY, equipped TEXT, bag TEXT)")
        conn.execute("INSERT INTO player_accessory(user_id,equipped,bag) VALUES('u_test','{}','[]')")
        conn.commit()

    # Patch UserBuffDate default reader and get_base_attributes lookups to use isolated game_db.
    def fake_buff_reader(uid):
        with sqlite3.connect(game_db) as c:
            row = c.execute("SELECT faqi_buff FROM buffinfo WHERE user_id=?", (str(uid),)).fetchone()
            return {"faqi_buff": row[0] if row else 0}

    monkeypatch.setattr(svc, "_user_buff_info", fake_buff_reader)
    monkeypatch.setattr(svc, "get_base_attributes", None, raising=False)

    # Inject panel calculator that reads isolated user_xiuxian via patched get_final_attributes base_provider
    from nonebot_plugin_xiuxian_2.infrastructure.database import game_storage as gs
    orig_base = gs.get_base_attributes

    def isolated_base(uid):
        with sqlite3.connect(game_db) as c:
            c.row_factory = sqlite3.Row
            r = c.execute("SELECT * FROM user_xiuxian WHERE user_id=?", (str(uid),)).fetchone()
            if not r:
                return None
            d = dict(r)
            return {
                "user_id": d["user_id"], "nickname": d["user_name"], "level": d["level"],
                "exp": int(d["exp"]), "stone": int(d["stone"]),
                "base_hp": int(d["hp"]), "base_mp": int(d["mp"]), "base_atk": int(d["atk"]),
                "atkpractice": int(d["hppractice"]) * 0, "hppractice": 0, "mppractice": 0,
            }

    monkeypatch.setattr(gs, "get_base_attributes", isolated_base)
    # service imports get_base_attributes locally inside _compute_panel from game_storage, so patch works
    # Also ensure accessory lookup in service reads isolated player_db
    monkeypatch.setenv("XIUXIAN_DATA_DIR", str(data_dir))
    yield SimpleNamespace(data_dir=data_dir, game_db=game_db, player_db=player_db, impart_db=impart_db)
    reset_paths_for_test()


def test_single_item_comparison_computes_real_delta_and_never_writes(isolated_env):
    before = {p: _fingerprint(p) for p in (isolated_env.game_db, isolated_env.player_db, isolated_env.impart_db)}
    item1 = items.get_data_by_item_id("7001")
    item2 = items.get_data_by_item_id("7002")
    assert item1 and item2 and item1["item_type"] == "法器" and item2["item_type"] == "法器"

    result = svc.compare_for_user("u_test", "7002")
    assert result["ok"] is True, result
    assert result["mode"] == "equip_compare"
    assert result["candidate_item"] == item2["name"]
    assert any(r["delta"] != 0 for r in result["rows"] if r["key"] == "attack")
    assert "mqqapi://" not in result["text"]
    from nonebot_plugin_xiuxian_2.core.number_format import number_to
    assert svc._fmt_num(12345) == number_to(12345)
    assert svc._fmt_num(12345) == number_to(12345)
    from nonebot_plugin_xiuxian_2.core.messaging import TextReply
    assert isinstance(result["reply"], TextReply)
    assert result["candidate_item"] in result["text"]
    assert "「" in result["text"] and "法器" in result["text"]
    for forbidden in ("A：", "B：", "候选", "slot", "item_a", "item_b", "rank"):
        assert forbidden not in result["text"], forbidden
    assert any(cmd.startswith("使用 ") for _, cmd in result["reply"].buttons)

    # Two-item mode
    two = svc.compare_for_user("u_test", "7002 7003")
    assert two["ok"] is True, two
    assert two["mode"] == "two_items"
    assert "mqqapi://" not in two["text"]
    assert "NaN" not in two["text"]
    assert "A：" not in two["text"] and "B：" not in two["text"]
    assert item2["name"] in two["text"]
    assert two["reply"].links and all(c.startswith("装备对比 ") for _, c in two["reply"].links)

    # Rejections preserve specific reason and subject
    bad = svc.compare_for_user("u_test", "绝对不存在的法宝名XYZ")
    assert bad["ok"] is False and bad["reason"] == "compare_item_missing" and bad["subject"]
    wrong_type = svc.compare_for_user("u_test", "7001 6001")
    assert wrong_type["ok"] is False and wrong_type["reason"] == "compare_item_slot_mismatch"

    after = {p: _fingerprint(p) for p in (isolated_env.game_db, isolated_env.player_db, isolated_env.impart_db)}
    assert after == before, "preview must not modify any database file"
