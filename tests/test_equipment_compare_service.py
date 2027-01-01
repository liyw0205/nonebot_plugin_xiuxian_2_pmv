from __future__ import annotations

import hashlib
import os
import sqlite3
from pathlib import Path

import pytest

from nonebot_plugin_xiuxian_2.features.equipment_compare import service as compare_module
from nonebot_plugin_xiuxian_2.features.equipment_compare.service import (
    EquipmentCompareService,
    compare_for_user,
    format_compare_text,
    parse_compare_args,
)
from tests.bootstrap import copy_static_data


USER_ID = "equip_cmp_u1"
# 真实静态法器：精铁符剑偏攻击(atk_buff=0.08)，桃木符剑偏会心(crit_buff=0.08)
FAQI_ATK_NAME = "精铁符剑"
FAQI_ATK_ID = 7001
FAQI_CRIT_NAME = "桃木符剑"
FAQI_CRIT_ID = 7002
# 真实防具与主功法、丹药
ARMOR_NAME = "修士道袍"
ARMOR_ID = 6001
MAIN_BUFF_ID = 9001
ELIXIR_NAME = "生骨丹"


def _repo_root() -> Path:
    return Path(__file__).resolve().parents[1]


def _reset_singletons(monkeypatch, data_dir: Path) -> None:
    from nonebot_plugin_xiuxian_2 import paths as paths_module
    from nonebot_plugin_xiuxian_2.infrastructure.database import game_storage
    from nonebot_plugin_xiuxian_2.infrastructure.database import player_data_manager as pdm_module
    from nonebot_plugin_xiuxian_2.features.natal_treasure import natal_data
    from nonebot_plugin_xiuxian_2.features.tianti import tianti_data
    from nonebot_plugin_xiuxian_2.features.pet import storage as pet_storage

    monkeypatch.setenv("XIUXIAN_DATA_DIR", str(data_dir))
    paths_module.configure_paths(str(data_dir))

    # 指向临时隔离目录，绝不触碰仓库或共享 data/xiuxian 下的真实库
    monkeypatch.setattr(game_storage, "DATABASE", data_dir)
    monkeypatch.setattr(pdm_module, "DATABASE", data_dir)

    # 不关闭原进程单例连接（避免 monkeypatch 还原后其它测试拿到已关闭连接）；
    # 替换为独立字典，fixture 结束时仅关闭本测试新建的单例并由 monkeypatch 还原。
    monkeypatch.setattr(game_storage, "_sql_message_instance", None)
    monkeypatch.setattr(game_storage.XiuxianDateManage, "_instance", {})
    monkeypatch.setattr(game_storage.XiuxianDateManage, "_has_init", {})

    monkeypatch.setattr(game_storage.XIUXIAN_IMPART_BUFF, "_instance", {})
    monkeypatch.setattr(game_storage.XIUXIAN_IMPART_BUFF, "_has_init", {})

    monkeypatch.setattr(game_storage.PlayerDataManager, "_instance", {})
    monkeypatch.setattr(game_storage.PlayerDataManager, "_has_init", {})
    monkeypatch.setattr(game_storage, "_player_data_manager_instance", None)

    monkeypatch.setattr(natal_data, "_player_data_manager_instance", None)
    monkeypatch.setattr(tianti_data, "_player_data_manager_instance", None)
    monkeypatch.setattr(pet_storage, "_player_data_manager_instance", None, raising=False)
    monkeypatch.setattr(pet_storage, "player_data_manager", game_storage.player_data_manager)
    monkeypatch.setattr(pet_storage, "_PET_STORAGE_READY", False)
    monkeypatch.setattr(pet_storage, "_PET_STORAGE_MIGRATION_ATTEMPTED", False, raising=False)

    monkeypatch.setattr(compare_module, "_DEFAULT_SERVICE", None)


def _insert_test_player(conn: sqlite3.Connection, faqi_id: int) -> None:
    conn.execute(
        "INSERT OR REPLACE INTO user_xiuxian "
        "(user_id, user_name, level, exp, stone, hp, mp, atk, root, root_type, "
        "hppractice, mppractice, atkpractice) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        (USER_ID, "试剑道人", "练气中期", 200000, 50000, 120000, 150000, 8000,
         "金灵根", "金", 20, 20, 20),
    )
    columns = {row[1] for row in conn.execute("PRAGMA table_info(buffinfo)").fetchall()}
    if "user_id" not in columns:
        conn.execute(
            "CREATE TABLE IF NOT EXISTS buffinfo ("
            "user_id TEXT PRIMARY KEY, main_buff INTEGER DEFAULT 0, "
            "faqi_buff INTEGER DEFAULT 0, armor_buff INTEGER DEFAULT 0)"
        )
    conn.execute("DELETE FROM buffinfo WHERE user_id=?", (USER_ID,))
    conn.execute(
        "INSERT INTO buffinfo (user_id, main_buff, faqi_buff, armor_buff) VALUES (?, ?, ?, ?)",
        (USER_ID, MAIN_BUFF_ID, faqi_id, ARMOR_ID),
    )
    for goods_id in (FAQI_ATK_ID, FAQI_CRIT_ID, ARMOR_ID):
        conn.execute(
            "INSERT INTO back (user_id, goods_id, goods_num, state) VALUES (?, ?, ?, ?)",
            (USER_ID, goods_id, 1, 1 if goods_id == faqi_id else 0),
        )


def _snapshot_databases(data_dir: Path) -> dict[str, tuple[int, str]]:
    result: dict[str, tuple[int, str]] = {}
    for db_file in sorted(data_dir.glob("*.db")):
        stat = db_file.stat()
        digest = hashlib.sha256(db_file.read_bytes()).hexdigest()
        result[db_file.name] = (stat.st_mtime_ns, digest)
    return result


def _db_rows(data_dir: Path, db_name: str, table: str) -> list[tuple]:
    path = data_dir / db_name
    if not path.exists():
        return []
    conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
    try:
        exists = conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)
        ).fetchone()
        if not exists:
            return []
        return conn.execute(f'SELECT * FROM "{table}"').fetchall()
    finally:
        conn.close()


@pytest.fixture()
def isolated_game(tmp_path, monkeypatch):
    data_dir = tmp_path / "xiuxian"
    copy_static_data(_repo_root() / "data" / "xiuxian", data_dir)
    _reset_singletons(monkeypatch, data_dir)

    from nonebot_plugin_xiuxian_2.infrastructure.database import game_storage

    # 触发一次连接与默认库表初始化，确保后续玩家行插入在干净隔离库中
    _ = game_storage.sql_message.conn
    conn = game_storage.sql_message.conn
    _insert_test_player(conn, FAQI_ATK_ID)
    conn.commit()

    # 确保 player_accessory 具备真实业务列（真实玩过饰品的玩家表含 equipped/bag 列）
    pa_path = data_dir / "player.db"
    if pa_path.exists():
        raw_conn = sqlite3.connect(pa_path)
        try:
            pa_cols = {row[1] for row in raw_conn.execute("PRAGMA table_info(player_accessory)").fetchall()}
            for col_name in ("equipped", "bag"):
                if col_name not in pa_cols:
                    raw_conn.execute(f'ALTER TABLE player_accessory ADD COLUMN "{col_name}" TEXT')
            raw_conn.commit()
        finally:
            raw_conn.close()

    # 预热一次真实属性计算，让所有只读接口需要的表/默认行在快照前建好；
    # 预热若改写了测试装备槽，再恢复成测试夹具初始状态。
    from nonebot_plugin_xiuxian_2.features.combat_settlement.engine import get_players_attributes

    _ = get_players_attributes(
        USER_ID,
        buff_info_provider=lambda _uid: dict(game_storage.sql_message.get_user_buff_info(USER_ID)),
    )
    conn = game_storage.sql_message.conn
    conn.execute("DELETE FROM back WHERE user_id=?", (USER_ID,))
    conn.execute("DELETE FROM buffinfo WHERE user_id=?", (USER_ID,))
    _insert_test_player(conn, FAQI_ATK_ID)
    conn.commit()

    snapshot = _snapshot_databases(data_dir)
    yield {
        "data_dir": data_dir,
        "conn": conn,
        "snapshot": snapshot,
        "before_buff_row": _db_rows(data_dir, "xiuxian.db", "buffinfo"),
        "before_back_rows": _db_rows(data_dir, "xiuxian.db", "back"),
    }
    # 测试结束后释放本测试创建的临时库连接（monkeypatch 随后还原原单例字典）
    from nonebot_plugin_xiuxian_2.infrastructure.database import player_data_manager as _pdm

    managers = [
        game_storage.XiuxianDateManage._instance.get(game_storage.xiuxian_num),
        game_storage.XIUXIAN_IMPART_BUFF._instance.get(game_storage.impart_num),
        game_storage.PlayerDataManager._instance.get(_pdm.player_num),
    ]
    for mgr in managers:
        if mgr is not None and getattr(mgr, "conn", None) is not None:
            try:
                mgr.close()
            except Exception:
                pass


def _assert_zero_writes(env) -> None:
    after = _snapshot_databases(env["data_dir"])
    assert after == env["snapshot"], (
        f"预览前后数据库文件内容或 mtime 发生变化: "
        f"{ {k: (env['snapshot'].get(k), after.get(k)) for k in set(env['snapshot']) | set(after) if env['snapshot'].get(k) != after.get(k)} }"
    )
    assert _db_rows(env["data_dir"], "xiuxian.db", "buffinfo") == env["before_buff_row"]
    assert _db_rows(env["data_dir"], "xiuxian.db", "back") == env["before_back_rows"]


def _row_by_label(result: dict, label: str) -> dict:
    matches = [r for r in result["rows"] if r["label"] == label]
    assert matches, f"缺少属性行 {label}: {result['rows']}"
    return matches[0]


def test_real_faqi_samples_exist_and_differ():
    from nonebot_plugin_xiuxian_2.infrastructure.database.game_storage import items

    _, atk_item = items.get_data_by_item_name(FAQI_ATK_NAME)
    _, crit_item = items.get_data_by_item_name(FAQI_CRIT_NAME)
    assert atk_item and atk_item["item_type"] == "法器"
    assert crit_item and crit_item["item_type"] == "法器"
    assert float(atk_item.get("atk_buff", 0)) > float(crit_item.get("atk_buff", 0))
    assert float(crit_item.get("crit_buff", 0)) > float(atk_item.get("crit_buff", 0))


def test_single_item_compare_against_current_equipment(isolated_game):
    env = isolated_game
    result = EquipmentCompareService().compare_items(USER_ID, FAQI_CRIT_NAME)

    assert result["ok"] is True, result
    assert result["mode"] == "equip_compare"
    assert result["slot"] == "法器"
    assert result["preview_only"] is True
    assert FAQI_ATK_NAME in str(result.get("current_item", ""))
    assert FAQI_CRIT_NAME in str(result.get("candidate_item", "") or result.get("item_b", {}).get("name", ""))

    # 桃木符剑 crit_buff 高于精铁符剑，会心率必须提升；atk_buff 更低，攻击必须下降
    crit_row = _row_by_label(result, "会心率")
    assert crit_row["candidate"] > crit_row["current"]
    assert crit_row["delta"] > 0
    atk_row = _row_by_label(result, "攻击")
    assert atk_row["candidate"] < atk_row["current"]
    assert atk_row["delta"] < 0
    for row in result["rows"]:
        assert "label" in row and "delta" in row
        if "candidate" in row and "current" in row:
            assert row["delta"] == pytest.approx(row["candidate"] - row["current"])

    text = result.get("text") or format_compare_text(result)
    assert "mqqapi://" not in text
    assert len(text) <= 1500
    _assert_zero_writes(env)


def test_two_items_same_type_compare_and_current_deltas(isolated_game):
    result = EquipmentCompareService().compare_items(USER_ID, FAQI_ATK_NAME, FAQI_CRIT_NAME)
    assert result["ok"] is True, result
    assert result["mode"] == "two_items"
    assert result["slot"] == "法器"
    assert result["preview_only"] is True
    assert result["item_a"]["name"] == FAQI_ATK_NAME
    assert result["item_b"]["name"] == FAQI_CRIT_NAME

    crit_row = _row_by_label(result, "会心率")
    # 不同实现可能把 delta 定义为 B-A 或 A-B，这里同时检查 B/A 代入面板方向
    if "item_b" in crit_row and "item_a" in crit_row:
        assert crit_row["item_b"] > crit_row["item_a"]
        assert "b_vs_current" in crit_row or "current" in crit_row
    atk_row = _row_by_label(result, "攻击")
    if "item_a" in atk_row and "item_b" in atk_row:
        assert atk_row["item_a"] > atk_row["item_b"]

    text = result.get("text") or format_compare_text(result)
    assert "mqqapi://" not in text
    assert FAQI_ATK_NAME in text and FAQI_CRIT_NAME in text


def test_cross_type_and_unsupported_items_keep_reason_and_subject(isolated_game):
    env = isolated_game
    svc = EquipmentCompareService()
    cross = svc.compare_items(USER_ID, FAQI_ATK_NAME, ARMOR_NAME)
    assert cross["ok"] is False
    assert cross["reason"]
    assert cross["subject"]
    assert "mqqapi://" not in cross["text"]
    assert "mqqapi://" not in cross["message"]

    unsupported = svc.compare_items(USER_ID, ELIXIR_NAME)
    assert unsupported["ok"] is False
    assert unsupported["reason"] == "compare_item_type_unsupported"
    assert unsupported["subject"] == "丹药"
    _assert_zero_writes(env)


def test_missing_item_and_missing_user(isolated_game):
    svc = EquipmentCompareService()
    missing = svc.compare_items(USER_ID, "不存在的神器XYZ999")
    assert missing["ok"] is False
    assert missing["reason"] == "compare_item_missing"
    assert missing["subject"] == "不存在的神器XYZ999"

    no_user = svc.compare_items("user_who_does_not_exist_404", FAQI_ATK_NAME)
    assert no_user["ok"] is False
    assert no_user["reason"] == "user_missing"
    _assert_zero_writes(isolated_game)


def test_empty_slot_compares_with_candidate_and_mentions_unequipped(isolated_game):
    env = isolated_game
    conn = env["conn"]
    conn.execute("UPDATE buffinfo SET armor_buff=0 WHERE user_id=?", (USER_ID,))
    conn.commit()
    # 更新基线快照（夹具主动改槽，非预览写入）
    env["before_buff_row"] = _db_rows(env["data_dir"], "xiuxian.db", "buffinfo")
    env["snapshot"] = _snapshot_databases(env["data_dir"])

    result = EquipmentCompareService().compare_items(USER_ID, ARMOR_NAME)
    assert result["ok"] is True, result
    assert result["slot"] == "防具"
    text = result.get("text") or format_compare_text(result)
    combined = text + str(result.get("verdict", "")) + str(result.get("current_item", ""))
    assert "未装备" in combined or "空" in combined
    # 穿戴减伤 0.08 的防具后，减伤相对空槽应提升
    dr_row = _row_by_label(result, "伤害减免") if any(r["label"] == "伤害减免" for r in result["rows"]) else _row_by_label(result, "减伤")
    assert dr_row["delta"] > 0
    _assert_zero_writes(env)


def test_compare_for_user_modes_usage_and_parse():
    assert parse_compare_args("精铁符剑") == ("精铁符剑", None)
    a, b = parse_compare_args("精铁符剑 桃木符剑")
    assert (a, b) == ("精铁符剑", "桃木符剑")
    a2, b2 = parse_compare_args("精铁符剑 对比 桃木符剑")
    assert (a2, b2) == ("精铁符剑", "桃木符剑")


def test_compare_for_user_end_to_end_zero_write(isolated_game):
    usage = compare_for_user(USER_ID, "")
    assert usage["ok"] is True
    assert isinstance(usage.get("text"), str) and usage["text"].strip()
    assert "mqqapi://" not in usage["text"]
    assert "装备对比" in usage["text"]
    assert FAQI_ATK_NAME in usage["text"]  # 列出当前穿戴物品名

    one = compare_for_user(USER_ID, FAQI_CRIT_NAME)
    assert one["ok"] is True and one["text"]
    assert "mqqapi://" not in one["text"]

    two = compare_for_user(USER_ID, f"{FAQI_ATK_NAME} {FAQI_CRIT_NAME}")
    assert two["ok"] is True and two["text"]
    assert "mqqapi://" not in two["text"]

    _assert_zero_writes(isolated_game)
