import json
import os
from datetime import datetime
from contextlib import closing
from loguru import logger

from ...paths import get_paths

from ...infrastructure.config.game_catalog import JsonDate
from ...infrastructure.filesystem.json_store import load_json_file, save_json_file
from ...infrastructure.database import backend as db_backend

WORKDATA = get_paths().work
PLAYERSDATA = get_paths().players


def _has_offer_snapshot_table(conn):
    return conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='work_offer_snapshots'"
    ).fetchone() is not None

class reward(JsonDate):
    def __init__(self):
        super().__init__()
        self.Reward_ansa_jsonpath = WORKDATA / "暗杀.json"
        self.Reward_levelprice_jsonpath = WORKDATA / "等级奖励稿.json"
        self.Reward_yaocai_jsonpath = WORKDATA / "灵材.json"
        self.Reward_zuoyao_jsonpath = WORKDATA / "镇妖.json"

    def reward_ansa_data(self):
        """获取暗杀名单信息"""
        with open(self.Reward_ansa_jsonpath, 'r', encoding='utf-8') as e:
            file_data = e.read()
            data = json.loads(file_data)
            return data

    def reward_levelprice_data(self):
        """获取等级奖励信息"""
        with open(self.Reward_levelprice_jsonpath, 'r', encoding='utf-8') as e:
            file_data = e.read()
            data = json.loads(file_data)
            return data

    def reward_yaocai_data(self):
        """获取药材信息"""
        with open(self.Reward_yaocai_jsonpath, 'r', encoding='utf-8') as e:
            file_data = e.read()
            data = json.loads(file_data)
            return data

    def reward_zuoyao_data(self):
        """获取捉妖信息"""
        with open(self.Reward_zuoyao_jsonpath, 'r', encoding='utf-8') as e:
            file_data = e.read()
            data = json.loads(file_data)
            return data

def savef(user_id, data, sync_snapshot=True):
    """保存兼容 JSON 投影，并同步数据库悬赏快照。"""
    user_id = str(user_id)
    FILEPATH = PLAYERSDATA / user_id / "workinfo.json"
    # 保留 task_order，保证「悬赏编号」与接取一致（避免 sort_keys 打乱 dict 顺序）
    task_order = data.get("task_order")
    if not task_order:
        task_order = list((data.get("tasks") or {}).keys())
    save_data = {
        "tasks": data["tasks"],
        "task_order": list(task_order),
        "status": data.get("status", 1),  # 默认1-未接取
        "refresh_time": data.get("refresh_time", datetime.now().strftime('%Y-%m-%d %H:%M:%S.%f')),
        "user_level": data.get("user_level")
    }
    if sync_snapshot:
        database = get_paths().game_db
        if not database.is_file():
            raise RuntimeError("work_offer_snapshots schema is not migrated")
        with db_backend.connection(database, row_factory=None) as conn:
            if not _has_offer_snapshot_table(conn):
                raise RuntimeError("work_offer_snapshots schema is not migrated")
            conn.execute(
                "INSERT INTO work_offer_snapshots(user_id,snapshot,updated_at) VALUES(%s,%s,%s) "
                "ON CONFLICT(user_id) DO UPDATE SET snapshot=EXCLUDED.snapshot,updated_at=EXCLUDED.updated_at",
                (user_id, json.dumps(save_data, ensure_ascii=True, sort_keys=True), save_data["refresh_time"]),
            )
            conn.commit()
    if not os.path.exists(PLAYERSDATA / user_id):
        os.makedirs(PLAYERSDATA / user_id)
    save_json_file(FILEPATH, save_data)


def read_legacy_json_offer(user_id):
    """Read only the historical JSON file; SQL ownership stays in the feature repository."""
    FILEPATH = PLAYERSDATA / str(user_id) / "workinfo.json"
    if not os.path.exists(FILEPATH):
        return None
    data = load_json_file(FILEPATH, {}, dict)
    return data or None

def readf(user_id):
    """Read the database snapshot, falling back to the legacy JSON without importing it."""
    user_id = str(user_id)
    FILEPATH = PLAYERSDATA / user_id / "workinfo.json"
    database = get_paths().game_db
    if database.is_file():
        with db_backend.connection(database, row_factory=None) as conn:
            if _has_offer_snapshot_table(conn):
                row = conn.execute(
                    "SELECT snapshot FROM work_offer_snapshots WHERE user_id=%s", (user_id,)
                ).fetchone()
                if row is not None:
                    return json.loads(str(row[0]))
    return read_legacy_json_offer(user_id)

def delete_work_file(user_id, delete_snapshot=True):
    """删除数据库悬赏快照及兼容 JSON。"""
    user_id = str(user_id)
    FILEPATH = PLAYERSDATA / user_id / "workinfo.json"
    database = get_paths().game_db
    if delete_snapshot and database.is_file():
        with db_backend.connection(database, row_factory=None) as conn:
            if _has_offer_snapshot_table(conn):
                conn.execute("DELETE FROM work_offer_snapshots WHERE user_id=%s", (user_id,))
                conn.commit()
    if os.path.exists(FILEPATH):
        try:
            os.remove(FILEPATH)
            return True
        except Exception as e:
            logger.error(f"删除悬赏令文件失败: {e}")
            return False
    return False

def has_unaccepted_work(user_id, check_expired=True, expire_minutes=30, mark_expired=None):
    """
    检查用户是否有未接取的悬赏令
    :param user_id: 用户ID
    :param check_expired: 是否检查过期状态
    :param expire_minutes: 过期时间(分钟)
    :return: (has_work, work_data) 是否有未接取悬赏令和悬赏数据
    """
    work_data = readf(user_id)
    if not work_data:
        return False, None
    
    # 检查状态是否为未接取(1)
    if work_data.get("status") != 1:
        return False, work_data
    
    # 如果需要检查过期状态
    if check_expired:
        try:
            refresh_time = datetime.strptime(work_data["refresh_time"], "%Y-%m-%d %H:%M:%S.%f")
        except ValueError:
            try:
                refresh_time = datetime.strptime(work_data["refresh_time"], "%Y-%m-%d %H:%M:%S")
            except Exception as e:
                logger.error(f"解析悬赏令时间失败: {e}, 时间: {work_data['refresh_time']}")
                return False, work_data
        
        time_diff = datetime.now() - refresh_time
        if time_diff.total_seconds() > expire_minutes * 60:
            result = (
                mark_expired(user_id, work_data)
                if mark_expired is not None
                else None
            )
            if result is not None and isinstance(result.offer, dict):
                work_data = result.offer
            else:
                work_data = {**work_data, "status": 0}
            savef(user_id, work_data, sync_snapshot=False)

    return int(work_data.get("status", 0) or 0) == 1, work_data
