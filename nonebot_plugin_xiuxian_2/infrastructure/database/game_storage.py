try:
    import ujson as json
except ImportError:
    import json
import os
import zipfile
import random
import shutil
import string
import time
import queue
import copy
from contextlib import contextmanager
from datetime import datetime, timedelta
from pathlib import Path
import threading
from ...compatibility.framework import logger
from ...paths import get_paths

from . import backend as db_backend
from ..cache.shared_read_cache import process_read_cache, shared_snapshot_key
from ..config.game_catalog import jsondata
from ..config.main import XiuConfig, convert_rank
# from .. import DRIVER
from ..config.item_catalog import Items
from ...bootstrap.legacy import register_legacy_shutdown
from ...features.impart.config import config_impart
from .player_data_manager import PlayerDataManager
from .game_repositories import EconomyRepository, UserRepository
from .game_schema import ensure_user_xiuxian_table
from ...features.base.cultivation_rules import OtherSet, XiuxianJsonDate
from ...features.back.item_info_messages import (
    get_armor_info_msg,
    get_effect_info_msg,
    get_main_info_msg,
    get_sec_msg,
    get_sub_info_msg,
    get_weapon_info_msg,
    readf,
)
from .id_migration import (
    _ID_DB_PATHS,
    _ID_TARGET_COLS_BY_DB,
    _TEXT_TYPES,
    _collect_all_candidate_ids,
    _ensure_id_target_columns_text,
    _id_exists,
    _id_table_targets,
    _update_ids,
    _update_ids_in_table,
    migrate_single_user_id,
    migrate_user_id_to_openid,
)

WORKDATA = get_paths().work
DATABASE = get_paths().data
SKILLPATHH = DATABASE / "功法"
WEAPONPATH = DATABASE / "装备"
xiuxian_num = "578043031" # 这里其实是修仙1作者的QQ号
impart_num = "123451234"
trade_num = "123451234"
player_num = "123451234"
current_time = datetime.now().strftime('%Y-%m-%d %H:%M:%S.%f')
_ROOT_LEVEL_UNSET = object()


_USER_CD_TEXT_COLUMNS = {"user_id", "create_time", "scheduled_time", "last_check_info_time"}
_BACK_TEXT_COLUMNS = {"user_id", "goods_name", "goods_type", "create_time", "update_time", "remake", "action_time"}
_USER_XIUXIAN_TEXT_COLUMNS = {
    "user_id",
    "root",
    "root_type",
    "level",
    "create_time",
    "user_name",
    "blessed_spot_name",
}


def _compat_column_definition(table_name: str, column_name: str) -> str:
    """Schema补字段兼容：时间/文本字段不能用 INTEGER DEFAULT 0。"""
    text_columns = {
        "user_cd": _USER_CD_TEXT_COLUMNS,
        "back": _BACK_TEXT_COLUMNS,
        "user_xiuxian": _USER_XIUXIAN_TEXT_COLUMNS,
    }
    if column_name in text_columns.get(table_name, set()):
        return "TEXT DEFAULT NULL"
    return "INTEGER DEFAULT 0"


def _quote_ident(name: str) -> str:
    return db_backend.quote_ident(str(name))


class XiuxianDateManage:
    global xiuxian_num
    _instance = {}
    _has_init = {}

    def __new__(cls):
        if cls._instance.get(xiuxian_num) is None:
            cls._instance[xiuxian_num] = super(XiuxianDateManage, cls).__new__(cls)
        return cls._instance[xiuxian_num]

    def __init__(self):
        if not self._has_init.get(xiuxian_num):
            self._has_init[xiuxian_num] = True
            self.database_path = DATABASE
            if not self.database_path.exists():
                self.database_path.mkdir(parents=True)
            self.database_path /= "xiuxian.db"
            self.conn = db_backend.connect(self.database_path, check_same_thread=False)
            self._conn_lock = threading.RLock()
            self.lock = self._conn_lock
            self._business_lock = threading.RLock()
            self._fast_conn_pool = queue.LifoQueue()
            self._fast_conn_count = 0
            self._fast_conn_lock = threading.Lock()
            self._fast_conn_max = max(1, int(os.getenv("XIUXIAN_FAST_DB_POOL_SIZE", "64")))
            self._read_cache = {}
            self._read_cache_lock = threading.RLock()
            self._read_cache_ttl = max(0.0, float(os.getenv("XIUXIAN_READ_CACHE_TTL", "2")))
            self.users = UserRepository(
                read_query=self._read_query,
                connection=self._repository_read_connection,
                build_real_user=final_user_data,
            )
            self.economy = EconomyRepository(
                connection=self._repository_connection,
                normalize_amount=number_count,
                log_change=self._safe_log_economy_context,
            )
            logger.opt(colors=True).info(f"<green>修仙数据库已连接！</green>")
            self._check_data()
            self._run_core_migrations()

    def close(self):
        from .exact_rank_reader import wait_for_exact_rank_reads

        wait_for_exact_rank_reads()
        with self._conn_lock:
            if getattr(self, "conn", None):
                self.conn.close()
                self.conn = None
                logger.opt(colors=True).info(f"<green>修仙数据库关闭！</green>")
            self._clear_read_cache()
        while hasattr(self, "_fast_conn_pool"):
            try:
                conn = self._fast_conn_pool.get_nowait()
            except queue.Empty:
                break
            try:
                conn.close()
            except Exception:
                pass
        if hasattr(self, "_fast_conn_lock"):
            with self._fast_conn_lock:
                self._fast_conn_count = 0

    def reconnect(self):
        """恢复数据库文件后重建当前单例持有的 SQLite 连接。"""
        from .exact_rank_reader import wait_for_exact_rank_reads

        wait_for_exact_rank_reads()
        with self._conn_lock:
            if getattr(self, "conn", None):
                try:
                    self.conn.close()
                except Exception:
                    pass
                self.conn = None
            self._clear_read_cache()

            while hasattr(self, "_fast_conn_pool"):
                try:
                    conn = self._fast_conn_pool.get_nowait()
                except queue.Empty:
                    break
                try:
                    conn.close()
                except Exception:
                    pass
            if hasattr(self, "_fast_conn_lock"):
                with self._fast_conn_lock:
                    self._fast_conn_count = 0

            self.conn = db_backend.connect(self.database_path, check_same_thread=False)
            self._check_data()
            self._run_core_migrations()
            process_read_cache.invalidate_snapshot_database(self.database_path)
            logger.opt(colors=True).info(f"<green>修仙数据库已重连！</green>")

    def _run_core_migrations(self):
        try:
            from .game_migrations import run_core_migrations

            run_core_migrations(self.database_path)
        except Exception as e:
            logger.warning(f"修仙数据库迁移检查失败：{e}")
            raise

    def _check_data(self):
        """检查数据完整性"""
        with self._conn_lock:
            c = self.conn.cursor()
            self._normalize_legacy_buffinfo_table(c)

            for i in XiuConfig().sql_table:
                if i == "user_xiuxian":
                    try:
                        c.execute(f"select count(1) from {i}")
                    except db_backend.OperationalError:
                        ensure_user_xiuxian_table(self.conn)
                elif i == "user_cd":
                    try:
                        c.execute(f"select count(1) from {i}")
                    except db_backend.OperationalError:
                        c.execute("""CREATE TABLE "user_cd" (
      "user_id" TEXT NOT NULL PRIMARY KEY,
      "type" integer DEFAULT 0,
      "create_time" TEXT DEFAULT NULL,
      "scheduled_time" TEXT,
      "last_check_info_time" TEXT DEFAULT NULL
    );""")
                elif i == "sects":
                    try:
                        c.execute(f"select count(1) from {i}")
                    except db_backend.OperationalError:
                        c.execute("""CREATE TABLE "sects" (
      "sect_id" INTEGER PRIMARY KEY,
      "sect_name" TEXT NOT NULL,
      "sect_owner" integer,
      "sect_scale" integer NOT NULL,
      "sect_used_stone" integer,
      "join_open" integer DEFAULT 1,
      "closed" integer DEFAULT 0,
      "combat_power" integer DEFAULT 0,
      "sect_fairyland" integer
    );""")
                elif i == "back":
                    try:
                        c.execute(f"select count(1) from {i}")
                    except db_backend.OperationalError:
                        c.execute("""CREATE TABLE "back" (
      "user_id" TEXT NOT NULL,
      "goods_id" INTEGER NOT NULL,
      "goods_name" TEXT,
      "goods_type" TEXT,
      "goods_num" INTEGER,
      "create_time" TEXT,
      "update_time" TEXT,
      "remake" TEXT,
      "day_num" INTEGER DEFAULT 0,
      "all_num" INTEGER DEFAULT 0,
      "action_time" TEXT,
      "state" INTEGER DEFAULT 0
    );""")
                elif i == "BuffInfo":
                    try:
                        c.execute(f"select count(1) from {i}")
                    except db_backend.OperationalError:
                        c.execute("""CREATE TABLE buffinfo (
      "id" INTEGER PRIMARY KEY,
      "user_id" TEXT DEFAULT 0,
      "main_buff" integer DEFAULT 0,
      "sec_buff" integer DEFAULT 0,
      "effect1_buff" integer DEFAULT 0,
      "effect2_buff" integer DEFAULT 0,
      "faqi_buff" integer DEFAULT 0,
      "fabao_weapon" integer DEFAULT 0,
      "sub_buff" integer DEFAULT 0
    );""")

            for i in XiuConfig().sql_user_xiuxian:
                try:
                    c.execute(f"select {i} from user_xiuxian")
                except db_backend.OperationalError:
                    column_def = _compat_column_definition("user_xiuxian", i)
                    sql = f"ALTER TABLE user_xiuxian ADD COLUMN {i} {column_def};"
                    c.execute(sql)

            for d in XiuConfig().sql_user_cd:
                try:
                    c.execute(f"select {d} from user_cd")
                except db_backend.OperationalError:
                    column_def = _compat_column_definition("user_cd", d)
                    sql = f"ALTER TABLE user_cd ADD COLUMN {d} {column_def};"
                    c.execute(sql)

            for s in XiuConfig().sql_sects:
                try:
                    c.execute(f"select {s} from sects")
                except db_backend.OperationalError:
                    sql = f"ALTER TABLE sects ADD COLUMN {s} INTEGER DEFAULT 0;"
                    c.execute(sql)

            for m in XiuConfig().sql_buff:
                try:
                    c.execute(f"select {m} from BuffInfo")
                except db_backend.OperationalError:
                    sql = f"ALTER TABLE BuffInfo ADD COLUMN {m} INTEGER DEFAULT 0;"
                    c.execute(sql)

            for b in XiuConfig().sql_back:
                try:
                    c.execute(f"select {b} from back")
                except db_backend.OperationalError:
                    column_def = _compat_column_definition("back", b)
                    sql = f"ALTER TABLE back ADD COLUMN {b} {column_def};"
                    c.execute(sql)

            for column in ("create_time", "scheduled_time", "last_check_info_time"):
                self._ensure_text_column(c, "user_cd", column)

            now_time = datetime.now().strftime('%Y-%m-%d %H:%M:%S.%f')
            c.execute(
                """UPDATE user_cd
                   SET create_time = NULL
                   WHERE trim(COALESCE(create_time, '')) IN ('', '0')
                """
            )
            c.execute(
                """UPDATE user_cd
                   SET scheduled_time = NULL
                   WHERE trim(COALESCE(scheduled_time, '')) IN ('', '0')
                """
            )
            c.execute(
                """UPDATE user_cd
                   SET last_check_info_time = %s
                   WHERE trim(COALESCE(last_check_info_time, '')) IN ('', '0')
                """,
                (now_time,)
            )
            c.execute("CREATE INDEX IF NOT EXISTS idx_user_xiuxian_user_id ON user_xiuxian(user_id)")
            c.execute("CREATE INDEX IF NOT EXISTS idx_user_xiuxian_user_name ON user_xiuxian(user_name)")
            c.execute("CREATE INDEX IF NOT EXISTS idx_user_xiuxian_user_stamina ON user_xiuxian(user_stamina)")
            self._ensure_back_unique_index(c)
            self._ensure_tribulation_table(c)

            self._commit_write()

    def _ensure_text_column(self, cur, table_name: str, column_name: str):
        try:
            columns = {row[1] for row in self.conn.table_info(table_name)}
            if column_name not in columns:
                cur.execute(
                    f"ALTER TABLE {_quote_ident(table_name)} "
                    f"ADD COLUMN {_quote_ident(column_name)} TEXT DEFAULT NULL"
                )
        except Exception as e:
            logger.warning(f"兼容 {table_name}.{column_name} 文本字段失败：{e}")

    def _normalize_legacy_buffinfo_table(self, cur):
        """兼容历史大小写不一致的 BuffInfo 表名。"""
        table_names = self.conn.list_tables()
        if "buffinfo" in table_names or "BuffInfo" not in table_names:
            return

        temporary_name = "__xiuxian_buffinfo_case_migration"
        if temporary_name in table_names:
            raise RuntimeError(f"检测到未完成的 BuffInfo 表迁移: {temporary_name}")

        # SQLite 标识符不区分大小写，大小写改名需要经过一个临时表名。
        cur.execute(
            f"ALTER TABLE {_quote_ident('BuffInfo')} RENAME TO {_quote_ident(temporary_name)}"
        )
        cur.execute(
            f"ALTER TABLE {_quote_ident(temporary_name)} RENAME TO {_quote_ident('buffinfo')}"
        )
        logger.info("已将历史 BuffInfo 表名规范为 buffinfo")

    @classmethod
    def close_dbs(cls):
        XiuxianDateManage().close()

    def _ensure_back_unique_index(self, cur):
        """合并历史重复背包行，并确保背包按用户+物品唯一。"""
        cur.execute("PRAGMA index_list(back)")
        if any(row[1] == "idx_back_user_goods_unique" for row in cur.fetchall()):
            return

        max_goods_num = int(XiuConfig().max_goods_num)
        cur.execute(
            """
            WITH normalized AS (
                SELECT
                    rowid AS rid,
                    user_id,
                    goods_id,
                    COALESCE(goods_num, 0) AS goods_num,
                    COALESCE(bind_num, 0) AS bind_num,
                    COALESCE(day_num, 0) AS day_num,
                    COALESCE(all_num, 0) AS all_num,
                    COALESCE(state, 0) AS state,
                    SUM(COALESCE(goods_num, 0)) OVER (PARTITION BY user_id, goods_id) AS total_goods_num,
                    SUM(COALESCE(bind_num, 0)) OVER (PARTITION BY user_id, goods_id) AS total_bind_num,
                    SUM(COALESCE(day_num, 0)) OVER (PARTITION BY user_id, goods_id) AS total_day_num,
                    SUM(COALESCE(all_num, 0)) OVER (PARTITION BY user_id, goods_id) AS total_all_num,
                    SUM(COALESCE(state, 0)) OVER (PARTITION BY user_id, goods_id) AS total_state,
                    FIRST_VALUE(goods_name) OVER (
                        PARTITION BY user_id, goods_id
                        ORDER BY (goods_name IS NOT NULL) DESC, update_time DESC, create_time DESC, rowid DESC
                    ) AS merged_goods_name,
                    FIRST_VALUE(goods_type) OVER (
                        PARTITION BY user_id, goods_id
                        ORDER BY (goods_type IS NOT NULL) DESC, update_time DESC, create_time DESC, rowid DESC
                    ) AS merged_goods_type,
                    MIN(create_time) OVER (PARTITION BY user_id, goods_id) AS merged_create_time,
                    MAX(update_time) OVER (PARTITION BY user_id, goods_id) AS merged_update_time,
                    MAX(action_time) OVER (PARTITION BY user_id, goods_id) AS merged_action_time,
                    FIRST_VALUE(remake) OVER (
                        PARTITION BY user_id, goods_id
                        ORDER BY (remake IS NOT NULL) DESC, update_time DESC, create_time DESC, rowid DESC
                    ) AS merged_remake,
                    ROW_NUMBER() OVER (
                        PARTITION BY user_id, goods_id
                        ORDER BY update_time DESC, create_time DESC, rowid DESC
                    ) AS rn,
                    COUNT(*) OVER (PARTITION BY user_id, goods_id) AS duplicate_count
                FROM back
            ),
            keepers AS (
                SELECT *
                FROM normalized
                WHERE rn = 1 AND duplicate_count > 1
            )
            UPDATE back AS b
            SET goods_name = COALESCE(k.merged_goods_name, b.goods_name),
                goods_type = COALESCE(k.merged_goods_type, b.goods_type),
                goods_num = LEAST(k.total_goods_num, %s),
                bind_num = LEAST(k.total_bind_num, LEAST(k.total_goods_num, %s)),
                day_num = k.total_day_num,
                all_num = k.total_all_num,
                state = LEAST(k.total_state, LEAST(k.total_goods_num, %s)),
                create_time = COALESCE(k.merged_create_time, b.create_time),
                update_time = COALESCE(k.merged_update_time, b.update_time),
                action_time = COALESCE(k.merged_action_time, b.action_time),
                remake = COALESCE(k.merged_remake, b.remake)
            FROM keepers AS k
            WHERE b.rowid = k.rid
            """,
            (max_goods_num, max_goods_num, max_goods_num),
        )
        cur.execute(
            """
            DELETE FROM back
            WHERE rowid IN (
                SELECT rid
                FROM (
                    SELECT rowid AS rid,
                       ROW_NUMBER() OVER (
                           PARTITION BY user_id, goods_id
                           ORDER BY update_time DESC, create_time DESC, rowid DESC
                       ) AS rn
                    FROM back
                ) AS ranked
                WHERE ranked.rn > 1
            )
            """
        )
        cur.execute("CREATE UNIQUE INDEX IF NOT EXISTS idx_back_user_goods_unique ON back(user_id, goods_id)")

    def _ensure_tribulation_table(self, cur):
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS user_tribulation (
                user_id TEXT PRIMARY KEY,
                current_rate INTEGER DEFAULT 30,
                heart_devil_count INTEGER DEFAULT 0,
                last_time TEXT DEFAULT NULL,
                next_level TEXT DEFAULT NULL
            )
            """
        )
        required_columns = {
            "current_rate": f"INTEGER DEFAULT {int(XiuConfig().tribulation_base_rate)}",
            "heart_devil_count": "INTEGER DEFAULT 0",
            "last_time": "TEXT DEFAULT NULL",
            "next_level": "TEXT DEFAULT NULL",
        }
        existing_columns = {row[1] for row in self.conn.table_info("user_tribulation")}
        for column, column_def in required_columns.items():
            if column not in existing_columns:
                cur.execute(
                    f"ALTER TABLE user_tribulation ADD COLUMN {_quote_ident(column)} {column_def}"
                )

    def _default_tribulation_info(self):
        return {
            "current_rate": int(XiuConfig().tribulation_base_rate),
            "heart_devil_count": 0,
            "last_time": None,
            "next_level": None,
        }

    def get_user_tribulation_info(self, user_id):
        """获取用户渡劫状态。"""
        default_data = self._default_tribulation_info()
        row = self._read_query(
            """
            SELECT current_rate, heart_devil_count, last_time, next_level
            FROM user_tribulation
            WHERE user_id = %s
            """,
            (str(user_id),),
            one=True,
            dict_row=True,
        )
        if not row:
            return default_data

        data = default_data.copy()
        for key in data:
            if row.get(key) is not None:
                data[key] = row[key]

        try:
            data["current_rate"] = int(data["current_rate"])
        except (TypeError, ValueError):
            data["current_rate"] = default_data["current_rate"]
        try:
            data["heart_devil_count"] = int(data["heart_devil_count"])
        except (TypeError, ValueError):
            data["heart_devil_count"] = default_data["heart_devil_count"]
        data["last_time"] = data["last_time"] or None
        data["next_level"] = data["next_level"] or None
        return data

    def has_user_tribulation_info(self, user_id):
        """判断用户是否已有渡劫状态。"""
        row = self._read_query(
            "SELECT 1 FROM user_tribulation WHERE user_id = %s LIMIT 1",
            (str(user_id),),
            one=True,
        )
        return row is not None

    def save_user_tribulation_info(self, user_id, data):
        """保存用户渡劫状态。"""
        default_data = self._default_tribulation_info()
        try:
            current_rate = int(data.get("current_rate", default_data["current_rate"]))
        except (TypeError, ValueError):
            current_rate = default_data["current_rate"]
        try:
            heart_devil_count = int(data.get("heart_devil_count", default_data["heart_devil_count"]))
        except (TypeError, ValueError):
            heart_devil_count = default_data["heart_devil_count"]
        last_time = data.get("last_time") or None
        next_level = data.get("next_level") or None

        with self._conn_lock:
            cur = self.conn.cursor()
            cur.execute(
                """
                UPDATE user_tribulation
                SET current_rate = %s,
                    heart_devil_count = %s,
                    last_time = %s,
                    next_level = %s
                WHERE user_id = %s
                """,
                (current_rate, heart_devil_count, last_time, next_level, str(user_id)),
            )
            if cur.rowcount == 0:
                cur.execute(
                    """
                    INSERT INTO user_tribulation
                        (user_id, current_rate, heart_devil_count, last_time, next_level)
                    VALUES (%s, %s, %s, %s, %s)
                    """,
                    (str(user_id), current_rate, heart_devil_count, last_time, next_level),
                )
            self._commit_write()

    def clear_user_tribulation_info(self, user_id):
        """清空用户渡劫状态。"""
        with self._conn_lock:
            cur = self.conn.cursor()
            cur.execute("DELETE FROM user_tribulation WHERE user_id = %s", (str(user_id),))
            self._commit_write()

    def _create_user(self, user_id: str, root: str, type: str, power: str, create_time, user_name) -> None:
        """在数据库中创建用户并初始化"""
        with self._conn_lock:
            c = self.conn.cursor()
            sql = (
                "INSERT INTO user_xiuxian "
                "(user_id, stone, root, root_type, root_level, level, power, create_time, "
                "user_name, exp, hp, mp, atk, work_num, sect_id, sect_position, user_stamina, is_novice) "
                "VALUES (%s, 0, %s, %s, 0, '江湖好手', %s, %s, %s, 100, 50, 100, 10, 5, NULL, NULL, %s, 0)"
            )
            c.execute(sql, (user_id, root, type, power, create_time, user_name, XiuConfig().max_stamina))

    def _borrow_fast_conn(self):
        while True:
            try:
                return self._fast_conn_pool.get_nowait()
            except queue.Empty:
                pass

            with self._fast_conn_lock:
                if self._fast_conn_count < self._fast_conn_max:
                    self._fast_conn_count += 1
                    try:
                        return db_backend.connect(self.database_path, check_same_thread=False)
                    except Exception:
                        self._fast_conn_count -= 1
                        raise

            try:
                return self._fast_conn_pool.get(timeout=.1)
            except queue.Empty:
                # A failed borrower may discard a connection instead of returning it.
                continue

    def _return_fast_conn(self, conn, reusable: bool = True):
        if not reusable:
            try:
                conn.close()
            except Exception:
                pass
            with self._fast_conn_lock:
                self._fast_conn_count = max(0, self._fast_conn_count - 1)
            return
        self._fast_conn_pool.put(conn)

    def _commit_write(self, conn=None):
        (conn or self.conn).commit()
        self._clear_read_cache()
        process_read_cache.invalidate_database(self.database_path)

    @contextmanager
    def _repository_connection(self):
        with self._conn_lock:
            try:
                yield self.conn
            except Exception:
                self.conn.rollback()
                raise
            finally:
                self._clear_read_cache()

    @contextmanager
    def _repository_read_connection(self):
        conn = None
        reusable = True
        try:
            conn = self._borrow_fast_conn()
            yield conn
        except Exception:
            reusable = False
            raise
        finally:
            if conn is not None:
                self._return_fast_conn(conn, reusable=reusable)

    def _clear_read_cache(self):
        with self._read_cache_lock:
            self._read_cache.clear()

    def _get_read_cache(self, cache_key):
        if not cache_key or self._read_cache_ttl <= 0:
            return None, False
        now_ts = time.monotonic()
        with self._read_cache_lock:
            cached = self._read_cache.get(cache_key)
            if not cached:
                return None, False
            expires_at, value = cached
            if expires_at <= now_ts:
                self._read_cache.pop(cache_key, None)
                return None, False
            return copy.deepcopy(value), True

    def _set_read_cache(self, cache_key, value, ttl=None):
        if not cache_key:
            return value
        cache_ttl = self._read_cache_ttl if ttl is None else max(0.0, float(ttl))
        if cache_ttl <= 0:
            return value
        with self._read_cache_lock:
            self._read_cache[cache_key] = (time.monotonic() + cache_ttl, copy.deepcopy(value))
        return value

    def _read_query(self, sql, params=None, *, one=False, dict_row=False, cache_key=None, cache_ttl=None):
        cached_value, cached = self._get_read_cache(cache_key)
        if cached:
            return cached_value

        conn = None
        reusable = True
        try:
            conn = self._borrow_fast_conn()
            cur = conn.cursor()
            cur.execute(sql, params or ())
            if one:
                row = cur.fetchone()
                if row is None:
                    result = None
                elif dict_row:
                    result = dict(zip((column[0] for column in cur.description), row))
                else:
                    result = row
            else:
                rows = cur.fetchall()
                if dict_row:
                    columns = [column[0] for column in cur.description]
                    result = [dict(zip(columns, row)) for row in rows]
                else:
                    result = rows
            return self._set_read_cache(cache_key, result, cache_ttl)
        except Exception:
            reusable = False
            raise
        finally:
            if conn is not None:
                self._return_fast_conn(conn, reusable=reusable)

    def today_active_users(self):
        """获取今日活跃用户数（今天有操作记录的用户）"""
        today = datetime.now().strftime('%Y-%m-%d')
        create_date = db_backend.date_expression("create_time")
        sql = f"SELECT COUNT(DISTINCT user_id) FROM user_cd WHERE {create_date} = %s"
        result = self._read_query(sql, (today,), one=True, cache_key=("today_active_users", today), cache_ttl=10)
        return result[0] if result else 0

    def yesterday_active_users(self):
        """获取昨日活跃用户数（昨天有操作记录的用户）"""
        yesterday = (datetime.now() - timedelta(days=1)).strftime('%Y-%m-%d')
        create_date = db_backend.date_expression("create_time")
        sql = f"SELECT COUNT(DISTINCT user_id) FROM user_cd WHERE {create_date} = %s"
        result = self._read_query(sql, (yesterday,), one=True, cache_key=("yesterday_active_users", yesterday), cache_ttl=30)
        return result[0] if result else 0

    def last_7days_active_users(self):
        """获取近七日活跃用户数（最近7天内有操作记录的用户）"""
        seven_days_ago = (datetime.now() - timedelta(days=6)).strftime('%Y-%m-%d')
        create_date = db_backend.date_expression("create_time")
        sql = f"SELECT COUNT(DISTINCT user_id) FROM user_cd WHERE {create_date} >= %s"
        result = self._read_query(sql, (seven_days_ago,), one=True, cache_key=("last_7days_active_users", seven_days_ago), cache_ttl=30)
        return result[0] if result else 0

    def all_users(self):
        """获取全部用户数"""
        result = self._read_query("SELECT COUNT(*) FROM user_xiuxian", one=True, cache_key=("all_users",), cache_ttl=10)
        return result[0] if result else 0

    def get_user_count_by_level(self, level_name: str) -> int:
        """查询指定境界的人数"""
        result = self._read_query(
            "SELECT COUNT(*) FROM user_xiuxian WHERE level = %s",
            (level_name,),
            one=True,
            cache_key=("get_user_count_by_level", level_name),
            cache_ttl=10,
        )
        return result[0] if result else 0

    def get_user_counts_by_level(self) -> dict[str, int]:
        """Count the displayed realms in one scan, retaining the display cache."""
        _, levels = convert_rank("江湖好手")
        placeholders = ",".join(["%s"] * len(levels))
        rows = self._read_query(
            f"SELECT level,COUNT(*) FROM user_xiuxian "
            f"WHERE level IN ({placeholders}) GROUP BY level",
            tuple(levels),
            cache_key=("get_user_counts_by_level", tuple(levels)),
            cache_ttl=10,
        )
        counts = dict(rows)
        return {level: int(counts.get(level, 0)) for level in levels}

    def get_top_users_by_level(self, level_name: str, limit: int = 10):
        """获取指定大境界或小境界修为最高的用户列表"""
        level_name = str(level_name or "").strip()
        if not level_name:
            return []

        try:
            limit = int(limit)
        except (TypeError, ValueError):
            limit = 10
        limit = max(1, min(limit, 50))

        _, rank_list = convert_rank('江湖好手')
        exact_match = level_name in rank_list
        if exact_match:
            sql = """
                SELECT * FROM user_xiuxian
                WHERE level = %s AND user_name IS NOT NULL
                ORDER BY xiuxian_int_text(exp) COLLATE xiuxian_integer DESC
                LIMIT %s
            """
            return self._read_query(sql, (level_name, limit), dict_row=True)

        possible_prefixes = [level_name]
        if not level_name.endswith("境"):
            possible_prefixes.append(f"{level_name}境")

        matched_levels = []
        for prefix in possible_prefixes:
            matched_levels = [rank for rank in rank_list if rank.startswith(prefix)]
            if matched_levels:
                break

        if not matched_levels:
            return []

        placeholders = ",".join(["%s"] * len(matched_levels))
        sql = f"""
            SELECT * FROM user_xiuxian
            WHERE level IN ({placeholders}) AND user_name IS NOT NULL
            ORDER BY xiuxian_int_text(exp) COLLATE xiuxian_integer DESC
            LIMIT %s
        """
        return self._read_query(sql, (*matched_levels, limit), dict_row=True)

    def total_items_quantity(self):
        """获取全部用户背包的物品数量总合"""
        result = self._read_query("SELECT SUM(goods_num) FROM back", one=True, cache_key=("total_items_quantity",), cache_ttl=10)
        return result[0] if result and result[0] is not None else 0

    def get_user_info_with_id(self, user_id):
        """根据USER_ID获取用户信息,不获取功法加成"""
        return self.users.get_by_id(user_id)

    def get_user_display_profiles_by_ids(self, user_ids):
        """Batch the current name/realm projection used by public rankings."""
        return self.users.get_display_profiles_by_ids(user_ids)

    def get_user_names_by_ids(self, user_ids):
        """Batch current display names for leaderboard rows without caching them."""
        return self.users.get_names_by_ids(user_ids)

    def get_user_info_with_name(self, user_id):
        """根据user_name获取用户信息"""
        return self.users.get_by_name(user_id)

    def update_all_users_stamina(self, max_stamina, stamina):
        """体力未满用户更新体力值。"""
        conn = db_backend.connect(self.database_path, check_same_thread=False)
        total_updated = 0
        batch_size = max(1, int(os.getenv("XIUXIAN_STAMINA_RECOVERY_BATCH_SIZE", "1000")))

        try:
            while True:
                cur = conn.cursor()
                sql = """
                    WITH pending AS (
                        SELECT id
                        FROM user_xiuxian
                        WHERE user_stamina < %s
                        ORDER BY id
                        LIMIT %s
                    )
                    UPDATE user_xiuxian AS ux
                    SET user_stamina = LEAST(ux.user_stamina + %s, %s)
                    WHERE ux.id IN (SELECT id FROM pending)
                """
                cur.execute(sql, (max_stamina, batch_size, stamina, max_stamina))
                updated = max(cur.rowcount, 0)
                self._commit_write(conn)
                total_updated += updated
                if updated < batch_size:
                    return total_updated
        except Exception:
            try:
                conn.rollback()
            except Exception:
                pass
            raise
        finally:
            conn.close()

    def update_user_stamina(self, user_id, stamina_change, key):
        """更新用户体力值 1为增加，2为减少"""
        with self._conn_lock:
            cur = self.conn.cursor()
            max_stamina = XiuConfig().max_stamina

            if key == 1:
                cur.execute("SELECT user_stamina FROM user_xiuxian WHERE user_id=%s", (user_id,))
                row = cur.fetchone()
                if not row:
                    return
                current_stamina = int(row[0] or 0)
                new_stamina = min(current_stamina + stamina_change, max_stamina)
                if current_stamina < max_stamina:
                    sql = "UPDATE user_xiuxian SET user_stamina=%s WHERE user_id=%s"
                    cur.execute(sql, (new_stamina, user_id))
                    self._commit_write()

            elif key == 2:
                sql = "UPDATE user_xiuxian SET user_stamina=GREATEST(user_stamina-%s, 0) WHERE user_id=%s"
                cur.execute(sql, (stamina_change, user_id))
                self._commit_write()

    def get_user_real_info(self, user_id):
        """根据USER_ID获取用户信息,获取功法加成"""
        return self.users.get_with_attributes(user_id)

    def get_player_data(self, user_id, boss=False):
        """根据USER_ID获取用户信息,获取属性"""
        player = {"user_id": None, "道号": None, "气血": None, "攻击": None, "真元": None, '会心': None, '防御': 0}
        userinfo = sql_message.get_user_real_info(user_id)
        user_buff = UserBuffDate(userinfo['user_id'])
        user_weapon_data = user_buff.get_user_weapon_data()

        boss_atk = 0
        if boss:
            impart_data = xiuxian_impart.get_user_impart_info_with_id(user_id)
            boss_atk = impart_data['boss_atk'] if impart_data and impart_data['boss_atk'] is not None else 0
        user_armor_data = user_buff.get_user_armor_buff_data()
        user_main_data = user_buff.get_user_main_buff_data()

        if user_main_data != None:
            main_crit_buff = user_main_data['crit_buff']
        else:
            main_crit_buff = 0

        if user_armor_data != None:
            armor_crit_buff = user_armor_data['crit_buff']
        else:
            armor_crit_buff = 0

        if user_weapon_data != None:
            player['会心'] = int(((user_weapon_data['crit_buff']) + (armor_crit_buff) + (main_crit_buff)) * 100)
        else:
            player['会心'] = (armor_crit_buff + main_crit_buff) * 100

        player['user_id'] = userinfo['user_id']
        player['道号'] = userinfo['user_name']
        player['气血'] = userinfo['hp']
        if boss:
            player['攻击'] = int(userinfo['atk'] * (1 + boss_atk))
        else:
            player['攻击'] = int(userinfo['atk'])
        player['真元'] = userinfo['mp']
        player['exp'] = userinfo['exp']
        return player

    def get_sect_info(self, sect_id):
        """
        通过宗门编号获取宗门信息
        """
        from .number_binding import normalize_sect_row

        return normalize_sect_row(
            self._read_query(
                "select * from sects WHERE sect_id=%s",
                (sect_id,),
                one=True,
                dict_row=True,
            )
        )

    def get_sect_owners(self):
        """获取所有宗主的 user_id"""
        result = self._read_query(
            "SELECT user_id FROM user_xiuxian WHERE sect_position = 0",
            cache_key=("get_sect_owners",),
            cache_ttl=10,
        )
        return [row[0] for row in result]

    def get_elders(self):
        """获取所有长老的 user_id"""
        result = self._read_query(
            "SELECT user_id FROM user_xiuxian WHERE sect_position = 2",
            cache_key=("get_elders",),
            cache_ttl=10,
        )
        return [row[0] for row in result]

    def create_user(self, user_id, *args):
        """校验用户是否存在"""
        with self._business_lock, self._conn_lock:
            cur = self.conn.cursor()
            sql = "SELECT 1 FROM user_xiuxian WHERE user_id=%s LIMIT 1"
            cur.execute(sql, (user_id,))
            result = cur.fetchone()
            if not result:
                self._create_user(user_id, args[0], args[1], args[2], args[3], args[4])
                self._commit_write()
                welcome_msg = f"欢迎进入修仙世界的，你的灵根为：{args[0]},类型是：{args[1]},你的战力为：{args[2]},当前境界：江湖好手"
                return True, welcome_msg
            else:
                return False, f"您已迈入修仙世界，输入【我的修仙信息】获取数据吧！"

    def create_user_fast(self, user_id, *args):
        """注册专用快路径：独立连接短事务，避免压测时被全局连接锁串行化。"""
        conn = None
        reusable = True
        try:
            conn = self._borrow_fast_conn()
            cur = conn.cursor()
            cur.execute("SELECT 1 FROM user_xiuxian WHERE user_id=%s LIMIT 1", (user_id,))
            if cur.fetchone():
                return False, f"您已迈入修仙世界，输入【我的修仙信息】获取数据吧！"
            cur.execute("SELECT 1 FROM user_xiuxian WHERE user_name=%s LIMIT 1", (args[4],))
            if cur.fetchone():
                return None, "道号已存在，请重试"

            sql = (
                "INSERT INTO user_xiuxian "
                "(user_id, stone, root, root_type, root_level, level, power, create_time, "
                "user_name, exp, hp, mp, atk, work_num, sect_id, sect_position, user_stamina, is_novice) "
                "VALUES (%s, 0, %s, %s, 0, '江湖好手', %s, %s, %s, 100, 50, 100, 10, 5, NULL, NULL, %s, 0)"
            )
            cur.execute(sql, (user_id, args[0], args[1], args[2], args[3], args[4], XiuConfig().max_stamina))
            conn.commit()
            welcome_msg = f"欢迎进入修仙世界的，你的灵根为：{args[0]},类型是：{args[1]},你的战力为：{args[2]},当前境界：江湖好手"
            return True, welcome_msg
        except db_backend.IntegrityError as exc:
            if conn is not None:
                try:
                    conn.rollback()
                except Exception:
                    reusable = False
            text = str(exc).lower()
            if "user_name" in text:
                return None, "道号已存在，请重试"
            if "user_id" in text or "unique" in text:
                return False, f"您已迈入修仙世界，输入【我的修仙信息】获取数据吧！"
            reusable = False
            logger.warning(f"注册快路径完整性错误，回退普通注册: {exc}")
            return self.create_user(user_id, *args)
        except Exception as exc:
            reusable = False
            if conn is not None:
                try:
                    conn.rollback()
                except Exception:
                    pass
            logger.warning(f"注册快路径失败，回退普通注册: {exc}")
            return self.create_user(user_id, *args)
        finally:
            if conn is not None:
                self._return_fast_conn(conn, reusable=reusable)

    def create_users_batch_fast(self, rows):
        """批量注册快路径：把并发“我要修仙”合并成一次短事务。"""
        rows = list(rows or [])
        if not rows:
            return {}

        conn = None
        reusable = True
        results = {}
        try:
            conn = self._borrow_fast_conn()
            cur = conn.cursor()
            unique_rows = []
            seen_user_ids = set()
            for row in rows:
                user_id = str(row["user_id"])
                if user_id in seen_user_ids:
                    results[row["request_id"]] = (
                        False,
                        "您已迈入修仙世界，输入【我的修仙信息】获取数据吧！",
                    )
                    continue
                seen_user_ids.add(user_id)
                unique_rows.append(row)

            existing_user_ids = set()
            if unique_rows:
                placeholders = ",".join(["%s"] * len(unique_rows))
                cur.execute(
                    f"SELECT user_id FROM user_xiuxian WHERE user_id IN ({placeholders})",
                    tuple(str(row["user_id"]) for row in unique_rows),
                )
                existing_user_ids = {str(item[0]) for item in cur.fetchall()}

            candidate_names = [str(row["user_name"]) for row in unique_rows]
            existing_names = set()
            if candidate_names:
                placeholders = ",".join(["%s"] * len(candidate_names))
                cur.execute(
                    f"SELECT user_name FROM user_xiuxian WHERE user_name IN ({placeholders})",
                    tuple(candidate_names),
                )
                existing_names = {str(item[0]) for item in cur.fetchall()}

            batch_names = set()
            insert_params = []
            for row in unique_rows:
                request_id = row["request_id"]
                user_id = str(row["user_id"])
                user_name = str(row["user_name"])
                if user_id in existing_user_ids:
                    results[request_id] = (
                        False,
                        "您已迈入修仙世界，输入【我的修仙信息】获取数据吧！",
                    )
                    continue
                if user_name in existing_names or user_name in batch_names:
                    results[request_id] = (None, "道号已存在，请重试")
                    continue
                batch_names.add(user_name)
                insert_params.append(
                    (
                        user_id,
                        row["root"],
                        row["root_type"],
                        row["power"],
                        row["create_time"],
                        user_name,
                        XiuConfig().max_stamina,
                        request_id,
                    )
                )

            if insert_params:
                sql = (
                    "INSERT INTO user_xiuxian "
                    "(user_id, stone, root, root_type, root_level, level, power, create_time, "
                    "user_name, exp, hp, mp, atk, work_num, sect_id, sect_position, user_stamina, is_novice) "
                    "VALUES (%s, 0, %s, %s, 0, '江湖好手', %s, %s, %s, 100, 50, 100, 10, 5, NULL, NULL, %s, 0)"
                )
                cur.executemany(sql, [params[:-1] for params in insert_params])
                for params in insert_params:
                    request_id = params[-1]
                    results[request_id] = (
                        True,
                        f"欢迎进入修仙世界的，你的灵根为：{params[1]},类型是：{params[2]},你的战力为：{params[3]},当前境界：江湖好手",
                    )
            conn.commit()
            return results
        except Exception as exc:
            reusable = False
            if conn is not None:
                try:
                    conn.rollback()
                except Exception:
                    pass
            logger.warning(f"注册批量快路径失败，逐条回退普通注册: {exc}")
            for row in rows:
                results[row["request_id"]] = self.create_user_fast(
                    row["user_id"],
                    row["root"],
                    row["root_type"],
                    row["power"],
                    row["create_time"],
                    row["user_name"],
                )
            return results
        finally:
            if conn is not None:
                self._return_fast_conn(conn, reusable=reusable)

    def get_user_info_with_id_fast(self, user_id):
        """独立连接查询用户，供高并发入口避开主连接锁。"""
        from .number_binding import normalize_user_row

        conn = None
        reusable = True
        try:
            conn = self._borrow_fast_conn()
            cur = conn.cursor()
            cur.execute("SELECT * FROM user_xiuxian WHERE user_id=%s", (user_id,))
            result = cur.fetchone()
            if result:
                columns = [column[0] for column in cur.description]
                return normalize_user_row(dict(zip(columns, result)))
            return None
        except Exception as exc:
            reusable = False
            logger.warning(f"用户快查失败，回退普通查询: {exc}")
            return self.get_user_info_with_id(user_id)
        finally:
            if conn is not None:
                self._return_fast_conn(conn, reusable=reusable)

    def get_sign(self, user_id):
        """获取用户签到信息"""
        with self._business_lock, self._conn_lock:
            cur = self.conn.cursor()
            sql = "select is_sign from user_xiuxian WHERE user_id=%s"
            cur.execute(sql, (user_id,))
            result = cur.fetchone()
            if not result:
                return f"修仙界没有你的足迹，输入 我要修仙 加入修仙世界吧！"
            elif result[0] == 0:
                ls = random.randint(XiuConfig().sign_in_lingshi_lower_limit, XiuConfig().sign_in_lingshi_upper_limit)
                sql2 = f"UPDATE user_xiuxian SET is_sign=1,stone=xiuxian_int_store(xiuxian_int_add(COALESCE(stone,0),%s,'stone','actor')) WHERE user_id=%s"
                cur.execute(sql2, (ls, user_id))
                self._commit_write()
                return f"签到成功，获取{ls}块灵石!"
            elif result[0] == 1:
                return f"贪心的人是不会有好运的！"

    def get_beg(self, user_id):
        """获取仙途奇缘信息"""
        with self._business_lock, self._conn_lock:
            cur = self.conn.cursor()
            sql = f"select is_beg from user_xiuxian WHERE user_id=%s"
            cur.execute(sql, (user_id,))
            result = cur.fetchone()
            if result[0] == 0:
                ls = random.randint(XiuConfig().beg_lingshi_lower_limit, XiuConfig().beg_lingshi_upper_limit)
                sql2 = f"UPDATE user_xiuxian SET is_beg=1,stone=xiuxian_int_store(xiuxian_int_add(COALESCE(stone,0),%s,'stone','actor')) WHERE user_id=%s"
                cur.execute(sql2, (ls, user_id))
                self._commit_write()
                return ls
            elif result[0] == 1:
                return None

    def get_novice(self, user_id):
        """检查用户是否已领取新手礼包"""
        result = self._read_query("select is_novice from user_xiuxian WHERE user_id=%s", (user_id,), one=True)
        if result and result[0] == 0:
            return True
        if result and result[0] == 1:
            return None

    def save_novice(self, user_id):
        """标记用户已领取新手礼包"""
        with self._conn_lock:
            sql = f"UPDATE user_xiuxian SET is_novice=1 WHERE user_id=%s"
            cur = self.conn.cursor()
            cur.execute(sql, (user_id,))
            self._commit_write()

    def novice_remake(self):
        """重置新手礼包"""
        with self._conn_lock:
            sql = f"UPDATE user_xiuxian SET is_novice=0"
            cur = self.conn.cursor()
            cur.execute(sql)
            self._commit_write()

    def get_user_create_time(self, user_id):
        """获取用户创建时间"""
        result = self._read_query("SELECT create_time FROM user_xiuxian WHERE user_id=%s", (user_id,), one=True)
        if result and result[0]:
            return _safe_parse_dt(result[0])
        return None

    def ramaker(self, lg, type, user_id):
        """洗灵根"""
        with self._conn_lock:
            cur = self.conn.cursor()
            sql = f"UPDATE user_xiuxian SET root=%s,root_type=%s,stone=xiuxian_int_store(xiuxian_int_sub(COALESCE(stone,0),%s,'stone','actor')) WHERE user_id=%s"
            cur.execute(sql, (lg, type, XiuConfig().remake, user_id))
            self._commit_write()

            self.update_power2(user_id)
            return f"逆天之行，重获新生，新的灵根为：{lg}，类型为：{type}"

    def get_root_rate(self, name, user_id, *, root_level=_ROOT_LEVEL_UNSET):
        """获取灵根倍率；root_level 仅复用同一读取阶段的玩家投影。"""
        from .number_binding import compute_fate_root_rate

        data = jsondata.root_data()
        if name == '命运道果':
            base_rate = data['永恒道果']['type_speeds']
            fate_step = data[name]['type_speeds']
            if root_level is _ROOT_LEVEL_UNSET:
                user_info = self.get_user_info_with_id(user_id)
                root_level = (user_info or {}).get('root_level', 0)
            return compute_fate_root_rate(int(root_level or 0), base_rate, fate_step)
        else:
            return data[name]['type_speeds']

    def get_level_power(self, name):
        """获取境界倍率|exp"""
        data = jsondata.level_data()
        return data[name]['power']

    def get_level_cost(self, name):
        """获取炼体境界倍率"""
        data = jsondata.exercises_level_data()
        return data[name]['cost_exp'], data[name]['cost_stone']

    def update_power2(self, user_id) -> None:
        """更新战力"""
        with self._conn_lock:
            UserMessage = self.get_user_info_with_id(user_id)
            cur = self.conn.cursor()
            level = jsondata.level_data()
            root_rate = sql_message.get_root_rate(UserMessage['root_type'], user_id)
            sql = f"UPDATE user_xiuxian SET power=round(exp*%s*%s,0) WHERE user_id=%s"
            cur.execute(sql, (root_rate, level[UserMessage['level']]["spend"], user_id))
            self._commit_write()

    def _safe_log_economy_context(
        self,
        log_context,
        *,
        user_id=None,
        default_action="",
        stone_delta=0,
        exp_delta=0,
        sect_contribution_delta=0,
        sect_scale_delta=0,
        sect_materials_delta=0,
        item_delta=None,
        detail=None,
    ):
        """按调用方提供的上下文写经济流水；未提供来源/动作时不记录。"""
        if not log_context:
            return 0
        if isinstance(log_context, str):
            log_context = {"source": log_context}
        if not isinstance(log_context, dict):
            return 0

        source = str(log_context.get("source") or "").strip()
        action = str(log_context.get("action") or default_action or "").strip()
        if not source or not action:
            return 0

        merged_detail = {}
        if isinstance(detail, dict):
            merged_detail.update(detail)
        context_detail = log_context.get("detail")
        if isinstance(context_detail, dict):
            merged_detail.update(context_detail)
        elif context_detail not in (None, ""):
            merged_detail["context_detail"] = str(context_detail)

        try:
            from ..observability.economy_log import safe_log_economy_change

            return safe_log_economy_change(
                user_id=log_context.get("user_id", user_id),
                sect_id=log_context.get("sect_id"),
                source=source,
                action=action,
                stone_delta=stone_delta,
                exp_delta=exp_delta,
                sect_contribution_delta=sect_contribution_delta,
                sect_scale_delta=sect_scale_delta,
                sect_materials_delta=sect_materials_delta,
                item_delta=item_delta,
                detail=merged_detail,
                trace_id=log_context.get("trace_id"),
            )
        except Exception as exc:
            logger.warning(f"记录经济流水失败：{exc}")
            return 0

    def update_ls(self, user_id, price, key, log_context=None):
        """更新灵石 1增加 2减少"""
        self.economy.update_stones(user_id, price, key, log_context)

    def try_update_ls(self, user_id, price, key, log_context=None):
        """更新灵石并返回是否成功；扣减时要求余额足够。"""
        return self.economy.try_update_stones(user_id, price, key, log_context)

    def transfer_ls(self, operation_id, sender_id, recipient_id, amount):
        """原子转移灵石；重复操作 ID 不会重复扣款或入账。"""
        return self.economy.transfer_stones(
            operation_id,
            sender_id,
            recipient_id,
            amount,
        )

    def update_exp(self, user_id, exp):
        """增加修为"""
        self.economy.add_experience(user_id, exp)

    def update_j_exp(self, user_id, exp):
        """减少修为"""
        self.economy.subtract_experience(user_id, exp)

    def update_root(self, user_id, key):
        """更新灵根"""
        with self._conn_lock:
            cur = self.conn.cursor()
            if int(key) == 1:
                sql = f"UPDATE user_xiuxian SET root=%s,root_type=%s WHERE user_id=%s"
                cur.execute(sql, ("全属性灵根", "混沌灵根", user_id))
                root_name = "混沌灵根"
                self._commit_write()

            elif int(key) == 2:
                sql = f"UPDATE user_xiuxian SET root=%s,root_type=%s WHERE user_id=%s"
                cur.execute(sql, ("融合万物灵根", "融合灵根", user_id))
                root_name = "融合灵根"
                self._commit_write()

            elif int(key) == 3:
                sql = f"UPDATE user_xiuxian SET root=%s,root_type=%s WHERE user_id=%s"
                cur.execute(sql, ("月灵根", "超灵根", user_id))
                root_name = "超灵根"
                self._commit_write()

            elif int(key) == 4:
                sql = f"UPDATE user_xiuxian SET root=%s,root_type=%s WHERE user_id=%s"
                cur.execute(sql, ("言灵灵根", "龙灵根", user_id))
                root_name = "龙灵根"
                self._commit_write()

            elif int(key) == 5:
                sql = f"UPDATE user_xiuxian SET root=%s,root_type=%s WHERE user_id=%s"
                cur.execute(sql, ("金灵根", "天灵根", user_id))
                root_name = "天灵根"
                self._commit_write()

            elif int(key) == 6:
                sql = f"UPDATE user_xiuxian SET root=%s,root_type=%s WHERE user_id=%s"
                cur.execute(sql, ("轮回千次不灭，只为臻至巅峰", "轮回道果", user_id))
                root_name = "轮回道果"
                self._commit_write()

            elif int(key) == 7:
                sql = f"UPDATE user_xiuxian SET root=%s,root_type=%s WHERE user_id=%s"
                cur.execute(sql, ("轮回万次不灭，只为超越巅峰", "真·轮回道果", user_id))
                root_name = "真·轮回道果"
                self._commit_write()

            elif int(key) == 8:
                sql = f"UPDATE user_xiuxian SET root=%s,root_type=%s WHERE user_id=%s"
                cur.execute(sql, ("轮回无尽不灭，只为触及永恒之境", "永恒道果", user_id))
                root_name = "永恒道果"
                self._commit_write()

            elif int(key) == 9:
                user_info = sql_message.get_user_info_with_id(user_id)
                sql = f"UPDATE user_xiuxian SET root=%s,root_type=%s WHERE user_id=%s"
                cur.execute(sql, (f"轮回命主·{user_info['user_name']}", "命运道果", user_id))
                root_name = "命运道果"
                self._commit_write()

            return root_name

    def update_root_name(self, user_id, root_name):
        """自定义灵根名称，不改变灵根类型和倍率。"""
        with self._conn_lock:
            sql = "UPDATE user_xiuxian SET root=%s WHERE user_id=%s"
            cur = self.conn.cursor()
            cur.execute(sql, (root_name, user_id))
            self._commit_write()
            self.update_power2(user_id)
            return f"灵根已改名为：{root_name}"

    def update_ls_all(self, price):
        """所有用户增加灵石"""
        with self._conn_lock:
            cur = self.conn.cursor()
            sql = f"UPDATE user_xiuxian SET stone=xiuxian_int_store(xiuxian_int_add(COALESCE(stone,0),%s,'stone','actor'))"
            cur.execute(sql, (price,))
            self._commit_write()

    def _get_numeric_rank(self, user_id, column):
        if column not in {"exp", "stone"}:
            raise ValueError(f"unsupported numeric rank column: {column}")
        value = f'xiuxian_int_sort_key_compact("{column}")'
        sql = f"""
            WITH target AS (
                SELECT {value} AS value
                FROM user_xiuxian
                WHERE user_id=%s
            )
            SELECT CASE
                WHEN target.value IS NULL THEN 1 + (
                    SELECT COUNT(DISTINCT {value})
                    FROM user_xiuxian
                    WHERE {value} IS NOT NULL
                )
                ELSE 1 + (
                    SELECT COUNT(DISTINCT {value})
                    FROM user_xiuxian
                    WHERE {value} > target.value
                )
            END AS rank_value
            FROM target
        """
        return self._read_query(sql, (user_id,), one=True)

    def get_exp_rank(self, user_id):
        """修为排行"""
        return XiuxianDateManage._get_numeric_rank(self, user_id, "exp")

    def get_stone_rank(self, user_id):
        """灵石排行"""
        return XiuxianDateManage._get_numeric_rank(self, user_id, "stone")

    def get_exp_and_stone_ranks(self, user_id):
        """Read live score keys and reuse exact ranks of unchanged score columns."""
        user_id = str(user_id)
        if not hasattr(self, "database_path") or not hasattr(
            self, "_repository_read_connection"
        ):
            return XiuxianDateManage._read_exp_and_stone_ranks(self, user_id)

        with self._repository_read_connection() as conn:
            conn.execute("BEGIN")
            try:
                try:
                    state = conn.execute(
                        "SELECT rank_state.exp_generation, rank_state.stone_generation, "
                        "target.user_id, xiuxian_int_sort_key_compact(target.exp), "
                        "xiuxian_int_sort_key_compact(target.stone) "
                        "FROM xiuxian_numeric_rank_generation AS rank_state "
                        "LEFT JOIN user_xiuxian AS target ON target.user_id=%s "
                        "WHERE rank_state.singleton=1",
                        (user_id,),
                    ).fetchone()
                except db_backend.OperationalError as exc:
                    missing_generation_schema = (
                        "no such table: xiuxian_numeric_rank_generation",
                        "no such column: rank_state.exp_generation",
                        "no such column: rank_state.stone_generation",
                    )
                    if str(exc).lower() not in missing_generation_schema:
                        raise
                    return XiuxianDateManage._read_exp_and_stone_ranks(
                        self, user_id, connection=conn
                    )

                if state is None:
                    return XiuxianDateManage._read_exp_and_stone_ranks(
                        self, user_id, connection=conn
                    )
                if state[2] is None:
                    return None

                ranks = []
                plan_context = {}
                for column, generation, value in (
                    ("exp", state[0], state[3]),
                    ("stone", state[1], state[4]),
                ):
                    key = shared_snapshot_key(
                        self.database_path,
                        "exact-numeric-score-rank-v3",
                        column,
                        int(generation),
                        value,
                    )

                    def load_rank(column=column, value=value, prefix=key[:-1]):
                        ceiling = None if value is None else process_read_cache.get_snapshot_ceiling(
                            prefix, value, database_path=self.database_path
                        )
                        return XiuxianDateManage._read_numeric_rank_for_value(
                            self, column, value, connection=conn, ceiling=ceiling,
                            plan_context=plan_context,
                        )

                    ranks.append(
                        process_read_cache.get_or_load(
                            key,
                            database_path=self.database_path,
                            ttl=60 * 60,
                            # Target keys, generations and counts share one read snapshot.
                            snapshot=True,
                            loader=load_rank,
                        )
                    )
                return tuple(ranks)
            finally:
                conn.rollback()

    def _read_numeric_rank_for_value(
        self, column, value, *, connection, ceiling=None, plan_context=None
    ):
        if column not in {"exp", "stone"}:
            raise ValueError(f"unsupported numeric rank column: {column}")
        expression = f'xiuxian_int_sort_key_compact("{column}")'
        predicate = f"{expression} IS NOT NULL" if value is None else f"{expression} > %s"
        params = () if value is None else (value,)
        offset = 1
        if ceiling is not None and value is not None:
            # Both ranks use the same score generation. Count only (target, ceiling].
            # A lower anchor could scan more than the original range, so never use it.
            upper, offset = ceiling
            predicate += f" AND {expression} <= %s"
            params += (upper,)
        if value is not None:
            index = f"idx_user_xiuxian_{column}_rank_key_v2"
            seek_sql = (
                "WITH RECURSIVE numeric_rank_keys AS ("
                "SELECT (SELECT {expression} FROM user_xiuxian INDEXED BY {index} "
                "WHERE {predicate} ORDER BY {expression} DESC LIMIT 1) AS rank_key "
                "UNION ALL "
                "SELECT (SELECT {expression} FROM user_xiuxian INDEXED BY {index} "
                "WHERE {expression} > %s AND {expression} < numeric_rank_keys.rank_key "
                "ORDER BY {expression} DESC LIMIT 1) "
                "FROM numeric_rank_keys WHERE rank_key IS NOT NULL LIMIT 128) "
                "SELECT MIN(rank_key), COUNT(rank_key) FROM numeric_rank_keys"
            ).format(expression=expression, index=index, predicate=predicate)
            seek_params = (*params, value)
            if plan_context is None:
                plan_context = {}
            if "seek_plans" not in plan_context:
                version = int(connection.execute("PRAGMA schema_version").fetchone()[0])
                cached = getattr(connection, "_xiuxian_numeric_rank_seek_plans", None)
                if cached is None or cached[0] != version:
                    # EXPLAIN alone does not refresh SQLite's parsed schema after DDL.
                    connection.execute("SELECT 1 FROM sqlite_master LIMIT 1").fetchone()
                    # Only the current schema's four column/ceiling shapes are retained.
                    cached = (version, {})
                    try:
                        connection._xiuxian_numeric_rank_seek_plans = cached
                    except (AttributeError, TypeError):
                        pass
                plan_context["schema_version"], plan_context["seek_plans"] = cached
            proofs = plan_context["seek_plans"]
            shape = (column, ceiling is not None)
            if shape not in proofs:
                version = plan_context["schema_version"]
                try:
                    # Vary the prepared EXPLAIN across DDL epochs as well as our proof.
                    plans = connection.execute(
                        "EXPLAIN QUERY PLAN " + seek_sql + f" /* rank_schema={version} */",
                        seek_params,
                    ).fetchall()
                except db_backend.OperationalError as exc:
                    if str(exc).lower() != f"no such index: {index}":
                        raise
                    plans = []
                details = [str(row[-1]).upper() for row in plans]
                lookups = [detail for detail in details if "USER_XIUXIAN" in detail]
                # Both scalar lookups must seek; a same-named unrelated index is unsafe.
                proofs[shape] = len(lookups) == 2 and all(
                    detail.startswith("SEARCH ") and index.upper() in detail and "<EXPR>" in detail
                    for detail in lookups
                ) and not any("TEMP B-TREE" in detail for detail in details)
            indexed = proofs[shape]
            if indexed:
                last, count = connection.execute(seek_sql, seek_params).fetchone()
                offset = int(offset) + int(count)
                if count < 128:
                    return offset
                # The last key was already counted. Only the strict remainder
                # is scanned when the fixed seek budget is exhausted.
                predicate = f"{expression} > %s AND {expression} < %s"
                params = (value, last)
        row = connection.execute(
            f"SELECT %s + COUNT(DISTINCT {expression}) FROM user_xiuxian "
            f"WHERE {predicate}",
            (int(offset), *params),
        ).fetchone()
        return int(row[0])

    def _read_exp_and_stone_ranks(self, user_id, *, connection=None):
        """Compute both exact ranks from their ordered indexes on a cache miss."""
        exp_value = 'xiuxian_int_sort_key_compact("exp")'
        stone_value = 'xiuxian_int_sort_key_compact("stone")'
        sql = f"""
            WITH target AS (
                SELECT {exp_value} AS exp_value, {stone_value} AS stone_value
                FROM user_xiuxian
                WHERE user_id=%s
            )
            SELECT
                CASE
                    WHEN target.exp_value IS NULL THEN 1 + (
                        SELECT COUNT(DISTINCT {exp_value})
                        FROM user_xiuxian
                        WHERE {exp_value} IS NOT NULL
                    )
                    ELSE 1 + (
                        SELECT COUNT(DISTINCT {exp_value})
                        FROM user_xiuxian
                        WHERE {exp_value} > target.exp_value
                    )
                END AS exp_rank,
                CASE
                    WHEN target.stone_value IS NULL THEN 1 + (
                        SELECT COUNT(DISTINCT {stone_value})
                        FROM user_xiuxian
                        WHERE {stone_value} IS NOT NULL
                    )
                    ELSE 1 + (
                        SELECT COUNT(DISTINCT {stone_value})
                        FROM user_xiuxian
                        WHERE {stone_value} > target.stone_value
                    )
                END AS stone_rank
            FROM target
        """
        if connection is None:
            return self._read_query(sql, (user_id,), one=True)
        return connection.execute(sql, (user_id,)).fetchone()

    def get_ls_rank(self):
        """灵石排行榜"""
        sql = "SELECT user_id,stone FROM user_xiuxian WHERE xiuxian_int_cmp(stone,0,1,'stone','actor')>0 ORDER BY xiuxian_int_text(stone) COLLATE xiuxian_integer DESC LIMIT 5"
        return self._read_query(sql)

    def sign_remake(self):
        """重置签到"""
        with self._conn_lock:
            sql = f"UPDATE user_xiuxian SET is_sign=0"
            cur = self.conn.cursor()
            cur.execute(sql)
            self._commit_write()

    def beg_remake(self):
        """重置仙途奇缘"""
        with self._conn_lock:
            sql = f"UPDATE user_xiuxian SET is_beg=0"
            cur = self.conn.cursor()
            cur.execute(sql)
            self._commit_write()

    def ban_user(self, user_id):
        """将用户关进小黑屋"""
        with self._conn_lock:
            cur = self.conn.cursor()
            cur.execute("SELECT is_ban FROM user_xiuxian WHERE user_id = %s", (user_id,))
            result = cur.fetchone()
            if not result:
                return False
            if result[0] == 1:
                return False
            sql = "UPDATE user_xiuxian SET is_ban = 1 WHERE user_id = %s"
            cur.execute(sql, (user_id,))
            self._commit_write()
            return True

    def unban_user(self, user_id):
        """解除用户小黑屋状态"""
        with self._conn_lock:
            cur = self.conn.cursor()
            cur.execute("SELECT is_ban FROM user_xiuxian WHERE user_id = %s", (user_id,))
            result = cur.fetchone()
            if not result:
                return False
            if result[0] == 0:
                return False
            sql = "UPDATE user_xiuxian SET is_ban = 0 WHERE user_id = %s"
            cur.execute(sql, (user_id,))
            self._commit_write()
            return True

    def update_mixelixir_num(self, user_id):
        """增加炼丹次数"""
        with self._conn_lock:
            sql = f"UPDATE user_xiuxian SET mixelixir_num=mixelixir_num+1 WHERE user_id=%s"
            cur = self.conn.cursor()
            cur.execute(sql, (user_id,))
            self._commit_write()

    def update_user_name(self, user_id, user_name):
        """更新用户道号"""
        with self._conn_lock:
            cur = self.conn.cursor()
            get_name = f"select user_name from user_xiuxian WHERE user_name=%s"
            cur.execute(get_name, (user_name,))
            result = cur.fetchone()
            if result:
                return "已存在该道号！"
            else:
                sql = f"UPDATE user_xiuxian SET user_name=%s WHERE user_id=%s"
                cur.execute(sql, (user_name, user_id))
                self._commit_write()
                return '道友的道号更新成啦~'

    def updata_level_cd(self, user_id):
        """更新突破境界CD"""
        with self._conn_lock:
            sql = f"UPDATE user_xiuxian SET level_up_cd=%s WHERE user_id=%s"
            cur = self.conn.cursor()
            now_time = datetime.now()
            cur.execute(sql, (now_time, user_id))
            self._commit_write()

    def update_last_check_info_time(self, user_id):
        """更新查看修仙信息时间"""
        with self._conn_lock:
            sql = "UPDATE user_cd SET last_check_info_time = %s WHERE user_id = %s"
            cur = self.conn.cursor()
            now_time = datetime.now()
            cur.execute(sql, (now_time, user_id))
            self._commit_write()

    def get_last_check_info_time(self, user_id):
        """获取最后一次查看修仙信息时间"""
        sql = "SELECT last_check_info_time FROM user_cd WHERE user_id = %s"
        result = self._read_query(sql, (user_id,), one=True)
        if result and result[0]:
            return _safe_parse_dt(result[0])
        return None

    def updata_level(self, user_id, level_name):
        """更新境界"""
        with self._conn_lock:
            sql = f"UPDATE user_xiuxian SET level=%s WHERE user_id=%s"
            cur = self.conn.cursor()
            cur.execute(sql, (level_name, user_id))
            self._commit_write()

    def updata_root_level(self, user_id, level_num):
        """更新轮回等级"""
        with self._conn_lock:
            sql = f"UPDATE user_xiuxian SET root_level=root_level+%s WHERE user_id=%s"
            cur = self.conn.cursor()
            cur.execute(sql, (level_num, user_id))
            self._commit_write()

    def get_user_cd(self, user_id):
        """获取用户操作CD"""
        with self._conn_lock:
            sql = f"SELECT * FROM user_cd  WHERE user_id=%s"
            cur = self.conn.cursor()
            cur.execute(sql, (user_id,))
            result = cur.fetchone()
            if result:
                columns = [column[0] for column in cur.description]
                user_cd_dict = dict(zip(columns, result))
                return user_cd_dict
            else:
                self.insert_user_cd(user_id)
                return None

    def insert_user_cd(self, user_id) -> None:
        """添加用户至CD表"""
        with self._conn_lock:
            sql = f"INSERT INTO user_cd (user_id) VALUES (%s)"
            cur = self.conn.cursor()
            cur.execute(sql, (user_id,))
            self._commit_write()

    def create_sect(self, user_id, sect_name) -> None:
        """创建宗门"""
        with self._conn_lock:
            sql = f"INSERT INTO sects(sect_name, sect_owner, sect_scale, sect_used_stone, join_open, closed, combat_power) VALUES (%s,%s,0,0,1,0,0)"
            cur = self.conn.cursor()
            cur.execute(sql, (sect_name, user_id))
            self._commit_write()

    def update_sect_name(self, sect_id, sect_name) -> None:
        """修改宗门名称"""
        with self._conn_lock:
            cur = self.conn.cursor()
            get_sect_name = f"select sect_name from sects WHERE sect_name=%s"
            cur.execute(get_sect_name, (sect_name,))
            result = cur.fetchone()
            if result:
                return False
            else:
                sql = f"UPDATE sects SET sect_name=%s WHERE sect_id=%s"
                cur.execute(sql, (sect_name, sect_id))
                self._commit_write()
                return True

    def get_sect_info_by_qq(self, user_id):
        """通过用户qq获取宗门信息"""
        from .number_binding import normalize_sect_row

        return normalize_sect_row(
            self._read_query(
                "select * from sects WHERE sect_owner=%s",
                (user_id,),
                one=True,
                dict_row=True,
            )
        )

    def calculate_sect_combat_power(self, sect_id):
        """计算宗门战力"""
        from .number_binding import as_int_like

        members = self.get_all_users_by_sect_id(sect_id)
        total_power = 0
        for member in members:
            user_real_info = self.get_user_real_info(member['user_id'])
            if user_real_info and 'power' in user_real_info:
                total_power += as_int_like(user_real_info['power'])
        return total_power

    def update_sect_combat_power(self, sect_id):
        """更新宗门战力"""
        from .number_binding import number_count

        with self._conn_lock:
            total_power = self.calculate_sect_combat_power(sect_id)
            sql = "UPDATE sects SET combat_power = %s WHERE sect_id = %s"
            cur = self.conn.cursor()
            cur.execute(sql, (number_count(total_power), sect_id))
            self._commit_write()
            return total_power

    def combat_power_top(self):
        """宗门战力排行榜"""
        sql = "SELECT sect_id, sect_name, combat_power FROM sects WHERE sect_owner is NOT NULL ORDER BY xiuxian_int_text(combat_power) COLLATE xiuxian_integer DESC LIMIT 50"
        return self._read_query(sql)

    def get_sect_info_by_id(self, sect_id):
        """通过宗门id获取宗门信息"""
        from .number_binding import normalize_sect_row

        return normalize_sect_row(
            self._read_query(
                "select * from sects WHERE sect_id=%s",
                (sect_id,),
                one=True,
                dict_row=True,
            )
        )

    def update_usr_sect(self, user_id, usr_sect_id, usr_sect_position):
        """更新用户信息表的宗门信息字段"""
        with self._conn_lock:
            sql = f"UPDATE user_xiuxian SET sect_id=%s,sect_position=%s WHERE user_id=%s"
            cur = self.conn.cursor()
            cur.execute(sql, (usr_sect_id, usr_sect_position, user_id))
            self._commit_write()

    def update_sect_owner(self, user_id, sect_id):
        """更新宗门所有者"""
        with self._conn_lock:
            sql = f"UPDATE sects SET sect_owner=%s WHERE sect_id=%s"
            cur = self.conn.cursor()
            cur.execute(sql, (user_id, sect_id))
            self._commit_write()

    def get_highest_contrib_user_except_current(self, sect_id, current_owner_id):
        """获取指定宗门的贡献最高的人，排除当前宗主"""
        sql = """
        SELECT user_id
        FROM user_xiuxian
        WHERE sect_id = %s AND sect_position = 1 AND user_id != %s
        ORDER BY sect_contribution DESC
        LIMIT 1
        """
        return self._read_query(sql, (sect_id, current_owner_id), one=True)

    def get_highest_contrib_user(self, sect_id):
        """获取宗门中贡献最高的用户（不限职位）"""
        sql = """
        SELECT user_id 
        FROM user_xiuxian 
        WHERE sect_id = %s 
        ORDER BY sect_contribution DESC 
        LIMIT 1
        """
        return self._read_query(sql, (sect_id,), one=True)

    def update_sect_join_status(self, sect_id, status):
        """更新宗门加入状态"""
        with self._conn_lock:
            sql = f"UPDATE sects SET join_open=%s WHERE sect_id=%s"
            cur = self.conn.cursor()
            cur.execute(sql, (status, sect_id))
            self._commit_write()

    def update_sect_closed_status(self, sect_id, status):
        """更新宗门封闭状态"""
        with self._conn_lock:
            sql = f"UPDATE sects SET closed=%s WHERE sect_id=%s"
            cur = self.conn.cursor()
            cur.execute(sql, (status, sect_id))
            self._commit_write()

    def delete_sect(self, sect_id):
        """删除宗门并踢出所有成员"""
        with self._conn_lock:
            cur = self.conn.cursor()
            try:
                members_sql = "SELECT user_id FROM user_xiuxian WHERE sect_id = %s"
                cur.execute(members_sql, (sect_id,))
                members = cur.fetchall()

                if members:
                    update_sql = """
                        UPDATE user_xiuxian 
                        SET sect_id = NULL, sect_position = NULL, sect_contribution = 0 
                        WHERE sect_id = %s
                    """
                    cur.execute(update_sql, (sect_id,))
                    logger.opt(colors=True).info(f"<green>已踢出宗门 {sect_id} 的所有成员，共 {len(members)} 人</green>")

                delete_sql = "DELETE FROM sects WHERE sect_id = %s"
                cur.execute(delete_sql, (sect_id,))

                self._commit_write()
                logger.opt(colors=True).info(f"<green>宗门 {sect_id} 解散成功，已清理所有成员数据</green>")
                return True

            except Exception as e:
                self.conn.rollback()
                logger.error(f"解散宗门 {sect_id} 时发生错误: {str(e)}")
                return False

    def get_sect_name(self, sect_name):
        """通过宗门名称获取宗门ID"""
        result = self._read_query("SELECT sect_id FROM sects WHERE sect_name = %s", (sect_name,), one=True)
        if result:
            return result[0]
        return None

    def get_all_sect_id(self):
        """获取全部宗门id"""
        result = self._read_query("SELECT sect_id FROM sects")
        return result if result else None

    def get_all_user_id(self):
        """获取当前完整用户集；全服批量操作不能使用短时旧名单。"""
        result = self._read_query("SELECT user_id FROM user_xiuxian")
        if result:
            return [row[0] for row in result]
        return None

    def in_closing(self, user_id, the_type):
        """更新用户操作CD"""
        with self._conn_lock:
            now_time = None
            if the_type == 0:
                now_time = 0
            else:
                now_time = datetime.now()
            sql = "UPDATE user_cd SET type=%s,create_time=%s,scheduled_time=NULL WHERE user_id=%s"
            cur = self.conn.cursor()
            cur.execute(sql, (the_type, now_time, user_id))
            self._commit_write()

    def clear_user_type_if_match(self, user_id, the_type, create_time):
        """仅当用户仍处于同一轮状态时清理状态。"""
        with self._conn_lock:
            cur = self.conn.cursor()
            if create_time is None:
                sql = """
                    UPDATE user_cd
                    SET type=0, create_time=0, scheduled_time=NULL
                    WHERE user_id=%s AND type=%s AND create_time IS NULL
                """
                cur.execute(sql, (user_id, the_type))
            else:
                sql = """
                    UPDATE user_cd
                    SET type=0, create_time=0, scheduled_time=NULL
                    WHERE user_id=%s AND type=%s AND create_time=%s
                """
                cur.execute(sql, (user_id, the_type, create_time))
            success = cur.rowcount > 0
            self._commit_write()
            return success

    def del_exp_decimal(self, user_id, exp):
        """去浮点"""
        with self._conn_lock:
            sql = "UPDATE user_xiuxian SET exp=xiuxian_int_store(%s,'exp','actor') WHERE user_id=%s"
            cur = self.conn.cursor()
            cur.execute(sql, (int(exp), user_id))
            self._commit_write()

    @staticmethod
    def _shared_rank_snapshot(
        database_path,
        view: str,
        limit: int,
        loader,
        *,
        key_parts=(),
        dependency_databases=(),
    ):
        def load_cache_safe_rows():
            rows = loader()
            return [dict(row) if isinstance(row, dict) else tuple(row) for row in rows]

        database_path = Path(database_path).resolve()
        for _ in range(2):
            try:
                stat = database_path.stat()
                identity = (stat.st_dev, stat.st_ino)
            except OSError:
                identity = (0, 0)
            cache_key = shared_snapshot_key(
                database_path, "leaderboard_snapshot_v1", view, limit, *key_parts
            )
            generation = process_read_cache.database_generation(database_path, snapshot=True)
            rows = process_read_cache.get_or_load(
                cache_key,
                database_path=database_path,
                ttl=60 * 60,
                loader=load_cache_safe_rows,
                snapshot=True,
                dependency_databases=tuple(dependency_databases),
            )
            try:
                stat = database_path.stat()
                latest_identity = (stat.st_dev, stat.st_ino)
            except OSError:
                latest_identity = (0, 0)
            if (
                identity == latest_identity
                and generation == process_read_cache.database_generation(database_path, snapshot=True)
            ):
                return rows
        return load_cache_safe_rows()

    def realm_top(self):
        """境界排行"""
        from .game_migrations import realm_level_order_expression

        level_order = realm_level_order_expression()
        sql = f"""SELECT user_name, level, exp FROM user_xiuxian
            WHERE user_name IS NOT NULL
            ORDER BY xiuxian_int_sort_key_compact("exp") DESC,
                     {level_order} ASC
            LIMIT 50"""
        return XiuxianDateManage._shared_rank_snapshot(
            self.database_path,
            "realm",
            50,
            lambda: self._read_query(sql),
            key_parts=(level_order,),
        )

    def stone_top(self):
        """这也是灵石排行榜"""
        sql = "SELECT user_name,stone FROM user_xiuxian WHERE user_name is NOT NULL ORDER BY xiuxian_int_sort_key_compact(\"stone\") DESC LIMIT 50"
        return XiuxianDateManage._shared_rank_snapshot(
            self.database_path, "stone", 50, lambda: self._read_query(sql)
        )

    def power_top(self):
        """战力排行榜"""
        sql = 'SELECT user_name,power FROM user_xiuxian WHERE user_name is NOT NULL ORDER BY xiuxian_int_sort_key_compact("power") DESC LIMIT 50'
        return XiuxianDateManage._shared_rank_snapshot(
            self.database_path, "power", 50, lambda: self._read_query(sql)
        )

    def scale_top(self):
        """宗门建设度排行榜"""
        sql = ("SELECT sect_id, sect_name, sect_scale FROM sects WHERE sect_owner IS NOT NULL "
               "ORDER BY xiuxian_int_sort_key_compact(sect_scale) DESC, rowid LIMIT 50")
        return XiuxianDateManage._shared_rank_snapshot(
            self.database_path, "sect-scale", 50, lambda: self._read_query(sql)
        )

    def root_top(self):
        """这是轮回排行榜"""
        sql = f"SELECT user_name,root_level FROM user_xiuxian WHERE user_name is NOT NULL ORDER BY root_level DESC LIMIT 50"
        return XiuxianDateManage._shared_rank_snapshot(
            self.database_path, "root", 50, lambda: self._read_query(sql)
        )

    def get_all_sects(self):
        """获取所有宗门信息"""
        sql = f"SELECT * FROM sects WHERE sect_owner is NOT NULL"
        return self._read_query(sql, dict_row=True)

    def get_all_sects_with_member_count(self):
        """获取所有宗门及其各个宗门成员数"""
        return self._read_query("""
            SELECT s.sect_id, s.sect_name, s.sect_scale, (SELECT user_name FROM user_xiuxian WHERE user_id = s.sect_owner) as user_name, COUNT(ux.user_id) as member_count
            FROM sects s
            LEFT JOIN user_xiuxian ux ON s.sect_id = ux.sect_id
            GROUP BY s.sect_id
        """)

    def update_user_is_beg(self, user_id, is_beg):
        """更新用户的最后奇缘时间"""
        with self._conn_lock:
            cur = self.conn.cursor()
            sql = "UPDATE user_xiuxian SET is_beg=%s WHERE user_id=%s"
            cur.execute(sql, (is_beg, user_id))
            self._commit_write()

    def get_top1_user(self):
        """获取修为第一的用户"""
        return self._read_query(
            "select * from user_xiuxian ORDER BY xiuxian_int_text(exp) COLLATE xiuxian_integer DESC LIMIT 1",
            one=True,
            dict_row=True,
        )

    def get_realm_top1_user(self):
        """获取境界第一的用户"""
        from .game_migrations import realm_level_order_expression

        return self._read_query(
            f"""SELECT user_name, level, exp FROM user_xiuxian
                WHERE user_name IS NOT NULL
                ORDER BY xiuxian_int_sort_key_compact("exp") DESC,
                         {realm_level_order_expression()} ASC
                LIMIT 1""",
            one=True,
            dict_row=True,
        )

    def donate_update(self, sect_id, stone_num):
        """宗门捐献更新建设度及可用灵石"""
        from .number_binding import number_count

        stone_num = number_count(stone_num)
        with self._conn_lock:
            sql = f"UPDATE sects SET sect_used_stone=xiuxian_int_store(xiuxian_int_add(COALESCE(sect_used_stone,0),%s,'sect_used_stone','actor')),sect_scale=CAST(COALESCE(sect_scale,0) AS REAL)+CAST(%s AS REAL) WHERE sect_id=%s"
            cur = self.conn.cursor()
            cur.execute(sql, (stone_num, stone_num, sect_id))
            self._commit_write()

    def update_sect_used_stone(self, sect_id, sect_used_stone, key):
        """更新宗门灵石储备"""
        from .number_binding import number_count

        sect_used_stone = number_count(sect_used_stone)
        with self._conn_lock:
            cur = self.conn.cursor()
            if key == 1:
                sql = f"UPDATE sects SET sect_used_stone=xiuxian_int_store(xiuxian_int_add(COALESCE(sect_used_stone,0),%s,'sect_used_stone','actor')) WHERE sect_id=%s"
                cur.execute(sql, (sect_used_stone, sect_id))
                self._commit_write()
            elif key == 2:
                sql = f"UPDATE sects SET sect_used_stone=xiuxian_int_store(xiuxian_int_sub(COALESCE(sect_used_stone,0),%s,'sect_used_stone','actor')) WHERE sect_id=%s"
                cur.execute(sql, (sect_used_stone, sect_id))
                self._commit_write()

    def update_sect_materials(self, sect_id, sect_materials, key):
        """更新资材"""
        from .number_binding import number_count

        sect_materials = number_count(sect_materials)
        with self._conn_lock:
            cur = self.conn.cursor()
            if key == 1:
                sql = f"UPDATE sects SET sect_materials=xiuxian_int_store(xiuxian_int_add(COALESCE(sect_materials,0),%s,'sect_materials','actor')) WHERE sect_id=%s"
                cur.execute(sql, (sect_materials, sect_id))
                self._commit_write()
            elif key == 2:
                sql = f"UPDATE sects SET sect_materials=xiuxian_int_store(xiuxian_int_sub(COALESCE(sect_materials,0),%s,'sect_materials','actor')) WHERE sect_id=%s"
                cur.execute(sql, (sect_materials, sect_id))
                self._commit_write()

    def get_all_sects_id_scale(self):
        """获取所有宗门信息"""
        sql = f"SELECT sect_id, sect_scale, elixir_room_level FROM sects WHERE sect_owner is NOT NULL ORDER BY sect_scale DESC"
        return self._read_query(sql)

    def get_all_users_by_sect_id(self, sect_id):
        """获取宗门所有成员信息"""
        from .number_binding import normalize_user_row

        rows = self._read_query(
            "SELECT * FROM user_xiuxian WHERE sect_id = %s",
            (sect_id,),
            dict_row=True,
        )
        if not rows:
            return rows
        return [normalize_user_row(row) for row in rows]

    def do_work(self, user_id, the_type, sc_time=None):
        """更新用户操作CD"""
        with self._conn_lock:
            now_time = None
            if the_type == 1:
                now_time = datetime.now()
            elif the_type == 0:
                now_time = 0
            elif the_type == 2:
                now_time = datetime.now()
            elif the_type == 3:
                now_time = datetime.now()
            elif the_type == 4:
                now_time = datetime.now()

            sql = f"UPDATE user_cd SET type=%s,create_time=%s,scheduled_time=%s WHERE user_id=%s"
            cur = self.conn.cursor()
            cur.execute(sql, (the_type, now_time, sc_time, user_id))
            self._commit_write()

    def update_levelrate(self, user_id, rate):
        """更新突破成功率"""
        with self._conn_lock:
            sql = f"UPDATE user_xiuxian SET level_up_rate=%s WHERE user_id=%s"
            cur = self.conn.cursor()
            cur.execute(sql, (rate, user_id))
            self._commit_write()

    def update_user_attribute(self, user_id, hp, mp, atk):
        """更新用户HP,MP,ATK信息"""
        with self._conn_lock:
            hp = number_count(hp)
            mp = number_count(mp)
            atk = number_count(atk)
            sql = f"UPDATE user_xiuxian SET hp=%s,mp=%s,atk=%s WHERE user_id=%s"
            cur = self.conn.cursor()
            cur.execute(sql, (hp, mp, atk, user_id))
            self._commit_write()

    def update_user_hp_mp(self, user_id, hp, mp):
        """更新用户HP,MP信息"""
        with self._conn_lock:
            hp = number_count(hp)
            mp = number_count(mp)
            sql = f"UPDATE user_xiuxian SET hp=%s,mp=%s WHERE user_id=%s"
            cur = self.conn.cursor()
            cur.execute(sql, (hp, mp, user_id))
            self._commit_write()

    def update_user_sect_contribution(self, user_id, sect_contribution):
        """更新用户宗门贡献度"""
        from .number_binding import number_count

        with self._conn_lock:
            sql = f"UPDATE user_xiuxian SET sect_contribution=xiuxian_int_store(%s,'sect_contribution','actor') WHERE user_id=%s"
            cur = self.conn.cursor()
            cur.execute(sql, (number_count(sect_contribution), user_id))
            self._commit_write()

    def deduct_sect_contribution(self, user_id, contribution):
        """扣除用户宗门贡献度"""
        from .number_binding import number_count

        with self._conn_lock:
            cur = self.conn.cursor()
            sql = "UPDATE user_xiuxian SET sect_contribution=xiuxian_int_store(xiuxian_int_sub(COALESCE(sect_contribution,0),%s,'sect_contribution','actor')) WHERE user_id=%s"
            cur.execute(sql, (number_count(contribution), user_id))
            self._commit_write()

    def update_user_hp(self, user_id):
        """重置用户hp,mp信息"""
        with self._conn_lock:
            sql = f"UPDATE user_xiuxian SET hp=exp/2,mp=exp,atk=exp/10 WHERE user_id=%s"
            cur = self.conn.cursor()
            cur.execute(sql, (user_id,))
            self._commit_write()

    def restate(self, user_id=None):
        """重置所有用户状态或重置对应人状态"""
        with self._conn_lock:
            if user_id is None:
                sql = f"UPDATE user_xiuxian SET hp=exp/2,mp=exp,atk=exp/10"
                cur = self.conn.cursor()
                cur.execute(sql)
                self._commit_write()
            else:
                sql = f"UPDATE user_xiuxian SET hp=exp/2,mp=exp,atk=exp/10 WHERE user_id=%s"
                cur = self.conn.cursor()
                cur.execute(sql, (user_id,))
                self._commit_write()

    def get_back_msg(self, user_id, *, goods_types=None, compact=False):
        """获取实时正库存；展示/配方读取可限制类型与固定字段。"""
        if goods_types is not None:
            if isinstance(goods_types, str):
                raise ValueError("goods_types must be a collection of supported inventory types")
            goods_types = tuple(dict.fromkeys(goods_types))
            if any(kind not in {"丹药", "药材", "装备", "炼丹炉"} for kind in goods_types):
                raise ValueError("unsupported inventory projection type")
            if not goods_types:
                return []
        sql = ("SELECT goods_id,goods_name,goods_type,goods_num,bind_num,state FROM back "
               "WHERE user_id=%s and goods_num >= 1" if compact or goods_types is not None else
               "SELECT * FROM back WHERE user_id=%s and goods_num >= 1")
        params = (user_id,)
        if goods_types is not None:
            # Match Python's exact type equality even on legacy NOCASE columns.
            sql += " AND goods_type COLLATE BINARY IN (" + ",".join("%s" for _ in goods_types) + ")"
            params += goods_types
        result = self._read_query(sql, params, dict_row=True)
        return result or []

    def check_and_adjust_goods_quantity(self):
        """检查并调整背包表中的物品数量和物品名称"""
        with self._conn_lock:
            cur = self.conn.cursor()
            sql = "SELECT user_id, goods_id, goods_num, bind_num, goods_name FROM back"
            cur.execute(sql)
            results = cur.fetchall()

            processed_goods = ""
            items = Items()
            for row in results:
                user_id, goods_id, goods_num, bind_num, goods_name = row
                if goods_num > XiuConfig().max_goods_num:
                    new_goods_num = XiuConfig().max_goods_num
                    sql_update = f"UPDATE back SET goods_num=%s WHERE user_id=%s AND goods_id=%s"
                    cur.execute(sql_update, (new_goods_num, user_id, goods_id))
                    logger.opt(colors=True).info(f"<green>用户 {user_id} 的物品 {goods_name} 的数量已调整为 {new_goods_num}</green>")
                    processed_goods += f"{user_id} 的 {goods_name} 数量异常{goods_num}\n"

                if bind_num > XiuConfig().max_goods_num:
                    new_bind_num = XiuConfig().max_goods_num
                    sql_update = f"UPDATE back SET bind_num=%s WHERE user_id=%s AND goods_id=%s"
                    cur.execute(sql_update, (new_bind_num, user_id, goods_id))
                    logger.opt(colors=True).info(f"<green>用户 {user_id} 的物品 {goods_name} 的绑定数量已调整为 {new_bind_num}</green>")
                    processed_goods += f"{user_id} 的 {goods_name} 绑定数量异常{bind_num}\n"

                try:
                    item_info = items.get_data_by_item_id(int(goods_id))
                except Exception:
                    item_info = None

                if item_info:
                    current_name = item_info.get("name")
                    if current_name and goods_name != current_name:
                        sql_update = "UPDATE back SET goods_name=%s WHERE user_id=%s AND goods_id=%s"
                        cur.execute(sql_update, (current_name, user_id, goods_id))
                        logger.opt(colors=True).info(
                            f"<green>用户 {user_id} 的物品ID {goods_id} 名称已由 {goods_name} 修正为 {current_name}</green>"
                        )
                        processed_goods += f"{user_id} 的物品ID {goods_id} 名称异常：{goods_name} -> {current_name}\n"

            self._commit_write()
            if not processed_goods:
                return "无"
            return processed_goods

    def goods_num(self, user_id, goods_id, num_type=None):
        """判断用户物品数量"""
        result = self._read_query(
            "SELECT goods_num, bind_num, state FROM back WHERE user_id=%s and goods_id=%s",
            (user_id, goods_id),
            one=True,
        )
        if result:
            goods_num = result[0]
            bind_num = result[1]
            state = result[2]
            if num_type == 'bind':
                return bind_num
            elif num_type == 'trade':
                return goods_num - bind_num - state
            else:
                return goods_num
        return 0

    def goods_max_num(self, goods_id):
        """返回物品的总数量"""
        result = self._read_query("SELECT SUM(goods_num) FROM back WHERE goods_id=%s", (goods_id,), one=True)
        if result and result[0] is not None:
            return result[0]
        return 0

    def goods_max_nums(self, goods_ids):
        """Read requested global holdings in one live snapshot, without a cache."""
        requested = list(dict.fromkeys(goods_ids))
        if not requested:
            return {}
        totals = {}
        with self._repository_read_connection() as conn:
            try:
                conn.execute("BEGIN")
                for start in range(0, len(requested), 400):
                    chunk = requested[start:start + 400]
                    # Preserve each requested key, including numeric-affinity aliases.
                    values = ",".join(f"({index},%s)" for index in range(len(chunk)))
                    rows = conn.execute(
                        "SELECT requested.column1,SUM(back.goods_num) "
                        "FROM (VALUES " + values + ") AS requested "
                        "LEFT JOIN back ON back.goods_id=requested.column2 "
                        "GROUP BY requested.column1 ORDER BY requested.column1",
                        tuple(chunk),
                    ).fetchall()
                    for ordinal, total in rows:
                        totals[chunk[ordinal]] = total if total is not None else 0
            finally:
                conn.rollback()
        return totals

    def unbind_item(self, user_id, goods_id, quantity=1):
        """解绑物品，减少绑定数量"""
        with self._business_lock, self._conn_lock:
            try:
                cur = self.conn.cursor()
                sql = "SELECT goods_num, bind_num FROM back WHERE user_id=%s AND goods_id=%s"
                cur.execute(sql, (user_id, goods_id))
                result = cur.fetchone()

                if not result:
                    return False

                current_goods_num = result[0]
                current_bind_num = result[1]

                if current_bind_num < quantity:
                    return False

                new_bind_num = current_bind_num - quantity
                new_bind_num = max(0, new_bind_num)

                update_sql = "UPDATE back SET bind_num=%s, update_time=%s WHERE user_id=%s AND goods_id=%s"
                now_time = datetime.now()
                cur.execute(update_sql, (new_bind_num, now_time, user_id, goods_id))
                self._commit_write()

                return True

            except Exception as e:
                logger.error(f"解绑物品时发生错误: {str(e)}")
                self.conn.rollback()
                return False

    def get_all_user_exp(self, level):
        """查询所有对应大境界玩家的修为"""
        return self._read_query("SELECT exp FROM user_xiuxian WHERE level like %s", (f"{level}%",))

    def update_user_atkpractice(self, user_id, atkpractice):
        """更新用户攻击修炼等级"""
        with self._conn_lock:
            sql = f"UPDATE user_xiuxian SET atkpractice={atkpractice} WHERE user_id=%s"
            cur = self.conn.cursor()
            cur.execute(sql, (user_id,))
            self._commit_write()

    def update_user_hppractice(self, user_id, hppractice):
        """更新用户元血修炼等级"""
        with self._conn_lock:
            sql = f"UPDATE user_xiuxian SET hppractice={hppractice} WHERE user_id=%s"
            cur = self.conn.cursor()
            cur.execute(sql, (user_id,))
            self._commit_write()

    def update_user_mppractice(self, user_id, mppractice):
        """更新用户灵海修炼等级"""
        with self._conn_lock:
            sql = f"UPDATE user_xiuxian SET mppractice={mppractice} WHERE user_id=%s"
            cur = self.conn.cursor()
            cur.execute(sql, (user_id,))
            self._commit_write()

    def update_user_sect_task(self, user_id, sect_task):
        """更新用户宗门任务次数"""
        with self._conn_lock:
            sql = f"UPDATE user_xiuxian SET sect_task=sect_task+%s WHERE user_id=%s"
            cur = self.conn.cursor()
            cur.execute(sql, (sect_task, user_id))
            self._commit_write()

    def sect_task_reset(self):
        """重置宗门任务次数"""
        with self._conn_lock:
            sql = f"UPDATE user_xiuxian SET sect_task=0"
            cur = self.conn.cursor()
            cur.execute(sql)
            self._commit_write()

    def update_sect_scale_and_used_stone(self, sect_id, sect_used_stone, sect_scale):
        """更新宗门灵石、建设度"""
        with self._conn_lock:
            sql = f"UPDATE sects SET sect_used_stone=xiuxian_int_store(%s,'sect_used_stone','actor'),sect_scale=%s WHERE sect_id=%s"
            cur = self.conn.cursor()
            cur.execute(sql, (sect_used_stone, sect_scale, sect_id))
            self._commit_write()

    def update_sect_elixir_room_level(self, sect_id, level):
        """更新宗门丹房等级"""
        with self._conn_lock:
            sql = f"UPDATE sects SET elixir_room_level=%s WHERE sect_id=%s"
            cur = self.conn.cursor()
            cur.execute(sql, (level, sect_id))
            self._commit_write()

    def update_sect_fairyland(self, sect_id, level):
        """更新宗门炼体堂等级"""
        with self._conn_lock:
            sql = f"UPDATE sects SET sect_fairyland=%s WHERE sect_id=%s"
            cur = self.conn.cursor()
            cur.execute(sql, (level, sect_id))
            self._commit_write()

    def update_user_sect_elixir_get_num(self, user_id):
        """更新用户每日领取丹药领取次数"""
        with self._conn_lock:
            sql = f"UPDATE user_xiuxian SET sect_elixir_get=1 WHERE user_id=%s"
            cur = self.conn.cursor()
            cur.execute(sql, (user_id,))
            self._commit_write()

    def sect_elixir_get_num_reset(self):
        """重置宗门丹药领取次数"""
        with self._conn_lock:
            sql = f"UPDATE user_xiuxian SET sect_elixir_get=0"
            cur = self.conn.cursor()
            cur.execute(sql)
            self._commit_write()

    def update_sect_mainbuff(self, sect_id, mainbuffid):
        """更新宗门当前的主修功法"""
        with self._conn_lock:
            sql = f"UPDATE sects SET mainbuff=%s WHERE sect_id=%s"
            cur = self.conn.cursor()
            cur.execute(sql, (mainbuffid, sect_id))
            self._commit_write()

    def update_sect_secbuff(self, sect_id, secbuffid):
        """更新宗门当前的神通"""
        with self._conn_lock:
            sql = f"UPDATE sects SET secbuff=%s WHERE sect_id=%s"
            cur = self.conn.cursor()
            cur.execute(sql, (secbuffid, sect_id))
            self._commit_write()

    def initialize_user_buff_info(self, user_id):
        """初始化用户buff信息"""
        with self._conn_lock:
            sql = f"INSERT INTO BuffInfo (user_id,main_buff,sec_buff,effect1_buff,effect2_buff,faqi_buff,fabao_weapon) VALUES (%s,0,0,0,0,0,0)"
            cur = self.conn.cursor()
            cur.execute(sql, (user_id,))
            self._commit_write()

    def get_user_buff_info(self, user_id):
        """获取用户buff信息"""
        return self._read_query(
            "select * from BuffInfo WHERE user_id =%s",
            (user_id,),
            one=True,
            dict_row=True,
        )

    def updata_user_main_buff(self, user_id, id):
        """更新用户主功法信息"""
        with self._conn_lock:
            sql = f"UPDATE BuffInfo SET main_buff = %s WHERE user_id = %s"
            cur = self.conn.cursor()
            cur.execute(sql, (id, user_id,))
            self._commit_write()

    def updata_user_sub_buff(self, user_id, id):
        """更新用户辅修功法信息"""
        with self._conn_lock:
            sql = f"UPDATE BuffInfo SET sub_buff = %s WHERE user_id = %s"
            cur = self.conn.cursor()
            cur.execute(sql, (id, user_id,))
            self._commit_write()

    def updata_user_sec_buff(self, user_id, id):
        """更新用户副功法信息"""
        with self._conn_lock:
            sql = f"UPDATE BuffInfo SET sec_buff = %s WHERE user_id = %s"
            cur = self.conn.cursor()
            cur.execute(sql, (id, user_id,))
            self._commit_write()

    def updata_user_effect1_buff(self, user_id, id):
        """更新用户身法信息"""
        with self._conn_lock:
            sql = f"UPDATE BuffInfo SET effect1_buff = %s WHERE user_id = %s"
            cur = self.conn.cursor()
            cur.execute(sql, (id, user_id,))
            self._commit_write()

    def updata_user_effect2_buff(self, user_id, id):
        """更新用户瞳术信息"""
        with self._conn_lock:
            sql = f"UPDATE BuffInfo SET effect2_buff = %s WHERE user_id = %s"
            cur = self.conn.cursor()
            cur.execute(sql, (id, user_id,))
            self._commit_write()

    def updata_user_faqi_buff(self, user_id, id):
        """更新用户法器信息"""
        with self._conn_lock:
            sql = f"UPDATE BuffInfo SET faqi_buff = %s WHERE user_id = %s"
            cur = self.conn.cursor()
            cur.execute(sql, (id, user_id,))
            self._commit_write()

    def updata_user_fabao_weapon(self, user_id, id):
        """更新用户法宝信息"""
        with self._conn_lock:
            sql = f"UPDATE BuffInfo SET fabao_weapon = %s WHERE user_id = %s"
            cur = self.conn.cursor()
            cur.execute(sql, (id, user_id,))
            self._commit_write()

    def updata_user_armor_buff(self, user_id, id):
        """更新用户防具信息"""
        with self._conn_lock:
            sql = f"UPDATE BuffInfo SET armor_buff = %s WHERE user_id = %s"
            cur = self.conn.cursor()
            cur.execute(sql, (id, user_id,))
            self._commit_write()

    def updata_user_atk_buff(self, user_id, buff):
        """更新用户永久攻击buff信息"""
        with self._conn_lock:
            sql = f"UPDATE BuffInfo SET atk_buff=atk_buff+%s WHERE user_id = %s"
            cur = self.conn.cursor()
            cur.execute(sql, (buff, user_id,))
            self._commit_write()

    def updata_user_blessed_spot(self, user_id, blessed_spot):
        """更新用户洞天福地等级"""
        with self._conn_lock:
            sql = f"UPDATE BuffInfo SET blessed_spot=%s WHERE user_id = %s"
            cur = self.conn.cursor()
            cur.execute(sql, (blessed_spot, user_id,))
            self._commit_write()

    def update_user_blessed_spot_flag(self, user_id):
        """更新用户洞天福地是否开启"""
        with self._conn_lock:
            sql = f"UPDATE user_xiuxian SET blessed_spot_flag=1 WHERE user_id=%s"
            cur = self.conn.cursor()
            cur.execute(sql, (user_id,))
            self._commit_write()

    def update_user_blessed_spot_name(self, user_id, blessed_spot_name):
        """更新用户洞天福地的名字"""
        with self._conn_lock:
            sql = f"UPDATE user_xiuxian SET blessed_spot_name=%s WHERE user_id=%s"
            cur = self.conn.cursor()
            cur.execute(sql, (blessed_spot_name, user_id,))
            self._commit_write()

    def day_num_reset(self):
        """重置丹药每日使用次数"""
        with self._conn_lock:
            sql = f"UPDATE back SET day_num=0 where goods_type='丹药'"
            cur = self.conn.cursor()
            cur.execute(sql)
            self._commit_write()

    def mixelixir_num_reset(self):
        """重置每日炼丹次数"""
        with self._conn_lock:
            sql = f"UPDATE user_xiuxian SET mixelixir_num=0"
            cur = self.conn.cursor()
            cur.execute(sql)
            self._commit_write()

    def reset_work_num(self, count):
        """重置用户悬赏令刷新次数"""
        with self._conn_lock:
            sql = f"UPDATE user_xiuxian SET work_num=%s"
            cur = self.conn.cursor()
            cur.execute(sql, (count,))
            self._commit_write()

    def get_work_num(self, user_id):
        """获取用户悬赏令刷新次数"""
        result = self._read_query("SELECT work_num FROM user_xiuxian WHERE user_id=%s", (user_id,), one=True)
        if result:
            return result[0]
        return None

    def update_work_num(self, user_id, work_num):
        with self._conn_lock:
            sql = f"UPDATE user_xiuxian SET work_num=%s WHERE user_id=%s"
            cur = self.conn.cursor()
            cur.execute(sql, (work_num, user_id,))
            self._commit_write()

    def send_back(self, user_id, goods_id, goods_name, goods_type, goods_num, bind_flag=0, log_context=None):
        """插入物品至背包"""
        with self._conn_lock:
            now_time = datetime.now()
            max_goods_num = int(XiuConfig().max_goods_num)
            goods_num = min(abs(int(goods_num)), max_goods_num)
            bind_flag = 1 if int(bind_flag) == 1 else 0
            bind_num = goods_num if bind_flag == 1 else 0
            user_id = str(user_id)
            goods_id = int(goods_id)

            actual_add = goods_num
            if log_context:
                cur = self.conn.cursor()
                cur.execute(
                    "SELECT goods_num FROM back WHERE user_id=%s AND goods_id=%s",
                    (user_id, goods_id),
                )
                row = cur.fetchone()
                current_num = int(row[0] or 0) if row else 0
                actual_add = min(goods_num, max(max_goods_num - current_num, 0))

            sql = """
                INSERT INTO back (
                    user_id, goods_id, goods_name, goods_type, goods_num,
                    create_time, update_time, bind_num
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (user_id, goods_id) DO UPDATE
                SET goods_name = EXCLUDED.goods_name,
                    goods_type = EXCLUDED.goods_type,
                    update_time = EXCLUDED.update_time,
                    goods_num = LEAST(COALESCE(back.goods_num, 0) + EXCLUDED.goods_num, %s),
                    bind_num = CASE
                        WHEN %s = 1 THEN
                            LEAST(
                                COALESCE(back.bind_num, 0) + EXCLUDED.goods_num,
                                LEAST(COALESCE(back.goods_num, 0) + EXCLUDED.goods_num, %s),
                                %s
                            )
                        ELSE
                            LEAST(
                                COALESCE(back.bind_num, 0),
                                LEAST(COALESCE(back.goods_num, 0) + EXCLUDED.goods_num, %s)
                            )
                    END
            """
            cur = self.conn.cursor()
            cur.execute(
                sql,
                (
                    user_id, goods_id, goods_name, goods_type, goods_num,
                    now_time, now_time, bind_num,
                    max_goods_num, bind_flag, max_goods_num, max_goods_num, max_goods_num,
                ),
            )
            self._commit_write()
            if log_context and actual_add > 0:
                self._safe_log_economy_context(
                    log_context,
                    user_id=user_id,
                    default_action="item_add",
                    item_delta=[
                        {
                            "id": goods_id,
                            "name": goods_name,
                            "type": goods_type,
                            "amount": actual_add,
                            "bind_flag": bind_flag,
                        }
                    ],
                    detail={
                        "asset": "item",
                        "method": "send_back",
                        "requested_amount": goods_num,
                    },
                )

    def update_back_j(self, user_id, goods_id, num=1, use_key=0, log_context=None):
        """使用物品"""
        with self._conn_lock:
            num = abs(int(num))
            user_id = str(user_id)
            goods_id = int(goods_id)
            if num <= 0:
                return

            now_time = datetime.now()
            actual_cost = 0
            goods_name = ""
            goods_type = ""
            if log_context:
                cur = self.conn.cursor()
                cur.execute(
                    "SELECT goods_name, goods_type, goods_num FROM back WHERE user_id=%s AND goods_id=%s",
                    (user_id, goods_id),
                )
                row = cur.fetchone()
                if row:
                    goods_name = row[0] or ""
                    goods_type = row[1] or ""
                    actual_cost = min(int(row[2] or 0), num)
            sql_str = """
                UPDATE back
                SET update_time=%s,
                    action_time=%s,
                    day_num = CASE
                        WHEN goods_type = '丹药' AND %s = 1
                        THEN COALESCE(day_num, 0) + LEAST(COALESCE(goods_num, 0), %s)
                        ELSE COALESCE(day_num, 0)
                    END,
                    all_num = CASE
                        WHEN goods_type = '丹药' AND %s = 1
                        THEN COALESCE(all_num, 0) + LEAST(COALESCE(goods_num, 0), %s)
                        ELSE COALESCE(all_num, 0)
                    END,
                    goods_num = GREATEST(COALESCE(goods_num, 0) - %s, 0),
                    bind_num = CASE
                        WHEN GREATEST(COALESCE(goods_num, 0) - %s, 0) = 0 THEN 0
                        ELSE LEAST(
                            CASE
                                WHEN COALESCE(bind_num, 0) >= LEAST(COALESCE(goods_num, 0), %s)
                                THEN COALESCE(bind_num, 0) - LEAST(COALESCE(goods_num, 0), %s)
                                ELSE COALESCE(bind_num, 0)
                            END,
                            GREATEST(COALESCE(goods_num, 0) - %s, 0)
                        )
                    END
                WHERE user_id=%s AND goods_id=%s AND COALESCE(goods_num, 0) > 0
            """
            cur = self.conn.cursor()
            cur.execute(
                sql_str,
                (
                    now_time, now_time,
                    int(use_key), num,
                    int(use_key), num,
                    num, num, num, num, num,
                    user_id, goods_id,
                ),
            )
            self._commit_write()
            if log_context and actual_cost > 0:
                self._safe_log_economy_context(
                    log_context,
                    user_id=user_id,
                    default_action="item_cost",
                    item_delta=[
                        {
                            "id": goods_id,
                            "name": goods_name,
                            "type": goods_type,
                            "amount": -actual_cost,
                            "use_key": int(use_key),
                        }
                    ],
                    detail={
                        "asset": "item",
                        "method": "update_back_j",
                        "requested_amount": num,
                    },
                )

    def spend_stone_and_consume_trade_items(self, user_id, stone_cost=0, consume_items=None, log_context=None):
        """原子扣除灵石和可交易物品，失败时不改变数据。"""
        user_id = str(user_id)
        stone_cost = abs(int(stone_cost or 0))
        consume_items = consume_items or []

        normalized_items = {}
        for goods_id, num in consume_items:
            goods_id = int(goods_id)
            num = abs(int(num))
            if num <= 0:
                continue
            normalized_items[goods_id] = normalized_items.get(goods_id, 0) + num

        if stone_cost <= 0 and not normalized_items:
            return True

        with self._business_lock, self._conn_lock:
            cur = self.conn.cursor()
            try:
                item_log_info = {}
                if log_context and normalized_items:
                    for goods_id in normalized_items:
                        cur.execute(
                            "SELECT goods_name, goods_type FROM back WHERE user_id=%s AND goods_id=%s",
                            (user_id, goods_id),
                        )
                        row = cur.fetchone()
                        item_log_info[goods_id] = {
                            "name": row[0] if row else "",
                            "type": row[1] if row else "",
                        }

                if stone_cost > 0:
                    cur.execute(
                        "UPDATE user_xiuxian SET stone=xiuxian_int_store(xiuxian_int_sub(COALESCE(stone,0),%s,'stone','actor')) WHERE user_id=%s AND xiuxian_int_cmp(COALESCE(stone, 0),%s,1,'stone','actor')>=0",
                        (stone_cost, user_id, stone_cost),
                    )
                    if cur.rowcount <= 0:
                        self.conn.rollback()
                        return False

                now_time = datetime.now()
                for goods_id, num in normalized_items.items():
                    cur.execute(
                        """
                        UPDATE back
                        SET goods_num=COALESCE(goods_num, 0)-%s,
                            update_time=%s,
                            action_time=%s
                        WHERE user_id=%s
                          AND goods_id=%s
                          AND COALESCE(goods_num, 0)-COALESCE(bind_num, 0)-COALESCE(state, 0) >= %s
                        """,
                        (num, now_time, now_time, user_id, goods_id, num),
                    )
                    if cur.rowcount <= 0:
                        self.conn.rollback()
                        return False

                self._commit_write()
                if log_context:
                    item_delta = []
                    for goods_id, num in normalized_items.items():
                        item_info = item_log_info.get(goods_id, {})
                        item_delta.append(
                            {
                                "id": goods_id,
                                "name": item_info.get("name", ""),
                                "type": item_info.get("type", ""),
                                "amount": -num,
                            }
                        )
                    self._safe_log_economy_context(
                        log_context,
                        user_id=user_id,
                        default_action="trade_consume",
                        stone_delta=-stone_cost,
                        item_delta=item_delta,
                        detail={
                            "asset": "stone_and_trade_item",
                            "method": "spend_stone_and_consume_trade_items",
                            "stone_cost": stone_cost,
                        },
                    )
                return True
            except Exception:
                self.conn.rollback()
                raise

    def consume_trade_item(self, user_id, goods_id, num=1):
        """扣除非绑定且未装备的可交易物品。"""
        return self.spend_stone_and_consume_trade_items(user_id, 0, [(goods_id, num)])

    def alchemy_items(self, user_id, reward_stone=0, consume_items=None):
        """炼金扣除物品并增加灵石；允许扣绑定物品，但保留 state 占用数量。"""
        user_id = str(user_id)
        reward_stone = abs(int(reward_stone or 0))
        consume_items = consume_items or []

        normalized_items = {}
        for goods_id, num in consume_items:
            goods_id = int(goods_id)
            num = abs(int(num))
            if num <= 0:
                continue
            normalized_items[goods_id] = normalized_items.get(goods_id, 0) + num

        if reward_stone <= 0 or not normalized_items:
            return False

        with self._business_lock, self._conn_lock:
            cur = self.conn.cursor()
            try:
                now_time = datetime.now()
                for goods_id, num in normalized_items.items():
                    cur.execute(
                        """
                        UPDATE back
                        SET goods_num=COALESCE(goods_num, 0)-%s,
                            bind_num=LEAST(
                                COALESCE(bind_num, 0),
                                GREATEST(COALESCE(goods_num, 0)-%s, 0)
                            ),
                            update_time=%s,
                            action_time=%s
                        WHERE user_id=%s
                          AND goods_id=%s
                          AND COALESCE(goods_num, 0)-COALESCE(state, 0) >= %s
                        """,
                        (num, num, now_time, now_time, user_id, goods_id, num),
                    )
                    if cur.rowcount <= 0:
                        self.conn.rollback()
                        return False

                cur.execute(
                    "UPDATE user_xiuxian SET stone=xiuxian_int_store(xiuxian_int_add(COALESCE(stone,0),%s,'stone','actor')) WHERE user_id=%s",
                    (reward_stone, user_id),
                )
                if cur.rowcount <= 0:
                    self.conn.rollback()
                    return False

                self._commit_write()
                return True
            except Exception:
                self.conn.rollback()
                raise

    def get_item_by_good_id_and_user_id(self, user_id, goods_id):
        """根据物品id、用户id获取物品信息"""
        with self._conn_lock:
            sql = "select * from back WHERE user_id=%s and goods_id=%s"
            cur = self.conn.cursor()
            cur.execute(sql, (str(user_id), int(goods_id)))
            result = cur.fetchone()
            if not result:
                return None

            columns = [column[0] for column in cur.description]
            item_dict = dict(zip(columns, result))
            return item_dict

    def update_back_equipment(self, sql_str, params=None):
        with self._conn_lock:
            cur = self.conn.cursor()
            if isinstance(sql_str, tuple) and params is None:
                sql_str, params = sql_str
            if params is not None:
                cur.execute(sql_str, params)
            else:
                cur.execute(sql_str)
            self._commit_write()

    def reset_user_drug_resistance(self, user_id):
        """重置用户耐药性"""
        with self._conn_lock:
            sql = "UPDATE back SET all_num=0 WHERE goods_type='丹药' AND user_id=%s"
            cur = self.conn.cursor()
            cur.execute(sql, (str(user_id),))
            self._commit_write()

    def _ensure_puppet_column(self):
        """确保 user_xiuxian 表中存在 puppet_status 字段，没有就创建"""
        with self._conn_lock:
            cur = self.conn.cursor()
            if not self.conn.column_exists("user_xiuxian", "puppet_status"):
                cur.execute("ALTER TABLE user_xiuxian ADD COLUMN puppet_status INTEGER DEFAULT 0")
                self._commit_write()

    def check_puppet_status(self, user_id):
        """查询灵田傀儡状态，没有字段会自动创建"""
        with self._conn_lock:
            self._ensure_puppet_column()
            sql = "SELECT puppet_status FROM user_xiuxian WHERE user_id=%s"
            cur = self.conn.cursor()
            cur.execute(sql, (user_id,))
            result = cur.fetchone()
            if not result:
                return 0
            return result[0]

    def set_puppet_status(self, user_id, status):
        """设置灵田傀儡状态 status: 0关闭 1开启"""
        with self._conn_lock:
            self._ensure_puppet_column()
            sql = "UPDATE user_xiuxian SET puppet_status=%s WHERE user_id=%s"
            cur = self.conn.cursor()
            cur.execute(sql, (status, user_id))
            self._commit_write()

    def get_all_enabled_puppets(self):
        """获取所有开启灵田傀儡的玩家 user_id 列表"""
        with self._conn_lock:
            self._ensure_puppet_column()
            sql = "SELECT user_id FROM user_xiuxian WHERE puppet_status=1"
            cur = self.conn.cursor()
            cur.execute(sql)
            rows = cur.fetchall()
            return [r[0] for r in rows]


# 这里是交易数据部分
class TradeDataManager:
    global trade_num
    _instance = {}
    _has_init = {}

    def __new__(cls):
        if cls._instance.get(trade_num) is None:
            cls._instance[trade_num] = super(TradeDataManager, cls).__new__(cls)
        return cls._instance[trade_num]

    def __init__(self):
        if not self._has_init.get(trade_num):
            self._has_init[trade_num] = True
            self.database_path = DATABASE
            self.trade_db_path = self.database_path / "trade.db"
            self.conn = db_backend.connect(self.trade_db_path, check_same_thread=False)
            self._conn_lock = threading.RLock()
            self.lock = self._conn_lock
            self._business_lock = threading.RLock()
            self._check_data()

    def _commit_write(self, conn=None):
        (conn or self.conn).commit()

    def _check_data(self):
        """检查数据完整性"""
        with self._conn_lock:
            c = self.conn.cursor()

            # 仙肆商品表
            c.execute("""
                CREATE TABLE IF NOT EXISTS xianshi_item (
                    id TEXT PRIMARY KEY,
                    user_id TEXT,
                    goods_id INTEGER,
                    name TEXT,
                    type TEXT,
                    price INTEGER,
                    quantity INTEGER
                )
            """)

            # 鬼市订单表（item_type: qiugou/baitan；兼容历史中文）
            c.execute("""
                CREATE TABLE IF NOT EXISTS guishi_item (
                    id TEXT PRIMARY KEY,
                    user_id TEXT,
                    item_id INTEGER,
                    item_name TEXT,
                    item_type TEXT,
                    price INTEGER,
                    quantity INTEGER,
                    filled_quantity INTEGER DEFAULT 0
                )
            """)

            # 鬼市账户（灵石+暂存物品）
            c.execute("""
                CREATE TABLE IF NOT EXISTS guishi_info (
                    user_id TEXT PRIMARY KEY,
                    stored_stone INTEGER DEFAULT 0,
                    items TEXT DEFAULT '{}'
                )
            """)

            # 玩家拍卖等待区
            c.execute("""
                CREATE TABLE IF NOT EXISTS auction_player_upload (
                    user_id TEXT NOT NULL,
                    item_id INTEGER NOT NULL,
                    item_name TEXT NOT NULL,
                    start_price INTEGER NOT NULL,
                    user_name TEXT NOT NULL,
                    PRIMARY KEY (user_id, item_id)
                )
            """)

            # 当前拍卖表
            c.execute("""
                CREATE TABLE IF NOT EXISTS auction_current (
                    id TEXT PRIMARY KEY,
                    item_id INTEGER NOT NULL,
                    name TEXT NOT NULL,
                    start_price INTEGER NOT NULL,
                    current_price INTEGER NOT NULL,
                    seller_id TEXT NOT NULL,
                    seller_name TEXT NOT NULL,
                    bids TEXT DEFAULT '{}',
                    bid_times TEXT DEFAULT '{}',
                    is_system INTEGER DEFAULT 0,
                    last_bid_time REAL DEFAULT NULL
                )
            """)

            # 拍卖历史
            c.execute("""
                CREATE TABLE IF NOT EXISTS auction_history (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    auction_id TEXT NOT NULL,
                    item_id INTEGER NOT NULL,
                    item_name TEXT NOT NULL,
                    start_price INTEGER NOT NULL,
                    final_price INTEGER,
                    seller_id TEXT NOT NULL,
                    seller_name TEXT NOT NULL,
                    winner_id TEXT,
                    winner_name TEXT,
                    status TEXT NOT NULL,
                    fee INTEGER,
                    seller_earnings INTEGER,
                    start_time REAL NOT NULL,
                    end_time REAL NOT NULL
                )
            """)
            self._commit_write()

    def total_goods_quantity(self):
        """获取全部仙肆物品总数（不含系统无限）"""
        with self._conn_lock:
            cur = self.conn.cursor()
            sql = """
                SELECT SUM(quantity) AS total_quantity
                FROM (
                    SELECT quantity FROM xianshi_item WHERE user_id != '0' AND quantity > 0
                    UNION ALL
                    SELECT quantity FROM guishi_item WHERE user_id != '0' AND (item_type='baitan' OR item_type='摆摊') AND quantity > 0
                )
            """
            cur.execute(sql)
            result = cur.fetchone()
            return int(result[0]) if result and result[0] is not None else 0

    def generate_unique_id(self, table_name):
        """生成唯一ID（字符串）"""
        with self._conn_lock:
            cur = self.conn.cursor()
            for _ in range(200):
                first = str(random.randint(1, 9))
                rest = ''.join(random.choices(string.digits, k=random.randint(7, 11)))
                uid = first + rest
                cur.execute(f"SELECT 1 FROM {table_name} WHERE id = %s", (uid,))
                if not cur.fetchone():
                    return uid
            return f"{int(time.time() * 1000)}{random.randint(100, 999)}"

    # ======== 仙肆 ========

    def add_xianshi_item(self, user_id, goods_id, name, type, price, quantity):
        with self._conn_lock:
            unique_id = self.generate_unique_id("xianshi_item")
            sql = """
                INSERT INTO xianshi_item (id, user_id, goods_id, name, type, price, quantity)
                VALUES(%s,%s,%s,%s,%s,xiuxian_int_store(%s,'stone','actor'),%s)
            """
            self.conn.execute(
                sql,
                (str(unique_id), str(user_id), int(goods_id), str(name), str(type), int(price), int(quantity))
            )
            self._commit_write()

    def remove_xianshi_item(self, item_id, quantity=1):
        """
        删除仙肆物品：
        - quantity == -1 视为系统无限库存，不删除
        - 库存小于等于购买数量时删除记录
        - 库存大于购买数量时减少对应数量
        """
        with self._conn_lock:
            quantity = abs(int(quantity))
            if quantity <= 0:
                return True
            cur = self.conn.cursor()
            cur.execute("SELECT quantity FROM xianshi_item WHERE id = %s", (str(item_id),))
            row = cur.fetchone()
            if not row:
                return False

            qty = int(row[0])
            if qty == -1:
                return True
            if qty < quantity:
                return False
            if qty <= quantity:
                self.conn.execute("DELETE FROM xianshi_item WHERE id = %s", (str(item_id),))
            else:
                self.conn.execute("UPDATE xianshi_item SET quantity=%s WHERE id=%s", (qty - quantity, str(item_id)))
            self._commit_write()
            return True

    def restore_xianshi_item(self, user_id, goods_id, name, type, price, quantity):
        """购买流程失败时回补仙肆库存。"""
        with self._conn_lock:
            quantity = abs(int(quantity))
            if quantity <= 0:
                return
            cur = self.conn.cursor()
            cur.execute(
                """
                SELECT id, quantity FROM xianshi_item
                WHERE user_id=%s AND goods_id=%s AND name=%s AND type=%s AND price=%s
                LIMIT 1
                """,
                (str(user_id), int(goods_id), str(name), str(type), int(price)),
            )
            row = cur.fetchone()
            if row:
                item_id, old_quantity = row
                if int(old_quantity) != -1:
                    cur.execute(
                        "UPDATE xianshi_item SET quantity=quantity+%s WHERE id=%s",
                        (quantity, str(item_id)),
                    )
            else:
                unique_id = self.generate_unique_id("xianshi_item")
                cur.execute(
                    """
                    INSERT INTO xianshi_item (id, user_id, goods_id, name, type, price, quantity)
                    VALUES(%s,%s,%s,%s,%s,xiuxian_int_store(%s,'stone','actor'),%s)
                    """,
                    (str(unique_id), str(user_id), int(goods_id), str(name), str(type), int(price), quantity),
                )
            self._commit_write()

    def remove_xianshi_all_item(self, item_id):
        with self._conn_lock:
            self.conn.execute("DELETE FROM xianshi_item WHERE id = %s", (str(item_id),))
            self._commit_write()

    def get_xianshi_items(self, user_id=None, type=None, id=None, name=None):
        with self._conn_lock:
            conditions = []
            params = []

            if user_id is not None:
                conditions.append("user_id = %s")
                params.append(str(user_id))
            if type:
                conditions.append("type = %s")
                params.append(str(type))
            if id:
                conditions.append("id = %s")
                params.append(str(id))
            if name:
                conditions.append("name = %s")
                params.append(str(name))

            q = "SELECT * FROM xianshi_item"
            if conditions:
                q += " WHERE " + " AND ".join(conditions)

            cur = self.conn.cursor()
            cur.execute(q, params)
            rows = cur.fetchall()
            if not rows:
                return None
            cols = [c[0] for c in cur.description]
            return [dict(zip(cols, r)) for r in rows]

    # ======== 鬼市 ========

    def add_guishi_order(self, user_id, item_id, item_name, item_type, price, quantity):
        with self._conn_lock:
            uid = self.generate_unique_id("guishi_item")
            sql = """
                INSERT INTO guishi_item (id, user_id, item_id, item_name, item_type, price, quantity)
                VALUES(%s,%s,%s,%s,%s,xiuxian_int_store(%s,'stone','actor'),%s)
            """
            self.conn.execute(sql, (
                str(uid), str(user_id), int(item_id), str(item_name), str(item_type), int(price), int(quantity)
            ))
            self._commit_write()
            return uid

    def remove_guishi_order(self, order_id):
        with self._conn_lock:
            self.conn.execute("DELETE FROM guishi_item WHERE id = %s", (str(order_id),))
            self._commit_write()

    def increase_filled_quantity(self, order_id, amount):
        with self._conn_lock:
            self.conn.execute(
                "UPDATE guishi_item SET filled_quantity = filled_quantity + %s WHERE id = %s",
                (int(amount), str(order_id))
            )
            self._commit_write()

    def get_guishi_orders(self, user_id=None, name=None, type=None, id=None):
        """
        兼容：
        - type='qiugou' -> 匹配 qiugou/求购
        - type='baitan' -> 匹配 baitan/摆摊
        """
        with self._conn_lock:
            cond = []
            params = []

            if user_id is not None:
                cond.append("user_id = %s")
                params.append(str(user_id))
            if name:
                cond.append("item_name = %s")
                params.append(str(name))
            if type:
                if type == "qiugou":
                    cond.append("(item_type = %s OR item_type = %s)")
                    params.extend(["qiugou", "求购"])
                elif type == "baitan":
                    cond.append("(item_type = %s OR item_type = %s)")
                    params.extend(["baitan", "摆摊"])
                else:
                    cond.append("item_type = %s")
                    params.append(str(type))
            if id:
                cond.append("id = %s")
                params.append(str(id))

            q = "SELECT * FROM guishi_item"
            if cond:
                q += " WHERE " + " AND ".join(cond)

            cur = self.conn.cursor()
            cur.execute(q, params)
            rows = cur.fetchall()
            if not rows:
                return None
            cols = [c[0] for c in cur.description]
            return [dict(zip(cols, r)) for r in rows]

    def get_stored_stone(self, user_id):
        with self._conn_lock:
            cur = self.conn.cursor()
            cur.execute("SELECT stored_stone FROM guishi_info WHERE user_id = %s", (str(user_id),))
            row = cur.fetchone()
            return int(row[0]) if row else 0

    def _stored_items_state(self, user_id):
        """Read raw and parsed stored-item JSON for conditional updates."""
        with self._conn_lock:
            cur = self.conn.cursor()
            cur.execute("SELECT items FROM guishi_info WHERE user_id = %s", (str(user_id),))
            row = cur.fetchone()
            if not row:
                return False, None, {}
            raw = row[0]
            try:
                obj = json.loads(raw) if raw else {}
                return True, raw, obj if isinstance(obj, dict) else {}
            except Exception:
                return True, raw, {}

    def get_stored_items(self, user_id):
        return self._stored_items_state(user_id)[2]

    def add_stored_item(self, user_id, item_id, quantity=1):
        with self._business_lock, self._conn_lock:
            user_id = str(user_id)
            item_id = str(item_id)
            quantity = int(quantity)
            for _ in range(32):
                exists, raw, current = self._stored_items_state(user_id)
                current = dict(current)
                current[item_id] = int(current.get(item_id, 0)) + quantity
                payload = json.dumps(current, ensure_ascii=False)
                cur = self.conn.cursor()
                if not exists:
                    cur.execute(
                        "INSERT OR IGNORE INTO guishi_info (user_id, stored_stone, items) VALUES (%s, 0, %s)",
                        (user_id, payload),
                    )
                else:
                    cur.execute(
                        "UPDATE guishi_info SET items=%s WHERE user_id=%s AND items IS %s",
                        (payload, user_id, raw),
                    )
                if cur.rowcount == 1:
                    self._commit_write()
                    return
                self.conn.rollback()
            raise RuntimeError("stored items update conflicted repeatedly")

    def remove_stored_item(self, user_id, item_id):
        with self._business_lock, self._conn_lock:
            user_id = str(user_id)
            item_id = str(item_id)
            for _ in range(32):
                exists, raw, cur_items = self._stored_items_state(user_id)
                if not exists or item_id not in cur_items:
                    return
                cur_items = dict(cur_items)
                del cur_items[item_id]
                payload = json.dumps(cur_items, ensure_ascii=False)
                cur = self.conn.cursor()
                cur.execute(
                    "UPDATE guishi_info SET items=%s WHERE user_id=%s AND items IS %s",
                    (payload, user_id, raw),
                )
                if cur.rowcount == 1:
                    self._commit_write()
                    return
                self.conn.rollback()
            raise RuntimeError("stored items removal conflicted repeatedly")

    def update_stored_stone(self, user_id, amount, operation):
        """
        operation: add / subtract
        subtract 下限0
        """
        with self._business_lock, self._conn_lock:
            user_id = str(user_id)
            amount = int(amount)

            cur = self.conn.cursor()
            cur.execute("SELECT stored_stone FROM guishi_info WHERE user_id=%s", (user_id,))
            row = cur.fetchone()

            if row is None:
                init_val = amount if operation == "add" else 0
                cur.execute(
                    "INSERT INTO guishi_info (user_id, stored_stone, items) VALUES(%s,xiuxian_int_store(%s,'stored_stone','actor'),'{}')",
                    (user_id, init_val)
                )
                self._commit_write()
                return

            old = int(row[0])
            if operation == "add":
                newv = old + amount
            else:
                newv = max(old - amount, 0)

            cur.execute("UPDATE guishi_info SET stored_stone=xiuxian_int_store(%s,'stored_stone','actor') WHERE user_id=%s", (newv, user_id))
            self._commit_write()

    def try_update_stored_stone(self, user_id, amount, operation):
        """更新鬼市灵石并返回是否成功；扣减时要求余额足够。"""
        with self._business_lock, self._conn_lock:
            user_id = str(user_id)
            amount = abs(int(amount))
            if amount <= 0:
                return True

            cur = self.conn.cursor()
            if operation == "add":
                cur.execute("SELECT 1 FROM guishi_info WHERE user_id=%s", (user_id,))
                if cur.fetchone():
                    cur.execute(
                        "UPDATE guishi_info SET stored_stone=xiuxian_int_store(xiuxian_int_add(COALESCE(stored_stone,0),%s,'stored_stone','actor')) WHERE user_id=%s",
                        (amount, user_id),
                    )
                else:
                    cur.execute(
                        "INSERT INTO guishi_info (user_id, stored_stone, items) VALUES(%s,xiuxian_int_store(%s,'stored_stone','actor'),'{}')",
                        (user_id, amount),
                    )
            elif operation == "subtract":
                cur.execute(
                    """
                    UPDATE guishi_info
                    SET stored_stone=xiuxian_int_store(xiuxian_int_sub(COALESCE(stored_stone,0),%s,'stored_stone','actor'))
                    WHERE user_id=%s AND xiuxian_int_cmp(COALESCE(stored_stone, 0),%s,1,'stored_stone','actor')>=0
                    """,
                    (amount, user_id, amount),
                )
                if cur.rowcount <= 0:
                    self.conn.rollback()
                    return False
            else:
                return False
            self._commit_write()
            return True

    # ======== 拍卖等待区 ========

    def add_player_auction_item(self, user_id, item_id, item_name, start_price, user_name):
        with self._conn_lock:
            sql = """
                INSERT INTO auction_player_upload (user_id, item_id, item_name, start_price, user_name)
                VALUES (%s, %s, %s, %s, %s)
            """
            self.conn.execute(sql, (str(user_id), int(item_id), str(item_name), int(start_price), str(user_name)))
            self._commit_write()

    def get_player_auction_items(self, user_id=None):
        with self._conn_lock:
            cur = self.conn.cursor()
            if user_id is None:
                cur.execute("SELECT user_id, item_id, item_name, start_price, user_name FROM auction_player_upload")
            else:
                cur.execute(
                    "SELECT user_id, item_id, item_name, start_price, user_name FROM auction_player_upload WHERE user_id = %s",
                    (str(user_id),)
                )
            rows = cur.fetchall()
            cols = ["user_id", "item_id", "item_name", "start_price", "user_name"]
            return [dict(zip(cols, r)) for r in rows]

    def remove_player_auction_item(self, user_id, item_id):
        with self._conn_lock:
            self.conn.execute(
                "DELETE FROM auction_player_upload WHERE user_id = %s AND item_id = %s",
                (str(user_id), int(item_id))
            )
            self._commit_write()

    def claim_player_auction_item(self, user_id, item_id):
        """原子领取等待区拍卖物品，用于下架时避免重复退回。"""
        with self._conn_lock:
            cur = self.conn.cursor()
            cur.execute(
                """
                SELECT user_id, item_id, item_name, start_price, user_name
                FROM auction_player_upload
                WHERE user_id = %s AND item_id = %s
                """,
                (str(user_id), int(item_id)),
            )
            row = cur.fetchone()
            if not row:
                return None
            self.conn.execute(
                "DELETE FROM auction_player_upload WHERE user_id = %s AND item_id = %s",
                (str(user_id), int(item_id)),
            )
            self._commit_write()
            cols = ["user_id", "item_id", "item_name", "start_price", "user_name"]
            return dict(zip(cols, row))

    def clear_player_auctions(self):
        with self._conn_lock:
            self.conn.execute("DELETE FROM auction_player_upload")
            self._commit_write()

    # ======== 当前拍卖 ========

    def set_current_auction(self, auction_items: list):
        with self._business_lock, self._conn_lock:
            self.clear_current_auction()
            cur = self.conn.cursor()
            for x in auction_items:
                bids_json = json.dumps(x.get("bids", {}), ensure_ascii=False)
                bid_times_json = json.dumps(x.get("bid_times", {}), ensure_ascii=False)
                cur.execute("""
                    INSERT INTO auction_current
                    (id, item_id, name, start_price, current_price, seller_id, seller_name, bids, bid_times, is_system, last_bid_time)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                """, (
                    str(x["id"]),
                    int(x["item_id"]),
                    str(x["name"]),
                    int(x["start_price"]),
                    int(x["current_price"]),
                    str(x["seller_id"]),
                    str(x["seller_name"]),
                    bids_json,
                    bid_times_json,
                    1 if bool(x.get("is_system", False)) else 0,
                    float(x.get("last_bid_time")) if x.get("last_bid_time") is not None else None
                ))
            self._commit_write()

    def get_current_auction(self, auction_id=None):
        with self._conn_lock:
            cur = self.conn.cursor()
            if auction_id is None:
                cur.execute("SELECT * FROM auction_current")
                rows = cur.fetchall()
                cols = [c[0] for c in cur.description]
                out = []
                for r in rows:
                    d = dict(zip(cols, r))
                    try:
                        d["bids"] = json.loads(d["bids"]) if d["bids"] else {}
                    except Exception:
                        d["bids"] = {}
                    try:
                        d["bid_times"] = json.loads(d["bid_times"]) if d["bid_times"] else {}
                    except Exception:
                        d["bid_times"] = {}
                    d["is_system"] = bool(d["is_system"])
                    out.append(d)
                return out
            else:
                cur.execute("SELECT * FROM auction_current WHERE id=%s", (str(auction_id),))
                r = cur.fetchone()
                if not r:
                    return None
                cols = [c[0] for c in cur.description]
                d = dict(zip(cols, r))
                try:
                    d["bids"] = json.loads(d["bids"]) if d["bids"] else {}
                except Exception:
                    d["bids"] = {}
                try:
                    d["bid_times"] = json.loads(d["bid_times"]) if d["bid_times"] else {}
                except Exception:
                    d["bid_times"] = {}
                d["is_system"] = bool(d["is_system"])
                return d

    def update_auction_bid(self, auction_id, new_current_price, new_bids, new_bid_times, new_last_bid_time):
        with self._business_lock, self._conn_lock:
            cur = self.conn.cursor()
            for _ in range(32):
                cur.execute(
                    "SELECT current_price,bids,bid_times FROM auction_current WHERE id=%s",
                    (str(auction_id),),
                )
                row = cur.fetchone()
                if row is None:
                    return False
                cur.execute(
                    """
                    UPDATE auction_current
                    SET current_price=%s, bids=%s, bid_times=%s, last_bid_time=%s
                    WHERE id=%s AND current_price=%s AND bids IS %s AND bid_times IS %s
                    """,
                    (
                        int(new_current_price),
                        json.dumps(new_bids or {}, ensure_ascii=False),
                        json.dumps(new_bid_times or {}, ensure_ascii=False),
                        float(new_last_bid_time) if new_last_bid_time is not None else None,
                        str(auction_id),
                        row[0],
                        row[1],
                        row[2],
                    ),
                )
                if cur.rowcount == 1:
                    self._commit_write()
                    return True
                self.conn.rollback()
            return False

    def try_update_auction_bid(self, auction_id, old_current_price, new_current_price, new_bids, new_bid_times, new_last_bid_time, *, old_bids=None, old_bid_times=None):
        """仅当当前价格与 JSON 快照未变化时更新竞拍记录。"""
        with self._business_lock, self._conn_lock:
            sql = """
                UPDATE auction_current
                SET current_price=%s, bids=%s, bid_times=%s, last_bid_time=%s
                WHERE id=%s AND current_price=%s
            """
            params = [
                int(new_current_price),
                json.dumps(new_bids or {}, ensure_ascii=False),
                json.dumps(new_bid_times or {}, ensure_ascii=False),
                float(new_last_bid_time) if new_last_bid_time is not None else None,
                str(auction_id),
                int(old_current_price),
            ]
            if old_bids is not None:
                sql += " AND bids IS %s"
                params.append(json.dumps(old_bids or {}, ensure_ascii=False))
            if old_bid_times is not None:
                sql += " AND bid_times IS %s"
                params.append(json.dumps(old_bid_times or {}, ensure_ascii=False))
            cur = self.conn.cursor()
            cur.execute(sql, tuple(params))
            success = cur.rowcount > 0
            self._commit_write()
            return success

    def clear_current_auction(self):
        with self._conn_lock:
            self.conn.execute("DELETE FROM auction_current")
            self._commit_write()

    # ======== 拍卖历史 ========

    def add_auction_history_record(self, record: dict):
        with self._conn_lock:
            sql = """
                INSERT INTO auction_history
                (auction_id, item_id, item_name, start_price, final_price, seller_id, seller_name,
                 winner_id, winner_name, status, fee, seller_earnings, start_time, end_time)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """
            self.conn.execute(sql, (
                str(record["auction_id"]),
                int(record["item_id"]),
                str(record["item_name"]),
                int(record["start_price"]),
                int(record["final_price"]) if record.get("final_price") is not None else None,
                str(record["seller_id"]),
                str(record["seller_name"]),
                str(record["winner_id"]) if record.get("winner_id") is not None else None,
                str(record["winner_name"]) if record.get("winner_name") is not None else None,
                str(record["status"]),
                int(record["fee"]) if record.get("fee") is not None else None,
                int(record["seller_earnings"]) if record.get("seller_earnings") is not None else None,
                float(record["start_time"]),
                float(record["end_time"])
            ))
            self._commit_write()

    def get_auction_history(self, auction_id=None):
        with self._conn_lock:
            cur = self.conn.cursor()
            if auction_id is None:
                cur.execute("SELECT * FROM auction_history ORDER BY end_time DESC")
            else:
                cur.execute("SELECT * FROM auction_history WHERE auction_id=%s ORDER BY end_time DESC", (str(auction_id),))
            rows = cur.fetchall()
            cols = [c[0] for c in cur.description]
            return [dict(zip(cols, r)) for r in rows]

    def close(self):
        with self._conn_lock:
            if getattr(self, "conn", None):
                self.conn.close()
                self.conn = None
                logger.opt(colors=True).info("<green>trade数据库关闭！</green>")

    def reconnect(self):
        """恢复 trade.db 后重建当前单例持有的连接。"""
        with self._conn_lock:
            if getattr(self, "conn", None):
                try:
                    self.conn.close()
                except Exception:
                    pass
                self.conn = None
            self.conn = db_backend.connect(self.trade_db_path, check_same_thread=False)
            self._check_data()
            logger.opt(colors=True).info("<green>trade数据库已重连！</green>")


# 这里是虚神界部分
class XIUXIAN_IMPART_BUFF:
    global impart_num
    _instance = {}
    _has_init = {}
    _default_fields = {
        "impart_hp_per": 0,
        "impart_atk_per": 0,
        "impart_mp_per": 0,
        "impart_exp_up": 0,
        "boss_atk": 0,
        "impart_know_per": 0,
        "impart_burst_per": 0,
        "impart_mix_per": 0,
        "impart_reap_per": 0,
        "impart_two_exp": 0,
        "stone_num": 0,
        "impart_lv": 0,
        "impart_num": 0,
        "exp_day": 0,
        "wish": 0,
    }

    def __new__(cls):
        if cls._instance.get(impart_num) is None:
            cls._instance[impart_num] = super(XIUXIAN_IMPART_BUFF, cls).__new__(cls)
        return cls._instance[impart_num]

    def __init__(self):
        if not self._has_init.get(impart_num):
            self._has_init[impart_num] = True
            self.database_path = DATABASE
            self.db_file = self.database_path / "xiuxian_impart.db"
            if not self.database_path.exists():
                self.database_path.mkdir(parents=True)

            self.conn = db_backend.connect(self.db_file, check_same_thread=False)
            self._conn_lock = threading.RLock()
            self.lock = self._conn_lock
            logger.opt(colors=True).info(f"<green>xiuxian_impart数据库已连接!</green>")
            self._check_data()

    def close(self):
        with self._conn_lock:
            if getattr(self, "conn", None):
                self.conn.close()
                self.conn = None
                logger.opt(colors=True).info(f"<green>xiuxian_impart数据库关闭!</green>")

    def reconnect(self):
        """恢复 xiuxian_impart.db 后重建当前单例持有的连接。"""
        with self._conn_lock:
            if getattr(self, "conn", None):
                try:
                    self.conn.close()
                except Exception:
                    pass
                self.conn = None
            self.conn = db_backend.connect(self.db_file, check_same_thread=False)
            self._check_data()
            process_read_cache.invalidate_snapshot_database(self.db_file)
            logger.opt(colors=True).info(f"<green>xiuxian_impart数据库已重连!</green>")

    def _commit_write(self, conn=None):
        (conn or self.conn).commit()

    def _create_file(self) -> None:
        """创建数据库文件"""
        with self._conn_lock:
            c = self.conn.cursor()
            c.execute('''CREATE TABLE xiuxian_impart
                               (NO            INTEGER PRIMARY KEY UNIQUE,
                               USERID         TEXT     ,
                               level          INTEGER  ,
                               root           INTEGER
                               );''')
            c.execute('''''')
            c.execute('''''')
            self._commit_write()

    def _check_data(self):
        """检查数据完整性"""
        with self._conn_lock:
            c = self.conn.cursor()

            for i in config_impart.sql_table:
                if i == "xiuxian_impart":
                    try:
                        c.execute(f"select count(1) from {i}")
                    except db_backend.OperationalError:
                        c.execute(f"""CREATE TABLE "xiuxian_impart" (
        "id" INTEGER PRIMARY KEY,
        "user_id" TEXT DEFAULT 0,
        "impart_hp_per" integer DEFAULT 0,
        "impart_atk_per" integer DEFAULT 0,
        "impart_mp_per" integer DEFAULT 0,
        "impart_exp_up" integer DEFAULT 0,
        "boss_atk" integer DEFAULT 0,
        "impart_know_per" integer DEFAULT 0,
        "impart_burst_per" integer DEFAULT 0,
        "impart_mix_per" integer DEFAULT 0,
        "impart_reap_per" integer DEFAULT 0,
        "impart_two_exp" integer DEFAULT 0,
        "stone_num" integer DEFAULT 0,
        "impart_lv" integer DEFAULT 0,
        "impart_num" integer DEFAULT 0,
        "exp_day" integer DEFAULT 0,
        "wish" integer DEFAULT 0
        );""")

            for s in config_impart.sql_table_impart_buff:
                try:
                    c.execute(f"select {s} from xiuxian_impart")
                except db_backend.OperationalError:
                    sql = f"ALTER TABLE xiuxian_impart ADD COLUMN {s} integer DEFAULT 0;"
                    logger.opt(colors=True).info(f"<green>{sql}</green>")
                    logger.opt(colors=True).info(f"<green>xiuxian_impart数据库核对成功!</green>")
                    c.execute(sql)

            self._commit_write()

    @classmethod
    def close_dbs(cls):
        XIUXIAN_IMPART_BUFF().close()

    def create_user(self, user_id):
        """校验用户是否存在"""
        user_id = str(user_id)
        with self._conn_lock:
            cur = self.conn.cursor()
            sql = f"select * from xiuxian_impart WHERE user_id=%s"
            cur.execute(sql, (user_id,))
            result = cur.fetchone()
            if not result:
                return False
            else:
                return True

    def _create_user(self, user_id: str) -> None:
        """在数据库中创建用户并初始化"""
        user_id = str(user_id)
        with self._conn_lock:
            # Legacy databases do not constrain user_id.  Recheck under the
            # SQLite write lock so concurrent readers cannot create duplicate
            # default rows for a player.
            started = False
            try:
                if not self.conn.in_transaction:
                    self.conn.execute("BEGIN IMMEDIATE")
                    started = True
                c = self.conn.cursor()
                c.execute(
                    "SELECT 1 FROM xiuxian_impart WHERE user_id=%s LIMIT 1",
                    (user_id,),
                )
                if c.fetchone():
                    if started:
                        self.conn.commit()
                    return
                columns = ["user_id", *self._default_fields.keys()]
                values = [user_id, *self._default_fields.values()]
                if self.conn.column_exists("xiuxian_impart", "stone_num_exact") and self.conn.column_exists(
                    "xiuxian_impart", "stone_num_precision_state"
                ):
                    columns.extend(("stone_num_exact", "stone_num_precision_state"))
                    values.extend((str(self._default_fields["stone_num"]), "exact"))
                placeholders = ", ".join(["%s"] * len(columns))
                sql = (
                    "INSERT INTO xiuxian_impart "
                    f"({', '.join(_quote_ident(column) for column in columns)}) "
                    f"VALUES({placeholders})"
                )
                c.execute(sql, tuple(values))
                if started:
                    self.conn.commit()
            except Exception:
                if started:
                    self.conn.rollback()
                raise

    def _repair_user_impart_info(self, user_id: str, user_dict: dict) -> dict:
        """补齐旧库或异常空数据，避免传承/虚神界入口误报未知错误。"""
        updates = []
        values = []
        for field, default in self._default_fields.items():
            if user_dict.get(field) in (None, ""):
                if field == "stone_num" and {
                    "stone_num_exact", "stone_num_precision_state"
                }.issubset(user_dict):
                    updates.extend(
                        (
                            '"stone_num"=%s',
                            '"stone_num_exact"=%s',
                            '"stone_num_precision_state"=\'exact\'',
                        )
                    )
                    values.extend((default, str(default)))
                    user_dict["stone_num_exact"] = str(default)
                    user_dict["stone_num_precision_state"] = "exact"
                else:
                    updates.append(f"{_quote_ident(field)}=%s")
                    values.append(default)
                user_dict[field] = default

        if updates:
            cur = self.conn.cursor()
            row_id = user_dict.get("state_row_id")
            if row_id is None:
                raise RuntimeError("legacy impart row has no stable id")
            sql = f"UPDATE xiuxian_impart SET {', '.join(updates)} WHERE rowid=%s AND user_id=%s"
            cur.execute(sql, tuple(values + [int(row_id), user_id]))
            self._commit_write()

        return user_dict

    def get_user_impart_info_with_id(self, user_id, *, read_back_repairs=False):
        """根据USER_ID获取用户impart_buff信息"""
        user_id = str(user_id)
        with self._conn_lock:
            cur = self.conn.cursor()
            sql = f"select rowid AS state_row_id, * from xiuxian_impart WHERE user_id=%s ORDER BY rowid ASC LIMIT 1"
            cur.execute(sql, (user_id,))
            result = cur.fetchone()
            if not result:
                self._create_user(user_id)
                cur = self.conn.cursor()
                cur.execute(sql, (user_id,))
                result = cur.fetchone()

            if result:
                columns = [column[0] for column in cur.description]
                user_dict = dict(zip(columns, result))
                from ...features.impart.legacy_state import crystal_balance

                user_dict["stone_num"] = crystal_balance(user_dict, subject="actor")
                needs_read_back = read_back_repairs and any(
                    user_dict.get(field) in (None, "") for field in self._default_fields
                )
                user_dict = self._repair_user_impart_info(user_id, user_dict)
                if needs_read_back:
                    # A repair is a write boundary; preserve the check helpers' reread.
                    return self.get_user_impart_info_with_id(user_id)
                return user_dict
            else:
                return None

    def update_impart_hp_per(self, impart_num, user_id):
        """更新impart_hp_per"""
        with self._conn_lock:
            cur = self.conn.cursor()
            sql = f"UPDATE xiuxian_impart SET impart_hp_per=%s WHERE user_id=%s"
            cur.execute(sql, (impart_num, user_id))
            self._commit_write()
            return True

    def add_impart_hp_per(self, impart_num, user_id):
        """add impart_hp_per"""
        with self._conn_lock:
            cur = self.conn.cursor()
            sql = f"UPDATE xiuxian_impart SET impart_hp_per=impart_hp_per+%s WHERE user_id=%s"
            cur.execute(sql, (impart_num, user_id))
            self._commit_write()
            return True

    def update_impart_atk_per(self, impart_num, user_id):
        """更新impart_atk_per"""
        with self._conn_lock:
            cur = self.conn.cursor()
            sql = f"UPDATE xiuxian_impart SET impart_atk_per=%s WHERE user_id=%s"
            cur.execute(sql, (impart_num, user_id))
            self._commit_write()
            return True

    def add_impart_atk_per(self, impart_num, user_id):
        """add impart_atk_per"""
        with self._conn_lock:
            cur = self.conn.cursor()
            sql = f"UPDATE xiuxian_impart SET impart_atk_per=impart_atk_per+%s WHERE user_id=%s"
            cur.execute(sql, (impart_num, user_id))
            self._commit_write()
            return True

    def update_impart_mp_per(self, impart_num, user_id):
        """impart_mp_per"""
        with self._conn_lock:
            cur = self.conn.cursor()
            sql = f"UPDATE xiuxian_impart SET impart_mp_per=%s WHERE user_id=%s"
            cur.execute(sql, (impart_num, user_id))
            self._commit_write()
            return True

    def add_impart_mp_per(self, impart_num, user_id):
        """add impart_mp_per"""
        with self._conn_lock:
            cur = self.conn.cursor()
            sql = f"UPDATE xiuxian_impart SET impart_mp_per=impart_mp_per+%s WHERE user_id=%s"
            cur.execute(sql, (impart_num, user_id))
            self._commit_write()
            return True

    def update_impart_exp_up(self, impart_num, user_id):
        """impart_exp_up"""
        with self._conn_lock:
            cur = self.conn.cursor()
            sql = f"UPDATE xiuxian_impart SET impart_exp_up=%s WHERE user_id=%s"
            cur.execute(sql, (impart_num, user_id))
            self._commit_write()
            return True

    def add_impart_exp_up(self, impart_num, user_id):
        """add impart_exp_up"""
        with self._conn_lock:
            cur = self.conn.cursor()
            sql = f"UPDATE xiuxian_impart SET impart_exp_up=xiuxian_int_add(COALESCE(impart_exp_up,0),%s,'impart_exp_up','actor') WHERE user_id=%s"
            cur.execute(sql, (impart_num, user_id))
            self._commit_write()
            return True

    def update_boss_atk(self, impart_num, user_id):
        """boss_atk"""
        with self._conn_lock:
            cur = self.conn.cursor()
            sql = f"UPDATE xiuxian_impart SET boss_atk=%s WHERE user_id=%s"
            cur.execute(sql, (impart_num, user_id))
            self._commit_write()
            return True

    def add_boss_atk(self, impart_num, user_id):
        """add boss_atk"""
        with self._conn_lock:
            cur = self.conn.cursor()
            sql = f"UPDATE xiuxian_impart SET boss_atk=xiuxian_int_add(COALESCE(boss_atk,0),%s,'boss_atk','actor') WHERE user_id=%s"
            cur.execute(sql, (impart_num, user_id))
            self._commit_write()
            return True

    def update_impart_know_per(self, impart_num, user_id):
        """impart_know_per"""
        with self._conn_lock:
            cur = self.conn.cursor()
            sql = f"UPDATE xiuxian_impart SET impart_know_per=%s WHERE user_id=%s"
            cur.execute(sql, (impart_num, user_id))
            self._commit_write()
            return True

    def add_impart_know_per(self, impart_num, user_id):
        """add impart_know_per"""
        with self._conn_lock:
            cur = self.conn.cursor()
            sql = f"UPDATE xiuxian_impart SET impart_know_per=xiuxian_int_add(COALESCE(impart_know_per,0),%s,'impart_know_per','actor') WHERE user_id=%s"
            cur.execute(sql, (impart_num, user_id))
            self._commit_write()
            return True

    def update_impart_burst_per(self, impart_num, user_id):
        """impart_burst_per"""
        with self._conn_lock:
            cur = self.conn.cursor()
            sql = f"UPDATE xiuxian_impart SET impart_burst_per=%s WHERE user_id=%s"
            cur.execute(sql, (impart_num, user_id))
            self._commit_write()
            return True

    def add_impart_burst_per(self, impart_num, user_id):
        """add impart_burst_per"""
        with self._conn_lock:
            cur = self.conn.cursor()
            sql = f"UPDATE xiuxian_impart SET impart_burst_per=xiuxian_int_add(COALESCE(impart_burst_per,0),%s,'impart_burst_per','actor') WHERE user_id=%s"
            cur.execute(sql, (impart_num, user_id))
            self._commit_write()
            return True

    def update_impart_mix_per(self, impart_num, user_id):
        """impart_mix_per"""
        with self._conn_lock:
            cur = self.conn.cursor()
            sql = f"UPDATE xiuxian_impart SET impart_mix_per=%s WHERE user_id=%s"
            cur.execute(sql, (impart_num, user_id))
            self._commit_write()
            return True

    def add_impart_mix_per(self, impart_num, user_id):
        """add impart_mix_per"""
        with self._conn_lock:
            cur = self.conn.cursor()
            sql = f"UPDATE xiuxian_impart SET impart_mix_per=xiuxian_int_add(COALESCE(impart_mix_per,0),%s,'impart_mix_per','actor') WHERE user_id=%s"
            cur.execute(sql, (impart_num, user_id))
            self._commit_write()
            return True

    def update_impart_reap_per(self, impart_num, user_id):
        """impart_reap_per"""
        with self._conn_lock:
            cur = self.conn.cursor()
            sql = f"UPDATE xiuxian_impart SET impart_reap_per=%s WHERE user_id=%s"
            cur.execute(sql, (impart_num, user_id))
            self._commit_write()
            return True

    def add_impart_reap_per(self, impart_num, user_id):
        """add impart_reap_per"""
        with self._conn_lock:
            cur = self.conn.cursor()
            sql = f"UPDATE xiuxian_impart SET impart_reap_per=impart_reap_per+%s WHERE user_id=%s"
            cur.execute(sql, (impart_num, user_id))
            self._commit_write()
            return True

    def update_impart_two_exp(self, impart_num, user_id):
        """更新双修"""
        with self._conn_lock:
            cur = self.conn.cursor()
            sql = f"UPDATE xiuxian_impart SET impart_two_exp=%s WHERE user_id=%s"
            cur.execute(sql, (impart_num, user_id))
            self._commit_write()
            return True

    def update_impart_num(self, impart_num, user_id):
        """更新抽卡次数"""
        with self._conn_lock:
            cur = self.conn.cursor()
            sql = f"UPDATE xiuxian_impart SET impart_num=xiuxian_int_add(COALESCE(impart_num,0),%s,'impart_num','actor') WHERE user_id=%s"
            cur.execute(sql, (impart_num, user_id))
            self._commit_write()
            return True

    def add_impart_two_exp(self, impart_num, user_id):
        """add impart_two_exp"""
        with self._conn_lock:
            cur = self.conn.cursor()
            sql = f"UPDATE xiuxian_impart SET impart_two_exp=xiuxian_int_add(COALESCE(impart_two_exp,0),%s,'impart_two_exp','actor') WHERE user_id=%s"
            cur.execute(sql, (impart_num, user_id))
            self._commit_write()
            return True

    def update_impart_wish(self, impart_num, user_id):
        """更新祈愿值/次数"""
        with self._conn_lock:
            cur = self.conn.cursor()
            sql = f"UPDATE xiuxian_impart SET wish=%s WHERE user_id=%s"
            cur.execute(sql, (impart_num, user_id))
            self._commit_write()
            return True

    def add_impart_wish(self, impart_num, user_id):
        """增加祈愿值/次数"""
        with self._conn_lock:
            cur = self.conn.cursor()
            sql = f"UPDATE xiuxian_impart SET wish=xiuxian_int_add(COALESCE(wish,0),%s,'wish','actor') WHERE user_id=%s"
            cur.execute(sql, (impart_num, user_id))
            self._commit_write()
            return True

    def update_stone_num(self, impart_num, user_id, type_, operation_id=None):
        """更新结晶数量"""
        from uuid import uuid4
        from ...features.impart.legacy_crystal_repository import LegacyCrystalSqlRepository
        from ...core.numeric import exact_crystal_integer

        amount = exact_crystal_integer(impart_num)
        if amount is None or amount < 0 or type_ not in (1, 2):
            raise ValueError("invalid crystal adjustment")
        with self._conn_lock:
            return LegacyCrystalSqlRepository(
                self.db_file, self.database_path / "xiuxian.db"
            ).change(str(operation_id or uuid4()), str(user_id), amount if type_ == 1 else -amount) > 0

    def update_impart_stone_all(self, impart_stone, operation_id=None):
        """所有用户增加结晶"""
        from uuid import uuid4
        from ...features.impart.legacy_crystal_repository import LegacyCrystalSqlRepository
        from ...core.numeric import exact_crystal_integer

        amount = exact_crystal_integer(impart_stone)
        if amount is None or amount < 0:
            raise ValueError("invalid crystal grant")
        with self._conn_lock:
            return LegacyCrystalSqlRepository(
                self.db_file, self.database_path / "xiuxian.db"
            ).change(str(operation_id or uuid4()), None, amount)

    def update_impart_lv(self, user_id, impart_lv):
        """更新虚神界等级"""
        with self._conn_lock:
            cur = self.conn.cursor()
            sql = "UPDATE xiuxian_impart SET impart_lv=%s WHERE user_id=%s"
            cur.execute(sql, (impart_lv, user_id))
            self._commit_write()

    def impart_lv_reset(self):
        """重置所有用户虚神界等级"""
        with self._conn_lock:
            sql = "UPDATE xiuxian_impart SET impart_lv=0 WHERE rowid IN (SELECT MIN(rowid) FROM xiuxian_impart GROUP BY user_id)"
            cur = self.conn.cursor()
            cur.execute(sql)
            self._commit_write()

    def impart_num_reset(self):
        """重置所有用户传承抽卡次数"""
        with self._conn_lock:
            sql = "UPDATE xiuxian_impart SET impart_num=0 WHERE rowid IN (SELECT MIN(rowid) FROM xiuxian_impart GROUP BY user_id)"
            cur = self.conn.cursor()
            cur.execute(sql)
            self._commit_write()

    def get_impart_rank(self):
        """获取虚神界等级排行榜"""
        return self._load_impart_rank()

    def _load_impart_rank(self):
        with self._conn_lock:
            crystal_column = (
                "COALESCE(stone_num_exact,stone_num)"
                if self.conn.column_exists("xiuxian_impart", "stone_num_exact") else "stone_num"
            )
            sql = f"SELECT user_id, impart_lv FROM xiuxian_impart WHERE impart_lv > 0 ORDER BY impart_lv DESC, xiuxian_int_text({crystal_column}) COLLATE xiuxian_integer DESC LIMIT 50"
            cur = self.conn.cursor()
            cur.execute(sql)
            result = cur.fetchall()
            columns = [column[0] for column in cur.description]
            return [dict(zip(columns, row)) for row in result]

    def get_impart_rank_display(self):
        """Load the public rank and display names as one 60-minute snapshot."""
        def load_rank():
            ranked = self._load_impart_rank()
            names = _sql_message().get_user_names_by_ids(
                [row["user_id"] for row in ranked]
            )
            return [
                {**row, "user_name": names.get(str(row["user_id"]), "未知修士")}
                for row in ranked
            ]

        return XiuxianDateManage._shared_rank_snapshot(
            self.db_file,
            "impart-display",
            50,
            load_rank,
            key_parts=(
                shared_snapshot_key(self.database_path / "xiuxian.db", "database-identity"),
            ),
            dependency_databases=(self.database_path / "xiuxian.db",),
        )

    def update_all_users_impart_lv(self, num, operation):
        """
        更新所有用户的虚神界等级
        :param num: 要增加/减少的数值
        :param operation: 1-增加, 2-减少
        """
        with self._conn_lock:
            cur = self.conn.cursor()
            if operation == 1:
                sql = """
                UPDATE xiuxian_impart 
                SET impart_lv = CASE 
                    WHEN impart_lv + %s > 30 THEN 30 
                    ELSE impart_lv + %s 
                END 
                WHERE impart_lv >= 0
                AND rowid IN (SELECT MIN(rowid) FROM xiuxian_impart GROUP BY user_id)
                """
                cur.execute(sql, (num, num))
            elif operation == 2:
                sql = """
                UPDATE xiuxian_impart 
                SET impart_lv = CASE 
                    WHEN impart_lv - %s < 0 THEN 0 
                    ELSE impart_lv - %s 
                END 
                WHERE impart_lv > 0
                AND rowid IN (SELECT MIN(rowid) FROM xiuxian_impart GROUP BY user_id)
                """
                cur.execute(sql, (num, num))
            else:
                return

            self._commit_write()

    def convert_stone_to_wishing_stone(self, user_id, operation_id=None):
        """将思恋结晶转换为祈愿石（100:1），多余废弃"""
        from uuid import uuid4
        from ...features.impart.legacy_crystal_repository import LegacyCrystalSqlRepository

        with self._conn_lock:
            return LegacyCrystalSqlRepository(
                self.db_file, self.database_path / "xiuxian.db"
            ).convert(
                str(operation_id or uuid4()), str(user_id), int(XiuConfig().max_goods_num),
            )

    def add_impart_exp_day(self, impart_num, user_id):
        """add impart_exp_day"""
        with self._conn_lock:
            cur = self.conn.cursor()
            sql = "UPDATE xiuxian_impart SET exp_day=xiuxian_int_add(COALESCE(exp_day,0),%s,'exp_day','actor') WHERE user_id=%s"
            cur.execute(sql, (impart_num, user_id))
            self._commit_write()
            return True

    def use_impart_exp_day(self, impart_num, user_id):
        """use impart_exp_day"""
        with self._conn_lock:
            cur = self.conn.cursor()
            sql = "UPDATE xiuxian_impart SET exp_day=xiuxian_int_sub(COALESCE(exp_day,0),%s,'exp_day','actor') WHERE user_id=%s"
            cur.execute(sql, (impart_num, user_id))
            self._commit_write()
            return True


def leave_harm_time(user_id):
    """重伤恢复时间"""
    user_mes = sql_message.get_user_info_with_id(user_id)
    level = user_mes['level']
    level_rate = sql_message.get_root_rate(user_mes['root_type'], user_id) # 灵根倍率
    realm_rate = jsondata.level_data()[level]["spend"] # 境界倍率
    main_buff_data = UserBuffDate(user_id).get_user_main_buff_data() # 主功法数据
    main_buff_rate_buff = main_buff_data['ratebuff'] if main_buff_data else 0 # 主功法修炼倍率
    
    try:
        time = int(((user_mes['exp'] / 2) + (user_mes['exp'] / 10) - user_mes['hp']) / (user_mes['exp'] / 10))
    except ZeroDivisionError:
        time = "无穷大"
    except OverflowError:
        time = "溢出"
    time = max(time, 1)
    return time


async def impart_check(user_id):
    if XIUXIAN_IMPART_BUFF().get_user_impart_info_with_id(user_id) is None:
        XIUXIAN_IMPART_BUFF()._create_user(user_id)
        return XIUXIAN_IMPART_BUFF().get_user_impart_info_with_id(user_id)
    else:
        return XIUXIAN_IMPART_BUFF().get_user_impart_info_with_id(user_id)
    
def _xiuxian_impart():
    return XIUXIAN_IMPART_BUFF()


class _LazyImpartProxy:
    def __getattr__(self, name):
        return getattr(_xiuxian_impart(), name)


xiuxian_impart = _LazyImpartProxy()

from ...features.buff.buff_catalog import BuffJsonDate, UserBuffDate


def calc_accessory_effects(user_id: str | int, *, accessory_provider=None) -> dict:
    """
    计算饰品效果：
    - 基础词条总和（气血/攻击/会心/会伤/减伤/抗暴）
    - 套装件数
    - 套装激活列表（2件/4件）

    返回:
    {
      "hp_pct": float,
      "atk_pct": float,
      "crit_rate": float,
      "crit_damage": float,
      "dmg_reduction": float,
      "crit_resist": float,
      "speed": float,
      "speed_pct": float,
      "set_count": {"烈阳":2,...},
      "set_bonus": [{"set":"烈阳","pieces":2,"type":"attack","value":0.08}, ...]
    }
    """
    result = {
        "hp_pct": 0.0,
        "atk_pct": 0.0,
        "crit_rate": 0.0,
        "crit_damage": 0.0,
        "dmg_reduction": 0.0,
        "crit_resist": 0.0,
        "speed": 0.0,
        "speed_pct": 0.0,
        "set_count": {},
        "set_bonus": []
    }

    from ...core.domain.inventory.accessory_rules import AFFIX_KEY_MAP, SET_BONUS
    accessory_provider = accessory_provider or get_user_accessory_data
    acc_data = accessory_provider(user_id) or {}
    equipped = acc_data.get("equipped", {})

    for _, acc in equipped.items():
        if not acc:
            continue

        set_type = acc.get("set_type", "")
        if set_type:
            result["set_count"][set_type] = result["set_count"].get(set_type, 0) + 1

        affixes = acc.get("affixes", [])
        if not isinstance(affixes, list):
            continue

        for af in affixes:
            a_type = af.get("type")
            a_val = float(af.get("value", 0))
            mapped = AFFIX_KEY_MAP.get(a_type)

            if mapped == "hp_pct":
                result["hp_pct"] += a_val
            elif mapped == "atk_pct":
                result["atk_pct"] += a_val
            elif mapped == "crit_rate":
                result["crit_rate"] += a_val
            elif mapped == "crit_damage":
                result["crit_damage"] += a_val
            elif mapped == "dmg_reduction":
                result["dmg_reduction"] += a_val
            elif mapped == "crit_resist":
                result["crit_resist"] += a_val
            elif mapped == "speed":
                result["speed"] += a_val

    # 套装激活（2件/4件）
    for set_name, cnt in result["set_count"].items():
        conf = SET_BONUS.get(set_name, {})

        if cnt >= 2 and 2 in conf:
            v = conf[2]
            result["set_bonus"].append({
                "set": set_name,
                "pieces": 2,
                "type": v.get("type"),
                "value": float(v.get("value", 0))
            })

        if cnt >= 4 and 4 in conf:
            v = conf[4]
            result["set_bonus"].append({
                "set": set_name,
                "pieces": 4,
                "type": v.get("type"),
                "value": float(v.get("value", 0))
            })

    return result


def calc_realm_base_speed(level_name: str) -> int:
    """按境界生成基础速度；境界越高，基础速度越高。"""
    _, ranks = convert_rank("江湖好手")
    level = str(level_name or "")

    try:
        idx = ranks.index(level)
    except ValueError:
        idx = 0
        for i, rank in enumerate(ranks):
            if level and (level in rank or rank in level):
                idx = i
                break

    return 100 + idx * 4


def get_user_accessory_data(user_id: str | int) -> dict:
    """
    读取玩家饰品数据（player.db -> player_accessory）
    返回结构:
    {
        "equipped": {"手镯": {...}|None, "戒指": ..., "手环": ..., "项链": ...},
        "bag": [...]
    }
    """
    data = player_data_manager.get_fields(str(user_id), "player_accessory")
    if not data:
        return {
            "equipped": {"手镯": None, "戒指": None, "手环": None, "项链": None},
            "bag": []
        }

    equipped = data.get("equipped")
    if not isinstance(equipped, dict):
        equipped = {"手镯": None, "戒指": None, "手环": None, "项链": None}
    for slot in ("手镯", "戒指", "手环", "项链"):
        if slot not in equipped:
            equipped[slot] = None
    bag = data.get("bag")
    if not isinstance(bag, list):
        bag = []
    return {"equipped": equipped, "bag": bag}

def final_user_data(user_data, columns):
    """传入数据库行与列描述，返回叠加buff后的用户信息（统一口径）"""
    from .number_binding import as_int_like, normalize_user_row

    user_dict = normalize_user_row(dict(zip((col[0] for col in columns), user_data)))
    user_id = user_dict.get("user_id")
    if not user_id:
        return user_dict

    final_attr = get_final_attributes(
        user_id,
        ratio=1.0,
        include_current=True,
        base_provider=lambda current_user_id: get_base_attributes(
            current_user_id, user_info=user_dict
        ),
    )
    if not final_attr:
        return user_dict

    # 仅覆盖需要动态计算的字段，其他字段保持原样
    user_dict["hp"] = as_int_like(final_attr["current_hp"])
    user_dict["mp"] = as_int_like(final_attr["current_mp"])
    user_dict["atk"] = as_int_like(final_attr["final_atk"])
    return user_dict

def get_base_attributes(user_id: str | int, *, user_info: dict | None = None) -> dict | None:
    """获取基础属性（不吃任何buff），可复用调用方已校验的用户快照。"""
    from .number_binding import as_int_like

    user = user_info
    if user is None or str(user.get("user_id")) != str(user_id):
        user = sql_message.get_user_info_with_id(user_id)
    if not user:
        return None

    return {
        "user_id": user["user_id"],
        "nickname": user["user_name"],
        "level": user["level"],
        "exp": as_int_like(user["exp"]),
        "stone": as_int_like(user["stone"]),

        "base_hp": as_int_like(user["hp"]),
        "base_mp": as_int_like(user["mp"]),
        "base_atk": as_int_like(user["atk"]),

        "atkpractice": as_int_like(user.get("atkpractice", 0)),
        "hppractice": as_int_like(user.get("hppractice", 0)),
        "mppractice": as_int_like(user.get("mppractice", 0)),
    }


def _int_after_float_math(value: float) -> int:
    """Preserve truncation except when binary float noise hides an integer."""
    nearest_integer = round(value)
    tolerance = max(1e-9, abs(value) * 1e-15)
    if abs(value - nearest_integer) <= tolerance:
        return int(nearest_integer)
    return int(value)


def get_final_attributes(
    user_id: str | int,
    ratio: float = 1.0,
    include_current: bool = True,
    *,
    impart_provider=None,
    buff_info_provider=None,
    item_provider=None,
    accessory_provider=None,
    tianti_provider=None,
    base_provider=None,
    buff_data_provider=None,
) -> dict | None:
    """获取buff加成后的最终属性（统一口径）"""
    base_provider = base_provider or get_base_attributes
    base = base_provider(user_id)
    if not base:
        return None

    # buff数据
    item_provider = item_provider or items.get_data_by_item_id
    if buff_info_provider is None:
        user_buff = buff_data_provider or UserBuffDate(user_id)
        buff_info = user_buff.BuffInfo or {}

        main = user_buff.get_user_main_buff_data() or {}
        sub = user_buff.get_user_sub_buff_data() or {}
        weapon = user_buff.get_user_weapon_data() or {}
        armor = user_buff.get_user_armor_buff_data() or {}
    else:
        buff_info = buff_info_provider(user_id) or {}

        def _item_for(slot):
            item_id = buff_info.get(slot, 0)
            return item_provider(item_id) if item_id else None

        main = _item_for("main_buff") or {}
        sub = _item_for("sub_buff") or {}
        weapon = _item_for("faqi_buff") or {}
        armor = _item_for("armor_buff") or {}

    impart_provider = impart_provider or xiuxian_impart.get_user_impart_info_with_id
    impart = impart_provider(user_id) or {}

    # 主功法
    main_hp = float(main.get("hpbuff", 0))
    main_mp = float(main.get("mpbuff", 0))
    main_atk = float(main.get("atkbuff", 0))
    main_crit = float(main.get("crit_buff", 0))
    main_critatk = float(main.get("critatk", 0))
    main_def = float(main.get("def_buff", 0))

    # ===== 独立减会心伤害（减法区）=====
    main_crit_dmg_reduce = float(main.get("crit_damage_reduction", 0))

    # 装备
    weapon_atk = float(weapon.get("atk_buff", 0))
    weapon_crit = float(weapon.get("crit_buff", 0))
    weapon_critatk = float(weapon.get("critatk", 0))
    weapon_def = float(weapon.get("def_buff", 0))
    weapon_crit_dmg_reduce = float(weapon.get("crit_damage_reduction", 0))

    armor_atk = float(armor.get("atk_buff", 0))
    armor_crit = float(armor.get("crit_buff", 0))
    armor_def = float(armor.get("def_buff", 0))
    armor_crit_dmg_reduce = float(armor.get("crit_damage_reduction", 0))

    # 传承
    impart_hp = float(impart.get("impart_hp_per", 0))
    impart_mp = float(impart.get("impart_mp_per", 0))
    impart_atk = float(impart.get("impart_atk_per", 0))
    impart_know = float(impart.get("impart_know_per", 0))
    impart_burst = float(impart.get("impart_burst_per", 0))
    boss_atk = float(impart.get("boss_atk", 0))

    impart_crit_dmg_reduce = float(impart.get("crit_damage_reduction", 0))

    # 修炼等级
    hppractice = base["hppractice"] * 0.05
    mppractice = base["mppractice"] * 0.05
    atkpractice = base["atkpractice"] * 0.04

    # 永久攻击buff
    perm_atk = int(buff_info.get("atk_buff", 0) or 0)

    # ===== 常规最终值（不含饰品）=====
    max_hp = _int_after_float_math(
        (base["exp"] / 2) * (1 + main_hp + impart_hp + hppractice)
    )
    max_mp = _int_after_float_math(
        base["exp"] * (1 + main_mp + impart_mp + mppractice)
    )

    current_hp = _int_after_float_math(
        base["base_hp"] * (1 + main_hp + impart_hp + hppractice)
    )
    current_mp = _int_after_float_math(
        base["base_mp"] * (1 + main_mp + impart_mp + mppractice)
    )

    final_atk = _int_after_float_math(
        (base["base_atk"] * (1 + atkpractice) * (1 + main_atk) * (1 + weapon_atk) * (1 + armor_atk)) * (1 + impart_atk)
    ) + perm_atk

    # 会心率
    crit_rate = max(0, min(1, weapon_crit + armor_crit + main_crit + impart_know))

    # 会心伤害倍率（比如1.5表示150%）
    crit_damage = 1.5 + impart_burst + weapon_critatk + main_critatk

    # 减伤
    damage_reduction = main_def + weapon_def + armor_def

    # 护甲穿透
    armor_penetration = 0.0

    # ===== 独立防暴体系 =====
    # 抗暴（乘法区）
    crit_resist = 0.0

    # 减会心伤害（减法区）
    crit_damage_reduction = (
        main_crit_dmg_reduce
        + weapon_crit_dmg_reduce
        + armor_crit_dmg_reduce
        + impart_crit_dmg_reduce
    )

    # ===== 饰品加成 =====
    acc_effect = calc_accessory_effects(user_id, accessory_provider=accessory_provider)

    # 百分比型基础属性加成
    max_hp = _int_after_float_math(max_hp * (1 + float(acc_effect.get("hp_pct", 0))))
    current_hp = _int_after_float_math(current_hp * (1 + float(acc_effect.get("hp_pct", 0))))
    final_atk = _int_after_float_math(final_atk * (1 + float(acc_effect.get("atk_pct", 0))))

    # 战斗率属性加成
    crit_rate += float(acc_effect.get("crit_rate", 0))
    crit_damage += float(acc_effect.get("crit_damage", 0))
    damage_reduction += float(acc_effect.get("dmg_reduction", 0))

    # 饰品抗暴 -> 独立进入抗暴乘法区
    crit_resist += float(acc_effect.get("crit_resist", 0))

    # 速度：境界提供基础值；装备、功法、饰品词条提供固定值或百分比。
    base_speed = calc_realm_base_speed(base["level"])
    speed_flat = (
        float(main.get("speed", 0))
        + float(sub.get("speed", 0))
        + float(weapon.get("speed", 0))
        + float(armor.get("speed", 0))
        + float(acc_effect.get("speed", 0))
    )
    speed_pct = (
        float(main.get("speed_buff", 0))
        + float(weapon.get("speed_buff", 0))
        + float(armor.get("speed_buff", 0))
        + float(acc_effect.get("speed_pct", 0))
    )

    # ===== 套装效果直接落地的部分 =====
    set_bonus_effects = acc_effect.get("set_bonus", []) or []
    for sb in set_bonus_effects:
        sb_type = sb.get("type")
        sb_val = float(sb.get("value", 0))

        if sb_type == "attack":
            final_atk = _int_after_float_math(final_atk * (1 + sb_val))
        elif sb_type == "dmg_reduction":
            damage_reduction += sb_val
        elif sb_type == "crit_rate":
            crit_rate += sb_val
        elif sb_type == "armor_pen":
            armor_penetration += sb_val
        elif sb_type == "dodge":
            # dodge 为固定点数，战斗层读取
            pass
        elif sb_type == "speed_pct":
            speed_pct += sb_val
        elif sb_type in ["shield", "reflect", "true_damage", "shield_break"]:
            # 这些交给战斗层处理
            pass

    final_speed = max(
        1,
        _int_after_float_math((base_speed + speed_flat) * max(0.1, 1 + speed_pct)),
    )

    # 上限裁剪
    crit_rate = max(0.0, crit_rate)
    crit_resist = max(0.0, crit_resist)
    crit_damage_reduction = max(0.0, crit_damage_reduction)

    # 比例缩放（例如PVE多队平衡）
    max_hp = _int_after_float_math(max_hp * ratio)
    max_mp = _int_after_float_math(max_mp * ratio)
    current_hp = _int_after_float_math(current_hp * ratio) if include_current else max_hp
    current_mp = _int_after_float_math(current_mp * ratio) if include_current else max_mp
    final_atk = _int_after_float_math(final_atk * ratio)

    # 当前值不能超过上限，也不能低于0
    max_hp = max(1, max_hp)
    max_mp = max(1, max_mp)
    current_hp = max(0, min(current_hp, max_hp))
    current_mp = max(0, min(current_mp, max_mp))

    # ===== 炼体固定加值=====
    _tianti_hp = 0
    _tianti_add_hp = 0
    _tianti_add_atk = 0
    try:
        if tianti_provider is None:
            from ...features.tianti.tianti_data import TiantiDataManager
            _tdata = TiantiDataManager().read_user_tianti_info(user_id)
        else:
            _tdata = tianti_provider(user_id) or {}
        _tianti_hp = int(_tdata.get("tianti_hp", 0))

        # 规则：1炼体气血 = 1hp；100炼体气血 = 1攻击
        _tianti_add_hp = _tianti_hp
        _tianti_add_atk = _tianti_hp // 100

        max_hp += _tianti_add_hp
        current_hp += _tianti_add_hp
        final_atk += _tianti_add_atk

        # 再次防溢出
        max_hp = max(1, max_hp)
        current_hp = max(0, min(current_hp, max_hp))
    except Exception:
        pass

    return {
        **base,
        "max_hp": max_hp,
        "max_mp": max_mp,
        "current_hp": current_hp,
        "current_mp": current_mp,
        # 连爬沿用读档时的分步取整，固定炼体加值不能并入倍率。
        "vitality_factors": (
            1 + main_hp + impart_hp + hppractice,
            1 + main_mp + impart_mp + mppractice,
            1 + float(acc_effect.get("hp_pct", 0)),
            _tianti_add_hp,
        ),
        "final_atk": final_atk,
        "base_speed": base_speed,
        "speed_flat": speed_flat,
        "speed_pct": speed_pct,
        "speed": final_speed,

        # 暴击体系
        "crit_rate": crit_rate,
        "crit_damage": crit_damage,

        "crit_resist": crit_resist,  # 抗暴：乘法
        "crit_damage_reduction": crit_damage_reduction,  # 减会伤：减法

        "damage_reduction": damage_reduction,
        "armor_penetration": armor_penetration,
        "boss_damage_bonus": boss_atk,

        # 饰品/套装扩展
        "accessory_effect": acc_effect,
        "set_bonus_effects": set_bonus_effects,

        # 炼体扩展
        "tianti_hp_raw": _tianti_hp,
        "tianti_atk_add": _tianti_add_atk
    }

def get_user_buff(user_id):
    BuffInfo = sql_message.get_user_buff_info(user_id)
    if BuffInfo is None:
        sql_message.initialize_user_buff_info(user_id)
        return sql_message.get_user_buff_info(user_id)
    else:
        return BuffInfo


mix_elixir_infoconfigkey = ["收取时间", "收取等级", "灵田数量", '药材速度', '灵田傀儡', "丹药控火", "丹药耐药性", "炼丹记录", "炼丹经验"]

def read_player_info(user_id, info_name, *, raise_errors=False):
    player_data_manager = _player_data_manager()
    user_id_str = str(user_id)
    info = {}
    record = (player_data_manager.get_fields(user_id_str, info_name, raise_errors=True)
              if raise_errors else player_data_manager.get_fields(user_id_str, info_name))
    if record:
        for field in mix_elixir_infoconfigkey:
            if field in record:
                info[field] = record[field]
    return info

def save_player_info(user_id, data, info_name):
    player_data_manager = _player_data_manager()
    user_id_str = str(user_id)
    for field, value in data.items():
        player_data_manager.update_or_write_data(user_id_str, info_name, field, value, data_type="TEXT")

def get_player_info(user_id, info_name, *, raise_errors=False):
    MIXELIXIRINFOCONFIG = {
        "收取时间": datetime.now().strftime('%Y-%m-%d %H:%M:%S'), # str
        "收取等级": 0,
        "灵田数量": 1,
        '药材速度': 0,
        '灵田傀儡': 0,
        "丹药控火": 0,
        "丹药耐药性": 0,
        "炼丹记录": {},
        "炼丹经验": 0
    }
    
    player_info = (read_player_info(user_id, info_name, raise_errors=True)
                   if raise_errors else read_player_info(user_id, info_name))
    
    # 检查并补全缺失字段
    updated_info = False
    for key in mix_elixir_infoconfigkey:
        if key not in player_info:
            player_info[key] = MIXELIXIRINFOCONFIG[key]
            updated_info = True
            
    if updated_info: # 如果有更新，则保存
        save_player_info(user_id, player_info, info_name)
        
    return player_info

def _safe_parse_dt(dt_str):
    if not dt_str:
        return None
    if isinstance(dt_str, datetime):
        return dt_str
    for fmt in ("%Y-%m-%d %H:%M:%S.%f", "%Y-%m-%d %H:%M:%S"):
        try:
            return datetime.strptime(str(dt_str), fmt)
        except ValueError:
            continue
    return None


def number_count(num):
    """
    数据库安全处理：
    如果数值超过 SQLite INTEGER 限制 (9,223,372,036,854,775,807)，
    返回**纯十进制数字**字符串（避免 ``{:.2e}`` 只保留 3 位有效数字的精度损失）；
    否则原样返回 int。超过 int64 的值不会被截断到上限。

    实现迁至 ``numeric_bind``（唯一实现），供 ``db_backend`` 绑定层
    （``bind_sqlite_param``）与原子 service 共用；本函数只做转发。

    注意：绑定纯数字只是让语句不因 OverflowError 中断，SQLite 的
    NUMERIC/INTEGER 亲和性仍会把超 int64 的值存成 REAL（约 15–17 位有效数字），
    该存储上限见 ``docs/features/base.md``。
    """
    from .number_binding import number_count as _number_count

    return _number_count(num)

_sql_message_instance = None
_player_data_manager_instance = None
_trade_manager_instance = None
_items_instance = None


def _sql_message():
    global _sql_message_instance
    if _sql_message_instance is None:
        _sql_message_instance = XiuxianDateManage()
    return _sql_message_instance


def invalidate_all_user_id_cache_if_initialized() -> bool:
    """Invalidate only the roster cache without constructing the legacy manager."""
    instance = XiuxianDateManage._instance.get(xiuxian_num)
    cache = getattr(instance, "_read_cache", None)
    lock = getattr(instance, "_read_cache_lock", None)
    if cache is None or lock is None:
        return False
    with lock:
        return cache.pop(("get_all_user_id",), None) is not None


def _player_data_manager():
    global _player_data_manager_instance
    if _player_data_manager_instance is None:
        _player_data_manager_instance = PlayerDataManager()
    return _player_data_manager_instance


def _trade_manager():
    global _trade_manager_instance
    if _trade_manager_instance is None:
        _trade_manager_instance = TradeDataManager()
    return _trade_manager_instance


def _items():
    global _items_instance
    if _items_instance is None:
        _items_instance = Items()
    return _items_instance


class _LazyManagerProxy:
    def __init__(self, resolver):
        object.__setattr__(self, "_resolver", resolver)

    def __getattr__(self, name):
        return getattr(self._resolver(), name)

    def __setattr__(self, name, value):
        if name == "_resolver":
            object.__setattr__(self, name, value)
            return
        setattr(self._resolver(), name, value)


sql_message = _LazyManagerProxy(_sql_message)  # sql类
items = _LazyManagerProxy(_items)
trade_manager = _LazyManagerProxy(_trade_manager)
player_data_manager = _LazyManagerProxy(_player_data_manager)

@register_legacy_shutdown
async def close_db():
    from .exact_rank_reader import drain_exact_rank_reads

    await drain_exact_rank_reads()
    # 统一调用单例关闭连接
    _sql_message().close()
    XIUXIAN_IMPART_BUFF().close()
    TradeDataManager().close()
    _player_data_manager().close()
