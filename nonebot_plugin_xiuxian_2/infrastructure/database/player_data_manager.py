try:
    import ujson as json
except ImportError:
    import json
import copy
import math
import sys
import threading
import time

from ...compatibility.framework import logger
from ...paths import get_paths

from . import backend as db_backend
from ..cache.shared_read_cache import process_read_cache
from ...core.errors import DomainError
from ...core.numeric import as_int_like, sqlite_int_compare, require_exact_integer, bind_sqlite_param, exact_crystal_integer


DATABASE = get_paths().data
player_num = "123451234"

FIELD_LIST_CACHE_MAX_ENTRIES = 64
FIELD_LIST_CACHE_MAX_BYTES = 8 * 1024 * 1024
FIELD_LIST_CACHE_MAX_ENTRY_BYTES = 1024 * 1024
FIELD_LIST_CACHE_MAX_NODES = 8192
FIELD_LIST_CACHE_MAX_DEPTH = 64

# These columns are integer business values, even in historical TEXT tables.
# Decode them before JSON can round a scientific scalar through float.
_INTEGER_FIELDS = {
    "partner": {"affection"},
    "mentor": {"breakthrough_reward_count"},
    "bankinfo": {"savestone", "banklevel"},
    "stone_limit": {"send_limit", "receive_limit"},
    "xiangyuan_limit": {"send_count", "receive_count"},
    "boss": {"integral", "boss_integral", "boss_stone", "boss_battle_count"},
    "boss_limit": {"integral"},
    "training": {"points", "completed", "progress", "max_progress"},
    "tower": {"score", "current_floor", "max_floor"},
    "arena": {"score", "honor_points", "total_honor_earned", "daily_challenges_used",
              "daily_extra_challenges", "daily_challenge_buys", "win_count", "lose_count"},
    "mix_elixir_info": {"收取等级", "灵田数量", "灵田傀儡", "丹药控火", "炼丹经验"},
    "natal_treasure": {"form", "level", "exp", "max_exp", "charge_status",
                       "fate_revive_count", "immortal_revive_count", "invincible_gain_count",
                       "nirvana_revive_count", "soul_return_revive_count",
                       *(f"effect{i}_{kind}" for i in range(1, 4) for kind in ("type", "level"))},
}

_MONEY_FIELDS = {
    "bankinfo": {"savestone": "saved_stone"},
    "boss": {"integral": "boss_integral"},
    "boss_limit": {"integral": "boss_integral"},
    "training": {"points": "training_points"},
    "tower": {"score": "tower_score"},
    "arena": {"honor_points": "arena_honor", "total_honor_earned": "arena_honor"},
}


def _decode_field(table, field, value):
    if table == "statistics" and isinstance(value, (bytes, bytearray, memoryview)):
        integer = exact_crystal_integer(value)
        if integer is not None:
            return integer
    money = _MONEY_FIELDS.get(table, {}).get(field)
    if money and value is not None:
        return require_exact_integer(value, field=money, subject="actor")
    if field in _INTEGER_FIELDS.get(table, ()) and value is not None:
        if sqlite_int_compare(value, value) is not None:
            return as_int_like(value)
    if isinstance(value, str):
        try:
            return json.loads(value)
        except json.JSONDecodeError:
            pass
    return value


def _field_list_cache_charge(key, value):
    """Charge builtin object graphs without an unbounded walk or child list."""
    limit = min(FIELD_LIST_CACHE_MAX_ENTRY_BYTES, FIELD_LIST_CACHE_MAX_BYTES)
    total = sys.getsizeof((0.0, None, 0)) + sys.getsizeof(0.0) + sys.getsizeof(0)
    nodes = 0
    stack = [(iter((key, value)), 0)]
    while stack:
        children, depth = stack[-1]
        try:
            item = next(children)
        except StopIteration:
            stack.pop()
            continue
        nodes += 1
        kind = type(item)
        if (
            nodes > FIELD_LIST_CACHE_MAX_NODES
            or depth > FIELD_LIST_CACHE_MAX_DEPTH
            or kind not in (str, bytes, int, float, bool, type(None), list, tuple, dict)
        ):
            return None
        total += sys.getsizeof(item)
        if total > limit:
            return None
        if kind in (list, tuple, dict):
            width = len(item) * (2 if kind is dict else 1)
            if width > FIELD_LIST_CACHE_MAX_NODES - nodes:
                return None
            nested = (part for pair in item.items() for part in pair) if kind is dict else iter(item)
            stack.append((nested, depth + 1))
    return total


class DocumentWriteRejected(DomainError):
    def __init__(self, table_name, user_id, *, projection_mismatch=False):
        if projection_mismatch:
            code = "player_document_projection_mismatch"
            message = "数据库中的状态与请求不一致"
        else:
            code = "player_document_write_rejected"
            message = "数据库未保存状态变更"
        super().__init__(
            code, message, {"reason": code, "subject": user_id, "table": table_name}
        )


def _encode_doc_field(value):
    if isinstance(value, (dict, list)):
        return json.dumps(value, ensure_ascii=False)
    return None if value is None else str(value)


def _encode_batch_field(table_name, field, value, data_type):
    """Encode one scalar/JSON field for batch SQL writes matching update_or_write_data."""
    dt = str(data_type).upper().strip() if data_type is not None else "TEXT"
    alias = {
        "INT": "INTEGER",
        "STR": "TEXT",
        "STRING": "TEXT",
        "FLOAT": "REAL",
        "DOUBLE": "REAL",
        "BOOL": "NUMERIC",
        "BOOLEAN": "NUMERIC",
        "BLOB": "BYTEA",
    }
    dt = alias.get(dt, dt)
    if dt not in ("INTEGER", "REAL", "TEXT", "BYTEA", "NUMERIC"):
        dt = "TEXT"
    money = _MONEY_FIELDS.get(table_name, {}).get(field)
    if money:
        return dt, bind_sqlite_param(
            require_exact_integer(value, field=money, subject="batch"), exact=True
        )
    if isinstance(value, (dict, list)):
        return dt, json.dumps(value, ensure_ascii=False)
    if value is None:
        # Preserve historical stringified values except explicit NULL for partner/mentor nullable columns.
        if table_name in {"partner", "mentor"}:
            return dt, None
        return dt, str(None)
    return dt, str(value)


class PlayerDataManager:
    global player_num
    _instance = {}
    _has_init = {}

    def __new__(cls):
        if cls._instance.get(player_num) is None:
            cls._instance[player_num] = super(PlayerDataManager, cls).__new__(cls)
        return cls._instance[player_num]

    def __init__(self):
        if not self._has_init.get(player_num):
            self._has_init[player_num] = True
            if not DATABASE.exists():
                DATABASE.mkdir(parents=True)
            self.database_path = DATABASE / "player.db"

            # 持久连接
            self.conn = db_backend.connect(self.database_path, check_same_thread=False)
            self._conn_lock = threading.RLock()
            self.lock = self._conn_lock
            self._ensured_tables = set()
            self._ensured_fields = set()
            # Shared query cache: key -> (monotonic deadline, copy, charged bytes).
            self._field_list_cache: dict = {}
            self._field_list_cache_charged_bytes = 0
            logger.opt(colors=True).info(f"<green>player数据库已连接！</green>")

    def _get_cursor(self):
        return self.conn.cursor()

    def _commit_write(self, conn=None):
        (conn or self.conn).commit()

    def _quote_ident(self, name):
        return db_backend.quote_ident(str(name))

    def _ensure_table_exists(self, table_name):
        if table_name in self._ensured_tables:
            return
        with self._conn_lock:
            if table_name in self._ensured_tables:
                return
            cursor = self._get_cursor()
            if not self.conn.table_exists(table_name):
                cursor.execute(f"CREATE TABLE {self._quote_ident(table_name)} (user_id TEXT PRIMARY KEY)")
                logger.opt(colors=True).info(f"<green>表 {table_name} 已创建！</green>")
            self._commit_write()
            self._ensured_tables.add(table_name)

    def _ensure_field_exists(self, table_name, field, data_type='TEXT'):
        cache_key = (table_name, field)
        if cache_key in self._ensured_fields:
            return
        with self._conn_lock:
            if cache_key in self._ensured_fields:
                return
            cursor = self._get_cursor()
            fields = self.conn.column_names(table_name)
            if field not in fields:
                cursor.execute(
                    f"ALTER TABLE {self._quote_ident(table_name)} ADD COLUMN {self._quote_ident(field)} {data_type} DEFAULT NULL"
                )
                logger.opt(colors=True).info(
                    f"<green>字段 {field} 已添加到表 {table_name}，类型为 {data_type}！</green>"
                )
            self._commit_write()
            self._ensured_fields.add(cache_key)

    def update_or_write_data(self, user_id, table_name, field, value, data_type='TEXT', *, expected_value=None):
        dt = str(data_type).upper().strip() if data_type is not None else "TEXT"
        alias = {
            "INT": "INTEGER",
            "STR": "TEXT",
            "STRING": "TEXT",
            "FLOAT": "REAL",
            "DOUBLE": "REAL",
            "BOOL": "NUMERIC",
            "BOOLEAN": "NUMERIC",
            "BLOB": "BYTEA",
        }
        data_type = alias.get(dt, dt)

        if data_type not in ['INTEGER', 'REAL', 'TEXT', 'BYTEA', 'NUMERIC']:
            logger.warning(f"不支持的数据类型: {data_type} 已设置为默认类型：TEXT")
            data_type = 'TEXT'

        money = _MONEY_FIELDS.get(table_name, {}).get(field)
        if money:
            value = bind_sqlite_param(require_exact_integer(value, field=money, subject=str(user_id)), exact=True)
        elif isinstance(value, (dict, list)):
            value = json.dumps(value, ensure_ascii=False)
        else:
            value = str(value)

        self._ensure_table_exists(table_name)
        self._ensure_field_exists(table_name, field, data_type)

        with self._conn_lock:
            cursor = self._get_cursor()
            table_sql = self._quote_ident(table_name)
            field_sql = self._quote_ident(field)
            if expected_value is not None:
                # Cross-process compare-and-swap for JSON/scalar fields. Expected value
                # is encoded with the exact same rules as the incoming value above.
                expected_raw = (
                    json.dumps(expected_value, ensure_ascii=False)
                    if isinstance(expected_value, (dict, list))
                    else str(expected_value)
                )
                cursor.execute(
                    f"UPDATE {table_sql} SET {field_sql}=%s WHERE user_id=%s AND {field_sql}=%s",
                    (value, str(user_id), expected_raw),
                )
                if cursor.rowcount == 0:
                    raise DocumentWriteRejected(table_name, str(user_id))
            else:
                cursor.execute(
                    f"UPDATE {table_sql} SET {field_sql}=%s WHERE user_id=%s",
                    (value, str(user_id))
                )
                if cursor.rowcount == 0:
                    cursor.execute(
                        f"INSERT INTO {table_sql} (user_id, {field_sql}) VALUES (%s, %s)",
                        (str(user_id), value)
                    )
            self._commit_write()
            self._invalidate_field_list_cache(table_name, field)

    def increment_statistics(self, user_id, increments):
        """Apply one event's counters with one current read and one atomic write."""
        changes = {str(key): int(value) for key, value in increments.items() if value}
        if not changes:
            return
        if "user_id" in changes:
            raise ValueError("user_id is not a statistics counter")
        with self._conn_lock:
            if self.conn.in_transaction:
                raise RuntimeError("statistics batch requires an idle manager connection")
            self._ensure_table_exists("statistics")
            for field in changes:
                self._ensure_field_exists("statistics", field, "INTEGER")
            fields = list(changes)
            columns = ", ".join(self._quote_ident(field) for field in fields)
            self.conn.execute("BEGIN IMMEDIATE")
            try:
                row = self.conn.execute(
                    f"SELECT {columns} FROM statistics WHERE user_id=%s", (str(user_id),)
                ).fetchone()
                values = []
                for index, field in enumerate(fields):
                    current = _decode_field("statistics", field, row[index]) if row is not None else 0
                    try:
                        current = int(current) if current is not None else 0
                    except (TypeError, ValueError):
                        current = 0
                    values.append(current + changes[field])
                placeholders = ", ".join("%s" for _ in values)
                assignments = ", ".join(
                    f"{self._quote_ident(field)}=excluded.{self._quote_ident(field)}"
                    for field in fields
                )
                written = self.conn.execute(
                    f"INSERT INTO statistics(user_id, {columns}) VALUES(%s, {placeholders}) "
                    f"ON CONFLICT(user_id) DO UPDATE SET {assignments}",
                    (str(user_id), *(bind_sqlite_param(value, exact=True) for value in values)),
                )
                # RAISE(IGNORE) on a conflict-update trigger reports rowcount 0.
                if written.rowcount != 1:
                    raise DocumentWriteRejected("statistics", str(user_id))
                self._commit_write()
            except Exception:
                self.conn.rollback()
                raise
            for field in fields:
                self._invalidate_field_list_cache("statistics", field)

    def get_fields(self, user_id, table_name, *, raise_errors=False):
        """通过user_id查看一个表这个主键的全部字段"""
        if user_id is None:
            logger.warning(f"尝试获取表 {table_name} 的字段数据但 user_id 为 None")
            return None

        self._ensure_table_exists(table_name)

        with self._conn_lock:
            cursor = self._get_cursor()
            table_sql = self._quote_ident(table_name)
            try:
                cursor.execute(f"SELECT * FROM {table_sql} WHERE user_id=%s", (str(user_id),))
                result = cursor.fetchone()
            except Exception as e:
                logger.error(f"查询表 {table_name} user_id {user_id} 时出错: {e}")
                if raise_errors:
                    raise
                return None

            if result is None:
                return None

            columns = [column[0] for column in cursor.description]
            user_dict = {}
            for col, val in zip(columns, result):
                user_dict[col] = _decode_field(table_name, col, val)

            return user_dict

    def get_field_data(self, user_id, table_name, field):
        if user_id is None:
            logger.warning(f"尝试获取表 {table_name} 字段 {field} 的数据但 user_id 为 None")
            return None

        self._ensure_table_exists(table_name)
        self._ensure_field_exists(table_name, field)

        with self._conn_lock:
            cursor = self._get_cursor()
            cursor.execute(
                f"SELECT {self._quote_ident(field)} FROM {self._quote_ident(table_name)} WHERE user_id=%s",
                (str(user_id),)
            )
            result = cursor.fetchone()

            if result and result[0] is not None:
                return _decode_field(table_name, field, result[0])
            return None

    def get_all_field_data(self, table_name, field, *, cache_ttl: float = 45.0):
        """全表字段列表（排行榜等）。默认 45s 缓存；写路径会失效。"""
        self._ensure_table_exists(table_name)
        self._ensure_field_exists(table_name, field)
        cache_key = ("get_all_field_data", str(table_name), str(field))
        ttl = max(0.0, float(cache_ttl or 0))
        cached = self._get_cached_field_list(cache_key, ttl, deep=True)
        if cached is not None:
            return cached

        with self._conn_lock:
            cursor = self._get_cursor()
            cursor.execute(
                f"SELECT user_id, {self._quote_ident(field)} FROM {self._quote_ident(table_name)}"
            )
            result = cursor.fetchall()

            processed_results = []
            for user_id_str, val in result:
                processed_results.append((user_id_str, _decode_field(table_name, field, val)))
            self._store_cached_field_list(cache_key, processed_results, ttl, deep=True)
            return processed_results

    def _drop_field_list_cache(self, key):
        with self._conn_lock:
            entry = self._field_list_cache.pop(key, None)
            if entry is not None:
                self._field_list_cache_charged_bytes -= entry[2]

    def get_partner_affection_rank(self, limit=50):
        """Read bounded public rows, retaining the old stable order for legacy tables."""
        self._ensure_table_exists("partner")
        self._ensure_field_exists("partner", "affection")
        with self._conn_lock:
            columns = {str(name).casefold() for name in self.conn.column_names("partner")}
            cursor = self._get_cursor()
            cursor.execute("SELECT sql FROM sqlite_master WHERE type='table' AND name='partner'")
            schema = cursor.fetchone()
            if schema and "WITHOUT ROWID" not in str(schema[0]).upper() and "rowid" not in columns:
                cursor.execute(
                    "SELECT user_id,affection FROM partner "
                    "ORDER BY xiuxian_integer_field_sort_key(affection) DESC,rowid ASC LIMIT %s",
                    (max(0, int(limit)),),
                )
                return [(user, _decode_field("partner", "affection", value)) for user, value in cursor.fetchall()]
            rows = self.get_all_field_data("partner", "affection", cache_ttl=0)
            return sorted(rows, key=lambda row: as_int_like(row[1]), reverse=True)[:max(0, int(limit))]

    def _clear_field_list_cache(self):
        with self._conn_lock:
            self._field_list_cache.clear()
            self._field_list_cache_charged_bytes = 0

    def _expire_field_list_cache(self):
        with self._conn_lock:
            now = time.monotonic()
            for key, entry in tuple(self._field_list_cache.items()):
                if entry[0] <= now:
                    self._drop_field_list_cache(key)

    def _get_cached_field_list(self, key, ttl, *, deep=False):
        with self._conn_lock:
            self._expire_field_list_cache()
            if ttl <= 0 or not math.isfinite(ttl):
                return None
            entry = self._field_list_cache.get(key)
            if entry is None:
                return None
            return copy.deepcopy(entry[1]) if deep else list(entry[1])

    def _store_cached_field_list(self, key, value, ttl, *, deep=False):
        with self._conn_lock:
            self._expire_field_list_cache()
            if ttl <= 0 or not math.isfinite(ttl) or FIELD_LIST_CACHE_MAX_ENTRIES < 1:
                return False
            if _field_list_cache_charge(key, value) is None:
                return False
            cached = copy.deepcopy(value) if deep else list(value)
            charge = _field_list_cache_charge(key, cached)
            if charge is None:
                return False
            deadline = time.monotonic() + ttl
            if not math.isfinite(deadline):
                return False
            self._expire_field_list_cache()
            self._drop_field_list_cache(key)
            while self._field_list_cache and (
                len(self._field_list_cache) >= FIELD_LIST_CACHE_MAX_ENTRIES
                or self._field_list_cache_charged_bytes + charge > FIELD_LIST_CACHE_MAX_BYTES
            ):
                self._drop_field_list_cache(next(iter(self._field_list_cache)))
            self._field_list_cache[key] = (deadline, cached, charge)
            self._field_list_cache_charged_bytes += charge
            return True

    def _invalidate_field_list_cache(self, table_name=None, field=None) -> None:
        with self._conn_lock:
            self._expire_field_list_cache()
            if table_name is None:
                self._clear_field_list_cache()
                return
            t = str(table_name)
            for key in list(self._field_list_cache.keys()):
                if not isinstance(key, tuple) or len(key) < 2:
                    continue
                kind = key[0]
                if kind == "get_all_field_data" and key[1] == t:
                    if field is None or (len(key) > 2 and key[2] == str(field)):
                        self._drop_field_list_cache(key)
                elif kind == "list_users_by_fields" and key[1] == t:
                    # 同表位置类查询整体失效
                    self._drop_field_list_cache(key)

    def invalidate_field_list_cache(self, table_name=None, field=None) -> None:
        self._invalidate_field_list_cache(table_name, field)

    def update_all_records(self, table_name, field, value, data_type='TEXT'):
        """
        更新指定表中所有记录的某个字段的值
        """
        if data_type == 'BLOB':
            data_type = 'BYTEA'
        if data_type not in ['INTEGER', 'REAL', 'TEXT', 'BYTEA', 'NUMERIC']:
            logger.warning(f"<yellow>Unsupported data type: {data_type}. Defaulting to TEXT.</yellow>")
            data_type = 'TEXT'

        money = _MONEY_FIELDS.get(table_name, {}).get(field)
        if money:
            value = bind_sqlite_param(require_exact_integer(value, field=money, subject="batch"), exact=True)
        elif isinstance(value, (dict, list)):
            value = json.dumps(value, ensure_ascii=False)
        else:
            value = str(value)

        self._ensure_table_exists(table_name)
        self._ensure_field_exists(table_name, field, data_type=data_type)

        with self._conn_lock:
            cursor = self._get_cursor()
            cursor.execute(
                f"UPDATE {self._quote_ident(table_name)} SET {self._quote_ident(field)}=%s",
                (value,)
            )
            self._commit_write()
            self._invalidate_field_list_cache(table_name, field)

    def get_all_records(self, table_name) -> list[dict]:
        """
        获取指定表中的所有记录
        """
        self._ensure_table_exists(table_name)

        with self._conn_lock:
            cursor = self._get_cursor()
            cursor.execute(f"SELECT * FROM {self._quote_ident(table_name)}")
            rows = cursor.fetchall()
            columns = [col[0] for col in cursor.description]

            results = []
            for row in rows:
                record = {}
                for col, val in zip(columns, row):
                    record[col] = _decode_field(table_name, col, val)
                results.append(record)
            return results

    def get_all_fields(self, table_name, fields) -> list[dict]:
        """Read only the requested columns for every row in a table."""
        self._ensure_table_exists(table_name)
        requested = list(dict.fromkeys(str(field) for field in fields if str(field)))
        with self._conn_lock:
            available = {
                str(name).casefold(): str(name)
                for name in self.conn.column_names(table_name)
            }
            columns = [
                available[field.casefold()]
                for field in requested
                if field.casefold() in available
            ]
            if "user_id" in available and all(
                column.casefold() != "user_id" for column in columns
            ):
                columns.insert(0, available["user_id"])
            if not columns:
                return []
            cursor = self._get_cursor()
            cursor.execute(
                f"SELECT {', '.join(self._quote_ident(column) for column in columns)} "
                f"FROM {self._quote_ident(table_name)}"
            )
            rows = cursor.fetchall()
            return [
                {
                    column: _decode_field(table_name, column, value)
                    for column, value in zip(columns, row)
                }
                for row in rows
            ]

    def get_fields_by_ids(self, table_name, user_ids, fields, *, ensure_fields=True) -> dict[str, dict]:
        """Read selected fields for a bounded set of users in batched queries."""
        selected_fields = list(dict.fromkeys(str(field) for field in fields if str(field)))
        if ensure_fields:
            self._ensure_table_exists(table_name)
            for field in selected_fields:
                self._ensure_field_exists(table_name, field)
        ids = list(dict.fromkeys(str(user_id) for user_id in user_ids if user_id is not None))
        if not ids:
            return {}
        if not ensure_fields:
            with self._conn_lock:
                available = {str(name).casefold() for name in self.conn.column_names(table_name)}
            if not {"user_id", *(field.casefold() for field in selected_fields)} <= available:
                return {}

        result: dict[str, dict] = {}
        field_sql = [self._quote_ident("user_id"), *(self._quote_ident(field) for field in selected_fields)]
        for offset in range(0, len(ids), 400):
            batch = ids[offset : offset + 400]
            placeholders = ",".join(["%s"] * len(batch))
            with self._conn_lock:
                cursor = self._get_cursor()
                cursor.execute(
                    f"SELECT {', '.join(field_sql)} FROM {self._quote_ident(table_name)} "
                    f"WHERE user_id IN ({placeholders})",
                    tuple(batch),
                )
                rows = cursor.fetchall()
                columns = [column[0] for column in cursor.description]
            for row in rows:
                record = {
                    column: _decode_field(table_name, column, value)
                    for column, value in zip(columns, row)
                }
                user_id = str(record.get("user_id") or "")
                if user_id:
                    result.setdefault(user_id, record)
        return result

    def delete_record(self, user_id, table_name):
        """
        删除指定 user_id 在指定表中的记录
        """
        self._ensure_table_exists(table_name)

        with self._conn_lock:
            cursor = self._get_cursor()
            cursor.execute(f"DELETE FROM {self._quote_ident(table_name)} WHERE user_id=%s", (str(user_id),))
            self._commit_write()
            self._invalidate_field_list_cache(table_name)

    def list_users_by_fields(
        self,
        table_name: str,
        equals: dict,
        *,
        cache_ttl: float = 20.0,
        exclude_user_id: str | None = None,
    ) -> list[str]:
        """按表字段等值筛选 user_id（地图同节点/洞府候选），带短缓存。"""
        if not equals:
            self._expire_field_list_cache()
            return []
        self._ensure_table_exists(table_name)
        for field in equals:
            self._ensure_field_exists(table_name, field)
        # 规范 key 顺序，保证缓存命中
        items = sorted((str(k), equals[k]) for k in equals)
        cache_key = (
            "list_users_by_fields",
            str(table_name),
            tuple((k, str(v) if v is not None else "") for k, v in items),
            str(exclude_user_id or ""),
        )
        ttl = max(0.0, float(cache_ttl or 0))
        cached = self._get_cached_field_list(cache_key, ttl)
        if cached is not None:
            return cached

        clauses = []
        params = []
        for k, v in items:
            clauses.append(f"{self._quote_ident(k)}=%s")
            # JSON/数字字段在库中多为 TEXT
            if isinstance(v, (dict, list)):
                params.append(json.dumps(v, ensure_ascii=False))
            else:
                params.append(str(v) if v is not None else "")
        if exclude_user_id:
            clauses.append("user_id<>%s")
            params.append(str(exclude_user_id))
        sql = (
            f"SELECT user_id FROM {self._quote_ident(table_name)} "
            f"WHERE {' AND '.join(clauses)}"
        )
        with self._conn_lock:
            cursor = self._get_cursor()
            try:
                cursor.execute(sql, tuple(params))
                rows = cursor.fetchall() or []
            except Exception as e:
                logger.warning(f"list_users_by_fields 失败 table={table_name}: {e}")
                return []
            out = [str(r[0]) for r in rows if r and r[0] is not None]
            self._store_cached_field_list(cache_key, out, ttl)
            return out

    # ===== 通用文档接口（JSON字段友好） =====
    def _json_load_if_possible(self, val):
        if isinstance(val, str):
            try:
                return json.loads(val)
            except Exception:
                return val
        return val

    def get_doc(self, user_id, table_name, fields=None, default_factory=None):
        """
        读取某个 user_id 在 table_name 的文档（仅指定字段）。
        fields=None 时读取整行。
        default_factory: callable -> dict，记录不存在时提供默认结构
        """
        self._ensure_table_exists(table_name)
        user_id = str(user_id)

        with self._conn_lock:
            cursor = self._get_cursor()

            if fields:
                for f in fields:
                    self._ensure_field_exists(table_name, f, "TEXT")
                col_sql = ", ".join([self._quote_ident("user_id")] + [self._quote_ident(f) for f in fields])
                cursor.execute(f"SELECT {col_sql} FROM {self._quote_ident(table_name)} WHERE user_id=%s", (user_id,))
            else:
                cursor.execute(f"SELECT * FROM {self._quote_ident(table_name)} WHERE user_id=%s", (user_id,))

            row = cursor.fetchone()
            if not row:
                if default_factory:
                    data = default_factory()
                    data["user_id"] = user_id
                    return data
                return None

            columns = [c[0] for c in cursor.description]
            out = {}
            for k, v in zip(columns, row):
                out[k] = self._json_load_if_possible(v)
            return out

    def save_doc(self, user_id, table_name, data: dict, fields=None, dirty_check=True):
        """
        保存文档到 table，支持一次写多个字段。
        - data: dict
        - fields: 仅写入这些字段（None=除user_id外全部）
        - dirty_check: 开启后，仅值变化时更新
        """
        self._ensure_table_exists(table_name)
        user_id = str(user_id)

        if fields is None:
            fields = [k for k in data.keys() if k != "user_id"]

        for f in fields:
            self._ensure_field_exists(table_name, f, "TEXT")

        with self._conn_lock:
            cursor = self._get_cursor()
            table_sql = self._quote_ident(table_name)
            cursor.execute(f"SELECT 1 FROM {table_sql} WHERE user_id=%s", (user_id,))
            exists = cursor.fetchone() is not None

            old_map = {}
            if dirty_check and exists and fields:
                col_sql = ", ".join(self._quote_ident(f) for f in fields)
                cursor.execute(f"SELECT {col_sql} FROM {table_sql} WHERE user_id=%s", (user_id,))
                old_row = cursor.fetchone()
                if old_row:
                    for k, v in zip(fields, old_row):
                        old_map[k] = v

            new_map = {field: _encode_doc_field(data.get(field)) for field in fields}

            if dirty_check and exists:
                changed = any(old_map.get(f) != new_map.get(f) for f in fields)
                if not changed:
                    return

            if not exists:
                cols = ["user_id"] + fields
                vals = [user_id] + [new_map[f] for f in fields]
                ph = ",".join(["%s"] * len(cols))
                col_sql = ",".join(self._quote_ident(c) for c in cols)
                cursor.execute(f"INSERT INTO {table_sql} ({col_sql}) VALUES ({ph})", vals)
            else:
                if fields:
                    set_sql = ", ".join([f"{self._quote_ident(f)}=%s" for f in fields])
                    vals = [new_map[f] for f in fields] + [user_id]
                    cursor.execute(f"UPDATE {table_sql} SET {set_sql} WHERE user_id=%s", vals)

            self._commit_write()
        for f in fields:
            self._invalidate_field_list_cache(table_name, f)

    def patch_doc(self, user_id, table_name, fields, mutator, default_factory=None):
        """
        原子化读改写：
        mutator(doc) -> bool(是否有变化) 或 None(默认视为有变化)
        """
        user_id = str(user_id)
        fields = list(fields)
        table_sql = self._quote_ident(table_name)
        columns = [self._quote_ident(field) for field in fields]
        select = f"SELECT {','.join(['user_id', *columns])} FROM {table_sql} WHERE user_id=%s"
        with self._conn_lock:
            self._ensure_table_exists(table_name)
            for field in fields:
                self._ensure_field_exists(table_name, field, "TEXT")
            with db_backend.transaction(self.database_path) as conn:
                conn.execute("BEGIN IMMEDIATE")
                row = conn.execute(select, (user_id,)).fetchone()
                if row is None:
                    doc = default_factory() if default_factory else {}
                    doc["user_id"] = user_id
                else:
                    doc = {
                        field: self._json_load_if_possible(value)
                        for field, value in zip(("user_id", *fields), row)
                    }
                changed = mutator(doc)
                if changed is not None and not changed:
                    return doc

                encoded_map = {
                    field: _encode_doc_field(doc.get(field)) for field in fields
                }
                # Preserve money/integer storage rules when mutator writes non-str scalars.
                for field in fields:
                    money = _MONEY_FIELDS.get(table_name, {}).get(field)
                    if money and encoded_map[field] is not None:
                        encoded_map[field] = bind_sqlite_param(
                            require_exact_integer(doc.get(field), field=money, subject=str(user_id)),
                            exact=True,
                        )
                values = tuple(encoded_map[field] for field in fields)
                if row is None:
                    placeholders = ",".join(["%s"] * (len(columns) + 1))
                    write = conn.execute(
                        f"INSERT INTO {table_sql} ({','.join(['user_id', *columns])}) "
                        f"VALUES ({placeholders})",
                        (user_id, *values),
                    )
                    if write.rowcount != 1:
                        raise DocumentWriteRejected(table_name, user_id)
                else:
                    dirty_fields = [
                        (columns[i], values[i])
                        for i, field in enumerate(fields)
                        if row[i + 1] != values[i]
                    ]
                    if not dirty_fields:
                        return doc
                    assignments = ", ".join(f"{col}=%s" for col, _ in dirty_fields)
                    write = conn.execute(
                        f"UPDATE {table_sql} SET {assignments} WHERE user_id=%s",
                        tuple(val for _, val in dirty_fields) + (user_id,),
                    )
                    if write.rowcount != 1:
                        raise DocumentWriteRejected(table_name, user_id)
                for f in fields:
                    self._invalidate_field_list_cache(table_name, f)
                return doc

    def update_fields_batch(self, user_id, table_name, changes):
        """写入多个字段：一次事务提交，避免连写产生半行状态。

        ``changes`` 支持两种形式：
        - ``{field: value}``
        - ``[(field, value, data_type), ...]`` 或 ``{field: (value, data_type)}``
        """
        user_id = str(user_id)
        items = []
        if isinstance(changes, dict):
            iterable = changes.items()
        else:
            iterable = list(changes)
        for entry in iterable:
            field = entry[0]
            if len(entry) == 3:
                value, data_type = entry[1], entry[2]
            elif isinstance(entry[1], tuple) and len(entry[1]) == 2 and isinstance(changes, dict):
                value, data_type = entry[1]
            else:
                value, data_type = entry[1], "TEXT"
            dt, encoded = _encode_batch_field(table_name, str(field), value, data_type)
            items.append((str(field), dt, encoded))
        if not items:
            return
        self._ensure_table_exists(table_name)
        for field, dt, _ in items:
            self._ensure_field_exists(table_name, field, dt)

        with self._conn_lock:
            if self.conn.in_transaction:
                raise RuntimeError("update_fields_batch requires an idle manager connection")
            self._ensure_table_exists(table_name)
            table_sql = self._quote_ident(table_name)
            fields_sql = ", ".join(self._quote_ident(field) for field, _, _ in items)
            placeholders = ", ".join("%s" for _ in items)
            assignments = ", ".join(
                f"{self._quote_ident(field)}=excluded.{self._quote_ident(field)}"
                for field, _, _ in items
            )
            with db_backend.transaction(self.database_path) as conn:
                conn.execute("BEGIN IMMEDIATE")
                written = conn.execute(
                    f"INSERT INTO {table_sql} (user_id, {fields_sql}) VALUES (%s, {placeholders}) "
                    f"ON CONFLICT(user_id) DO UPDATE SET {assignments}",
                    (user_id, *(encoded for _, _, encoded in items)),
                )
                if written.rowcount != 1:
                    raise DocumentWriteRejected(table_name, user_id)
        for field, _, _ in items:
            self._invalidate_field_list_cache(table_name, field)

    def close(self):
        with self._conn_lock:
            self._clear_field_list_cache()
            if getattr(self, "conn", None):
                self.conn.close()
                self.conn = None
                logger.opt(colors=True).info(f"<green>player数据库已关闭！</green>")

    def reconnect(self):
        """恢复 player.db 后重建当前单例持有的连接。"""
        with self._conn_lock:
            self._clear_field_list_cache()
            if getattr(self, "conn", None):
                try:
                    self.conn.close()
                except Exception:
                    pass
                self.conn = None
            self.conn = db_backend.connect(self.database_path, check_same_thread=False)
            self._ensured_tables.clear()
            self._ensured_fields.clear()
            process_read_cache.invalidate_snapshot_database(self.database_path)
            logger.opt(colors=True).info(f"<green>player数据库已重连！</green>")
