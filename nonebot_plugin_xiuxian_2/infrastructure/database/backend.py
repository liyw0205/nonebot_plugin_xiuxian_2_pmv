from __future__ import annotations

import re
import sqlite3
import time
from contextlib import contextmanager
from functools import lru_cache
from pathlib import Path
from typing import Any, Iterable, Iterator

try:
    from ...core.numeric import register_numeric_functions
except ImportError:  # Source-file loading has no package context.
    import importlib.util

    _numeric_path = Path(__file__).resolve().parents[2] / "core" / "numeric.py"
    _numeric_spec = importlib.util.spec_from_file_location("_xiuxian_core_numeric", _numeric_path)
    if _numeric_spec is None or _numeric_spec.loader is None:
        raise ImportError(f"Unable to load numeric helpers: {_numeric_path}")
    _numeric_module = importlib.util.module_from_spec(_numeric_spec)
    _numeric_spec.loader.exec_module(_numeric_module)
    register_numeric_functions = _numeric_module.register_numeric_functions

try:
    from ...compatibility.framework import logger
except Exception:  # pragma: no cover
    logger = None


Error = sqlite3.Error
OperationalError = sqlite3.OperationalError
IntegrityError = sqlite3.IntegrityError
Row = sqlite3.Row
Connection = sqlite3.Connection

_backend_initialized = False
_BTRIM_RE = re.compile(r"\bbtrim\s*\(", flags=re.IGNORECASE)
_ILIKE_RE = re.compile(r"\bILIKE\b", flags=re.IGNORECASE)
_NULLS_LAST_RE = re.compile(r"\s+NULLS\s+LAST\b", flags=re.IGNORECASE)
_SKIP_LOCKED_RE = re.compile(
    r"\s+FOR\s+UPDATE\s+SKIP\s+LOCKED\b",
    flags=re.IGNORECASE,
)
_SET_LOCAL_RE = re.compile(r"^\s*SET\s+LOCAL\b.*$", flags=re.IGNORECASE | re.DOTALL)
_IMPART_UPDATE_RE = re.compile(
    r"^\s*UPDATE\s+(?P<table>(?:[A-Za-z_][\w]*\.)?xiuxian_impart)\s+SET\s+(?:(?!\bWHERE\b).)+?\s+"
    r"(?P<predicate>WHERE\s+user_id\s*=\s*(?P<placeholder>%s|\?))(?=\s|;|$)",
    flags=re.IGNORECASE | re.DOTALL,
)


def _log_info(message: str):
    if logger:
        logger.info(message)


def get_database_backend() -> str:
    return "sqlite"


def get_active_database_backend() -> str:
    _ensure_backend_initialized()
    return "sqlite"


def initialize_backend(force: bool = False) -> str:
    global _backend_initialized
    if _backend_initialized and not force:
        return "sqlite"
    _backend_initialized = True
    _log_info("[xiuxian-db] use SQLite backend")
    return "sqlite"


def is_backend_initialized() -> bool:
    return _backend_initialized


def _ensure_backend_initialized():
    if not _backend_initialized:
        initialize_backend()


def database_exists(database: str | Path) -> bool:
    return Path(database).exists()


def quote_ident(name: str) -> str:
    return '"' + str(name).replace('"', '""') + '"'


def qualify_ident(schema: str, name: str) -> str:
    return quote_ident(name)


def date_expression(value_sql: str) -> str:
    return f"substr(CAST({value_sql} AS TEXT), 1, 10)"


def _sql_segments(sql: str) -> Iterator[tuple[bool, str]]:
    """Yield ``(is_code, text)`` segments without parsing protected SQL text."""
    start = 0
    index = 0
    length = len(sql)

    while index < length:
        char = sql[index]
        next_char = sql[index + 1] if index + 1 < length else ""
        if char not in {"'", '"'} and not (char == "-" and next_char == "-") and not (
            char == "/" and next_char == "*"
        ):
            index += 1
            continue

        if start < index:
            yield True, sql[start:index]

        protected_start = index
        if char in {"'", '"'}:
            quote = char
            index += 1
            while index < length:
                if sql[index] != quote:
                    index += 1
                    continue
                if index + 1 < length and sql[index + 1] == quote:
                    index += 2
                    continue
                index += 1
                break
        elif char == "-":
            newline = sql.find("\n", index + 2)
            index = length if newline < 0 else newline
        else:
            comment_end = sql.find("*/", index + 2)
            index = length if comment_end < 0 else comment_end + 2

        yield False, sql[protected_start:index]
        start = index

    if start < length:
        yield True, sql[start:]


def _convert_sql_code(sql: str) -> str:
    sql = _BTRIM_RE.sub("trim(", sql)
    sql = _ILIKE_RE.sub("LIKE", sql)
    sql = _NULLS_LAST_RE.sub("", sql)
    sql = _SKIP_LOCKED_RE.sub("", sql)
    return sql.replace("%s", "?")


# SQL text is a pure input to both rewrites below (parameters are bound
# separately), so repeated statements reuse the scan result.  The cache is
# bounded by entry count and only admits statements up to a fixed length, so
# dynamically generated text cannot grow memory without limit.
_SQL_REWRITE_CACHE_SIZE = 512
_SQL_REWRITE_MAX_CACHED_LENGTH = 32768


def _convert_sql_uncached(sql: str) -> str:
    if _SET_LOCAL_RE.fullmatch(sql):
        return "SELECT 1"
    return "".join(
        _convert_sql_code(text) if is_code else text
        for is_code, text in _sql_segments(sql)
    )


_convert_sql_cached = lru_cache(maxsize=_SQL_REWRITE_CACHE_SIZE)(_convert_sql_uncached)


def _convert_sql(sql: str) -> str:
    sql = str(sql or "")
    if len(sql) > _SQL_REWRITE_MAX_CACHED_LENGTH:
        return _convert_sql_uncached(sql)
    return _convert_sql_cached(sql)


def _scope_effective_impart_update(sql: str) -> str:
    sql = str(sql or "")
    if len(sql) > _SQL_REWRITE_MAX_CACHED_LENGTH:
        return _scope_effective_impart_update_uncached(sql)
    return _scope_effective_impart_update_cached(sql)


def _scope_effective_impart_update_uncached(sql: str) -> str:
    """Keep legacy ``user_id`` writes on the established row only.

    Historical SQLite databases can contain duplicate ``user_id`` rows.  The
    first row is the compatibility state selected by the read boundary; a
    bare ``WHERE user_id`` update would otherwise mutate every historical
    copy.  This narrowly rewrites only impart table updates and preserves the
    original parameter list.
    """
    sql = str(sql or "")
    code = "".join(text if is_code else " " * len(text) for is_code, text in _sql_segments(sql))
    match = _IMPART_UPDATE_RE.search(code)
    if match is None:
        return sql
    table = match.group("table")
    placeholder = match.group("placeholder")
    return (
        sql[:match.start("predicate")]
        + "WHERE rowid=(SELECT rowid FROM "
        + table
        + " WHERE user_id="
        + placeholder
        + " ORDER BY rowid LIMIT 1)"
        + sql[match.end("predicate"):]
    )


_scope_effective_impart_update_cached = lru_cache(maxsize=_SQL_REWRITE_CACHE_SIZE)(
    _scope_effective_impart_update_uncached
)


def _adapt_param(value: Any) -> Any:
    # Central SQLite INTEGER overflow guard for ALL transaction_service writes.
    # Oversized Python ints are bound as plain decimal digits since 636cab6e
    # (before that: "{:.2e}" with three significant digits); no int64 clamp.
    # int64-range ints, floats/rates and strings stay as-is.
    try:
        from .number_binding import bind_sqlite_param
    except ImportError:  # file-loaded tests / bare module
        # 直接按文件加载时没有包上下文，不能假定顶层包名。
        import importlib.util
        from pathlib import Path

        module_path = Path(__file__).with_name("number_binding.py")
        spec = importlib.util.spec_from_file_location("_xiuxian_numeric_bind", module_path)
        if spec is None or spec.loader is None:
            raise ImportError(f"无法加载数值绑定模块: {module_path}")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        bind_sqlite_param = module.bind_sqlite_param

    return bind_sqlite_param(value)


def _adapt_params(params: Any) -> Any:
    if params is None:
        return ()
    if isinstance(params, dict):
        return {key: _adapt_param(value) for key, value in params.items()}
    if isinstance(params, (list, tuple)):
        return tuple(_adapt_param(value) for value in params)
    return (_adapt_param(params),)


def _least(*values):
    present = [value for value in values if value is not None]
    return min(present) if present else None


def _greatest(*values):
    present = [value for value in values if value is not None]
    return max(present) if present else None


class SQLiteCursor:
    def __init__(self, conn: "SQLiteConnection", cursor: sqlite3.Cursor):
        self.connection = conn
        self._cursor = cursor

    @property
    def description(self):
        return self._cursor.description

    @property
    def rowcount(self):
        return self._cursor.rowcount

    def close(self):
        self._cursor.close()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self.close()

    def execute(self, sql: str, params: Any = None):
        sql = _scope_effective_impart_update(sql)
        self.connection._numeric_functions.run(self._cursor.execute, _convert_sql(sql), _adapt_params(params))
        return self

    def executemany(self, sql: str, seq_of_params: Iterable[Any]):
        sql = _scope_effective_impart_update(sql)
        self.connection._numeric_functions.run(self._cursor.executemany,
            _convert_sql(sql),
            (_adapt_params(params) for params in seq_of_params),
        )
        return self

    def fetchone(self):
        return self.connection._numeric_functions.run(self._cursor.fetchone)

    def fetchall(self):
        return self.connection._numeric_functions.run(self._cursor.fetchall)

    def __iter__(self):
        return iter(self._cursor)


class SQLiteConnection:
    def __init__(self, raw: sqlite3.Connection, db_path: Path, numeric_functions=None):
        self._raw = raw
        self.db_path = db_path
        self._pk_cache: dict[str, list[str]] = {}
        self._numeric_functions = numeric_functions or register_numeric_functions(raw)

    @property
    def row_factory(self):
        return self._raw.row_factory

    @property
    def in_transaction(self):
        return self._raw.in_transaction

    @row_factory.setter
    def row_factory(self, value):
        if value is Row or value == Row:
            self._raw.row_factory = sqlite3.Row
        else:
            self._raw.row_factory = value

    def cursor(self):
        return SQLiteCursor(self, self._raw.cursor())

    def execute(self, sql: str, params: Any = None):
        cur = self.cursor()
        return cur.execute(sql, params)

    def executemany(self, sql: str, seq_of_params: Iterable[Any]):
        cur = self.cursor()
        return cur.executemany(sql, seq_of_params)

    def commit(self):
        self._raw.commit()

    def rollback(self):
        self._raw.rollback()

    def close(self):
        self._raw.close()

    def table_exists(self, table_name: str) -> bool:
        cur = self._raw.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND lower(name)=lower(?) LIMIT 1",
            (str(table_name),),
        )
        return cur.fetchone() is not None

    def list_tables(self) -> list[str]:
        cur = self._raw.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name"
        )
        return [row[0] for row in cur.fetchall()]

    def table_info(self, table_name: str) -> list[tuple[Any, ...]]:
        cur = self._raw.execute(f"PRAGMA table_info({quote_ident(table_name)})")
        return [tuple(row) for row in cur.fetchall()]

    def column_names(self, table_name: str) -> list[str]:
        return [row[1] for row in self.table_info(table_name)]

    def column_exists(self, table_name: str, column_name: str) -> bool:
        return str(column_name).lower() in {str(name).lower() for name in self.column_names(table_name)}

    def get_primary_key_columns(self, table_name: str) -> list[str]:
        table_key = str(table_name).lower()
        if table_key not in self._pk_cache:
            pk_cols = sorted(
                ((int(row[5]), str(row[1])) for row in self.table_info(table_name) if row[5]),
                key=lambda item: item[0],
            )
            self._pk_cache[table_key] = [name for _, name in pk_cols]
        return self._pk_cache[table_key]


def _ensure_journal_mode(connection, journal_mode: str, timeout: float) -> None:
    """Convert journal mode once, retrying busy locks within the timeout budget."""
    target = str(journal_mode).lower()
    deadline = time.monotonic() + max(timeout, 0.0)
    while True:
        row = connection.execute("PRAGMA journal_mode").fetchone()
        if row is not None and str(row[0]).lower() == target:
            return
        try:
            connection.execute(f"PRAGMA journal_mode={journal_mode}")
            return
        except sqlite3.OperationalError as exc:
            busy = (getattr(exc, "sqlite_errorcode", 0) & 0xFF) in {
                sqlite3.SQLITE_BUSY,
                sqlite3.SQLITE_LOCKED,
            }
            if not busy or time.monotonic() >= deadline:
                raise
            time.sleep(0.01)


def _open_sqlite(database: str | Path, *, read_only: bool = False, require_exists: bool = False,
                 timeout: float = 30.0, journal_mode: str | None = "WAL",
                 synchronous: str | None = "NORMAL", **kwargs):
    _ensure_backend_initialized()
    db_path = Path(database)
    kwargs = dict(kwargs)
    kwargs.pop("uri", None)
    if read_only:
        target = f"{db_path.resolve().as_uri()}?mode=ro"
        raw = sqlite3.connect(target, timeout=timeout, uri=True, **kwargs)
    elif require_exists:
        target = f"{db_path.resolve().as_uri()}?mode=rw"
        raw = sqlite3.connect(target, timeout=timeout, uri=True, **kwargs)
    else:
        db_path.parent.mkdir(parents=True, exist_ok=True)
        raw = sqlite3.connect(db_path, timeout=timeout, **kwargs)
    try:
        numeric_functions = register_numeric_functions(raw)
        raw.execute(f"PRAGMA busy_timeout={max(int(timeout * 1000), 0)}")
        if not read_only and journal_mode:
            _ensure_journal_mode(raw, journal_mode, timeout)
        if not read_only and synchronous:
            raw.execute(f"PRAGMA synchronous={synchronous}")
        raw.create_function("LEAST", -1, _least)
        raw.create_function("GREATEST", -1, _greatest)
    except Exception:
        raw.close()
        raise
    return raw, db_path, numeric_functions


def open_sqlite(database: str | Path, *, read_only: bool = False, require_exists: bool = False,
                timeout: float = 30.0, journal_mode: str | None = "WAL",
                synchronous: str | None = "NORMAL", **kwargs) -> sqlite3.Connection:
    """Unified SQLite opener: numeric UDFs, busy_timeout and WAL/synchronous policy."""
    return _open_sqlite(
        database,
        read_only=read_only,
        require_exists=require_exists,
        timeout=timeout,
        journal_mode=journal_mode,
        synchronous=synchronous,
        **kwargs,
    )[0]


def connect(database: str | Path, *args, **kwargs) -> SQLiteConnection:
    raw, db_path, numeric_functions = _open_sqlite(database, *args, **kwargs)
    return SQLiteConnection(raw, db_path, numeric_functions)


def connect_readonly(database: str | Path, *args, **kwargs) -> SQLiteConnection:
    kwargs["read_only"] = True
    raw, db_path, numeric_functions = _open_sqlite(database, *args, **kwargs)
    return SQLiteConnection(raw, db_path, numeric_functions)


@contextmanager
def connection(database: str | Path, *args, row_factory: Any = Row, **kwargs):
    """统一的短连接入口，供 Web/API 查询和脚本任务复用。"""
    conn = connect(database, *args, **kwargs)
    if row_factory is not None:
        conn.row_factory = row_factory
    try:
        yield conn
    finally:
        conn.close()


@contextmanager
def transaction(database: str | Path, *args, row_factory: Any = Row, **kwargs):
    """事务入口：异常回滚，正常提交。"""
    conn = connect(database, *args, **kwargs)
    if row_factory is not None:
        conn.row_factory = row_factory
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def _row_to_dict(row: Any) -> Any:
    if row is None:
        return None
    if isinstance(row, sqlite3.Row):
        return dict(row)
    try:
        return dict(row)
    except Exception:
        return row


def query_all(database: str | Path, sql: str, params: Any = None) -> list[Any]:
    """执行查询并返回 dict 列表。"""
    with connection(database) as conn:
        with conn.cursor() as cur:
            cur.execute(sql, params)
            return [_row_to_dict(row) for row in cur.fetchall()]


def query_one(database: str | Path, sql: str, params: Any = None) -> Any:
    """执行查询并返回单行 dict；无记录返回 None。"""
    with connection(database) as conn:
        with conn.cursor() as cur:
            cur.execute(sql, params)
            return _row_to_dict(cur.fetchone())


def execute_write(database: str | Path, sql: str, params: Any = None) -> int:
    """执行写 SQL 并返回影响行数。"""
    with transaction(database) as conn:
        with conn.cursor() as cur:
            cur.execute(sql, params)
            return cur.rowcount


def execute_sql(database: str | Path, sql: str, params: Any = None) -> Any:
    """
    兼容旧 Web 层的统一 SQL 执行入口。

    查询语句返回 dict 列表，写语句返回 {"affected_rows": n}。
    """
    with connection(database) as conn:
        with conn.cursor() as cur:
            cur.execute(sql, params)
            if cur.description:
                return [_row_to_dict(row) for row in cur.fetchall()]
            conn.commit()
            return {"affected_rows": cur.rowcount}


def execute_sql_safely(database: str | Path, sql: str, params: Any = None) -> Any:
    try:
        return execute_sql(database, sql, params)
    except Exception as e:
        return {"error": str(e)}


def ensure_columns(database: str | Path, table_name: str, columns: dict[str, str]) -> list[str]:
    """按需为表补列，返回本次新增列名。"""
    added: list[str] = []
    with transaction(database) as conn:
        existing = {name.lower() for name in conn.column_names(table_name)}
        cur = conn.cursor()
        for column_name, definition in columns.items():
            if str(column_name).lower() in existing:
                continue
            cur.execute(
                f"ALTER TABLE {quote_ident(table_name)} "
                f"ADD COLUMN {quote_ident(column_name)} {definition}"
            )
            added.append(str(column_name))
    return added


def list_tables(database: str | Path) -> list[str]:
    conn = connect(database)
    try:
        return conn.list_tables()
    finally:
        conn.close()


def table_info(database: str | Path, table_name: str) -> list[tuple[Any, ...]]:
    conn = connect(database)
    try:
        return conn.table_info(table_name)
    finally:
        conn.close()


def table_exists(database: str | Path, table_name: str) -> bool:
    conn = connect(database)
    try:
        return conn.table_exists(table_name)
    finally:
        conn.close()


def column_exists(database: str | Path, table_name: str, column_name: str) -> bool:
    conn = connect(database)
    try:
        return conn.column_exists(table_name, column_name)
    finally:
        conn.close()
