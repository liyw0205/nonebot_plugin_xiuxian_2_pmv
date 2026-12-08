from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
from typing import Any

from ...infrastructure.database.number_binding import format_plain_number
from ...core.numeric import OVERFLOW_NUM_FIELDS
from .filters import build_filter
from .schemas import (
    DEFAULT_PRIMARY_KEY,
    DEFAULT_TABLE_PAGE_SIZE,
    LIKE_SEARCH_OPERATOR,
    MAX_RANGE_SEARCH_VALUES,
    MAX_TABLE_PAGE_SIZE,
    MIN_TABLE_PAGE_SIZE,
    RANGE_SEARCH_OPERATORS,
)


class DatabaseConsoleRepository:
    """SQL adapter used by the database-console application.

    The web module supplies the existing database providers, keeping this
    feature independent from Flask while preserving the console's SQLite
    compatibility helpers and response shapes.
    """

    def __init__(
        self,
        *,
        tables_provider: Callable[[], Mapping[str, Any]],
        dynamic_table_providers: Iterable[tuple[Any, Callable[[], Mapping[str, Any]]]],
        database_tables_provider: Callable[[Any], Mapping[str, Any]],
        connection_factory: Callable[[Any], Any],
        execute_sql: Callable[[Any, str, Any], Any],
        sql_ident: Callable[[str], str],
        sql_like_text: Callable[[str], str],
    ) -> None:
        self._tables_provider = tables_provider
        self._dynamic_table_providers = tuple(dynamic_table_providers)
        self._database_tables_provider = database_tables_provider
        self._connection_factory = connection_factory
        self._execute_sql = execute_sql
        self._sql_ident = sql_ident
        self._sql_like_text = sql_like_text
        self._schemas: dict[Any, Mapping[str, Any]] = {}

    def all_tables(self) -> Mapping[str, Any]:
        return self._tables_provider()

    def quote_identifier(self, name: str) -> str:
        return self._sql_ident(name)

    def like_text(self, field: str) -> str:
        return self._sql_like_text(field)

    def column_types(self, db_path: Any, table_name: str) -> Mapping[str, str]:
        if db_path not in self._schemas:
            self._schemas[db_path] = self._database_tables_provider(db_path)
        return self._schemas[db_path].get(table_name, {}).get("types", {})

    def resolve_table(self, table_name: str) -> tuple[Any, dict[str, Any] | None]:
        for db_info in self.all_tables().values():
            tables = db_info.get("tables", {})
            if table_name in tables:
                return db_info.get("path"), tables[table_name]
        for db_path, provider in self._dynamic_table_providers:
            tables = provider()
            if table_name in tables:
                return db_path, tables[table_name]
        return None, None

    def table_data(
        self,
        db_path: Any,
        table_name: str,
        *,
        page: int = 1,
        per_page: int = DEFAULT_TABLE_PAGE_SIZE,
        search_field: str | None = None,
        search_value: str | None = None,
        search_condition: str = LIKE_SEARCH_OPERATOR,
    ) -> dict[str, Any]:
        try:
            page = max(MIN_TABLE_PAGE_SIZE, int(page))
        except Exception:
            page = 1
        try:
            per_page = min(MAX_TABLE_PAGE_SIZE, max(MIN_TABLE_PAGE_SIZE, int(per_page)))
        except Exception:
            per_page = DEFAULT_TABLE_PAGE_SIZE
        if db_path not in self._schemas:
            self._schemas[db_path] = self._database_tables_provider(db_path)
        table_info = self._schemas[db_path].get(table_name, {})
        if not table_info:
            return self._empty_result("表不存在", page, per_page)

        primary_key = table_info.get("primary_key", DEFAULT_PRIMARY_KEY)
        fields = table_info.get("fields", [])
        if not fields:
            return self._empty_result("表中没有字段", page, per_page)
        if search_field and search_field not in fields:
            return self._empty_result("搜索字段不存在", page, per_page)

        table_sql = self._sql_ident(table_name)
        try:
            where, params = build_filter(fields, search_field, search_value, search_condition, self._sql_ident, self._sql_like_text, table_info.get("types", {}))
        except ValueError as exc:
            return self._empty_result(str(exc), page, per_page)
        where_sql = f" WHERE {where}" if where else ""
        order_fields = primary_key if isinstance(primary_key, list) else [primary_key] if primary_key else []
        order_sql = " ORDER BY " + ", ".join(self._sql_ident(field) for field in order_fields) if order_fields else ""

        try:
            conn = self._connection_factory(db_path)
            try:
                cursor = conn.cursor()
                cursor.execute("BEGIN")
                cursor.execute(f"SELECT COUNT(*) AS total FROM {table_sql}{where_sql}", params)
                total = cursor.fetchone()["total"]
                total_pages = (total + per_page - 1) // per_page
                page = min(page, max(1, total_pages))
                cursor.execute(
                    f"SELECT * FROM {table_sql}{where_sql}{order_sql} LIMIT %s OFFSET %s",
                    params + [per_page, (page - 1) * per_page],
                )
                rows = cursor.fetchall()
            finally:
                conn.close()
            data = []
            for row in rows:
                item = dict(row)
                for key, value in list(item.items()):
                    if value is not None:
                        text_column = any(marker in table_info.get("types", {}).get(key, "").upper() for marker in ("TEXT", "CHAR", "CLOB"))
                        item[key] = str(value) if text_column and key not in OVERFLOW_NUM_FIELDS else format_plain_number(value)
                data.append(item)
            return {
                "data": data,
                "total": total,
                "page": page,
                "per_page": per_page,
                "total_pages": total_pages,
            }
        except Exception as exc:
            return self._empty_result(str(exc), page, per_page)

    def execute(self, db_path: Any, sql: str, params: list[Any]) -> Any:
        return self._execute_sql(db_path, sql, params)

    def table_exists(self, db_path: Any, table_name: str) -> bool:
        conn = self._connection_factory(db_path)
        try:
            return bool(conn.table_exists(table_name))
        finally:
            conn.close()

    @staticmethod
    def _empty_result(error: str | None, page: int, per_page: int) -> dict[str, Any]:
        result = {
            "data": [],
            "total": 0,
            "page": page,
            "per_page": per_page,
            "total_pages": 0,
        }
        if error:
            result["error"] = error
        return result
