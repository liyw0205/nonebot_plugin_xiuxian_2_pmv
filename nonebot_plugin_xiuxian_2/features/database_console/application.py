from __future__ import annotations

from collections.abc import Mapping
import base64
import json
import re
from typing import Any

from ...infrastructure.database.number_binding import parse_web_number
from ...core.numeric import OVERFLOW_NUM_FIELDS
from .filters import build_filter
from .repository import DatabaseConsoleRepository
from .schemas import (
    BATCH_ADD_OPERATION,
    BATCH_SET_OPERATION,
    BATCH_SUBTRACT_OPERATION,
    DEFAULT_PRIMARY_KEY,
    DYNAMIC_TABLE_PRIMARY_KEY,
    IMPART_CARDS_PRIMARY_KEYS,
    IMPART_CARDS_TABLE,
    LIKE_SEARCH_OPERATOR,
    RANGE_SEARCH_OPERATORS,
)


class DatabaseConsoleApplication:
    """Use cases for database listing, row editing and guarded batch edits."""

    def __init__(self, repository: DatabaseConsoleRepository) -> None:
        self.repository = repository

    def list_tables(self) -> Mapping[str, Any]:
        return self.repository.all_tables()

    def resolve_table(self, table_name: str) -> tuple[Any, dict[str, Any] | None]:
        return self.repository.resolve_table(table_name)

    def table_data(self, *args: Any, **kwargs: Any) -> dict[str, Any]:
        return self.repository.table_data(*args, **kwargs)

    @staticmethod
    def row_identifier(table_info: Mapping[str, Any], row: Mapping[str, Any]) -> str | None:
        primary_key = table_info.get("primary_key")
        fields = primary_key if isinstance(primary_key, list) else [primary_key] if primary_key else []
        if not fields or any(row.get(field) is None for field in fields):
            return None
        if len(fields) == 1:
            return str(row[fields[0]])
        payload = json.dumps([str(row[field]) for field in fields], ensure_ascii=False, separators=(",", ":"))
        return "key." + base64.urlsafe_b64encode(payload.encode()).decode().rstrip("=")

    @staticmethod
    def _integer_column(field: str, types: Mapping[str, str]) -> bool:
        kind = types.get(field, "").upper()
        return "INT" in kind or kind in {"NUMERIC", "DECIMAL"} or (not kind and field in OVERFLOW_NUM_FIELDS)

    @staticmethod
    def _integer_value(value: Any) -> bool:
        return isinstance(value, int) or isinstance(value, str) and re.fullmatch(r"[+-]?\d+", value) is not None

    def row_key(self, table_name: str, table_info: Mapping[str, Any], row_id: str) -> tuple[dict[str, str], list[str], bool]:
        is_dynamic_table = bool(table_info.get("is_dynamic", False))
        primary_key = table_info.get(
            "primary_key", DYNAMIC_TABLE_PRIMARY_KEY if is_dynamic_table else DEFAULT_PRIMARY_KEY
        )
        is_composite_key = isinstance(primary_key, list)
        primary_fields = primary_key if is_composite_key else [primary_key]
        if not primary_key:
            raise ValueError("此表没有唯一主键，仅支持查看")
        if is_composite_key and row_id.startswith("key."):
            try:
                encoded = row_id[4:]
                key_parts = json.loads(base64.urlsafe_b64decode(encoded + "=" * (-len(encoded) % 4)))
                if not isinstance(key_parts, list) or len(key_parts) != len(primary_fields) or not all(isinstance(part, str) for part in key_parts):
                    raise ValueError
            except (ValueError, UnicodeError):
                raise ValueError("无效的主键格式") from None
            conditions = dict(zip(primary_fields, key_parts))
        elif table_name == IMPART_CARDS_TABLE:
            key_parts = row_id.split("_")
            if len(key_parts) < 2:
                raise ValueError("无效的主键格式")
            user_field, card_field = IMPART_CARDS_PRIMARY_KEYS
            conditions = {user_field: key_parts[0], card_field: "_".join(key_parts[1:])}
        elif is_composite_key:
            key_parts = row_id.split("_")
            if len(key_parts) != len(primary_fields):
                raise ValueError("无效的主键格式")
            conditions = dict(zip(primary_fields, key_parts))
        else:
            conditions = {primary_fields[0]: row_id}
        return conditions, list(primary_fields), is_dynamic_table

    def read_row(self, db_path: Any, table_name: str, conditions: Mapping[str, Any]) -> Any:
        where = " AND ".join(f'{self.repository.quote_identifier(key)} = %s' for key in conditions)
        result = self.repository.execute(
            db_path,
            f"SELECT * FROM {self.repository.quote_identifier(table_name)} WHERE {where}",
            list(conditions.values()),
        )
        if not result or (isinstance(result, list) and not result) or (isinstance(result, dict) and not result):
            return None
        if isinstance(result, dict):
            return result
        return result[0] if isinstance(result, list) and result else None

    def update_row(
        self,
        db_path: Any,
        table_name: str,
        fields: list[str],
        conditions: Mapping[str, Any],
        form: Mapping[str, Any],
    ) -> dict[str, Any]:
        types = getattr(self.repository, "column_types", lambda *_: {})(db_path, table_name)
        update_data: dict[str, Any] = {}
        for field in fields:
            if field in form and field not in conditions:
                value = form[field]
                text_column = any(marker in types.get(field, "").upper() for marker in ("TEXT", "CHAR", "CLOB"))
                update_data[field] = None if value == "" else value if text_column else parse_web_number(value)
        if update_data:
            set_clause = ", ".join(
                f"{self.repository.quote_identifier(field)} = " + (
                    "xiuxian_int_store(%s)" if self._integer_column(field, types) and self._integer_value(value) else "%s"
                ) for field, value in update_data.items()
            )
            where = " AND ".join(f"{self.repository.quote_identifier(key)} = %s" for key in conditions)
            result = self.repository.execute(
                db_path,
                f"UPDATE {self.repository.quote_identifier(table_name)} SET {set_clause} WHERE {where}",
                list(update_data.values()) + list(conditions.values()),
            )
            if isinstance(result, dict) and "error" in result:
                return {"success": False, "error": result["error"]}
            if isinstance(result, dict) and result.get("affected_rows") == 0:
                return {"success": False, "error": "记录不存在，未保存任何修改"}
        return {"success": True, "message": "更新成功"}

    def delete_row(self, db_path: Any, table_name: str, conditions: Mapping[str, Any]) -> dict[str, Any]:
        where = " AND ".join(f"{self.repository.quote_identifier(key)} = %s" for key in conditions)
        result = self.repository.execute(
            db_path,
            f"DELETE FROM {self.repository.quote_identifier(table_name)} WHERE {where}",
            list(conditions.values()),
        )
        if isinstance(result, dict) and "error" in result:
            return {"success": False, "error": result["error"]}
        return {"success": True, "message": "删除成功"}

    def batch_edit(self, table_name: str, form: Mapping[str, Any]) -> dict[str, Any]:
        db_path, table_info = self.resolve_table(table_name)
        if not db_path:
            return {"success": False, "error": f"表不存在：{table_name}"}
        search_field = form.get("search_field")
        search_value = form.get("search_value")
        search_condition = form.get("search_condition", LIKE_SEARCH_OPERATOR)
        batch_field = form.get("batch_field")
        operation = form.get("operation")
        value = form.get("value")
        apply_to_all = form.get("apply_to_all") == "on"
        if not all([batch_field, operation, value]):
            return {"success": False, "error": "参数不完整"}
        fields = table_info.get("fields", [])
        if batch_field not in fields:
            return {"success": False, "error": "批量修改字段不存在"}
        if search_field and search_field not in fields:
            return {"success": False, "error": "搜索字段不存在"}
        if not apply_to_all and not (search_value and search_value.strip()):
            return {"success": False, "error": "请填写搜索内容，或勾选应用到整张表"}
        if not search_field and not batch_field:
            return {"success": False, "error": "全字段搜索时请选择要修改的字段"}
        try:
            if not self.repository.table_exists(db_path, table_name):
                return {"success": False, "error": f"表不存在：{table_name}"}
        except Exception as exc:
            return {"success": False, "error": f"检查表失败：{exc}"}

        parsed_value = parse_web_number(value)
        if parsed_value is None:
            return {"success": False, "error": "修改值不能为空"}
        try:
            table_sql = self.repository.quote_identifier(table_name)
            field_sql = self.repository.quote_identifier(batch_field)
            types = getattr(self.repository, "column_types", lambda *_: {})(db_path, table_name)
            exact_integer = self._integer_column(batch_field, types) and self._integer_value(parsed_value)
            if operation == BATCH_SET_OPERATION:
                expression = "xiuxian_int_store(%s)" if exact_integer else "%s"
            elif operation == BATCH_ADD_OPERATION:
                expression = f"CASE WHEN {field_sql} IS NULL THEN NULL ELSE xiuxian_int_store(xiuxian_int_add({field_sql}, %s)) END" if exact_integer else f"{field_sql} + %s"
            elif operation == BATCH_SUBTRACT_OPERATION:
                expression = f"CASE WHEN {field_sql} IS NULL THEN NULL ELSE xiuxian_int_store(xiuxian_int_sub({field_sql}, %s)) END" if exact_integer else f"{field_sql} - %s"
            else:
                return {"success": False, "error": "无效的操作类型"}
            sql = f"UPDATE {table_sql} SET {field_sql} = {expression}"
            params: list[Any] = [parsed_value]
            if not apply_to_all:
                where, filter_params = build_filter(fields, search_field, search_value, search_condition, self.repository.quote_identifier, self.repository.like_text, types)
                if not where:
                    return {"success": False, "error": "没有可搜索的字段"}
                sql += " WHERE " + where
                params.extend(filter_params)
            result = self.repository.execute(db_path, sql, params)
            if isinstance(result, dict) and "error" in result:
                return {"success": False, "error": result["error"]}
            affected_rows = result.get("affected_rows", 0) if isinstance(result, dict) else 0
            return {"success": True, "message": f"成功更新 {affected_rows} 条记录"}
        except Exception as exc:
            return {"success": False, "error": f"执行错误：{exc}"}


__all__ = ["DatabaseConsoleApplication"]
