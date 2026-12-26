from __future__ import annotations

import json
from typing import Any

from ...core.numeric import bind_sqlite_param, require_exact_integer
from ...infrastructure.database import DatabaseUnitOfWork
from .domain import SkinOperationResult, reject


CURRENCY_TABLES = {
    "boss_integral": ("boss_limit", "integral", "boss_integral"),
    "tower_score": ("tower", "score", "tower_score"),
}


class SkinRepository:
    """SQL owner for skin unlocks and equipped categories in ``player_db``."""

    def table_exists(self, uow: DatabaseUnitOfWork, table: str) -> bool:
        row = uow.query_one(
            "SELECT 1 AS present FROM sqlite_master WHERE type='table' AND name=?",
            (str(table),),
        )
        return row is not None

    def schema_ready(self, uow: DatabaseUnitOfWork) -> bool:
        if not all(self.table_exists(uow, table) for table in (
            "skin_unlocks", "skin_equipped", "skin_operations",
        )):
            return False
        columns = {row["name"] for row in uow.query_all("PRAGMA table_info(skin_operations)")}
        return {"operation_id", "user_id", "action", "skin_id", "source", "result_status", "result_json"} <= columns

    def unlocked_ids(self, uow: DatabaseUnitOfWork, user_id: str) -> set[int]:
        rows = uow.query_all(
            "SELECT skin_id FROM skin_unlocks WHERE user_id=?", (str(user_id),)
        )
        result: set[int] = set()
        for row in rows:
            result.add(require_exact_integer(row["skin_id"], field="skin_id", subject=user_id))
        return result

    def equipped_map(self, uow: DatabaseUnitOfWork, user_id: str) -> dict[str, int]:
        rows = uow.query_all(
            "SELECT category, skin_id FROM skin_equipped WHERE user_id=?",
            (str(user_id),),
        )
        result: dict[str, int] = {}
        for row in rows:
            result[str(row["category"])] = require_exact_integer(row["skin_id"], field="skin_id", subject=user_id)
        return result

    def add_unlock(
        self, uow: DatabaseUnitOfWork, user_id: str, skin_id: int, source: str = ""
    ) -> bool:
        changed = uow.execute(
            "INSERT OR IGNORE INTO skin_unlocks(user_id, skin_id, source) VALUES (?, ?, ?)",
            (str(user_id), int(skin_id), str(source)),
        )
        if changed.rowcount != 1:
            reject("skin_unlock_write_rejected", user_id)
        self.verify_unlock(uow, user_id, skin_id, source)
        return True

    def verify_unlock(self, uow: DatabaseUnitOfWork, user_id: str, skin_id: int, source: str) -> None:
        saved = uow.query_one(
            "SELECT source FROM skin_unlocks WHERE user_id=? AND skin_id=?",
            (str(user_id), skin_id),
        )
        if saved is None or saved["source"] != source:
            reject("skin_unlock_projection_rejected", user_id)

    def set_equipped(
        self, uow: DatabaseUnitOfWork, user_id: str, category: str, skin_id: int
    ) -> None:
        changed = uow.execute(
            "INSERT INTO skin_equipped(user_id, category, skin_id) VALUES (?, ?, ?) "
            "ON CONFLICT(user_id, category) DO UPDATE SET "
            "skin_id=excluded.skin_id, equipped_at=CURRENT_TIMESTAMP",
            (str(user_id), str(category), int(skin_id)),
        )
        if changed.rowcount != 1:
            reject("skin_equipped_write_rejected", user_id)
        if self.equipped_map(uow, user_id).get(category) != skin_id:
            reject("skin_equipped_projection_rejected", user_id)

    def clear_equipped(
        self, uow: DatabaseUnitOfWork, user_id: str, category: str
    ) -> int:
        expected = int(category in self.equipped_map(uow, user_id))
        changed = uow.execute(
            "DELETE FROM skin_equipped WHERE user_id=? AND category=?",
            (str(user_id), str(category)),
        )
        if changed.rowcount != expected:
            reject("skin_default_write_rejected", user_id)
        if category in self.equipped_map(uow, user_id):
            reject("skin_default_projection_rejected", user_id)
        return expected

    def clear_all_equipped(self, uow: DatabaseUnitOfWork, user_id: str) -> int:
        expected = len(self.equipped_map(uow, user_id))
        changed = uow.execute(
            "DELETE FROM skin_equipped WHERE user_id=?", (str(user_id),)
        )
        if changed.rowcount != expected:
            reject("skin_default_write_rejected", user_id)
        if self.equipped_map(uow, user_id):
            reject("skin_default_projection_rejected", user_id)
        return expected

    def get_operation(
        self, uow: DatabaseUnitOfWork, operation_id: str, *,
        user_id: str, action: str, skin_id: int, source: str,
    ) -> SkinOperationResult | None:
        row = uow.query_one(
            "SELECT operation_id, user_id, action, skin_id, source, result_status, result_json "
            "FROM skin_operations WHERE operation_id=?",
            (str(operation_id).strip(),),
        )
        if row is None:
            return None
        if (row["user_id"], row["action"], row["skin_id"], row["source"]) != (user_id, action, skin_id, source):
            reject("operation_payload_conflict", user_id)
        try:
            record = json.loads(row["result_json"])
            if not isinstance(record, dict) or record.get("status") != row["result_status"]:
                reject("skin_operation_result_invalid", operation_id)
            return SkinOperationResult.from_record(record, replayed=True)
        except (ValueError, TypeError, KeyError):
            reject("skin_operation_result_invalid", operation_id)

    def record_operation(
        self,
        uow: DatabaseUnitOfWork,
        *,
        operation_id: str,
        user_id: str,
        action: str,
        skin_id: int,
        source: str,
        result: SkinOperationResult,
    ) -> bool:
        encoded = json.dumps(result.to_record(), ensure_ascii=False, sort_keys=True)
        changed = uow.execute(
            "INSERT OR IGNORE INTO skin_operations"
            "(operation_id, user_id, action, skin_id, source, result_status, result_json) "
            "VALUES (?, ?, ?, ?, ?, ?, ?)",
            (operation_id, user_id, action, skin_id, source, result.status, encoded),
        )
        if changed.rowcount != 1:
            reject("skin_operation_write_rejected", operation_id)
        saved = uow.query_one(
            "SELECT user_id, action, skin_id, source, result_status, result_json FROM skin_operations WHERE operation_id=?",
            (operation_id,),
        )
        expected = (user_id, action, skin_id, source, result.status, encoded)
        if saved is None or tuple(saved[key] for key in ("user_id", "action", "skin_id", "source", "result_status", "result_json")) != expected:
            reject("skin_operation_projection_rejected", operation_id)
        return True

    def title_unlocked_ids(
        self, uow: DatabaseUnitOfWork, user_id: str
    ) -> set[str] | None:
        """Read title unlocks when the title slice has created its table."""
        if not self.table_exists(uow, "title"):
            return None
        row = uow.query_one(
            "SELECT unlocked FROM title WHERE user_id=?", (str(user_id),)
        )
        if row is None:
            return set()
        try:
            decoded = json.loads(str(row["unlocked"] or "[]"))
        except (TypeError, ValueError):
            return set()
        if not isinstance(decoded, list):
            return set()
        return {str(item) for item in decoded if str(item).strip()}

    def integral_balance(
        self, uow: DatabaseUnitOfWork, currency: str, user_id: str
    ) -> int | None:
        spec = CURRENCY_TABLES.get(currency)
        if spec is None:
            return None
        table, column, _field = spec
        if not self.table_exists(uow, table):
            return None
        rows = uow.query_all(
            f"SELECT {column} AS value FROM {table} WHERE user_id=?", (str(user_id),)
        )
        if not rows:
            return None
        if len(rows) != 1:
            reject(f"{currency}_account_ambiguous", user_id)
        return require_exact_integer(rows[0]["value"], field=currency, subject=user_id)

    def deduct_integral(
        self,
        uow: DatabaseUnitOfWork,
        currency: str,
        user_id: str,
        cost: int,
        expected: int,
    ) -> bool:
        spec = CURRENCY_TABLES.get(currency)
        if spec is None:
            return False
        table, column, field = spec
        # Atomic sufficient-balance deduction: concurrent rewards during a click never block a valid purchase.
        remaining_after = self.integral_balance(uow, currency, user_id) - require_exact_integer(cost, field="skin_exchange_cost", subject=user_id)
        if remaining_after < 0:
            return False
        changed = uow.execute(
            f"UPDATE {table} SET {column}=xiuxian_int_store(xiuxian_int_add({column}, ?), ?, ?) "
            f"WHERE user_id=? AND {column} >= ?",
            (bind_sqlite_param(-require_exact_integer(cost, field="skin_exchange_cost", subject=user_id), exact=True), field, str(user_id),
             str(user_id), bind_sqlite_param(require_exact_integer(cost, field="skin_exchange_cost", subject=user_id), exact=True)),
        )
        if changed.rowcount != 1:
            return False
        actual_remaining = self.integral_balance(uow, currency, user_id)
        if actual_remaining != remaining_after:
            reject(f"{currency}_projection_rejected", user_id)
        return True


__all__ = ["CURRENCY_TABLES", "SkinRepository"]
