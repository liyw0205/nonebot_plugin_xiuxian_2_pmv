from __future__ import annotations

from ...core.numeric import as_int_like, require_exact_integer
from ...core.errors import ConflictError, DomainError
from typing import Any

from ...infrastructure.database import DatabaseUnitOfWork
from .domain import SignInRecord


class SignInRepository:
    """Repository for the game database's sign-in projection."""

    def ensure_schema(self, uow: DatabaseUnitOfWork) -> None:
        uow.execute(
            """
            CREATE TABLE IF NOT EXISTS sign_in_operations (
                operation_id TEXT PRIMARY KEY,
                user_id TEXT NOT NULL,
                stone INTEGER NOT NULL,
                created_at TEXT DEFAULT CURRENT_TIMESTAMP
            )
            """
        )

    def operation(self, uow: DatabaseUnitOfWork, operation_id: str) -> SignInRecord | None:
        columns = {
            str(row["name"])
            for row in uow.query_all("PRAGMA table_info(sign_in_operations)")
        }
        created_at = "created_at" if "created_at" in columns else "NULL AS created_at"
        row = uow.query_one(
            f"SELECT operation_id, user_id, stone, {created_at} "
            "FROM sign_in_operations WHERE operation_id = ?",
            (operation_id,),
        )
        return SignInRecord(
            str(row["user_id"]), str(row["operation_id"]), as_int_like(row["stone"]),
            str(row["created_at"]) if row["created_at"] is not None else None,
        ) if row else None

    def user_sign_states(self, uow: DatabaseUnitOfWork, user_id: str) -> list[int]:
        rows = uow.query_all(
            "SELECT CAST(COALESCE(is_sign, 0) AS INTEGER) AS is_sign FROM user_xiuxian WHERE user_id = ?",
            (user_id,),
        )
        return [int(row["is_sign"] or 0) for row in rows]

    def user_snapshot(self, uow: DatabaseUnitOfWork, user_id: str) -> dict[str, int]:
        rows = uow.query_all(
            "SELECT CAST(COALESCE(is_sign, 0) AS INTEGER) AS is_sign, "
            "COALESCE(stone, 0) AS stone FROM user_xiuxian WHERE user_id = ?",
            (user_id,),
        )
        return {
            "rows": len(rows),
            "signed_rows": sum(int(row["is_sign"] or 0) for row in rows),
            "stone": sum(require_exact_integer(row["stone"], field="stone", subject=user_id) for row in rows),
        }

    def apply(self, uow: DatabaseUnitOfWork, user_id: str, stone: int) -> int:
        cursor = uow.execute(
            "UPDATE user_xiuxian SET is_sign = 1, "
            "stone = xiuxian_int_store(xiuxian_int_add(COALESCE(stone, 0),?,'stone','actor')) "
            "WHERE user_id = ? AND CAST(COALESCE(is_sign, 0) AS INTEGER) = 0",
            (stone, user_id),
        )
        return int(cursor.rowcount)

    def insert_operation(self, uow: DatabaseUnitOfWork, record: SignInRecord) -> None:
        cursor = uow.execute(
            "INSERT INTO sign_in_operations(operation_id, user_id, stone) VALUES(?,?,xiuxian_int_store(?,'stone','actor'))",
            (record.operation_id, record.user_id, record.stone),
        )
        if cursor.rowcount != 1:
            raise DomainError("sign_operation_write_rejected", "sign operation receipt rejected",
                              {"reason": "sign_operation_write_rejected", "subject": "receipt"})

    @staticmethod
    def daily_schema_exists(uow: DatabaseUnitOfWork) -> bool:
        return uow.query_one(
            "SELECT 1 AS present FROM sqlite_master WHERE type='table' AND name='sign_in_daily'"
        ) is not None

    @staticmethod
    def makeup_schema_ready(uow: DatabaseUnitOfWork) -> bool:
        """Makeup needs both the receipt table and its ``source`` tag column."""

        if not SignInRepository.daily_schema_exists(uow):
            return False
        columns = {
            str(row["name"])
            for row in uow.query_all("PRAGMA table_info(sign_in_daily)")
        }
        return "source" in columns

    def stone_balance(self, uow: DatabaseUnitOfWork, user_id: str) -> int | None:
        """Read-only balance probe; ``None`` when the player row does not exist."""

        row = uow.query_one(
            "SELECT COALESCE(stone, 0) AS stone FROM user_xiuxian "
            "WHERE user_id = ? LIMIT 1",
            (str(user_id),),
        )
        return require_exact_integer(row["stone"], field="stone", subject=user_id) if row else None

    def charge_stone(self, uow: DatabaseUnitOfWork, user_id: str, cost: int) -> int:
        """Deduct ``cost`` from one player row; never allows a negative balance."""

        cursor = uow.execute(
            "UPDATE user_xiuxian SET stone = xiuxian_int_store(xiuxian_int_sub(COALESCE(stone, 0),?,'stone','actor')) "
            "WHERE user_id = ? AND xiuxian_int_cmp(COALESCE(stone, 0),?,1,'stone','actor')>=0",
            (int(cost), str(user_id), int(cost)),
        )
        return int(cursor.rowcount)

    def record_makeup_daily(
        self,
        uow: DatabaseUnitOfWork,
        user_id: str,
        business_date: str,
        operation_id: str,
    ) -> bool:
        """Insert a makeup receipt (zero stone) for one business date.

        Returns ``False`` when the date already has a receipt; the caller must
        treat that as "already signed" rather than retrying the charge.
        """

        cursor = uow.execute(
            "INSERT OR IGNORE INTO sign_in_daily"
            "(user_id,business_date,stone,operation_id,source) VALUES(?,?,xiuxian_int_store(?,'stone','actor'),?,?)",
            (str(user_id), str(business_date), 0, str(operation_id), "makeup"),
        )
        if cursor.rowcount == 1:
            return True
        if self.daily_signed(uow, user_id, business_date):
            return False
        raise DomainError("sign_daily_write_rejected", "makeup daily receipt rejected",
                          {"reason": "sign_daily_write_rejected", "subject": "receipt"})

    def daily_source(
        self, uow: DatabaseUnitOfWork, user_id: str, business_date: str
    ) -> str | None:
        if not self.makeup_schema_ready(uow):
            return None
        row = uow.query_one(
            "SELECT source FROM sign_in_daily WHERE user_id=? AND business_date=?",
            (str(user_id), str(business_date)),
        )
        return str(row["source"]) if row else None

    def daily_signed(
        self, uow: DatabaseUnitOfWork, user_id: str, business_date: str
    ) -> bool | None:
        """Return today's receipt state; ``None`` means the table is absent."""

        if not self.daily_schema_exists(uow):
            return None
        row = uow.query_one(
            "SELECT 1 AS present FROM sign_in_daily WHERE user_id=? AND business_date=?",
            (str(user_id), str(business_date)),
        )
        return row is not None

    def record_daily(
        self,
        uow: DatabaseUnitOfWork,
        user_id: str,
        business_date: str,
        stone: int,
        operation_id: str,
    ) -> bool:
        """Insert the daily receipt; a duplicate must roll the claim back."""

        if not self.daily_schema_exists(uow):
            return False
        cursor = uow.execute(
            "INSERT OR IGNORE INTO sign_in_daily"
            "(user_id,business_date,stone,operation_id) VALUES(?,?,xiuxian_int_store(?,'stone','actor'),?)",
            (str(user_id), str(business_date), int(stone), str(operation_id)),
        )
        if int(cursor.rowcount) != 1:
            if self.daily_signed(uow, user_id, business_date):
                raise ConflictError("sign_in_daily receipt conflict", reason="sign_receipt_exists", subject="receipt")
            raise DomainError("sign_daily_write_rejected", "sign daily receipt rejected",
                              {"reason": "sign_daily_write_rejected", "subject": "receipt"})
        return True

    def daily_dates(
        self,
        uow: DatabaseUnitOfWork,
        user_id: str,
        start_date: str,
        end_date: str,
    ) -> list[str] | None:
        """Return signed dates in a range; ``None`` means the table is absent."""

        if not self.daily_schema_exists(uow):
            return None
        rows = uow.query_all(
            "SELECT business_date FROM sign_in_daily "
            "WHERE user_id=? AND business_date BETWEEN ? AND ? ORDER BY business_date",
            (str(user_id), str(start_date), str(end_date)),
        )
        return [str(row["business_date"]) for row in rows]
