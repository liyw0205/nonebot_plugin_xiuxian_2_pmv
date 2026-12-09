from __future__ import annotations

from ...core.errors import DomainError

import json
import sqlite3
import tempfile
from pathlib import Path
from typing import Any, BinaryIO, Iterator

from ...infrastructure.database import DatabaseUnitOfWork
from ...infrastructure.database.backup_capacity import backup_reserve_bytes, preflight_capacity
from .domain import TitleTransactionResult


MAX_TITLE_GRANT_USER_ID_BYTES = 1024 * 1024
_SQLITE_TITLE_GRANT_VALUE_LIMIT = MAX_TITLE_GRANT_USER_ID_BYTES + 8192
_SNAPSHOT_CAPACITY_CHECK_BYTES = 1024 * 1024
_SNAPSHOT_LENGTH_PREFIX_BYTES = 8


class TitleGrantTargetSnapshot:
    """Anonymous disk-backed snapshot of the legacy game roster result."""

    def __init__(self, stream: BinaryIO, count: int) -> None:
        self._stream = stream
        self.count = int(count)

    def iter_user_ids(self) -> Iterator[str]:
        self._stream.seek(0)
        while True:
            length_prefix = self._stream.read(_SNAPSHOT_LENGTH_PREFIX_BYTES)
            if not length_prefix:
                return
            if len(length_prefix) != _SNAPSHOT_LENGTH_PREFIX_BYTES:
                raise OSError("truncated title grant target snapshot")
            length = int.from_bytes(length_prefix, "big")
            encoded = self._stream.read(length)
            if len(encoded) != length:
                raise OSError("truncated title grant target snapshot")
            yield encoded.decode("utf-8", errors="surrogatepass")

    def close(self) -> None:
        if not self._stream.closed:
            self._stream.close()


class TitleGrantTargetSqlRepository:
    """Reads the game-owned roster without retaining the full result in RAM."""

    def __init__(self, *, temp_directory: str | Path | None = None) -> None:
        self.temp_directory = (
            Path(temp_directory) if temp_directory is not None else Path(tempfile.gettempdir())
        )

    def snapshot_user_ids(self, uow: DatabaseUnitOfWork) -> TitleGrantTargetSnapshot:
        stream = tempfile.TemporaryFile(mode="w+b", dir=self.temp_directory)
        count = 0
        written_bytes = 0
        pending_capacity_check_bytes = 0
        try:
            if uow.connection is not None and hasattr(uow.connection, "setlimit"):
                uow.connection.setlimit(sqlite3.SQLITE_LIMIT_LENGTH, _SQLITE_TITLE_GRANT_VALUE_LIMIT)

            # Bound each Python row value even on Python versions without setlimit().
            try:
                cursor = uow.execute(
                    "SELECT substr(user_id, 1, ?) AS user_id FROM user_xiuxian",
                    (MAX_TITLE_GRANT_USER_ID_BYTES + 1,),
                )
            except sqlite3.DataError as exc:
                if getattr(exc, "sqlite_errorcode", None) == sqlite3.SQLITE_TOOBIG:
                    raise ValueError(
                        "user id exceeds the title grant snapshot limit"
                    ) from exc
                raise
            try:
                while row := cursor.fetchone():
                    user_id = str(row["user_id"])
                    encoded = user_id.encode("utf-8", errors="surrogatepass")
                    if len(encoded) > MAX_TITLE_GRANT_USER_ID_BYTES:
                        raise ValueError("user id exceeds the title grant snapshot limit")
                    record = len(encoded).to_bytes(_SNAPSHOT_LENGTH_PREFIX_BYTES, "big") + encoded
                    if (
                        not count
                        or pending_capacity_check_bytes + len(record)
                        > _SNAPSHOT_CAPACITY_CHECK_BYTES
                    ):
                        stream.flush()
                        self._preflight(len(record), cumulative_bytes=written_bytes)
                        pending_capacity_check_bytes = 0
                    stream.write(record)
                    written_bytes += len(record)
                    pending_capacity_check_bytes += len(record)
                    count += 1
            except sqlite3.DataError as exc:
                if getattr(exc, "sqlite_errorcode", None) == sqlite3.SQLITE_TOOBIG:
                    raise ValueError(
                        "user id exceeds the title grant snapshot limit"
                    ) from exc
                raise
            finally:
                cursor.close()

            stream.flush()
            if written_bytes:
                self._preflight(0, cumulative_bytes=written_bytes)
            stream.seek(0)
            return TitleGrantTargetSnapshot(stream, count)
        except Exception:
            stream.close()
            raise

    def _preflight(self, additional_bytes: int, *, cumulative_bytes: int) -> None:
        required_reserve = backup_reserve_bytes(cumulative_bytes + additional_bytes)
        additional_reserve = max(
            0,
            required_reserve - backup_reserve_bytes(additional_bytes),
        )
        preflight_capacity(
            {self.temp_directory: int(additional_bytes)},
            operation="title grant target snapshot",
            additional_reserve_bytes=additional_reserve,
        )


def _decode_titles(value: Any) -> tuple[str, ...]:
    try:
        decoded = json.loads(str(value or "[]"))
    except (TypeError, ValueError):
        decoded = []
    if not isinstance(decoded, list):
        return ()
    return tuple(sorted({str(item) for item in decoded if str(item)}))


def _payload(parts: Any) -> str:
    return json.dumps(list(parts), ensure_ascii=True, separators=(",", ":"))


class TitleEquipmentWriteRejected(DomainError):
    def __init__(self, reason: str, subject: str) -> None:
        super().__init__(reason, reason, {"reason": reason, "subject": subject})


class TitleBatchUnlockWriteRejected(DomainError):
    def __init__(self, reason: str, subject: str) -> None:
        super().__init__(reason, reason, {"reason": reason, "subject": subject})


class TitleGrantWriteRejected(DomainError):
    def __init__(self, reason: str, subject: str) -> None:
        super().__init__(reason, reason, {"reason": reason, "subject": subject})


class TitleRepository:
    """Owns the historical title projection in ``player_db``."""

    def get_state(
        self, uow: DatabaseUnitOfWork, user_id: str
    ) -> dict[str, Any] | None:
        row = uow.query_one(
            "SELECT unlocked,equipped FROM title WHERE user_id = ?",
            (str(user_id),),
        )
        return dict(row) if row is not None else None

    def ensure_schema(self, uow: DatabaseUnitOfWork) -> None:
        uow.execute("CREATE TABLE IF NOT EXISTS title(user_id TEXT PRIMARY KEY)")
        columns = {str(row[1]) for row in uow.execute("PRAGMA table_info(title)").fetchall()}
        if "unlocked" not in columns:
            uow.execute("ALTER TABLE title ADD COLUMN unlocked TEXT")
        if "equipped" not in columns:
            uow.execute("ALTER TABLE title ADD COLUMN equipped TEXT")
        uow.execute(
            "CREATE TABLE IF NOT EXISTS title_transaction_operations("
            "operation_id TEXT PRIMARY KEY,payload TEXT NOT NULL,result_status TEXT NOT NULL,"
            "title_id TEXT NOT NULL,created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP)"
        )

    def get_result(self, uow: DatabaseUnitOfWork, operation_id: str) -> TitleTransactionResult | None:
        row = uow.query_one(
            "SELECT result_status,title_id FROM title_transaction_operations WHERE operation_id = ?",
            (str(operation_id).strip(),),
        )
        if row is None:
            return None
        return TitleTransactionResult("duplicate", str(row["title_id"] or ""))

    def _previous(self, uow: DatabaseUnitOfWork, operation_id: str, payload: str) -> TitleTransactionResult | None:
        row = uow.query_one(
            "SELECT payload,result_status,title_id FROM title_transaction_operations WHERE operation_id = ?",
            (operation_id,),
        )
        if row is None:
            return None
        if str(row["payload"]) != payload:
            return TitleTransactionResult("operation_conflict")
        return TitleTransactionResult("duplicate", str(row["title_id"] or ""))

    @staticmethod
    def _record(uow: DatabaseUnitOfWork, operation_id: str, payload: str, status: str, title_id: str) -> int:
        return uow.execute(
            "INSERT INTO title_transaction_operations(operation_id,payload,result_status,title_id) VALUES (?, ?, ?, ?)",
            (operation_id, payload, status, title_id),
        ).rowcount

    def equipment_projection(
        self, uow: DatabaseUnitOfWork, user_id: str, operation_id: str,
    ) -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
        return (
            uow.query_one("SELECT * FROM title WHERE user_id=?", (user_id,)),
            uow.query_one(
                "SELECT payload,result_status,title_id FROM title_transaction_operations WHERE operation_id=?",
                (operation_id,),
            ),
        )

    def verify_equipment_projection(
        self, uow: DatabaseUnitOfWork, user_id: str, operation_id: str,
        expected: tuple[dict[str, Any] | None, dict[str, Any] | None], subject: str,
    ) -> None:
        state, receipt = self.equipment_projection(uow, user_id, operation_id)
        if state != expected[0]:
            raise TitleEquipmentWriteRejected("title_equipment_state_projection_mismatch", subject)
        if receipt != expected[1]:
            raise TitleEquipmentWriteRejected("title_equipment_receipt_projection_mismatch", subject)

    def _record_equipment(
        self, uow: DatabaseUnitOfWork, operation_id: str, user_id: str, payload: str,
        status: str, title_id: str, expected_state: dict[str, Any],
    ) -> None:
        if uow.query_one("SELECT * FROM title WHERE user_id=?", (user_id,)) != expected_state:
            raise TitleEquipmentWriteRejected("title_equipment_state_projection_mismatch", title_id)
        if self._record(uow, operation_id, payload, status, title_id) != 1:
            raise TitleEquipmentWriteRejected("title_equipment_receipt_write_rejected", title_id)
        self.verify_equipment_projection(
            uow, user_id, operation_id,
            (expected_state, {"payload": payload, "result_status": status, "title_id": title_id}), title_id,
        )

    def equip(
        self,
        uow: DatabaseUnitOfWork,
        *,
        operation_id: str,
        user_id: str,
        expected_unlocked: Any,
        expected_equipped: Any,
        title_id: str,
    ) -> TitleTransactionResult:
        operation_id, user_id, title_id = str(operation_id).strip(), str(user_id), str(title_id).strip()
        unlocked = tuple(sorted({str(item) for item in expected_unlocked}))
        expected_equipped = str(expected_equipped or "")
        if not operation_id or not user_id or not title_id:
            raise ValueError("operation, user and title are required")
        payload = _payload(["equip", user_id, title_id])
        previous = self._previous(uow, operation_id, payload)
        if previous is not None:
            return previous
        row = uow.query_one("SELECT * FROM title WHERE user_id = ?", (user_id,))
        actual_unlocked = _decode_titles(row["unlocked"]) if row else ()
        actual_equipped = str(row["equipped"] or "") if row else ""
        if actual_unlocked != unlocked or actual_equipped != expected_equipped:
            return TitleTransactionResult("state_changed", reason="title_unlocked_changed" if actual_unlocked != unlocked else "title_equipped_changed")
        if title_id not in actual_unlocked:
            return TitleTransactionResult("title_locked")
        status = "already_equipped" if actual_equipped == title_id else "applied"
        if status == "applied":
            changed = uow.execute(
                "UPDATE title SET equipped = ? WHERE user_id = ? AND CAST(COALESCE(equipped,'') AS TEXT) = ?",
                (title_id, user_id, expected_equipped),
            )
            if changed.rowcount != 1:
                raise TitleEquipmentWriteRejected("title_equip_write_rejected", title_id)
        expected_state = {**row, "equipped": title_id}
        self._record_equipment(uow, operation_id, user_id, payload, status, title_id, expected_state)
        return TitleTransactionResult(status, title_id)

    def unequip(
        self,
        uow: DatabaseUnitOfWork,
        *,
        operation_id: str,
        user_id: str,
        expected_equipped: Any,
    ) -> TitleTransactionResult:
        operation_id, user_id = str(operation_id).strip(), str(user_id)
        expected_equipped = str(expected_equipped or "")
        if not operation_id or not user_id:
            raise ValueError("operation and user are required")
        payload = _payload(["unequip", user_id])
        previous = self._previous(uow, operation_id, payload)
        if previous is not None:
            return previous
        row = uow.query_one("SELECT * FROM title WHERE user_id = ?", (user_id,))
        actual = str(row["equipped"] or "") if row else ""
        if actual != expected_equipped:
            return TitleTransactionResult("state_changed", reason="title_equipped_changed")
        if not actual:
            return TitleTransactionResult("not_equipped")
        changed = uow.execute(
            "UPDATE title SET equipped = '' WHERE user_id = ? AND CAST(COALESCE(equipped,'') AS TEXT) = ?",
            (user_id, expected_equipped),
        )
        if changed.rowcount != 1:
            raise TitleEquipmentWriteRejected("title_equip_write_rejected", expected_equipped)
        self._record_equipment(
            uow, operation_id, user_id, payload, "applied", expected_equipped, {**row, "equipped": ""},
        )
        return TitleTransactionResult("applied", expected_equipped)

    def season_source(self, uow, plan):
        row = uow.query_one("SELECT * FROM season_title_sources WHERE user_id=? AND period_key=? AND rank_type=?",
                            (plan["user_id"], plan["period_key"], plan["rank_type"]))
        if row is not None and any(row[key] != value for key, value in {
            "operation_id": plan["operation_id"], "title_id": plan["reward_key"], "snapshot_id": plan["snapshot_id"],
        }.items()):
            raise DomainError("season_title_source_conflict", "season title source conflicts with frozen plan",
                              {"reason": "season_title_source_conflict", "subject": plan["rank_type"]})
        return row

    def grant_season(self, uow, *, plan, applied_at):
        from ..base.season_reward_domain import TITLE_DEFINITIONS

        if plan["reward_key"] not in TITLE_DEFINITIONS:
            raise ValueError("unsupported season title")
        source = self.season_source(uow, plan)
        if source is not None:
            return source
        state = self.get_state(uow, plan["user_id"])
        result = self.grant(uow, operation_id=f"season-title:{plan['operation_id']}", user_id=plan["user_id"],
                            expected_unlocked=_decode_titles(state["unlocked"]) if state else (), title_id=plan["reward_key"])
        if result.status not in {"applied", "duplicate", "already_unlocked"}:
            raise DomainError("season_title_grant_rejected", "season title grant was rejected",
                              {"reason": result.reason or "season_title_grant_rejected", "subject": plan["rank_type"]})
        changed = uow.execute("INSERT INTO season_title_sources VALUES(?,?,?,?,?,?,?)",
                              (plan["user_id"], plan["period_key"], plan["rank_type"], plan["operation_id"],
                               plan["reward_key"], plan["snapshot_id"], applied_at))
        source = self.season_source(uow, plan)
        state = self.get_state(uow, plan["user_id"])
        if (changed.rowcount != 1 or source is None or source["applied_at"] != applied_at
                or state is None or plan["reward_key"] not in _decode_titles(state["unlocked"])):
            raise RuntimeError("season title and source write verification failed")
        return source

    def grant(
        self,
        uow: DatabaseUnitOfWork,
        *,
        operation_id: str,
        user_id: str,
        expected_unlocked: Any,
        title_id: str,
    ) -> TitleTransactionResult:
        operation_id, user_id, title_id = str(operation_id).strip(), str(user_id), str(title_id).strip()
        unlocked = tuple(sorted({str(item) for item in expected_unlocked}))
        if not operation_id or not user_id or not title_id:
            raise ValueError("operation, user and title are required")
        payload = _payload(["grant", user_id, title_id])
        previous = self._previous(uow, operation_id, payload)
        if previous is not None:
            return previous
        row = uow.query_one("SELECT * FROM title WHERE user_id = ?", (user_id,))
        actual = _decode_titles(row["unlocked"]) if row else ()
        if actual != unlocked:
            return TitleTransactionResult("state_changed", reason="title_unlocked_changed")
        if title_id in actual:
            return TitleTransactionResult("already_unlocked", title_id)
        updated = tuple(sorted((*actual, title_id)))
        value = json.dumps(updated, ensure_ascii=False)
        if row is None:
            changed = uow.execute("INSERT INTO title(user_id,unlocked,equipped) VALUES (?, ?, '')", (user_id, value))
            expected_state = {"user_id": user_id, "unlocked": value, "equipped": ""}
        else:
            expected_state = {**row, "unlocked": value}
            changed = uow.execute(
                "UPDATE title SET unlocked = ? WHERE user_id = ? AND COALESCE(unlocked,'') = ?",
                (value, user_id, str(row["unlocked"] or "")),
            )
        if changed.rowcount != 1:
            raise TitleGrantWriteRejected("title_grant_state_write_rejected", title_id)
        if uow.query_one("SELECT * FROM title WHERE user_id=?", (user_id,)) != expected_state:
            raise TitleGrantWriteRejected("title_grant_state_projection_mismatch", title_id)
        if self._record(uow, operation_id, payload, "applied", title_id) != 1:
            raise TitleGrantWriteRejected("title_grant_receipt_write_rejected", title_id)
        self.verify_grant_projection(
            uow, user_id, operation_id,
            (expected_state, {"payload": payload, "result_status": "applied", "title_id": title_id}), title_id,
        )
        return TitleTransactionResult("applied", title_id)

    def verify_grant_projection(self, uow, user_id, operation_id, expected, subject):
        state, receipt = self.equipment_projection(uow, user_id, operation_id)
        if state != expected[0]:
            raise TitleGrantWriteRejected("title_grant_state_projection_mismatch", subject)
        if receipt != expected[1]:
            raise TitleGrantWriteRejected("title_grant_receipt_projection_mismatch", subject)

    def unlock_batch(
        self,
        uow: DatabaseUnitOfWork,
        *,
        operation_id: str,
        user_id: str,
        expected_unlocked: Any,
        title_ids: Any,
    ) -> TitleTransactionResult:
        operation_id, user_id = str(operation_id).strip(), str(user_id)
        expected = tuple(sorted({str(item) for item in expected_unlocked}))
        additions = tuple(sorted({str(item) for item in title_ids if str(item)} - set(expected)))
        joined = ",".join(additions)
        if not operation_id or not user_id:
            raise ValueError("operation and user are required")
        payload = _payload(["unlock_batch", user_id, additions])
        previous = self._previous(uow, operation_id, payload)
        if previous is not None:
            return previous
        row = uow.query_one("SELECT * FROM title WHERE user_id = ?", (user_id,))
        actual = _decode_titles(row["unlocked"]) if row else ()
        if actual != expected:
            return TitleTransactionResult("state_changed", joined, reason="title_unlocked_changed")
        result_ids = tuple(sorted(set(actual) | set(additions)))
        expected_state = row
        if additions:
            value = json.dumps(result_ids, ensure_ascii=False)
            expected_state = {**(row or {"user_id": user_id, "equipped": ""}), "unlocked": value}
            if row is None:
                changed = uow.execute("INSERT INTO title(user_id,unlocked,equipped) VALUES (?, ?, '')", (user_id, value))
            else:
                changed = uow.execute("UPDATE title SET unlocked = ? WHERE user_id = ?", (value, user_id))
            if changed.rowcount != 1:
                raise TitleBatchUnlockWriteRejected("title_batch_unlock_state_write_rejected", joined)
        if uow.query_one("SELECT * FROM title WHERE user_id=?", (user_id,)) != expected_state:
            raise TitleBatchUnlockWriteRejected("title_batch_unlock_state_projection_mismatch", joined)
        if self._record(uow, operation_id, payload, "applied", joined) != 1:
            raise TitleBatchUnlockWriteRejected("title_batch_unlock_receipt_write_rejected", joined)
        self.verify_unlock_projection(uow, user_id, operation_id, (
            expected_state, {"payload": payload, "result_status": "applied", "title_id": joined},
        ), joined)
        return TitleTransactionResult("applied", joined)

    def verify_unlock_projection(self, uow, user_id, operation_id, expected, subject):
        state, receipt = self.equipment_projection(uow, user_id, operation_id)
        if state != expected[0]:
            raise TitleBatchUnlockWriteRejected("title_batch_unlock_state_projection_mismatch", subject)
        if receipt != expected[1]:
            raise TitleBatchUnlockWriteRejected("title_batch_unlock_receipt_projection_mismatch", subject)


__all__ = ["TitleRepository"]
