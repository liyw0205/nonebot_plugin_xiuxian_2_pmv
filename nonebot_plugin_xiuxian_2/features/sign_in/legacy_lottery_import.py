from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime
import hashlib
import json
from pathlib import Path
import sqlite3
from typing import Any

from ...core.errors import DomainError
from ...infrastructure.clock import SystemClock
from ...infrastructure.database import DatabaseUnitOfWork
from .lottery_repository import LotteryRepository


MIGRATION_KEY = "legacy-lottery-pool-json-v1"
_MAX_SQLITE_INTEGER = (1 << 63) - 1


@dataclass(frozen=True)
class LegacyLotteryImportResult:
    status: str
    source_path: str
    source_sha256: str
    participants_business_date: str
    pool: int
    participants: int


class LegacyLotteryImportApplication:
    """Explicitly import the old JSON pool before lottery use is enabled."""

    def __init__(self, database: str | Path, *, clock: Any | None = None) -> None:
        self.database = str(database)
        self.clock = clock or SystemClock()
        self.repository = LotteryRepository()

    @staticmethod
    def _failure(reason: str, subject: str, message: str) -> DomainError:
        return DomainError(reason, message, {"reason": reason, "subject": subject})

    @staticmethod
    def _business_date(value: str | date) -> str:
        try:
            normalized = date.fromisoformat(value.isoformat() if isinstance(value, date) else str(value).strip())
        except (TypeError, ValueError) as exc:
            raise LegacyLotteryImportApplication._failure(
                "legacy_lottery_cutover_date_invalid", "business_date",
                "legacy lottery participant date is invalid",
            ) from exc
        return normalized.isoformat()

    @staticmethod
    def _integer(value: Any, *, field: str, default: int | None = None) -> int:
        if value is None and default is not None:
            return default
        if type(value) is int:
            result = value
        elif isinstance(value, str) and value.strip().isdecimal():
            result = int(value.strip())
        else:
            raise LegacyLotteryImportApplication._failure(
                "legacy_lottery_payload_invalid", "legacy_lottery_source",
                f"legacy lottery {field} is invalid",
            )
        if result < 0 or result > _MAX_SQLITE_INTEGER:
            raise LegacyLotteryImportApplication._failure(
                "legacy_lottery_payload_invalid", "legacy_lottery_source",
                f"legacy lottery {field} is outside SQLite integer range",
            )
        return result

    @classmethod
    def _legacy_payload(cls, raw: bytes) -> dict[str, Any]:
        try:
            value = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise cls._failure(
                "legacy_lottery_source_invalid", "legacy_lottery_source",
                "legacy lottery JSON cannot be read",
            ) from exc
        if not isinstance(value, dict):
            raise cls._failure(
                "legacy_lottery_payload_invalid", "legacy_lottery_source",
                "legacy lottery JSON must contain an object",
            )

        pool = cls._integer(value.get("pool", 0), field="pool")
        raw_participants = value.get("participants", [])
        if not isinstance(raw_participants, list):
            raise cls._failure(
                "legacy_lottery_payload_invalid", "legacy_lottery_source",
                "legacy lottery participants must be a list",
            )
        participants: list[str] = []
        seen: set[str] = set()
        for entry in raw_participants:
            if type(entry) not in (str, int):
                raise cls._failure(
                    "legacy_lottery_payload_invalid", "legacy_lottery_source",
                    "legacy lottery participant identity is invalid",
                )
            user_id = str(entry).strip()
            if not user_id:
                raise cls._failure(
                    "legacy_lottery_payload_invalid", "legacy_lottery_source",
                    "legacy lottery participant identity is empty",
                )
            if user_id not in seen:
                seen.add(user_id)
                participants.append(user_id)

        winner = value.get("last_winner")
        if winner is not None:
            if not isinstance(winner, dict) or not str(winner.get("name", "")).strip():
                raise cls._failure(
                    "legacy_lottery_payload_invalid", "legacy_lottery_source",
                    "legacy lottery winner record is invalid",
                )
            winner = {
                "user_id": str(winner.get("user_id", "")).strip(),
                "name": str(winner["name"]).strip(),
                "time": str(winner.get("time", "")).strip(),
                "amount": cls._integer(winner.get("amount", 0), field="winner amount"),
                "lottery_number": cls._integer(
                    winner.get("lottery_number", 0), field="winner number"
                ),
            }
        return {"pool": pool, "participants": participants, "last_winner": winner}

    @staticmethod
    def _canonical_json(value: Any) -> str:
        return json.dumps(value, ensure_ascii=True, sort_keys=True, separators=(",", ":"))

    @staticmethod
    def _legacy_nonnegative_integer(value: Any) -> int:
        try:
            result = max(0, int(value))
        except (TypeError, ValueError, OverflowError):
            return 0
        if result > _MAX_SQLITE_INTEGER:
            raise ValueError("legacy value is outside SQLite integer range")
        return result

    @classmethod
    def _legacy_sql_projection(cls, document: dict[str, Any]) -> dict[str, Any]:
        """Reproduce the old importer projection for an already-migrated SQL DB."""
        participants: list[str] = []
        seen: set[str] = set()
        raw_participants = document.get("participants", [])
        if isinstance(raw_participants, list):
            for value in raw_participants:
                user_id = str(value).strip()
                if user_id and user_id not in seen:
                    seen.add(user_id)
                    participants.append(user_id)

        raw_winner = document.get("last_winner")
        winner = None
        if isinstance(raw_winner, dict) and str(raw_winner.get("name", "")).strip():
            winner = {
                "user_id": str(raw_winner.get("user_id", "")).strip(),
                "name": str(raw_winner.get("name", "")).strip(),
                "time": str(raw_winner.get("time", "")).strip(),
                "amount": cls._legacy_nonnegative_integer(raw_winner.get("amount")),
                "lottery_number": cls._legacy_nonnegative_integer(
                    raw_winner.get("lottery_number")
                ),
            }
        return {
            "pool": cls._legacy_nonnegative_integer(document.get("pool")),
            "participants": participants,
            "last_winner": winner,
        }

    @staticmethod
    def _metadata(
        *, mode: str, source_sha256: str, participants_business_date: str,
        legacy: dict[str, Any],
    ) -> str:
        legacy_bytes = LegacyLotteryImportApplication._canonical_json(legacy).encode("utf-8")
        metadata = {
            "schema_version": 2,
            "mode": mode,
            "source_sha256": source_sha256,
            "payload_sha256": hashlib.sha256(legacy_bytes).hexdigest(),
            "participants_business_date": participants_business_date,
            "legacy": legacy,
        }
        return LegacyLotteryImportApplication._canonical_json(metadata)

    @classmethod
    def _legacy_marker_is_verifiable(
        cls, uow: DatabaseUnitOfWork, row: Any, document: dict[str, Any]
    ) -> bool:
        if not isinstance(document, dict):
            return False
        payload = str(row["payload"])
        if cls._canonical_json(document) != payload:
            return False
        legacy = cls._legacy_sql_projection(document)
        migrated_at = str(row["migrated_at"])

        pool_state = uow.query_one(
            "SELECT pool_amount FROM lottery_pool_state WHERE state_id=1"
        )
        if pool_state is None:
            return False
        pool = int(pool_state["pool_amount"])
        if pool < 0 or pool > _MAX_SQLITE_INTEGER:
            return False

        participants = uow.query_all(
            "SELECT business_date,user_id,operation_id,participated_at "
            "FROM lottery_participants WHERE substr(operation_id,1,?)=?",
            (len("legacy-json:"), "legacy-json:"),
        )
        if len(participants) != len(legacy["participants"]):
            return False
        expected_users = set(legacy["participants"])
        actual_users: set[str] = set()
        participant_dates: set[str] = set()
        for participant in participants:
            user_id = str(participant["user_id"])
            business_date = date.fromisoformat(str(participant["business_date"])).isoformat()
            if (
                user_id not in expected_users
                or user_id in actual_users
                or str(participant["operation_id"])
                != f"legacy-json:{business_date}:{user_id}"
                or str(participant["participated_at"]) != migrated_at
            ):
                return False
            actual_users.add(user_id)
            participant_dates.add(business_date)
        if actual_users != expected_users or len(participant_dates) > 1:
            return False

        winner = legacy["last_winner"]
        winner_row = uow.query_one(
            "SELECT user_id,user_name,prize_tier,lottery_number,prize_amount,won_at "
            "FROM lottery_winner_history WHERE operation_id=?",
            ("legacy-json:last-winner",),
        )
        if winner is None:
            return winner_row is None
        expected_time = winner["time"] or migrated_at
        return winner_row is not None and (
            str(winner_row["user_id"]) == winner["user_id"]
            and str(winner_row["user_name"]) == winner["name"]
            and str(winner_row["prize_tier"]) == "legacy"
            and int(winner_row["lottery_number"]) == winner["lottery_number"]
            and int(winner_row["prize_amount"]) == winner["amount"]
            and str(winner_row["won_at"]) == expected_time
        )

    @classmethod
    def marker_status(cls, uow: DatabaseUnitOfWork) -> tuple[str, str] | None:
        """Return None only when the persisted import marker is verifiable."""
        try:
            row = uow.query_one(
                "SELECT source_path,payload,migrated_at FROM lottery_legacy_migrations WHERE migration_key=?",
                (MIGRATION_KEY,),
            )
        except sqlite3.Error:
            return "lottery_legacy_migration_unverified", "lottery_legacy_migrations"
        if row is None:
            return "lottery_legacy_migration_missing", "lottery_legacy_migrations"
        try:
            metadata = json.loads(str(row["payload"]))
            if isinstance(metadata, dict) and "schema_version" not in metadata:
                return None if cls._legacy_marker_is_verifiable(uow, row, metadata) else (
                    "lottery_legacy_migration_unverified", "lottery_legacy_migrations"
                )
            business_date = date.fromisoformat(str(metadata["participants_business_date"]))
            checksum = str(metadata["source_sha256"])
            payload_checksum = str(metadata["payload_sha256"])
            mode = str(metadata["mode"])
            legacy = metadata["legacy"]
            legacy_bytes = cls._canonical_json(legacy).encode("utf-8")
            normalized = cls._legacy_payload(legacy_bytes)
            valid = (
                metadata["schema_version"] == 2
                and business_date.isoformat() == metadata["participants_business_date"]
                and len(checksum) == 64
                and all(char in "0123456789abcdef" for char in checksum)
                and payload_checksum == hashlib.sha256(legacy_bytes).hexdigest()
                and isinstance(legacy, dict)
                and normalized == legacy
                and mode in {"legacy_json", "explicit_empty"}
            )
            if mode == "explicit_empty":
                valid = valid and str(row["source_path"]) == "explicit-empty"
                valid = valid and checksum == hashlib.sha256(b"").hexdigest()
                valid = valid and legacy == {"pool": 0, "participants": [], "last_winner": None}
            elif mode == "legacy_json":
                valid = valid and Path(str(row["source_path"])).is_absolute()
            if not valid:
                raise ValueError("inconsistent migration marker")
        except (DomainError, KeyError, TypeError, ValueError, json.JSONDecodeError, sqlite3.Error):
            return "lottery_legacy_migration_unverified", "lottery_legacy_migrations"
        return None

    def import_json(
        self,
        source_path: str | Path,
        *,
        participants_business_date: str | date,
    ) -> LegacyLotteryImportResult:
        try:
            source = Path(source_path).expanduser().resolve(strict=True)
            raw = source.read_bytes()
        except (OSError, RuntimeError) as exc:
            raise self._failure(
                "legacy_lottery_source_missing", "legacy_lottery_source",
                "legacy lottery source file is unavailable",
            ) from exc
        legacy = self._legacy_payload(raw)
        return self._import(
            source_path=str(source),
            source_sha256=hashlib.sha256(raw).hexdigest(),
            participants_business_date=self._business_date(participants_business_date),
            mode="legacy_json",
            legacy=legacy,
        )

    def initialize_empty(
        self, *, participants_business_date: str | date
    ) -> LegacyLotteryImportResult:
        return self._import(
            source_path="explicit-empty",
            source_sha256=hashlib.sha256(b"").hexdigest(),
            participants_business_date=self._business_date(participants_business_date),
            mode="explicit_empty",
            legacy={"pool": 0, "participants": [], "last_winner": None},
        )

    def _import(
        self,
        *,
        source_path: str,
        source_sha256: str,
        participants_business_date: str,
        mode: str,
        legacy: dict[str, Any],
    ) -> LegacyLotteryImportResult:
        value = self.clock.now() if hasattr(self.clock, "now") else self.clock()
        if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
            raise self._failure(
                "legacy_lottery_import_time_invalid", "clock",
                "lottery import clock must return a timezone-aware datetime",
            )
        migrated_at = value.isoformat()
        metadata = self._metadata(
            mode=mode,
            source_sha256=source_sha256,
            participants_business_date=participants_business_date,
            legacy=legacy,
        )
        with DatabaseUnitOfWork(self.database, immediate=True) as uow:
            self.repository.ensure_schema(uow)
            existing = uow.query_one(
                "SELECT source_path,payload FROM lottery_legacy_migrations WHERE migration_key=?",
                (MIGRATION_KEY,),
            )
            if existing is not None:
                status = self.marker_status(uow)
                if status is None and str(existing["source_path"]) == source_path and str(existing["payload"]) == metadata:
                    return LegacyLotteryImportResult(
                        "duplicate", source_path, source_sha256,
                        participants_business_date, int(legacy["pool"]),
                        len(legacy["participants"]),
                    )
                raise self._failure(
                    "legacy_lottery_migration_conflict", "lottery_legacy_migrations",
                    "lottery legacy migration marker conflicts with this source",
                )

            states = uow.query_all(
                "SELECT state_id,pool_amount FROM lottery_pool_state ORDER BY state_id"
            )
            try:
                pristine_state = (
                    len(states) == 1
                    and int(states[0]["state_id"]) == 1
                    and int(states[0]["pool_amount"]) == 0
                )
            except (TypeError, ValueError, OverflowError):
                pristine_state = False
            populated = any(
                uow.query_one(f"SELECT 1 AS present FROM {table} LIMIT 1") is not None
                for table in (
                    "lottery_settlement_operations",
                    "lottery_participants",
                    "lottery_winner_history",
                    "lottery_legacy_migrations",
                )
            )
            if not pristine_state or populated:
                raise self._failure(
                    "legacy_lottery_sql_not_pristine", "lottery_pool_state",
                    "lottery SQL state already contains data and cannot be replaced",
                )

            changed = uow.execute(
                "UPDATE lottery_pool_state SET pool_amount=?,updated_at=? WHERE state_id=1 AND pool_amount=0",
                (legacy["pool"], migrated_at),
            )
            if changed.rowcount != 1:
                raise self._failure(
                    "legacy_lottery_sql_not_pristine", "lottery_pool_state",
                    "lottery SQL pool changed during legacy import",
                )
            for user_id in legacy["participants"]:
                inserted = uow.execute(
                    "INSERT INTO lottery_participants(business_date,user_id,operation_id,participated_at) VALUES(?,?,?,?)",
                    (
                        participants_business_date,
                        user_id,
                        f"legacy-json:{participants_business_date}:{user_id}",
                        migrated_at,
                    ),
                )
                if inserted.rowcount != 1:
                    raise self._failure(
                        "legacy_lottery_participant_write_rejected", "lottery_participants",
                        "legacy lottery participant receipt was not saved",
                    )
            winner = legacy["last_winner"]
            if winner is not None:
                occurred_at = winner["time"] or migrated_at
                inserted = uow.execute(
                    "INSERT INTO lottery_winner_history(operation_id,user_id,user_name,prize_tier,lottery_number,prize_amount,won_at) VALUES(?,?,?,?,?,?,?)",
                    (
                        "legacy-json:last-winner",
                        winner["user_id"],
                        winner["name"],
                        "legacy",
                        winner["lottery_number"],
                        winner["amount"],
                        occurred_at,
                    ),
                )
                if inserted.rowcount != 1:
                    raise self._failure(
                        "legacy_lottery_winner_write_rejected", "lottery_winner_history",
                        "legacy lottery winner history was not saved",
                    )
            marker = uow.execute(
                "INSERT INTO lottery_legacy_migrations(migration_key,source_path,payload,migrated_at) VALUES(?,?,?,?)",
                (MIGRATION_KEY, source_path, metadata, migrated_at),
            )
            if marker.rowcount != 1 or self.marker_status(uow) is not None:
                raise self._failure(
                    "legacy_lottery_marker_write_rejected", "lottery_legacy_migrations",
                    "verified lottery migration marker was not saved",
                )
            return LegacyLotteryImportResult(
                "migrated", source_path, source_sha256,
                participants_business_date, int(legacy["pool"]),
                len(legacy["participants"]),
            )


__all__ = [
    "LegacyLotteryImportApplication",
    "LegacyLotteryImportResult",
    "MIGRATION_KEY",
]
