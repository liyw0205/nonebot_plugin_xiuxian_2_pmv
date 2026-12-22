from __future__ import annotations

from datetime import datetime, timezone
import json

import pytest

from nonebot_plugin_xiuxian_2.core.errors import DomainError
from nonebot_plugin_xiuxian_2.features.sign_in.legacy_lottery_import import (
    MIGRATION_KEY,
    LegacyLotteryImportApplication,
)
from nonebot_plugin_xiuxian_2.features.sign_in.lottery_repository import LotteryRepository
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork


class FixedClock:
    def now(self) -> datetime:
        return datetime(2026, 12, 13, tzinfo=timezone.utc)


def test_import_uses_explicit_cutover_and_persists_verifiable_source(tmp_path):
    database = tmp_path / "game.db"
    source = tmp_path / "lottery_pool.json"
    source.write_text(json.dumps({
        "pool": 8765432,
        "participants": ["u1", "u2", "u1"],
        "last_winner": {
            "user_id": "u0", "name": "旧中奖者", "time": "2026-12-12 21:00:00",
            "amount": 123456, "lottery_number": 666,
        },
    }), encoding="utf-8")
    application = LegacyLotteryImportApplication(database, clock=FixedClock())

    result = application.import_json(source, participants_business_date="2026-12-13")
    repeated = application.import_json(source, participants_business_date="2026-12-13")

    assert result.status == "migrated"
    assert repeated.status == "duplicate"
    assert result.source_sha256
    assert result.participants == 2
    with DatabaseUnitOfWork(database, read_only=True) as uow:
        assert application.marker_status(uow) is None
        assert uow.query_one("SELECT pool_amount FROM lottery_pool_state")["pool_amount"] == 8765432
        participants = uow.query_all(
            "SELECT user_id,business_date FROM lottery_participants ORDER BY user_id"
        )
        assert [(row["user_id"], row["business_date"]) for row in participants] == [
            ("u1", "2026-12-13"), ("u2", "2026-12-13"),
        ]
        winner = uow.query_one("SELECT user_id,user_name,prize_amount FROM lottery_winner_history")
        assert (winner["user_id"], winner["user_name"], winner["prize_amount"]) == (
            "u0", "旧中奖者", 123456,
        )


def test_import_rejects_non_pristine_sql_without_overwriting_pool(tmp_path):
    database = tmp_path / "game.db"
    source = tmp_path / "lottery_pool.json"
    source.write_text('{"pool": 100}', encoding="utf-8")
    application = LegacyLotteryImportApplication(database, clock=FixedClock())
    with DatabaseUnitOfWork(database, immediate=True) as uow:
        LotteryRepository.ensure_schema(uow)
        uow.execute("UPDATE lottery_pool_state SET pool_amount=50 WHERE state_id=1")

    with pytest.raises(DomainError) as failure:
        application.import_json(source, participants_business_date="2026-12-13")

    assert failure.value.details == {
        "reason": "legacy_lottery_sql_not_pristine", "subject": "lottery_pool_state",
    }
    with DatabaseUnitOfWork(database, read_only=True) as uow:
        assert uow.query_one("SELECT pool_amount FROM lottery_pool_state")["pool_amount"] == 50
        assert uow.query_one("SELECT COUNT(*) AS n FROM lottery_legacy_migrations")["n"] == 0


def test_rejected_participant_receipt_rolls_back_pool_and_marker(tmp_path):
    database = tmp_path / "game.db"
    source = tmp_path / "lottery_pool.json"
    source.write_text('{"pool": 250000, "participants": ["u1"]}', encoding="utf-8")
    application = LegacyLotteryImportApplication(database, clock=FixedClock())
    with DatabaseUnitOfWork(database, immediate=True) as uow:
        LotteryRepository.ensure_schema(uow)
        uow.execute(
            "CREATE TRIGGER reject_legacy_participant BEFORE INSERT ON lottery_participants "
            "BEGIN SELECT RAISE(IGNORE); END"
        )

    with pytest.raises(DomainError) as rejected:
        application.import_json(source, participants_business_date="2026-12-13")
    assert rejected.value.details == {
        "reason": "legacy_lottery_participant_write_rejected",
        "subject": "lottery_participants",
    }
    with DatabaseUnitOfWork(database, read_only=True) as uow:
        assert uow.query_one("SELECT pool_amount FROM lottery_pool_state")["pool_amount"] == 0
        assert uow.query_one("SELECT COUNT(*) AS n FROM lottery_participants")["n"] == 0
        assert uow.query_one("SELECT COUNT(*) AS n FROM lottery_legacy_migrations")["n"] == 0


def test_missing_or_invalid_source_fails_before_creating_migration_schema(tmp_path):
    database = tmp_path / "game.db"
    application = LegacyLotteryImportApplication(database, clock=FixedClock())

    with pytest.raises(DomainError) as missing:
        application.import_json(tmp_path / "missing.json", participants_business_date="2026-12-13")
    assert missing.value.details["reason"] == "legacy_lottery_source_missing"
    assert not database.exists()

    invalid = tmp_path / "invalid.json"
    invalid.write_text("[]", encoding="utf-8")
    with pytest.raises(DomainError) as malformed:
        application.import_json(invalid, participants_business_date="2026-12-13")
    assert malformed.value.details["reason"] == "legacy_lottery_payload_invalid"
    assert not database.exists()


def test_empty_pool_requires_explicit_initialization(tmp_path):
    database = tmp_path / "game.db"
    application = LegacyLotteryImportApplication(database, clock=FixedClock())

    result = application.initialize_empty(participants_business_date="2026-12-13")

    assert result.status == "migrated"
    with DatabaseUnitOfWork(database, read_only=True) as uow:
        assert application.marker_status(uow) is None
        assert uow.query_one("SELECT pool_amount FROM lottery_pool_state")["pool_amount"] == 0


def test_old_marker_is_recognized_from_legacy_receipts_without_reimporting_live_pool(tmp_path):
    database = tmp_path / "game.db"
    legacy_date = "2026-12-12"
    migrated_at = "2026-12-12 08:00:00"
    original = {
        "pool": 8765432,
        "participants": ["u1", "u2", "u1"],
        "last_winner": {
            "user_id": "u0", "name": "旧中奖者", "time": "2026-12-11 21:00:00",
            "amount": 123456, "lottery_number": 666,
        },
        "unused_legacy_field": {"kept_in_source_marker": True},
    }
    old_payload = json.dumps(original, ensure_ascii=True, sort_keys=True, separators=(",", ":"))
    with DatabaseUnitOfWork(database, immediate=True) as uow:
        LotteryRepository.ensure_schema(uow)
        # The pool and append-only records already include later lottery activity.
        uow.execute("UPDATE lottery_pool_state SET pool_amount=? WHERE state_id=1", (7654321,))
        for user_id in ("u1", "u2"):
            uow.execute(
                "INSERT INTO lottery_participants(business_date,user_id,operation_id,participated_at) "
                "VALUES(?,?,?,?)",
                (legacy_date, user_id, f"legacy-json:{legacy_date}:{user_id}", migrated_at),
            )
        uow.execute(
            "INSERT INTO lottery_winner_history(operation_id,user_id,user_name,prize_tier,lottery_number,prize_amount,won_at) "
            "VALUES(?,?,?,?,?,?,?)",
            (
                "legacy-json:last-winner", "u0", "旧中奖者", "legacy", 666, 123456,
                "2026-12-11 21:00:00",
            ),
        )
        uow.execute(
            "INSERT INTO lottery_settlement_operations VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (
                "lottery:later", "u3", "后续道友", "2026-12-13", 1, 100000, "none", 0,
                8765432, 9765432, 1, 100, "2026-12-13 08:00:00",
            ),
        )
        uow.execute(
            "INSERT INTO lottery_legacy_migrations(migration_key,source_path,payload,migrated_at) "
            "VALUES(?,?,?,?)",
            (MIGRATION_KEY, "/old/plugin/lottery_pool.json", old_payload, migrated_at),
        )

    source = tmp_path / "legacy.json"
    source.write_text(json.dumps(original), encoding="utf-8")
    application = LegacyLotteryImportApplication(database, clock=FixedClock())
    with DatabaseUnitOfWork(database, read_only=True) as uow:
        assert application.marker_status(uow) is None

    with pytest.raises(DomainError) as conflict:
        application.import_json(source, participants_business_date="2026-12-13")
    assert conflict.value.details == {
        "reason": "legacy_lottery_migration_conflict",
        "subject": "lottery_legacy_migrations",
    }
    with DatabaseUnitOfWork(database, read_only=True) as uow:
        assert application.marker_status(uow) is None
        marker = str(uow.query_one(
            "SELECT payload FROM lottery_legacy_migrations WHERE migration_key=?", (MIGRATION_KEY,),
        )["payload"])
        assert marker == old_payload
        assert uow.query_one("SELECT pool_amount FROM lottery_pool_state")["pool_amount"] == 7654321
        assert uow.query_one("SELECT COUNT(*) AS n FROM lottery_participants")["n"] == 2
        assert uow.query_one("SELECT COUNT(*) AS n FROM lottery_winner_history")["n"] == 1
        assert uow.query_one("SELECT COUNT(*) AS n FROM lottery_settlement_operations")["n"] == 1

    with DatabaseUnitOfWork(database, immediate=True) as uow:
        uow.execute(
            "UPDATE lottery_participants SET operation_id='legacy-json:corrupt' "
            "WHERE user_id='u1' AND business_date=?",
            (legacy_date,),
        )
    with DatabaseUnitOfWork(database, read_only=True) as uow:
        assert application.marker_status(uow) == (
            "lottery_legacy_migration_unverified", "lottery_legacy_migrations",
        )


def test_malformed_old_marker_fails_closed_without_crashing_or_overwriting_pool(tmp_path):
    database = tmp_path / "game.db"
    source = tmp_path / "legacy.json"
    source.write_text('{"pool": 100}', encoding="utf-8")
    with DatabaseUnitOfWork(database, immediate=True) as uow:
        LotteryRepository.ensure_schema(uow)
        uow.execute("UPDATE lottery_pool_state SET pool_amount=75 WHERE state_id=1")
        uow.execute(
            "INSERT INTO lottery_legacy_migrations(migration_key,source_path,payload,migrated_at) "
            "VALUES(?,?,?,?)",
            (MIGRATION_KEY, "/old/plugin/lottery_pool.json", "[]", "2026-12-12 08:00:00"),
        )

    application = LegacyLotteryImportApplication(database, clock=FixedClock())
    with DatabaseUnitOfWork(database, read_only=True) as uow:
        assert application.marker_status(uow) == (
            "lottery_legacy_migration_unverified", "lottery_legacy_migrations",
        )
    with pytest.raises(DomainError) as conflict:
        application.import_json(source, participants_business_date="2026-12-13")
    assert conflict.value.details == {
        "reason": "legacy_lottery_migration_conflict",
        "subject": "lottery_legacy_migrations",
    }
    with DatabaseUnitOfWork(database, read_only=True) as uow:
        assert uow.query_one("SELECT pool_amount FROM lottery_pool_state")["pool_amount"] == 75
