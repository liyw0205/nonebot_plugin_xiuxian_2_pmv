from datetime import datetime, timezone

from nonebot_plugin_xiuxian_2.features.world_events.migrations import apply_world_events_player
from nonebot_plugin_xiuxian_2.features.world_events.spirit_vein_effect import (
    SPIRIT_VEIN_EXP_BONUS_RATE,
    SpiritVeinExperienceEffectReader,
)
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork


def _event_state(database, *, status="active", ends_at="2026-01-01 13:00:00"):
    with DatabaseUnitOfWork(database) as uow:
        apply_world_events_player(uow)
        uow.execute(
            "INSERT INTO world_event_state "
            "(user_id,active,status,event_id,event_type,name,period,manual,bosses,participants,claimed,started_at,ends_at,last_result) "
            "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (
                "spirit_vein", 1, status, "vein-1", "spirit_vein", "天降灵脉", "2026-01-01", 1,
                "{}", "{}", "{}", "2026-01-01 12:00:00", ends_at, "",
            ),
        )


def test_training_effect_uses_stored_active_window_and_domain_owned_bonus(tmp_path):
    database = tmp_path / "player.db"
    _event_state(database)

    result = SpiritVeinExperienceEffectReader(database).read(
        datetime(2026, 1, 1, 12, 30, tzinfo=timezone.utc)
    )

    assert result.status == "active"
    assert result.multiplier == 1 + SPIRIT_VEIN_EXP_BONUS_RATE == 1.2
    assert result.message == "\n天降灵脉加成：修为+20%"


def test_missing_or_expired_event_is_inactive_and_read_does_not_expire_state(tmp_path):
    missing_database = tmp_path / "missing.db"
    with DatabaseUnitOfWork(missing_database):
        pass
    missing = SpiritVeinExperienceEffectReader(missing_database).read(
        datetime(2026, 1, 1, 12, 30, tzinfo=timezone.utc)
    )
    assert (missing.status, missing.multiplier, missing.reason) == (
        "inactive", 1.0, "schema_missing",
    )

    database = tmp_path / "player.db"
    _event_state(database, ends_at="2026-01-01 12:30:00")
    expired = SpiritVeinExperienceEffectReader(database).read(
        datetime(2026, 1, 1, 12, 30, tzinfo=timezone.utc)
    )
    assert (expired.status, expired.multiplier, expired.reason) == (
        "inactive", 1.0, "event_expired",
    )
    with DatabaseUnitOfWork(database, read_only=True) as uow:
        assert uow.query_one(
            "SELECT status FROM world_event_state WHERE user_id='spirit_vein'"
        )["status"] == "active"
