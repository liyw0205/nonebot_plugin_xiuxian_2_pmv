"""Read-only, host-neutral projection of the training spirit-vein bonus."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

from ...infrastructure.clock import SystemClock
from ...infrastructure.database import DatabaseUnitOfWork
from .event_state import event_state_schema_ready, read_event_state


SPIRIT_VEIN_EVENT_KEY = "spirit_vein"
SPIRIT_VEIN_EXP_BONUS_RATE = 0.20


@dataclass(frozen=True)
class SpiritVeinExperienceEffect:
    status: str
    multiplier: float
    message: str
    reason: str = ""

    @property
    def active(self) -> bool:
        return self.status == "active"


class SpiritVeinExperienceEffectReader:
    """Read one persisted event snapshot; never expire or initialize state."""

    def __init__(self, player_database: str | Path) -> None:
        self.player_database = Path(player_database)

    def read(self, now: datetime | None = None) -> SpiritVeinExperienceEffect:
        if not self.player_database.is_file():
            return self._inactive("database_missing")
        with DatabaseUnitOfWork(
            self.player_database, read_only=True, require_exists=True
        ) as uow:
            if not event_state_schema_ready(uow):
                return self._inactive("schema_missing")
            state = read_event_state(uow, SPIRIT_VEIN_EVENT_KEY)
        if state is None:
            return self._inactive("state_missing")
        if state.get("status") != "active":
            return self._inactive("event_inactive")
        ends_at = self._parse_utc(state.get("ends_at"))
        if ends_at is None:
            return self._inactive("expiry_invalid")
        current = now or SystemClock().now()
        if current.tzinfo is None:
            current = current.replace(tzinfo=timezone.utc)
        else:
            current = current.astimezone(timezone.utc)
        if current >= ends_at:
            return self._inactive("event_expired")
        return SpiritVeinExperienceEffect(
            "active",
            1 + SPIRIT_VEIN_EXP_BONUS_RATE,
            f"\n天降灵脉加成：修为+{int(SPIRIT_VEIN_EXP_BONUS_RATE * 100)}%",
        )

    @staticmethod
    def _parse_utc(value) -> datetime | None:
        if not value:
            return None
        try:
            result = value if isinstance(value, datetime) else datetime.fromisoformat(str(value))
        except (TypeError, ValueError):
            return None
        if result.tzinfo is None:
            return result.replace(tzinfo=timezone.utc)
        return result.astimezone(timezone.utc)

    @staticmethod
    def _inactive(reason: str) -> SpiritVeinExperienceEffect:
        return SpiritVeinExperienceEffect("inactive", 1.0, "", reason)


__all__ = [
    "SPIRIT_VEIN_EVENT_KEY",
    "SPIRIT_VEIN_EXP_BONUS_RATE",
    "SpiritVeinExperienceEffect",
    "SpiritVeinExperienceEffectReader",
]
