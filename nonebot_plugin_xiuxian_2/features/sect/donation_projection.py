"""Explicit-path projection for durable sect donation events."""

from __future__ import annotations

import json
from datetime import datetime
from pathlib import Path
from collections.abc import Mapping, Sequence
from typing import Any

from ...infrastructure.database import DatabaseUnitOfWork


class SectDonationProjection:
    """Replay frozen sect donation events without host globals or duplicate writes."""

    def __init__(
        self,
        game_database: str | Path,
        player_database: str | Path,
        *,
        title_catalog: Mapping[str, Mapping[str, Any]],
        levels: Sequence[str],
        clock=None,
    ) -> None:
        self.game_database = str(game_database)
        self.player_database = str(player_database)
        from ...compatibility.game_event_effects import LegacyGameEventEffects
        from ..title.application import TitleApplication
        from ..title.auto_unlock import TitleAutoUnlockApplication, format_new_title_message
        from ..title.eligibility import TitleEligibilityApplication
        from .application import SectApplication

        sect_application = SectApplication(self.game_database, clock=clock)
        title_auto_unlock = TitleAutoUnlockApplication(
            title_catalog=title_catalog,
            levels=levels,
            eligibility_application=TitleEligibilityApplication(
                self.game_database, self.player_database,
            ),
            title_application=TitleApplication(self.player_database),
            formatter=format_new_title_message,
        )
        self._effects = LegacyGameEventEffects(
            self.game_database,
            self.player_database,
            clock=clock,
            sect_application=sect_application,
            title_auto_unlock=title_auto_unlock,
            season_database=self.game_database,
        )
        self._prepared = False

    @staticmethod
    def _columns(uow, table: str) -> set[str]:
        return {str(row["name"]) for row in uow.query_all(f'PRAGMA table_info("{table}")')}

    def prepare(self) -> bool:
        """Validate migrated read/write schemas; this method performs no DDL."""
        if not Path(self.game_database).is_file() or not Path(self.player_database).is_file():
            raise FileNotFoundError("sect donation projection databases must already exist")

        with DatabaseUnitOfWork(self.game_database, read_only=True, require_exists=True) as uow:
            required = {
                "domain_outbox": {"event_id", "aggregate_type", "aggregate_id", "event_type", "payload_json", "status", "attempts", "next_attempt_at", "created_at", "updated_at"},
                "sect_weekly_goal": {"sect_id", "week_key", "goal_key", "progress", "target", "participants", "claimed_users", "updated_at"},
                "season_rank": {"rank_key", "mode", "period_key", "rank_type", "user_id", "sect_id", "score", "extra", "updated_at"},
                "season_rank_event_receipts": {"event_id", "payload_hash", "created_at"},
            }
            missing = {
                table: sorted(columns - self._columns(uow, table))
                for table, columns in required.items()
                if not columns <= self._columns(uow, table)
            }
            if missing:
                raise RuntimeError(f"sect donation projection schema is not ready: {missing}")

        with DatabaseUnitOfWork(self.player_database, read_only=True, require_exists=True) as uow:
            required_title = {"user_id", "unlocked", "equipped"}
            if not required_title <= self._columns(uow, "title"):
                raise RuntimeError("sect donation title projection schema is not ready")
            required_receipt = {"operation_id", "payload", "result_status", "title_id", "created_at"}
            if not required_receipt <= self._columns(uow, "title_transaction_operations"):
                raise RuntimeError("sect donation title receipt schema is not ready")

        self._prepared = True
        return True

    @staticmethod
    def _validate_event(event_id: str, row) -> dict[str, Any]:
        if str(row["event_type"]) != "game_event.projection":
            raise ValueError("unsupported sect donation projection event type")
        try:
            payload = json.loads(str(row["payload_json"]))
        except (TypeError, ValueError) as exc:
            raise ValueError("invalid sect donation projection payload") from exc
        if not isinstance(payload, dict) or not isinstance(payload.get("meta"), dict):
            raise ValueError("invalid sect donation projection payload")
        operation_id = str(payload.get("operation_id") or "").strip()
        user_id = str(payload.get("user_id") or "").strip()
        amount = payload.get("amount")
        occurred_at = payload.get("occurred_at")
        meta = payload["meta"]
        sect_id = meta.get("sect_id")
        materials = meta.get("sect_materials_delta")
        if (not operation_id or not user_id or event_id != f"sect.donation.effects:{operation_id}"
                or payload.get("event_key") != "sect_donate"
                or type(amount) is not int or amount <= 0
                or type(sect_id) is not int or sect_id <= 0
                or type(materials) is not int or materials < 0
                or meta.get("skip_statistics") is not True
                or str(meta.get("trace_id") or "") != operation_id
                or meta.get("source") != "sect" or meta.get("action") != "donate"
                or meta.get("stone_delta") != -amount
                or meta.get("sect_contribution_delta") != amount
                or meta.get("sect_scale_delta") != amount
                or str(row["aggregate_type"]) != "player"
                or str(row["aggregate_id"]) != user_id):
            raise ValueError("sect donation projection identity or payload is invalid")
        if not isinstance(occurred_at, str) or not occurred_at:
            raise ValueError("sect donation projection requires frozen occurred_at")
        datetime.fromisoformat(occurred_at)
        return payload

    def dispatch(self, event_id: str) -> bool:
        if not self._prepared:
            raise RuntimeError("sect donation projection must be prepared before dispatch")
        event_id = str(event_id).strip()
        if not event_id:
            raise ValueError("sect donation event ID is required")
        with DatabaseUnitOfWork(self.game_database, read_only=True, require_exists=True) as uow:
            row = self._effects.outbox.get(uow, event_id)
        if row is None:
            raise RuntimeError("sect donation outbox receipt is missing")
        self._validate_event(event_id, row)
        if str(row["status"]) == "sent":
            return True
        if str(row["status"]) != "pending":
            return False
        return self._effects.dispatch(event_id)


__all__ = ["SectDonationProjection"]
