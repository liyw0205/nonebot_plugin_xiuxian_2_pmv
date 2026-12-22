from __future__ import annotations

import json
import logging
from pathlib import Path
from typing import Any

from ..core.errors import DomainError, OperationConflictError
from ..core.numeric import bind_sqlite_param, require_exact_integer
from ..features.game_events.statistics import GameEventStatisticsRepository
from ..features.tasks.application import TaskProgressApplication
from ..features.daily.source_events import validate_source_event
from ..infrastructure.clock import SystemClock
from ..infrastructure.database import DatabaseUnitOfWork, OutboxStore


class LegacyGameEventEffects:
    """Replay-safe projection into the existing game-event adapters."""

    event_type = "game_event.projection"

    def __init__(
        self,
        game_database: str | Path,
        player_database: str | Path,
        *,
        clock: Any | None = None,
        statistics: GameEventStatisticsRepository | None = None,
        tasks: TaskProgressApplication | None = None,
        namespace: str | None = None,
        sect_application=None,
        title_auto_unlock=None,
        season_database: str | Path | None = None,
        explicit_paths: bool = False,
    ) -> None:
        self.game_database = str(game_database)
        self.clock = clock or SystemClock()
        self.outbox = OutboxStore(clock=self.clock)
        self.statistics = statistics or GameEventStatisticsRepository(player_database)
        self.tasks = tasks or TaskProgressApplication(player_database)
        self.namespace = namespace
        self.sect_application = sect_application
        self.title_auto_unlock = title_auto_unlock
        self.season_database = str(season_database) if season_database is not None else None
        self.explicit_paths = explicit_paths
        if explicit_paths and (sect_application is None or title_auto_unlock is None or season_database is None):
            raise ValueError("explicit game event effects require sect, title and season projections")
        self.growth_projector = None

    def _record_economy(self, **values: Any) -> int:
        from ..infrastructure.database.economy import schema_ready

        event_id = str(values.get("event_id") or "").strip()
        if not event_id or not values.get("created_at"):
            raise ValueError("explicit economy projection requires a frozen event ID and time")
        fields = ("user_id", "sect_id", "source", "action", "stone_delta", "exp_delta",
                  "sect_contribution_delta", "sect_scale_delta", "sect_materials_delta",
                  "item_delta", "detail", "trace_id", "created_at")
        expected = dict(values)
        expected["item_delta"] = json.dumps(values.get("item_delta") or [], ensure_ascii=False)
        expected["detail"] = json.dumps(values.get("detail") or {}, ensure_ascii=False)
        for field in fields[4:9]:
            expected[field] = require_exact_integer(values[field], field=field, subject=event_id)
        parameters = tuple(bind_sqlite_param(expected[field], exact=True) for field in fields)
        with DatabaseUnitOfWork(self.game_database, immediate=True, require_exists=True) as uow:
            if not schema_ready(uow):
                raise DomainError("schema_missing", "economy projection schema is not ready",
                                  {"reason": "schema_missing", "subject": "economy_log"})
            prior = uow.query_one("SELECT id FROM economy_log WHERE event_id=?", (event_id,))
            if prior is None:
                saved = uow.execute(
                    f"INSERT INTO economy_log({','.join(fields)},event_id) "
                    f"VALUES({','.join('?' for _ in fields)},?)", (*parameters, event_id),
                )
                if saved.rowcount != 1:
                    raise DomainError("game_event_economy_write_rejected", "economy projection was rejected",
                                      {"reason": "game_event_economy_write_rejected", "subject": "economy_log"})
            saved = uow.query_one(
                f"SELECT id,{','.join(fields)} FROM economy_log WHERE event_id=?", (event_id,),
            )
            if saved is None:
                raise RuntimeError("economy projection receipt is missing")
            actual = {field: saved[field] for field in fields}
            for field in fields[4:9]:
                actual[field] = require_exact_integer(saved[field], field=field, subject=event_id)
            # Legacy event receipts did not include created_at in their identity.
            if any(actual[field] != expected[field] for field in fields[:-1]):
                raise OperationConflictError(event_id, "game_event.economy")
            return int(saved["id"])

    def on_outbox_event(self, record: dict[str, Any]) -> None:
        if str(record.get("event_type", "")) != self.event_type:
            raise ValueError("unsupported game event outbox type")
        payload = record.get("payload") or {}
        if not isinstance(payload, dict):
            raise ValueError("game event outbox payload is invalid")
        event_id = str(record.get("event_id", "")).strip()
        if not event_id:
            raise ValueError("game event outbox ID is required")
        from ..features.world_events.game_events import record_game_event

        meta = dict(payload.get("meta") or {})
        if meta.get("daily_evidence") is not None:
            evidence = validate_source_event(record, namespace=self.namespace)
            meta["daily_evidence"] = evidence
        meta.update(
            event_id=event_id,
            occurred_at=str(payload["occurred_at"]),
            require_effects=True,
            _statistics_repository=self.statistics,
            _task_progress_application=self.tasks,
            _explicit_paths=self.explicit_paths,
        )
        if self.explicit_paths:
            meta["_economy_recorder"] = self._record_economy
        if payload.get("stat_increments"):
            meta["stat_increments"] = dict(payload["stat_increments"])
        if self.sect_application is not None:
            meta["_sect_application"] = self.sect_application
        if self.title_auto_unlock is not None:
            meta["_title_auto_unlock"] = self.title_auto_unlock
        if self.season_database is not None:
            meta["_season_rank_database"] = self.season_database
        record_game_event(
            str(payload["user_id"]),
            str(payload["event_key"]),
            int(payload.get("amount", 1)),
            meta,
        )

    def dispatch(self, event_id: str) -> bool:
        event_id = str(event_id)
        with DatabaseUnitOfWork(self.game_database, read_only=True) as uow:
            row = self.outbox.get(uow, event_id)
        if row is None:
            raise RuntimeError("game event outbox receipt is missing")
        if str(row["status"]) == "sent":
            return True
        record = {**dict(row), "payload": json.loads(str(row["payload_json"]))}
        if self.growth_projector is not None:
            self.growth_projector(event_id)
        try:
            self.on_outbox_event(record)
            with DatabaseUnitOfWork(self.game_database, immediate=True) as uow:
                self.outbox.mark_sent(uow, event_id)
                if self.outbox.get(uow, event_id)["status"] != "sent":
                    raise RuntimeError("game event outbox completion was not saved")
            return True
        except Exception:
            logging.getLogger(__name__).exception("game event projection failed; event_id=%s", event_id)
            try:
                with DatabaseUnitOfWork(self.game_database, immediate=True) as uow:
                    self.outbox.mark_failed(uow, event_id)
            except Exception:
                pass
            return False


__all__ = ["LegacyGameEventEffects"]
