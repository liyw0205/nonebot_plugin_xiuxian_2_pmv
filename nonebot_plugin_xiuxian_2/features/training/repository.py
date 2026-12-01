from __future__ import annotations

from pathlib import Path
from typing import Any

from .._service_port import ServicePort
from ...infrastructure.clock import SystemClock


class TrainingRepository(ServicePort):
    def __init__(
        self,
        database: str | Path,
        player_database: str | Path | None = None,
        *,
        clock: Any | None = None,
    ) -> None:
        super().__init__("training", "nonebot_plugin_xiuxian_2.features.training.presentation.training_commands", handlers={
            "event_apply": self._event_apply,
            "purchase": self._purchase,
            "reset": self._reset,
        })
        self.database = str(database)
        self.player_database = str(player_database) if player_database is not None else None
        self.clock = clock or SystemClock()
        # A known purchase write rejection rolls back the business transaction
        # after the application ledger reservation; the same request must be
        # able to resume once the storage fault is cleared.
        self.retry_started_actions = frozenset({"purchase"})
        self._event_repository = None
        self._event_context_repository = None
        self._leaderboard_repository = None
        self._purchase_repository = None
        self._reset_repository = None

    @staticmethod
    def _services():
        # Compatibility is an explicit fallback only when the composition
        # root did not provide a player database (for old maintenance calls).
        from .transaction_service import (
            TrainingEventService,
            TrainingPurchaseService,
            TrainingResetService,
        )

        training_event_service = TrainingEventService
        training_purchase_service = TrainingPurchaseService
        training_reset_service = TrainingResetService
        return training_event_service, training_purchase_service, training_reset_service

    def execute(self, operation_id: str, user_id: str, action: str, payload: dict[str, Any]) -> Any:
        """Keep the migrated event path out of the legacy compatibility counter."""
        if str(action).casefold() == "event_apply":
            values = dict(payload)
            values.pop("user_id", None)
            return self._event_apply(
                operation_id=operation_id,
                user_id=user_id,
                **values,
            )
        if str(action).casefold() == "purchase" and self.player_database is not None:
            values = dict(payload)
            values.pop("user_id", None)
            return self._purchase(
                operation_id=operation_id,
                user_id=user_id,
                **values,
            )
        return super().execute(operation_id, user_id, action, payload)

    def _event_apply(self, **kwargs: Any):
        if self.player_database is None:
            service = self._services()[0](self.database, self.database)
            return service.apply(**kwargs)
        if self._event_repository is None:
            from .event_repository import TrainingEventSqlRepository

            self._event_repository = TrainingEventSqlRepository(
                self.database, self.player_database
            )
        return self._event_repository.apply(**kwargs)

    def _event_context(self):
        if self._event_context_repository is None:
            from .event_context_repository import TrainingEventContextSqlRepository

            self._event_context_repository = TrainingEventContextSqlRepository(self.database)
        return self._event_context_repository

    def read_event_context(self, user_id: str) -> dict[str, Any]:
        return self._event_context().read(user_id)

    def _leaderboard(self):
        if self.player_database is None:
            raise RuntimeError("training leaderboard requires the player database")
        if self._leaderboard_repository is None:
            from .leaderboard_repository import TrainingLeaderboardSqlRepository

            self._leaderboard_repository = TrainingLeaderboardSqlRepository(
                self.database, self.player_database
            )
        return self._leaderboard_repository

    def leaderboard(self, field: str, *, limit: int = 50) -> list[dict[str, Any]]:
        return self._leaderboard().top(field, limit=limit)

    def leaderboard_snapshot(self, field: str, *, limit: int = 50) -> dict[str, Any]:
        return self._leaderboard().top_snapshot(field, limit=limit)

    def leaderboard_snapshot_with_rank(
        self, field: str, user_id: str, *, limit: int = 50
    ):
        return self._leaderboard().top_snapshot_with_rank(field, user_id, limit=limit)

    def rank_of(self, field: str, user_id: str):
        return self._leaderboard().rank_of(field, user_id)

    def resume_event(self, operation_id: str, user_id: str):
        if self.player_database is None:
            return None
        return self._event_sql_repository().resume_event(operation_id, user_id)

    def run_event(self, operation_id: str, user_id: str, plan_factory):
        if self.player_database is None:
            plan = dict(plan_factory())
            status = str(plan.pop("status", "ready"))
            if status != "ready":
                return {"status": status, "message": ""}
            return self._event_apply(operation_id=operation_id, user_id=user_id, **plan)
        return self._event_sql_repository().run_event(operation_id, user_id, plan_factory)

    def _event_sql_repository(self):
        if self.player_database is None:
            raise RuntimeError("training event settlement requires the player database")
        if self._event_repository is None:
            from .event_repository import TrainingEventSqlRepository

            self._event_repository = TrainingEventSqlRepository(
                self.database, self.player_database
            )
        return self._event_repository

    def _purchase(self, **kwargs: Any):
        if self.player_database is None:
            service = self._services()[1](self.database, self.database)
            return service.purchase(**kwargs)
        if self._purchase_repository is None:
            from .purchase_repository import TrainingPurchaseSqlRepository

            self._purchase_repository = TrainingPurchaseSqlRepository(
                self.database, self.player_database, clock=self.clock
            )
        return self._purchase_repository.purchase(**kwargs)

    def purchase_receipt(self, operation_id, user_id, identity):
        from .purchase_repository import TrainingPurchaseSqlRepository

        return TrainingPurchaseSqlRepository(self.database, self.player_database or self.database, clock=self.clock).receipt(
            operation_id, user_id, identity,
        )

    def _reset(self, **kwargs: Any):
        if self.player_database is None:
            service = self._services()[2](self.database, self.database)
            return service.reset(**kwargs)
        if self._reset_repository is None:
            from .reset_repository import TrainingResetSqlRepository

            self._reset_repository = TrainingResetSqlRepository(
                self.database, self.player_database, clock=self.clock
            )
        return self._reset_repository.reset(**kwargs)

    def reset_limits(self, **kwargs: Any):
        """Run one resumable reset chunk without the single-operation ledger."""
        return self._reset(**kwargs)


__all__ = ["TrainingRepository"]
