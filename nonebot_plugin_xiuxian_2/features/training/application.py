from __future__ import annotations

import random
from pathlib import Path
from typing import Any

from .._migrated_application import MigratedFeatureApplication
from ...infrastructure.database import DatabaseUnitOfWork
from ...infrastructure.clock import SystemClock
from ...infrastructure.database.ledger import request_hash
from ...core.errors import DomainError, OperationConflictError
from ...core.result import OperationOutcome
from .repository import TrainingRepository
from .state_application import TrainingStateApplication


class TrainingApplication(MigratedFeatureApplication):
    def __init__(
        self,
        database: str | Path,
        player_database: str | Path | None = None,
        *,
        repository: TrainingRepository | None = None,
        clock: Any | None = None,
        random_factory: Any | None = None,
    ) -> None:
        self.clock = clock or SystemClock()
        self.state_application = (
            TrainingStateApplication(player_database, clock=self.clock)
            if player_database is not None
            else None
        )
        self.random_factory = random_factory or random.Random
        super().__init__(
            database,
            feature="training",
            repository=repository or TrainingRepository(
                database, player_database, clock=self.clock
            ),
        )
        # Keep the standalone compatibility application usable in maintenance
        # contexts where the full composition-root migration has not run yet.
        with DatabaseUnitOfWork(self.database) as uow:
            self.ledger.ensure_schema(uow)

    def get_state(self, user_id: str) -> dict[str, Any]:
        if self.state_application is None:
            raise RuntimeError("training state requires the player database")
        return self.state_application.get(user_id)

    def read_state(self, user_id: str) -> dict[str, Any]:
        if self.state_application is None:
            raise RuntimeError("training state requires the player database")
        return self.state_application.read(user_id)

    def resume_purchase(self, *, operation_id: str, user_id: str, identity: dict[str, Any]):
        """Replay committed purchases before checking today's points or limits."""
        action = "training.purchase"
        identity = {**identity, "user_id": str(user_id)}
        with DatabaseUnitOfWork(self.database, read_only=True) as uow:
            record = self.ledger.get(uow, operation_id, action)
        if record is None:
            return None
        if record.request_hash != request_hash(identity):
            raise OperationConflictError(operation_id, action)
        if record.status in {"applied", "rejected"}:
            try:
                outcome = record.outcome()
                if (outcome is None or outcome.operation_id != operation_id or outcome.action != action
                        or outcome.status != record.status or not isinstance(outcome.data, dict)
                        or (record.status == "applied" and outcome.data.get("status") not in {"applied", "duplicate"})
                        or (record.status == "rejected" and outcome.data.get("status") in {"applied", "duplicate"})):
                    raise ValueError("invalid purchase outcome")
            except (ValueError, TypeError, KeyError) as exc:
                raise DomainError("training_purchase_receipt_invalid", "training purchase outcome invalid",
                                  {"reason": "training_purchase_receipt_invalid", "subject": "receipt"}) from exc
            if record.status == "rejected" and not outcome.data.get("reason"):
                from dataclasses import replace

                outcome = replace(outcome, data={**outcome.data, "reason": "legacy_rejection", "subject": "receipt"})
            return outcome.replay()
        receipt = self.repository.purchase_receipt(operation_id, str(user_id), identity)
        if receipt is None:
            return None
        outcome = OperationOutcome.applied(operation_id, action, data=receipt, audit_category="training")
        with DatabaseUnitOfWork(self.database, immediate=True) as uow:
            current = self.ledger.get(uow, operation_id, action)
            if current is None or current.request_hash != record.request_hash:
                raise OperationConflictError(operation_id, action)
            if current.status in {"applied", "rejected"}:
                return current.outcome().replay()
            self.ledger.finish(uow, outcome)
        return outcome.replay()

    def leaderboard(self, field: str, *, limit: int = 50) -> list[dict[str, Any]]:
        return self.repository.leaderboard(field, limit=limit)

    def leaderboard_snapshot(self, field: str, *, limit: int = 50) -> dict[str, Any]:
        return self.repository.leaderboard_snapshot(field, limit=limit)

    def leaderboard_snapshot_with_rank(
        self, field: str, user_id: str, *, limit: int = 50
    ):
        return self.repository.leaderboard_snapshot_with_rank(
            field, user_id, limit=limit
        )

    def rank_of(self, field: str, user_id: str):
        return self.repository.rank_of(field, user_id)

    def resume_event(self, *, operation_id: str, user_id: str):
        return self.repository.resume_event(operation_id, user_id)

    def run_event(
        self,
        *,
        operation_id: str,
        user_id: str,
        items: Any,
        max_goods_num: int,
    ):
        def create_plan():
            if self.state_application is None:
                return {"status": "schema_missing"}
            state = self.state_application.get(user_id)
            context = self.repository.read_event_context(user_id)
            if context.get("status") != "ready":
                return context
            from .event_planner import build_training_event_plan

            plan = build_training_event_plan(
                user_id=user_id,
                training_state=state,
                context=context,
                now=self.clock.now(),
                items=items,
                random_source=self.random_factory(),
                max_goods_num=max_goods_num,
            )
            return {"status": "ready", **plan}

        return self.repository.run_event(operation_id, user_id, create_plan)

    def reset_limits(self, *, operation_id: str, operator_id: str, chunk_size: int = 500, **kwargs: Any):
        """Process one administrator reset chunk.

        Reset owns a resumable operation row and is intentionally outside the
        regular per-request operation ledger: the admin worker calls the same
        operation id once per chunk until the target table is complete.
        """
        return self.repository.reset_limits(
            operation_id=operation_id,
            operator_id=operator_id,
            chunk_size=chunk_size,
            **kwargs,
        )


__all__ = ["TrainingApplication"]
