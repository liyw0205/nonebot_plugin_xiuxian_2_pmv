from __future__ import annotations

import json
import logging
from dataclasses import replace
from pathlib import Path
from typing import Any
from uuid import uuid4

from ...core.errors import ConflictError, DomainError, OperationConflictError, ValidationError
from ...core.player_reasons import reason_text
from ...core.result import OperationOutcome
from ...infrastructure.clock import SystemClock
from ...infrastructure.database import (
    AttachedDatabaseUnitOfWork,
    DatabaseUnitOfWork,
    OperationLedger,
    OutboxStore,
)
from ...infrastructure.database.ledger import request_hash
from ...infrastructure.database.uow import STONE_TRAINING_WRITE_OWNER
from ...infrastructure.observability.battle_metrics import measure_settlement
from .._legacy_application import LegacyApplication
from .repository import BuffRepository, LegacyBuffRepository
from .rename_repository import BlessedSpotRenameSqlRepository
from .upgrade_repository import BlessedSpotUpgradeSqlRepository
from .training_start_repository import NormalTrainingStartSqlRepository
from .training_complete_repository import NormalTrainingCompleteSqlRepository
from .closing_repository import ClosingSettlementSqlRepository
from .stone_training_repository import StoneTrainingSqlRepository
from .operation_schema import operations_ready, stone_training_ready
from .pvp_repository import NormalPvpSqlRepository
from .closing_enter_repository import ClosingEnterSqlRepository, ClosingEnterResult
from .closing_reward import ClosingRewardCalculator, ClosingRewardSnapshot

logger = logging.getLogger(__name__)


class _TrainingSchemaMissing(RuntimeError):
    pass


class BuffApplication(LegacyApplication):
    def __init__(
        self,
        game_database: str | Path,
        player_database: str | Path,
        *,
        repository: BuffRepository | None = None,
        closing_effects: Any | None = None,
        clock: Any | None = None,
    ) -> None:
        self.game_database = str(game_database)
        self.player_database = str(player_database)
        self.clock = clock or SystemClock()
        self.closing_effects = closing_effects
        self.growth_projector = None
        self.outbox = OutboxStore(clock=self.clock)
        self.ledger = OperationLedger(clock=self.clock)
        self._explicit_repository = repository
        super().__init__(
            game_database,
            repository=repository or LegacyBuffRepository(game_database, player_database),
            feature="buff",
            ledger=self.ledger,
        )

    def _action(self, action: str, *, operation_id: str, user_id: str, **kwargs: Any):
        return self._execute(operation_id=operation_id, user_id=user_id, action=f"buff.{action}", payload={"user_id": user_id, **kwargs}, call=lambda: self.repository.invoke(action, operation_id, user_id, **kwargs))

    def _asset_request(self, *, operation_id, user_id, action, kwargs, identity, table, extra, transient, call):
        if table == "stone_training_operations":
            owner = STONE_TRAINING_WRITE_OWNER.when_unscoped()
            with DatabaseUnitOfWork.connection_scope(
                write_owner=owner, write_database=self.game_database if owner else None,
            ):
                return self._asset_request_scoped(
                    operation_id=operation_id, user_id=user_id, action=action, kwargs=kwargs,
                    identity=identity, table=table, extra=extra, transient=transient, call=call,
                )
        return self._asset_request_scoped(
            operation_id=operation_id, user_id=user_id, action=action, kwargs=kwargs,
            identity=identity, table=table, extra=extra, transient=transient, call=call,
        )

    def _asset_request_scoped(self, *, operation_id, user_id, action, kwargs, identity, table, extra, transient, call):
        payload = {"user_id": user_id, **kwargs}
        stable_payload = {key: value for key, value in payload.items() if key not in transient}
        with DatabaseUnitOfWork(self.game_database, immediate=True) as uow:
            ledger_ready = uow.query_one("SELECT 1 FROM sqlite_master WHERE type='table' AND name='operation_ledger'")
            existing = self.ledger.get(uow, operation_id, action) if ledger_ready is not None else None
            receipt_ready = operations_ready(uow) if table == "blessed_spot_operations" else stone_training_ready(uow)
            if receipt_ready:
                suffix = " AND action='open'" if table == "blessed_spot_operations" else ""
                receipt = uow.query_one(f"SELECT payload,result_json FROM {table} WHERE operation_id=?{suffix}", (operation_id,))
                if receipt is not None:
                    # Business receipts prove identity even for old ledger hashes
                    # that included pre-write balances or the first wall clock.
                    if json.loads(receipt["payload"]) != identity:
                        raise OperationConflictError(operation_id, action)
                    previous = existing.outcome() if existing is not None else None
                    if previous is not None and previous.ok:
                        return previous.replay()
                    data = {**extra, **json.loads(receipt["result_json"]), "status": "duplicate"}
                    recovered = OperationOutcome.applied(operation_id, action, data=data, audit_category="buff", clock=self.clock)
                    if existing is None:
                        self.ledger.begin(uow, operation_id, action, stable_payload)
                    self.ledger.finish(uow, recovered)
                    return recovered.replay()
            # Unchanged historical refusals still replay their original outcome.
            if existing is not None and existing.request_hash == request_hash(payload):
                stable_payload = payload
        return self._execute(
            operation_id=operation_id, user_id=user_id, action=action, payload=stable_payload, call=call,
            zero_write_rejections=("stone_training_write_rejected", "currency_precision_unavailable")
            if table == "stone_training_operations" else (),
        )

    def open(self, *, operation_id: str, user_id: str, **kwargs: Any):
        if self._explicit_repository is not None:
            return self._action("open", operation_id=operation_id, user_id=user_id, **kwargs)
        return self._asset_request(
            operation_id=operation_id, user_id=user_id, action="buff.open", kwargs=kwargs,
            identity=[str(user_id), int(kwargs["stone_cost"]), str(kwargs["default_name"])],
            table="blessed_spot_operations", extra={"user_id": str(user_id)}, transient={"harvest_time"},
            call=lambda: self.repository.invoke("open", operation_id, user_id, **kwargs),
        )

    @staticmethod
    def _closing_enter_ledger_ready(uow: AttachedDatabaseUnitOfWork) -> bool:
        def rows(table: str) -> list[dict[str, Any]]:
            return uow.query_all(f'PRAGMA main.table_info("{table}")')

        ledger_rows = rows("operation_ledger")
        audit_rows = rows("operation_audit")
        ledger_columns = {str(row["name"]) for row in ledger_rows}
        audit_columns = {str(row["name"]) for row in audit_rows}

        return {
            "operation_id", "action", "request_hash", "status", "result_json",
            "created_at", "updated_at",
        }.issubset(ledger_columns) and {
            "operation_id", "action", "status", "before_json", "after_json",
            "consumed_json", "granted_json", "category", "occurred_at", "created_at",
        }.issubset(audit_columns) and any(
            str(row["name"]) == "operation_id" and int(row["pk"] or 0) == 1
            for row in ledger_rows
        ) and any(
            str(row["name"]) == "action" and int(row["pk"] or 0) == 2
            for row in ledger_rows
        )

    @staticmethod
    def _closing_enter_data(result: ClosingEnterResult) -> dict[str, Any]:
        return result.as_data()

    def closing_enter(
        self,
        *,
        operation_id: str,
        user_id: str,
        started_at: str,
    ) -> OperationOutcome[dict[str, Any]]:
        """Enter normal ``闭关`` with one game/player transaction boundary."""
        operation_id = str(operation_id).strip()
        user_id = str(user_id).strip()
        started_at = str(started_at).strip()
        if not operation_id or not user_id or not started_at:
            raise ValidationError("operation_id, user_id and started_at are required")
        action = "buff.closing_enter"
        payload = {"user_id": user_id}
        repository = ClosingEnterSqlRepository(
            self.game_database, self.player_database, clock=self.clock
        )
        if not Path(self.game_database).is_file() or not Path(self.player_database).is_file():
            return OperationOutcome.rejected(
                operation_id,
                action,
                "闭关数据结构尚未就绪。",
                code="schema_missing",
                data={"status": "schema_missing"},
                audit_category="buff",
                clock=self.clock,
            )
        try:
            with AttachedDatabaseUnitOfWork(
                self.game_database,
                attachments={"player_data": self.player_database},
                immediate=True,
            ) as uow:
                if not repository.schema_ready(uow) or not self._closing_enter_ledger_ready(uow):
                    return OperationOutcome.rejected(
                        operation_id,
                        action,
                        "闭关数据结构尚未就绪。",
                        code="schema_missing",
                        data={"status": "schema_missing"},
                        audit_category="buff",
                        clock=self.clock,
                    )
                try:
                    existing = self.ledger.begin(uow, operation_id, action, payload)
                except OperationConflictError:
                    return OperationOutcome.rejected(
                        operation_id,
                        action,
                        "该闭关请求号已用于其他请求。",
                        code="operation_conflict",
                        data={"status": "operation_conflict"},
                        audit_category="buff",
                        clock=self.clock,
                    )
                if existing is not None:
                    previous = existing.outcome()
                    if previous is not None:
                        return previous.replay()
                    return OperationOutcome.rejected(
                        operation_id,
                        action,
                        "闭关操作正在处理中，请稍后重试。",
                        code="operation_conflict",
                        data={"status": "operation_conflict"},
                        audit_category="buff",
                        clock=self.clock,
                    )

                result = repository.enter_in_uow(
                    uow, operation_id, user_id, started_at
                )
                data = self._closing_enter_data(result)
                if result.status in {"applied", "duplicate"}:
                    outcome = OperationOutcome.applied(
                        operation_id,
                        action,
                        data=data,
                        audit_category="buff",
                        clock=self.clock,
                    )
                else:
                    outcome = OperationOutcome.rejected(
                        operation_id,
                        action,
                        reason_text(data.get("reason") or result.status) or "当前状态无法进入闭关。",
                        code=result.status,
                        data=data,
                        audit_category="buff",
                        clock=self.clock,
                    )
                self.ledger.finish(uow, outcome)
                return outcome
        except DomainError:
            raise
        except Exception as exc:
            self.ledger.record_failure(
                self.game_database, operation_id, action, payload, str(exc)
            )
            raise
    def upgrade_field(self, *, operation_id: str, user_id: str, **kwargs: Any):
        if self._explicit_repository is None:
            if "expected_level" not in kwargs or "stone_cost" not in kwargs:
                raise ValidationError("expected_level and stone_cost are required")
            repository = BlessedSpotUpgradeSqlRepository(self.game_database, self.player_database)
            return self._execute(
                operation_id=operation_id,
                user_id=user_id,
                action="buff.upgrade_field",
                payload={"user_id": user_id, **kwargs},
                call=lambda: None,
                uow_call=lambda uow: repository.upgrade_in_uow(
                    uow, operation_id, user_id, kwargs["expected_level"],
                    kwargs["stone_cost"], kwargs.get("max_level", 10),
                ),
            )
        return self._action("upgrade_field", operation_id=operation_id, user_id=user_id, **kwargs)
    def rename(self, *, operation_id: str, user_id: str, **kwargs: Any):
        if self._explicit_repository is None:
            if "expected_name" not in kwargs or "new_name" not in kwargs:
                raise ValidationError("expected_name and new_name are required")
            repository = BlessedSpotRenameSqlRepository(self.game_database)
            return self._execute(
                operation_id=operation_id,
                user_id=user_id,
                action="buff.rename",
                payload={"user_id": user_id, **kwargs},
                call=lambda: None,
                uow_call=lambda uow: repository.rename_in_uow(
                    uow, operation_id, user_id, kwargs["expected_name"], kwargs["new_name"],
                ),
            )
        return self._action("rename", operation_id=operation_id, user_id=user_id, **kwargs)
    def training_start(self, *, operation_id: str, user_id: str, **kwargs: Any):
        if self._explicit_repository is None:
            payload = {"user_id": user_id, **kwargs}
            return self._training_lifecycle_execute(
                operation_id, user_id, "buff.training_start", payload,
                lambda uow: NormalTrainingStartSqlRepository(self.game_database).start_in_uow(
                    uow, operation_id, user_id, kwargs["kind"], kwargs["expected_exp"],
                    kwargs["expected_stone"], kwargs["reward"], kwargs["exp_cap"],
                    kwargs["power_multiplier"], kwargs.get("duration_seconds", 60),
                    kwargs.get("now") or self.clock.now(),
                ),
                (self.game_database,),
            )
        return self._action("training_start", operation_id=operation_id, user_id=user_id, **kwargs)
    def training_complete(self, *, operation_id: str, user_id: str, **kwargs: Any):
        if self._explicit_repository is None:
            payload = {"user_id": user_id}
            return self._training_lifecycle_execute(
                operation_id, user_id, "buff.training_complete", payload,
                lambda uow: NormalTrainingCompleteSqlRepository(
                    self.game_database, self.player_database
                ).complete_in_uow(
                    uow, operation_id, kwargs["task_period"], user_id,
                    kwargs.get("now") or self.clock.now(),
                ),
                (self.game_database, self.player_database),
            )
        return self._action("training_complete", operation_id=operation_id, user_id=user_id, **kwargs)

    def training_replay(self, *, operation_id: str, user_id: str):
        """Resume an accepted event using its saved reward and session identity."""
        with DatabaseUnitOfWork(self.game_database, read_only=True) as uow:
            row = uow.query_one(
                "SELECT user_id,kind,create_time,scheduled_time,status,result_json FROM normal_training_operations WHERE operation_id=?",
                (operation_id,),
            )
            if row is None:
                rejected_start = self.ledger.get(uow, operation_id, "buff.training_start")
                if rejected_start is not None and rejected_start.status in {"applied", "rejected"}:
                    previous = rejected_start.outcome()
                    if previous is None:
                        raise OperationConflictError(operation_id, "buff.training_start")
                    data = previous.data
                    receipt_user = str(data.get("user_id", "")) if isinstance(data, dict) else ""
                    legacy_identity_matches = operation_id.endswith(f":{user_id}")
                    if receipt_user and receipt_user != str(user_id):
                        raise OperationConflictError(operation_id, "buff.training_start")
                    if not receipt_user and not legacy_identity_matches:
                        raise OperationConflictError(operation_id, "buff.training_start")
                    return previous.replay()
                return None
            if str(row["user_id"]) != str(user_id):
                raise OperationConflictError(operation_id, "buff.training_start")
            if str(row["status"]) == "applied":
                return OperationOutcome.applied(
                    operation_id, "buff.training_complete",
                    data={"status": "duplicate", "kind": str(row["kind"]),
                          "create_time": str(row["create_time"]), **json.loads(str(row["result_json"] or "{}"))},
                    audit_category="buff", clock=self.clock,
                ).replay()
            completed = self.ledger.get(uow, operation_id, "buff.training_complete")
            if completed is not None and completed.status in {"applied", "rejected"}:
                previous = completed.outcome()
                if previous is not None:
                    return previous.replay()
            if str(row["status"]) != "pending":
                raise ConflictError("修炼回执状态不一致", reason="training_resolved")
            return OperationOutcome.applied(
                operation_id, "buff.training_start",
                data={"status": "started", "kind": str(row["kind"]),
                      "create_time": str(row["create_time"]), "scheduled_time": str(row["scheduled_time"])},
                audit_category="buff", clock=self.clock,
            ).replay()

    @staticmethod
    def _training_result_data(result: Any) -> dict[str, Any]:
        return {
            name: getattr(result, name)
            for name in (
                "status", "kind", "create_time", "scheduled_time",
                "exp_gain", "stone_gain", "hp_gain", "mp_gain",
                "reason", "subject",
            )
            if hasattr(result, name)
        }

    def _training_lifecycle_execute(
        self,
        operation_id: str,
        user_id: str,
        action: str,
        payload: dict[str, Any],
        call: Any,
        required_databases: tuple[str, ...],
    ) -> OperationOutcome[dict[str, Any]]:
        operation_id, user_id = str(operation_id).strip(), str(user_id).strip()
        if not operation_id or not user_id:
            raise ValidationError("operation_id and user_id are required")
        if any(not Path(database).is_file() for database in required_databases):
            return OperationOutcome.rejected(
                operation_id, action, "修炼数据结构尚未就绪。",
                code="schema_missing", data={"status": "schema_missing"},
                audit_category="buff", clock=self.clock,
            )
        try:
            with DatabaseUnitOfWork(self.game_database, immediate=True) as uow:
                existing = self.ledger.begin(uow, operation_id, action, payload)
                if existing is not None:
                    previous = existing.outcome()
                    if previous is not None:
                        return previous.replay()
                    raise ConflictError("修炼操作正在处理中", reason="operation_pending")
                result = call(uow)
                data = self._training_result_data(result)
                if action == "buff.training_start":
                    data.setdefault("user_id", user_id)
                if str(data.get("status")) == "schema_missing":
                    raise _TrainingSchemaMissing("normal training schema is not ready")
                if str(data.get("status")) == "not_due":
                    reservation = self.ledger.get(uow, operation_id, action)
                    if reservation is None or reservation.status != "started" or reservation.result_json is not None:
                        raise ConflictError("修炼操作状态已变化", reason="training_reservation_changed")
                    self.ledger.release_unsettled(uow, reservation)
                    return OperationOutcome.rejected(
                        operation_id, action, "修炼时间尚未结束。",
                        code="not_due", data=data,
                        audit_category="buff", clock=self.clock,
                    )
                if str(data.get("status")) in {"started", "applied", "duplicate"}:
                    outcome = OperationOutcome.applied(
                        operation_id, action, data=data, audit_category="buff",
                        clock=self.clock,
                    )
                else:
                    outcome = OperationOutcome.rejected(
                        operation_id, action, "修炼操作未完成：状态或数据结构已更新。",
                        code=str(data.get("status") or "rejected"), data=data,
                        audit_category="buff", clock=self.clock,
                    )
                self.ledger.finish(uow, outcome)
                return outcome
        except _TrainingSchemaMissing:
            return OperationOutcome.rejected(
                operation_id, action, "修炼数据结构尚未就绪。",
                code="schema_missing", data={"status": "schema_missing"},
                audit_category="buff", clock=self.clock,
            )
        except DomainError:
            raise
        except Exception as exc:
            self.ledger.record_failure(
                self.game_database, operation_id, action, payload, str(exc)
            )
            raise
    def stone_training(self, *, operation_id: str, user_id: str, **kwargs: Any):
        if self._explicit_repository is None:
            return self._asset_request(
                operation_id=operation_id, user_id=user_id, action="buff.stone_training", kwargs=kwargs,
                identity=[user_id, int(kwargs["requested_stone"]), int(kwargs["exp_cap"]), float(kwargs["power_multiplier"])],
                table="stone_training_operations", extra={}, transient={"expected_exp", "expected_stone"},
                call=lambda: StoneTrainingSqlRepository(self.game_database, self.player_database).settle(operation_id, user_id, **kwargs),
            )
        return self._action("stone_training", operation_id=operation_id, user_id=user_id, **kwargs)
    def closing_settle(self, *, operation_id: str, user_id: str, **kwargs: Any):
        if self._explicit_repository is None:
            return self._closing_settle(operation_id=operation_id, user_id=user_id, **kwargs)
        return self._action("closing_settle", operation_id=operation_id, user_id=user_id, **kwargs)

    @staticmethod
    def calculate_closing_reward(**kwargs: Any) -> ClosingRewardSnapshot:
        """Calculate normal closing rewards from a caller-owned read snapshot."""
        return ClosingRewardCalculator.calculate(**kwargs)

    @staticmethod
    def _closing_data(result: Any) -> dict[str, Any]:
        return {
            "status": str(result.status),
            "reason": getattr(result, "reason", ""),
            "subject": "actor",
            "exp_gain": int(result.exp_gain),
            "stone_cost": int(result.stone_cost),
            "hp": int(result.hp),
            "mp": int(result.mp),
            "atk": int(result.atk),
            "power": int(result.power),
            "exp_time": int(result.exp_time),
            "effects_event_id": result.effects_event_id,
            "occurred_at": result.occurred_at,
        }

    def _closing_settle(self, *, operation_id: str, user_id: str, **kwargs: Any):
        operation_id = str(operation_id).strip()
        user_id = str(user_id).strip()
        if not operation_id or not user_id:
            raise ValidationError("operation_id and user_id are required")
        action = "buff.closing_settle"
        payload = {"user_id": user_id, **kwargs}
        with DatabaseUnitOfWork(self.game_database, immediate=True) as uow:
            existing = self.ledger.begin(uow, operation_id, action, payload)
            if existing is not None:
                previous = existing.outcome()
                if previous is not None:
                    replayed = previous.replay()
                    uow.commit()
                    return self._apply_closing_effects(replayed)
            reservation = self.ledger.get(uow, operation_id, action)

        try:
            result = ClosingSettlementSqlRepository(
                self.game_database, clock=self.clock, outbox=self.outbox
            ).settle(
                operation_id, user_id, kwargs["expected_create_time"],
                kwargs["exp_gain"], kwargs["stone_cost"], kwargs["new_hp"],
                kwargs["new_mp"], kwargs["new_atk"], kwargs["new_power"],
                kwargs.get("exp_time", 0),
            )
        except Exception:
            if reservation is not None:
                with DatabaseUnitOfWork(self.game_database, immediate=True) as uow:
                    committed = uow.query_one("SELECT 1 FROM closing_settlement_operations WHERE operation_id=?", (operation_id,))
                    if committed is None:
                        self.ledger.release_unsettled(uow, reservation)
            raise
        data = self._closing_data(result)
        if result.status in {"applied", "duplicate"}:
            outcome = OperationOutcome.applied(
                operation_id,
                action,
                data=data,
                audit_category="buff",
                occurred_at=result.occurred_at or self.clock.now().isoformat(),
            )
        else:
            outcome = OperationOutcome.rejected(
                operation_id,
                action,
                "闭关操作未完成：闭关状态或资源已更新，请重新查看。",
                code=result.status,
                data=data,
                audit_category="buff",
                clock=self.clock,
            )
        with DatabaseUnitOfWork(self.game_database, immediate=True) as uow:
            self.ledger.finish(uow, outcome)
        return self._apply_closing_effects(outcome)

    def _apply_closing_effects(self, outcome: OperationOutcome[Any]):
        if not outcome.ok or not isinstance(outcome.data, dict):
            return outcome
        event_id = outcome.data.get("effects_event_id")
        if not event_id:
            # Historical receipts predate the outbox; their projection state is unknowable.
            return outcome
        try:
            with DatabaseUnitOfWork(self.game_database) as uow:
                row = self.outbox.get(uow, str(event_id))
            if row is None:
                raise RuntimeError("closing effect outbox receipt is missing")
            if str(row["status"]) == "sent":
                return outcome
            payload = json.loads(str(row["payload_json"]))
            if self.growth_projector is not None:
                self.growth_projector(str(event_id))
            if self.closing_effects is None:
                return outcome
            self.closing_effects.on_closing_settled(
                payload=payload,
                event_id=str(event_id),
            )
            with DatabaseUnitOfWork(self.game_database, immediate=True) as uow:
                self.outbox.mark_sent(uow, str(event_id))
                saved = self.outbox.get(uow, str(event_id))
                if saved is None or str(saved["status"]) != "sent":
                    raise DomainError("closing_outbox_status_write_rejected", "closing outbox acknowledgement rejected",
                                      {"reason": "closing_outbox_status_write_rejected", "subject": "actor"})
            return outcome
        except Exception as exc:
            reference = uuid4().hex[:12]
            reason = exc.details.get("reason", exc.code) if isinstance(exc, DomainError) else ""
            logger.error("closing effects failed event_id=%s reason=%s subject=%s reference=%s",
                         event_id, reason, exc.details.get("subject", "") if isinstance(exc, DomainError) else "",
                         reference, exc_info=True)
            try:
                with DatabaseUnitOfWork(self.game_database, immediate=True) as uow:
                    self.outbox.mark_failed(uow, str(event_id))
            except Exception:
                logger.error("closing effects retry marker failed event_id=%s reference=%s", event_id, reference, exc_info=True)
            detail = reason_text(reason) or f"暂时无法确认操作结果（定位号：{reference}）"
            return replace(
                outcome,
                message=f"闭关结算已完成，统计和进度正在补偿。{detail}",
            )

    def closing_replay(self, operation_id: str):
        """Replay a completed close or recover its ledger after the core commit."""
        repository = ClosingSettlementSqlRepository(
            self.game_database, clock=self.clock, outbox=self.outbox
        )
        with DatabaseUnitOfWork(self.game_database, read_only=True) as uow:
            record = self.ledger.get(uow, str(operation_id), "buff.closing_settle")
        if record is None:
            return None
        previous = record.outcome()
        if previous is not None:
            if record.status not in {"applied", "rejected"}:
                return None
            return self._apply_closing_effects(previous.replay())
        if record.status != "started":
            return None
        settled = repository.get_result(str(operation_id))
        if settled is None or not settled.effects_event_id:
            return None
        recovered = OperationOutcome.applied(
            str(operation_id),
            "buff.closing_settle",
            data=self._closing_data(settled),
            audit_category="buff",
            occurred_at=settled.occurred_at or self.clock.now().isoformat(),
        )
        with DatabaseUnitOfWork(self.game_database, immediate=True) as uow:
            self.ledger.finish(uow, recovered)
        return self._apply_closing_effects(recovered.replay())

    def reconcile_outbox_event(self, record: dict[str, Any]) -> None:
        if self.closing_effects is None:
            raise RuntimeError("buff closing effects are not configured")
        payload = record.get("payload") or {}
        self.closing_effects.on_closing_settled(
            payload=payload,
            event_id=str(record["event_id"]),
        )
    def pvp_replay(self, *, operation_id: str, challenger_id: str, opponent_id: str):
        if self._explicit_repository is not None:
            getter = getattr(self.repository, "get_result", None)
            return getter(operation_id, challenger_id, opponent_id) if callable(getter) else None
        return NormalPvpSqlRepository(self.game_database, self.player_database).get_result(
            operation_id, challenger_id, opponent_id
        )

    @measure_settlement
    def pvp_settle(self, *, operation_id: str, user_id: str, **kwargs: Any):
        if self._explicit_repository is None:
            if not kwargs.get("opponent_id"):
                raise ValidationError("opponent_id is required")
            repository = NormalPvpSqlRepository(self.game_database, self.player_database)
            payload = {
                "user_id": str(user_id),
                "opponent_id": str(kwargs["opponent_id"]),
                "stamina_cost": int(kwargs.get("stamina_cost", 1)),
            }
            return self._execute(
                operation_id=operation_id,
                user_id=user_id,
                action="buff.pvp_settle",
                payload=payload,
                call=lambda: repository.settle(operation_id, user_id, **kwargs),
            )
        return self._action("pvp_settle", operation_id=operation_id, user_id=user_id, **kwargs)


__all__ = ["BuffApplication"]
