from __future__ import annotations

from ...core.numeric import as_int_like
from dataclasses import asdict, is_dataclass, replace
from pathlib import Path
from typing import Any, Callable, Mapping

from ...core.errors import ConflictError, DomainError, ValidationError
from ...core.player_reasons import reason_text
from ...core.result import OperationOutcome, ReplyPlan
from ...infrastructure.database import DatabaseUnitOfWork, OperationLedger
from ...infrastructure.database.ledger import request_hash
from ...infrastructure.clock import SystemClock
from ...infrastructure.observability import trace_context
from .domain import WorkClaimRequest, WorkSettlementRequest
from .repository import (
    LegacyWorkClaimRepository,
    LegacyWorkSettlementRepository,
    WorkClaimRepository,
    WorkSettlementRepository,
)
from .claim_repository import WorkClaimSqlRepository
from .settlement_repository import WorkSettlementSqlRepository


WORK_SETTLEMENT_RETRYABLE_REJECTIONS = frozenset({
    "work_settlement_reward_write_rejected",
    "work_settlement_exp_write_rejected",
    "work_settlement_cooldown_write_rejected",
    "work_settlement_active_snapshot_write_rejected",
    "work_settlement_offer_snapshot_write_rejected",
    "work_settlement_receipt_write_rejected",
})


def _data(raw: Any) -> dict[str, Any]:
    if is_dataclass(raw):
        return dict(asdict(raw))
    if isinstance(raw, Mapping):
        return dict(raw)
    return dict(vars(raw))


def _restore_receipt(application, operation_id, data):
    outcome = OperationOutcome.applied(operation_id, application.action, data=data, granted={}, audit_category="work")
    with DatabaseUnitOfWork(application.database, immediate=True) as uow:
        record = application.ledger.get(uow, operation_id, application.action)
        previous = record.outcome() if record is not None else None
        if previous is not None and previous.ok:
            return previous.replay()
        if record is not None:
            application.ledger.finish(uow, outcome)
    return outcome.replay()


class WorkClaimApplication:
    action = "work.claim"

    def __init__(
        self,
        database: str | Path,
        *,
        repository: WorkClaimRepository | None = None,
        ledger: OperationLedger | None = None,
        legacy_projection_writer: Callable[[str, Mapping[str, Any]], None] | None = None,
        settlement_application: WorkSettlementApplication | None = None,
    ) -> None:
        self.database = str(database)
        self.repository = repository
        self.ledger = ledger or OperationLedger()
        self.legacy_projection_writer = legacy_projection_writer
        self.settlement_application = settlement_application

    def get_active_snapshot(self, user_id: str) -> dict[str, Any] | None:
        repository = self.repository or WorkClaimSqlRepository(self.database)
        reader = getattr(repository, "get_active_snapshot", None)
        if reader is None:
            reader = WorkClaimSqlRepository(self.database).get_active_snapshot
        return reader(str(user_id))

    def replay(self, operation_id: str, user_id: str, task_index: int) -> OperationOutcome | None:
        repository = self.repository or WorkClaimSqlRepository(self.database)
        reader = getattr(repository, "get_result", None)
        if reader is None:
            return None
        result = reader(operation_id, user_id, task_index)
        if result is None:
            return None
        if result.status == "operation_conflict":
            return OperationOutcome.rejected(operation_id, self.action, "接取请求参数发生冲突，请使用原编号重试。",
                code="operation_conflict", data=dict(status="operation_conflict", reason="operation_conflict", subject="receipt"))
        return _restore_receipt(self, operation_id, dict(status="duplicate", operation_id=operation_id,
            task_name=result.task_name, started_at=result.started_at, remaining_count=result.remaining_count))

    def claim(
        self,
        *,
        operation_id: str,
        user_id: str,
        expected_count: int,
        expected_offer: Mapping[str, Any],
        task_index: int,
        started_at: str,
    ) -> OperationOutcome[dict[str, Any]]:
        try:
            request = WorkClaimRequest(
                str(operation_id).strip(), str(user_id).strip(), int(expected_count),
                dict(expected_offer or {}), int(task_index), str(started_at).strip(),
            )
            request.validate()
        except (TypeError, ValueError) as exc:
            raise ValidationError(str(exc)) from exc
        payload = request.payload()
        identity = payload
        with trace_context(operation_id=request.operation_id, user_scope=request.user_id):
            try:
                replay = self.replay(request.operation_id, request.user_id, request.task_index)
                if replay is not None:
                    return replay
                with DatabaseUnitOfWork(self.database, immediate=True) as uow:
                    historical = self.ledger.get(uow, request.operation_id, self.action)
                    legacy_payload = dict(payload, expected_count=request.expected_count, started_at=request.started_at)
                    if historical is not None and historical.request_hash == request_hash(legacy_payload):
                        identity = legacy_payload
                    else:
                        identity = payload
                    existing = self.ledger.begin(uow, request.operation_id, self.action, identity)
                    if existing is not None:
                        previous = existing.outcome()
                        if previous is not None:
                            if not previous.ok and not (previous.data or {}).get("reason"):
                                from dataclasses import replace

                                previous = replace(previous, data={**(previous.data or {}), "reason": "legacy_rejection", "subject": "receipt"})
                            return previous.replay()
                        raise ConflictError("操作正在处理中")
                repository = self.repository or WorkClaimSqlRepository(self.database)
                raw = repository.claim(
                    request.operation_id, request.user_id, request.expected_count,
                    request.expected_offer, request.task_index, request.started_at,
                )
                data = _data(raw)
                status = str(data.get("status", "failed"))
                normalized = {
                    "status": status,
                    "operation_id": request.operation_id,
                    "task_name": str(data.get("task_name") or ""),
                    "started_at": str(data.get("started_at") or request.started_at),
                    "remaining_count": int(data.get("remaining_count", request.expected_count) or 0),
                    "reason": str(data.get("reason") or (status if status not in {"applied", "duplicate"} else "")),
                    "subject": str(data.get("subject") or ("actor" if status not in {"applied", "duplicate"} else "")),
                }
                if status in {"applied", "duplicate"}:
                    outcome = OperationOutcome.applied(
                        request.operation_id,
                        self.action,
                        data=normalized,
                        after={"work_status": 2, "task_name": normalized["task_name"]},
                        audit_category="work",
                    )
                else:
                    messages = {
                        "invalid_task": "没有这样的悬赏编号！",
                        "state_changed": "悬赏次数或列表已更新，请先发送【悬赏令】再操作。",
                        "user_missing": "未找到修仙数据。",
                        "operation_conflict": "接取请求已失效，请重新接取悬赏。",
                        "schema_missing": "悬赏数据结构尚未完成升级，请联系管理员。",
                    }
                    outcome = OperationOutcome.rejected(
                        request.operation_id,
                        self.action,
                        (reason_text(normalized["reason"]) if data.get("reason") else "") or messages.get(status, "悬赏令接取未完成。"),
                        code=status,
                        data=normalized,
                        audit_category="work",
                    )
                with DatabaseUnitOfWork(self.database, immediate=True) as uow:
                    self.ledger.finish(uow, outcome)
                if status == "applied" and self.legacy_projection_writer is not None:
                    self.legacy_projection_writer(
                        request.user_id, self._claim_offer_projection(request.expected_offer)
                    )
                return outcome
            except DomainError as exc:
                if exc.code.startswith("work_claim_") and exc.code.endswith("_write_rejected"):
                    self.ledger.record_failure(self.database, request.operation_id, self.action, identity,
                        reason_text(exc.code), code=exc.code, data=exc.details)
                raise
            except Exception as exc:
                self.ledger.record_failure(self.database, request.operation_id, self.action, identity, str(exc))
                raise

    @staticmethod
    def _claim_offer_projection(offer: Mapping[str, Any]) -> dict[str, Any]:
        tasks = dict(offer.get("tasks", {}))
        task_order = offer.get("task_order") or list(tasks)
        return {
            "tasks": tasks,
            "task_order": list(task_order),
            "status": 2,
            "refresh_time": offer.get("refresh_time"),
            "user_level": offer.get("user_level"),
        }

    def reply(self, **kwargs: Any) -> ReplyPlan:
        return ReplyPlan(self.claim(**kwargs).data, reference=True)

    def settle(
        self,
        *,
        operation_id: str,
        user_id: str,
        expected_work: Mapping[str, Any],
        exp_gain: int,
        item: Mapping[str, Any] | None,
        max_exp: int,
        max_goods_num: int,
        success_kind: str = "",
        item_msg: str = "",
    ) -> OperationOutcome[dict[str, Any]]:
        """Expose settlement on the feature facade used by the Web adapter."""
        if self.settlement_application is not None:
            return self.settlement_application.settle(
                operation_id=operation_id,
                user_id=user_id,
                expected_work=expected_work,
                exp_gain=exp_gain,
                item=item,
                max_exp=max_exp,
                max_goods_num=max_goods_num,
                success_kind=success_kind,
                item_msg=item_msg,
            )
        repository = self.repository if self.repository is not None and hasattr(self.repository, "settle") else None
        return WorkSettlementApplication(self.database, repository=repository, ledger=self.ledger).settle(
            operation_id=operation_id,
            user_id=user_id,
            expected_work=expected_work,
            exp_gain=exp_gain,
            item=item,
            max_exp=max_exp,
            max_goods_num=max_goods_num,
            success_kind=success_kind,
            item_msg=item_msg,
        )


class WorkSettlementApplication:
    action = "work.settle"

    def _settlement_repository(self):
        return self.repository or WorkSettlementSqlRepository(
            self.database, clock=self.clock, history_capture=self.history_capture,
        )

    def _dispatch_effects(self, outcome):
        event_id = (outcome.data or {}).get("effects_event_id")
        if outcome.ok and event_id:
            try:
                completed = self.game_event_effects is not None and self.game_event_effects.dispatch(event_id)
            except Exception:
                completed = False
            if not completed:
                return replace(outcome, data={**outcome.data, "effects_pending": True},
                               message="\n".join(filter(None, (outcome.message, "悬赏奖励已结算，统计和任务进度正在恢复。"))))
        return outcome

    def _finish_committed(self, outcome, user_id):
        if outcome.ok and self.legacy_projection_deleter is not None:
            try:
                self.legacy_projection_deleter(str(user_id))
            except Exception:
                from loguru import logger

                logger.exception("悬赏结算已提交，旧悬赏列表清理未完成")
                outcome = replace(outcome, message="悬赏奖励已结算，旧悬赏列表正在清理。")
        return self._dispatch_effects(outcome)

    def replay(self, operation_id: str, user_id: str) -> OperationOutcome | None:
        repository = self._settlement_repository()
        reader = getattr(repository, "get_result", None)
        if reader is None:
            return None
        result = reader(operation_id, user_id)
        if result is None:
            return None
        if not result.succeeded:
            return OperationOutcome.rejected(operation_id, self.action, "结算请求参数发生冲突。", code="operation_conflict",
                data=dict(status="operation_conflict", reason="operation_conflict", subject="receipt"))
        return self._finish_committed(_restore_receipt(self, operation_id, dict(status="duplicate", operation_id=operation_id,
            exp=result.exp, item_awarded=result.item_awarded, success_kind=result.success_kind,
            item_msg=result.item_msg, scheduled_time=result.scheduled_time,
            exp_requested=result.result.get("exp_requested", result.exp),
            **{key: result.result[key] for key in ("effects_event_id", "occurred_at") if key in result.result})), user_id)

    def __init__(self, database: str | Path, *, repository: WorkSettlementRepository | None = None,
                 ledger: OperationLedger | None = None,
                 legacy_projection_deleter: Callable[[str], None] | None = None,
                 effects: Any | None = None, history_capture=None, game_event_effects=None, clock=None) -> None:
        self.database = str(database)
        self.repository = repository
        self.clock = clock or SystemClock()
        self.ledger = ledger or OperationLedger(clock=self.clock)
        self.legacy_projection_deleter = legacy_projection_deleter
        self.effects = effects
        self.history_capture = history_capture
        self.game_event_effects = game_event_effects

    def apply_effects(
        self,
        outcome: OperationOutcome[dict[str, Any]],
        *,
        user_id: str,
        message: str,
    ) -> None:
        """Apply compatibility effects only for a newly committed result."""
        if (outcome.data or {}).get("effects_event_id"):
            return
        if outcome.status != "applied" or outcome.replayed or self.effects is None:
            return
        self.effects.apply(
            user_id=str(user_id),
            message=str(message),
            operation_id=str(outcome.operation_id),
        )

    def settle(
        self,
        *,
        operation_id: str,
        user_id: str,
        expected_work: Mapping[str, Any],
        exp_gain: int,
        item: Mapping[str, Any] | None,
        max_exp: int,
        max_goods_num: int,
        success_kind: str = "",
        item_msg: str = "",
    ) -> OperationOutcome[dict[str, Any]]:
        """Apply a caller-frozen reward decision exactly once.

        ``exp_gain``, ``item``, ``success_kind`` and ``item_msg`` are inputs
        selected before entering this transaction.  The application never
        samples randomness or derives a second result, so a retry can replay
        the persisted receipt instead of producing a different reward.
        """
        try:
            request = WorkSettlementRequest(
                str(operation_id).strip(),
                str(user_id).strip(),
                dict(expected_work or {}),
                int(exp_gain),
                dict(item) if item is not None else None,
                int(max_exp),
                int(max_goods_num),
                str(success_kind or ""),
                str(item_msg or ""),
            )
            request.validate()
        except (TypeError, ValueError) as exc:
            raise ValidationError(str(exc)) from exc
        payload = request.payload()
        repository = self._settlement_repository()
        atomic_sql = isinstance(repository, WorkSettlementSqlRepository)
        if atomic_sql:
            previous = self.replay(request.operation_id, request.user_id)
            if previous is not None:
                return previous
        with trace_context(operation_id=request.operation_id, user_scope=request.user_id):
            try:
                with DatabaseUnitOfWork(self.database, immediate=True) as uow:
                    existing = self.ledger.begin(uow, request.operation_id, self.action, payload)
                    if existing is not None:
                        previous = existing.outcome()
                        if previous is not None:
                            return previous.replay()
                        raise ConflictError("操作正在处理中")
                    if not atomic_sql:
                        uow.commit()
                    raw = repository.settle(
                        request.operation_id,
                        request.user_id,
                        request.expected_work,
                        request.exp_gain,
                        request.item,
                        request.max_exp,
                        request.max_goods_num,
                        success_kind=request.success_kind,
                        item_msg=request.item_msg,
                        **({"uow": uow} if atomic_sql else {}),
                    )
                    data = _data(raw)
                    status = str(data.get("status", "failed"))
                    replay_success_kind = (
                        str(data.get("success_kind") or "")
                        if status == "duplicate"
                        else str(data.get("success_kind") or request.success_kind)
                    )
                    replay_item_msg = (
                        str(data.get("item_msg") or "")
                        if status == "duplicate"
                        else str(data.get("item_msg") or request.item_msg)
                    )
                    replay_scheduled_time = (
                        str(data.get("scheduled_time") or "")
                        if status == "duplicate"
                        else str(data.get("scheduled_time") or request.expected_work.get("scheduled_time") or "")
                    )
                    normalized = {
                        "status": status,
                        "operation_id": request.operation_id,
                        "exp": as_int_like(data.get("exp", 0) or 0),
                        "item_awarded": bool(data.get("item_awarded", False)),
                        "success_kind": replay_success_kind,
                        "item_msg": replay_item_msg,
                        "scheduled_time": replay_scheduled_time,
                        "reason": str(data.get("reason") or ""),
                        "subject": str(data.get("subject") or ""),
                        "exp_requested": (data.get("result") or {}).get("exp_requested", request.exp_gain),
                        **{key: data.get(key, (data.get("result") or {}).get(key))
                           for key in ("effects_event_id", "occurred_at")
                           if data.get(key, (data.get("result") or {}).get(key)) is not None},
                    }
                    if status == "applied":
                        outcome = OperationOutcome.applied(
                            request.operation_id,
                            self.action,
                            data=normalized,
                            granted={
                                "exp": normalized["exp"],
                                "item": normalized["item_msg"] if normalized["item_awarded"] else None,
                            },
                            audit_category="work",
                        )
                    elif status == "duplicate":
                        # A repository receipt can predate this application
                        # ledger (for example after an explicit recovery).  Surface
                        # its frozen result as a replay and never expose grants
                        # that a caller could apply a second time.
                        outcome = OperationOutcome.applied(
                            request.operation_id,
                            self.action,
                            data=normalized,
                            granted={},
                            audit_category="work",
                        ).replay()
                    elif normalized["reason"] in WORK_SETTLEMENT_RETRYABLE_REJECTIONS:
                        diagnostic = reason_text(normalized["reason"]) or "悬赏结算未能保存，请稍后重试；如果一直失败，请联系管理员。"
                        if normalized["subject"]:
                            diagnostic += f"（原因：{normalized['reason']}；主体：{normalized['subject']}）"
                        outcome = OperationOutcome.failed(
                            request.operation_id,
                            self.action,
                            diagnostic,
                            code=normalized["reason"],
                            data=normalized,
                            audit_category="work",
                        )
                    else:
                        messages = {
                            "inventory_full": "背包物品已达上限，悬赏奖励尚未结算。",
                            "user_missing": "悬赏结算失败：未找到角色数据。",
                            "state_changed": "悬赏结算未完成：悬赏进度已更新，请重新查看悬赏。",
                            "schema_missing": "悬赏数据结构尚未完成升级，请联系管理员。",
                        }
                        outcome = OperationOutcome.rejected(
                            request.operation_id,
                            self.action,
                            messages.get(status, "悬赏结算未完成。"),
                            code=status,
                            data=normalized,
                            audit_category="work",
                        )
                    if atomic_sql:
                        self.ledger.finish(uow, outcome)
                    else:
                        with DatabaseUnitOfWork(self.database, immediate=True) as receipt_uow:
                            self.ledger.finish(receipt_uow, outcome)
            except DomainError as exc:
                if exc.code in {"source_outbox_write_rejected", "source_evidence_conflict", "daily_evidence_invalid"}:
                    self.ledger.record_failure(self.database, request.operation_id, self.action, payload,
                                               str(exc), code=exc.code, data=exc.details)
                raise
            except Exception as exc:
                self.ledger.record_failure(self.database, request.operation_id, self.action, payload, str(exc))
                raise
        return self._finish_committed(outcome, request.user_id)

    def reply(self, **kwargs: Any) -> ReplyPlan:
        return ReplyPlan(self.settle(**kwargs).data, reference=True)


__all__ = ["WorkClaimApplication", "WorkSettlementApplication"]
