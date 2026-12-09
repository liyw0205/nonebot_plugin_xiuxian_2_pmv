from __future__ import annotations

from ...core.numeric import as_int_like
from dataclasses import asdict, is_dataclass, replace
from pathlib import Path
from typing import Any, Mapping

from ...core.errors import DomainError, ValidationError
from ...core.result import OperationOutcome, ReplyPlan
from ...infrastructure.database import DatabaseUnitOfWork, OperationLedger
from ...infrastructure.observability import trace_context
from .domain import (
    DemonClaimRequest,
    DemonEventLifecycleResult,
    DemonWaveRefreshResult,
    SpiritVeinLifecycleResult,
    normalize_items,
)
from .wave_refresh_repository import (
    DemonWaveRefreshRepository,
    DemonWaveRefreshSqlRepository,
)
from .repository import WorldEventClaimRepository, WorldEventClaimSqlRepository
from .lifecycle_repository import (
    DemonEventLifecycleRepository,
    DemonEventLifecycleSqlRepository,
    SpiritVeinLifecycleRepository,
    SpiritVeinLifecycleSqlRepository,
)


def _data(raw: Any) -> dict[str, Any]:
    if is_dataclass(raw):
        return dict(asdict(raw))
    if isinstance(raw, Mapping):
        return dict(raw)
    return dict(vars(raw))


class DemonClaimApplication:
    action = "world_events.demon_claim"

    def __init__(
        self,
        game_database: str | Path,
        player_database: str | Path,
        *,
        repository: WorldEventClaimRepository | None = None,
        ledger: OperationLedger | None = None,
    ) -> None:
        self.game_database = str(game_database)
        self.player_database = str(player_database)
        self.repository = repository
        self.ledger = ledger or OperationLedger()

    def _stored_outcome(self, outcome):
        if outcome.ok or (outcome.data or {}).get("reason"):
            if not outcome.ok:
                return outcome
            repository = self.repository or WorldEventClaimSqlRepository(
                self.game_database, self.player_database
            )
            get_result = getattr(repository, "get_result", None)
            if not callable(get_result):
                return outcome
            receipt = get_result(outcome.operation_id)
            if receipt is None:
                raise DomainError(
                    "currency_precision_unavailable",
                    "demon claim success has no domain receipt",
                    {"reason": "demon_claim_receipt_missing", "subject": "receipt"},
                )
            data = {**(outcome.data or {}), "stone": receipt.stone, "exp": receipt.exp}
            granted = {**outcome.granted, "stone": receipt.stone, "exp": receipt.exp}
            return replace(outcome, data=data, granted=granted)
        return replace(outcome, data={**(outcome.data or {}), "reason": "legacy_rejection", "subject": "receipt"})

    def claim(
        self,
        *,
        operation_id: str,
        event_key: str,
        event_id: str,
        user_id: str,
        expected_claimed: Mapping[str, Any],
        stone: int,
        exp: int,
        items: Any,
        max_goods_num: int,
        max_exp: int | None = None,
    ) -> OperationOutcome[dict[str, Any]]:
        try:
            request = DemonClaimRequest(
                str(operation_id).strip(),
                str(event_key).strip(),
                str(event_id).strip(),
                str(user_id).strip(),
                dict(expected_claimed or {}),
                int(stone),
                int(exp),
                normalize_items(items or ()),
                int(max_goods_num),
            )
            request.validate()
            if max_exp is not None and int(max_exp) < 0:
                raise ValueError("max_exp must not be negative")
        except (TypeError, ValueError, KeyError) as exc:
            raise ValidationError(str(exc)) from exc

        payload = request.payload()
        with trace_context(operation_id=request.operation_id, user_scope=request.user_id):
            try:
                with DatabaseUnitOfWork(self.game_database, immediate=True) as uow:
                    existing = self.ledger.begin(uow, request.operation_id, self.action, payload)
                    if existing is not None:
                        previous = existing.outcome()
                        if previous is not None:
                            return self._stored_outcome(previous).replay()
                        # The domain receipt handles a crash after reward commit and before ledger finish.

                repository = self.repository or WorldEventClaimSqlRepository(self.game_database, self.player_database)
                raw = repository.claim(
                    request.operation_id,
                    request.event_key,
                    request.event_id,
                    request.user_id,
                    request.expected_claimed,
                    request.stone,
                    request.exp,
                    request.items,
                    request.max_goods_num,
                    max_exp=None if max_exp is None else int(max_exp),
                )
                service_data = _data(raw)
                status = str(service_data.get("status", "failed"))
                data = {
                    "status": status,
                    "operation_id": request.operation_id,
                    "event_id": request.event_id,
                    "user_id": request.user_id,
                    "stone": as_int_like(service_data.get("stone", request.stone) or 0),
                    "exp": as_int_like(service_data.get("exp", request.exp) or 0),
                    "items": [dict(item) for item in request.items],
                }
                if status in {"applied", "duplicate"}:
                    outcome = OperationOutcome.applied(
                        request.operation_id,
                        self.action,
                        data=data,
                        granted={"stone": data["stone"], "exp": data["exp"], "items": data["items"]},
                        after={"claimed": True},
                        audit_category="world_events",
                    )
                else:
                    from ...core.player_reasons import reason_text

                    reason = str(service_data.get("reason") or status)
                    subject = str(service_data.get("subject") or "actor")
                    data.update(reason=reason, subject=subject)
                    messages = {
                        "already_claimed": "你已经领取过本期魔修入侵奖励了。",
                        "inventory_full": "背包物品已达上限，本期奖励尚未领取。",
                        "state_changed": "领奖未完成：贡献或领奖状态已更新，请重新领取。",
                        "user_missing": "未找到修仙数据。",
                    }
                    outcome = OperationOutcome.rejected(
                        request.operation_id,
                        self.action,
                        (reason_text(reason) if reason.startswith("demon_claim_") or reason == "operation_conflict" else None)
                        or messages.get(status, "魔修入侵奖励暂时无法领取。"),
                        code=reason if status == "write_rejected" else status,
                        data=data,
                        audit_category="world_events",
                    )
                with DatabaseUnitOfWork(self.game_database, immediate=True) as uow:
                    self.ledger.finish(uow, outcome)
                return outcome
            except DomainError:
                raise
            except Exception as exc:
                self.ledger.record_failure(self.game_database, request.operation_id, self.action, payload, str(exc))
                raise

    def get_result(self, operation_id: str) -> OperationOutcome[dict[str, Any]] | None:
        operation_id = str(operation_id).strip()
        if not operation_id:
            return None
        with DatabaseUnitOfWork(self.game_database) as uow:
            record = self.ledger.get(uow, operation_id, self.action)
        if record is not None and record.status in {"applied", "rejected"}:
            outcome = record.outcome()
            if outcome is not None:
                return self._stored_outcome(outcome)

        previous = (self.repository or WorldEventClaimSqlRepository(
            self.game_database, self.player_database
        )).get_result(operation_id)
        if previous is None:
            return None
        data = {
            "status": previous.status,
            "operation_id": operation_id,
            "stone": previous.stone,
            "exp": previous.exp,
            "items": [],
        }
        return OperationOutcome.applied(
            operation_id,
            self.action,
            data=data,
            granted={"stone": previous.stone, "exp": previous.exp, "items": []},
            after={"claimed": True},
            audit_category="world_events",
        ).replay()

    def prepare_reward(self, user_id: str) -> dict[str, Any]:
        from .reward_plans import DemonRewardPlans

        return DemonRewardPlans(self.game_database, self.player_database).prepare(str(user_id))

    def reply(self, **kwargs: Any) -> ReplyPlan:
        outcome = self.claim(**kwargs)
        return ReplyPlan(outcome.message or outcome.data, reference=True)


class DemonEventLifecycleApplication:
    """Feature boundary for replayable demon event start and finish transitions."""

    def __init__(
        self,
        player_database: str | Path,
        *,
        repository: DemonEventLifecycleRepository | None = None,
    ) -> None:
        self.repository = repository or DemonEventLifecycleSqlRepository(player_database)

    def replay(self, operation_id: str) -> DemonEventLifecycleResult | None:
        return self.repository.replay(operation_id)

    def transition(
        self,
        operation_id: str,
        event_key: str,
        action: str,
        expected_state: Mapping[str, Any] | None,
        target_state: Mapping[str, Any],
    ) -> DemonEventLifecycleResult:
        return self.repository.transition(
            operation_id,
            event_key,
            action,
            expected_state,
            target_state,
        )


class DemonWaveRefreshApplication:
    """Feature boundary for replayable demon wave refreshes."""

    def __init__(
        self,
        player_database: str | Path,
        *,
        repository: DemonWaveRefreshRepository | None = None,
    ) -> None:
        self.repository = repository or DemonWaveRefreshSqlRepository(player_database)

    def replay(self, operation_id: str) -> DemonWaveRefreshResult | None:
        return self.repository.replay(operation_id)

    def refresh(
        self,
        operation_id: str,
        event_key: str,
        expected_state: Mapping[str, Any],
        next_bosses: Mapping[str, Mapping[str, Any]],
        last_result: str,
    ) -> DemonWaveRefreshResult:
        return self.repository.refresh(
            operation_id,
            event_key,
            expected_state,
            next_bosses,
            last_result,
        )


class SpiritVeinLifecycleApplication:
    """Feature boundary for replayable spirit vein lifecycle transitions."""

    def __init__(
        self,
        player_database: str | Path,
        *,
        repository: SpiritVeinLifecycleRepository | None = None,
    ) -> None:
        self.repository = repository or SpiritVeinLifecycleSqlRepository(player_database)

    def replay(self, operation_id: str) -> SpiritVeinLifecycleResult | None:
        return self.repository.replay(operation_id)

    def transition(
        self,
        operation_id: str,
        event_key: str,
        action: str,
        expected_state: Mapping[str, Any] | None,
        target_state: Mapping[str, Any],
    ) -> SpiritVeinLifecycleResult:
        return self.repository.transition(
            operation_id,
            event_key,
            action,
            expected_state,
            target_state,
        )


__all__ = [
    "DemonClaimApplication",
    "DemonEventLifecycleApplication",
    "DemonWaveRefreshApplication",
    "SpiritVeinLifecycleApplication",
]
