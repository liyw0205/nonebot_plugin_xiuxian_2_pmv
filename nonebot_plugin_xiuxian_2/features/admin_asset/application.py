from __future__ import annotations

from ...core.numeric import as_int_like
from ...core.player_reasons import reason_text

from collections.abc import Callable, Mapping
from dataclasses import asdict, is_dataclass
from pathlib import Path
import json
from typing import Any

from ...core.errors import ConflictError, DomainError, OperationConflictError, ValidationError
from ...core.result import OperationOutcome, ReplyPlan
from ...infrastructure.database import DatabaseUnitOfWork, OperationLedger
from ...infrastructure.database.ledger import request_hash
from ...infrastructure.observability import trace_context
from .domain import ItemGrantRequest, StoneAdjustmentRequest, StoneBatchAdjustmentRequest
from .repository import AdminItemRepository, AdminStoneRepository, LegacyAdminItemRepository, LegacyAdminStoneRepository
from .schemas import ItemGrantResult, StoneAdjustmentResult
from .stone_repository import AdminStoneSqlRepository
from .stone_batch_repository import AdminStoneBatchSqlRepository
from .item_repository import AdminItemSqlRepository
from .impart_stone_repository import AdminImpartStoneSqlRepository
from .impart_stone_batch_repository import AdminImpartStoneBatchSqlRepository
from .item_destroy_repository import AdminItemDestroySqlRepository
from .item_batch_repository import AdminItemBatchSqlRepository
from .exp_repository import AdminExpAdjustmentSqlRepository
from .level_repository import AdminLevelChangeSqlRepository
from .legacy_realm_adaptation_repository import AdminLegacyRealmAdaptationSqlRepository
from .novice_reset_repository import AdminNoviceResetSqlRepository
from .root_repository import AdminRootChangeSqlRepository
from .accessory_repository import AdminAccessoryAdjustmentResult, AdminAccessorySqlRepository
from .accessory_batch_repository import AdminAccessoryBatchSqlRepository


class AdminAssetApplication:
    action = "admin.stone_adjust"

    def __init__(self, database: str | Path, *, repository: AdminStoneRepository | None = None,
                 item_repository: AdminItemRepository | None = None,
                 ledger: OperationLedger | None = None) -> None:
        self.database = str(database)
        self.repository = repository
        self.item_repository = item_repository
        self.ledger = ledger or OperationLedger()

    def _begin_asset(self, uow, operation_id, action, payload, identity, table, receipt_identity):
        existing = self.ledger.get(uow, operation_id, action)
        present = uow.query_one("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,))
        receipt = uow.query_one(f'SELECT payload FROM "{table}" WHERE operation_id=?', (operation_id,)) if present else None
        if receipt is not None:
            if json.loads(receipt["payload"]) != receipt_identity:
                raise OperationConflictError(operation_id, action)
            # A committed business receipt can recover historical hashes that
            # included a balance/inventory snapshot, without repeating a write.
            if existing is not None and existing.request_hash not in {request_hash(identity), request_hash(payload)}:
                return identity, None
        selected = payload if existing is not None and existing.request_hash == request_hash(payload) else identity
        return selected, self.ledger.begin(uow, operation_id, action, selected)

    def adjust_stone(
        self,
        *,
        operation_id: str,
        operator_id: str,
        user_id: str,
        expected_stone: int,
        requested_delta: int,
        target_name: str = "",
    ) -> OperationOutcome[dict[str, Any]]:
        try:
            request = StoneAdjustmentRequest(
                str(operation_id).strip(), str(operator_id).strip(), str(user_id).strip(),
                int(expected_stone), int(requested_delta), str(target_name),
            )
            request.validate()
        except (TypeError, ValueError) as exc:
            raise ValidationError(str(exc)) from exc
        payload = request.payload()
        with trace_context(operation_id=request.operation_id, user_scope=request.user_id):
            try:
                with DatabaseUnitOfWork(self.database, immediate=True) as uow:
                    payload, existing = self._begin_asset(
                        uow, request.operation_id, self.action, payload,
                        {key: payload[key] for key in ("operator_id", "user_id", "requested_delta")},
                        "admin_stone_adjustment_operations",
                        [request.operator_id, request.user_id, request.requested_delta],
                    )
                    if existing is not None:
                        previous = existing.outcome()
                        if previous is not None:
                            return previous.replay()
                        # The repository receipt can recover a commit whose
                        # operation-ledger finish was interrupted.
                repository = self.repository or AdminStoneSqlRepository(self.database)
                raw = repository.adjust(
                    request.operation_id, request.operator_id, request.user_id,
                    request.expected_stone, request.requested_delta,
                    target_name=request.target_name,
                )
                status = str(getattr(raw, "status", None) or (raw.get("status") if isinstance(raw, dict) else "failed"))
                values = {
                    key: getattr(raw, key, None) if not isinstance(raw, dict) else raw.get(key)
                    for key in ("previous_stone", "final_stone", "applied_delta")
                }
                result = StoneAdjustmentResult(
                    status, request.operation_id, request.user_id,
                    as_int_like(values["previous_stone"] or 0), as_int_like(values["final_stone"] or 0), int(values["applied_delta"] or 0),
                )
                data = result.to_dict()
                diagnostics = raw if isinstance(raw, dict) else vars(raw)
                data.update({key: diagnostics[key] for key in ("reason", "subject") if diagnostics.get(key)})
                if status in {"adjusted", "applied", "duplicate"}:
                    outcome = OperationOutcome.applied(
                        request.operation_id,
                        self.action,
                        data=data,
                        before={"stone": result.previous_stone},
                        after={"stone": result.final_stone},
                        granted={"stone": result.applied_delta},
                        audit_category="admin_asset",
                    )
                else:
                    messages = {
                        "state_changed": "调整未结算：玩家灵石刚被其他操作改动，请重新执行。",
                        "user_missing": "该玩家已不存在。",
                        "operation_conflict": "本次管理员操作与已记录事件冲突。",
                        "not_ready": "管理员资产服务尚未就绪。",
                    }
                    outcome = OperationOutcome.rejected(
                        request.operation_id, self.action, reason_text(data.get("reason")) or messages.get(status, "灵石调整未结算。"),
                        code=status, data=data, audit_category="admin_asset",
                    )
                with DatabaseUnitOfWork(self.database, immediate=True) as uow:
                    self.ledger.finish(uow, outcome)
                return outcome
            except DomainError:
                raise
            except Exception as exc:
                self.ledger.record_failure(self.database, request.operation_id, self.action, payload, str(exc))
                raise

    def find_running_stone_batch(
        self, *, operator_id: str, requested_delta: int
    ) -> str | None:
        return AdminStoneBatchSqlRepository(self.database).find_running(
            operator_id, requested_delta
        )

    def adjust_stone_batch(
        self,
        *,
        operation_id: str,
        operator_id: str,
        requested_delta: int,
        chunk_size: int = 100,
    ):
        try:
            request = StoneBatchAdjustmentRequest(
                str(operation_id).strip(),
                str(operator_id).strip(),
                int(requested_delta),
            )
            request.validate()
        except (TypeError, ValueError) as exc:
            raise ValidationError(str(exc)) from exc
        return AdminStoneBatchSqlRepository(self.database).adjust(
            request.operation_id,
            request.operator_id,
            request.requested_delta,
            chunk_size=chunk_size,
        )

    def adjust_impart_stone(
        self, *, operation_id: str, operator_id: str, user_id: str,
        expected_stone: int | None, requested_delta: int, target_name: str = "",
        impart_database: str | Path,
    ):
        raw = AdminImpartStoneSqlRepository(self.database, impart_database).adjust(
            operation_id, operator_id, user_id, expected_stone, requested_delta,
            target_name=target_name,
        )
        data = asdict(raw) if is_dataclass(raw) else dict(vars(raw))
        return type("AdminImpartStoneOutcome", (), {"data": data, "status": raw.status, "ok": raw.succeeded})()

    def snapshot_impart_stone(self, user_id: str, *, impart_database: str | Path):
        return AdminImpartStoneSqlRepository(self.database, impart_database).snapshot(user_id)

    def find_running_impart_stone_batch(
        self, *, operator_id: str, requested_delta: int,
        impart_database: str | Path,
    ) -> str | None:
        return AdminImpartStoneBatchSqlRepository(
            self.database, impart_database
        ).find_running(operator_id, requested_delta)

    def adjust_impart_stone_batch(
        self, *, operation_id: str, operator_id: str, requested_delta: int,
        impart_database: str | Path, chunk_size: int = 100,
    ):
        return AdminImpartStoneBatchSqlRepository(
            self.database, impart_database
        ).adjust(
            operation_id,
            operator_id,
            requested_delta,
            chunk_size=chunk_size,
        )

    def adjust_accessory(
        self, *, operation_id: str, operator_id: str, user_id: str, action: str,
        item_id: int, item_name: str, quantity: int, target_name: str = "",
        player_database: str | Path, quality: int | None = None,
        max_accessories: int | None = None,
        create_accessory: Callable[[], dict[str, Any]] | None = None,
    ):
        if action not in {"grant", "destroy"}:
            raise ValueError("accessory action must be grant or destroy")
        repository = AdminAccessorySqlRepository(self.database, player_database)
        snapshot = repository.snapshot(user_id)
        if snapshot.status != "ok":
            raw = AdminAccessoryAdjustmentResult(
                snapshot.status, action, str(user_id), int(quantity)
            )
        elif action == "grant":
            if quality is None or max_accessories is None or create_accessory is None:
                raise ValueError("grant requires quality, inventory limit and accessory factory")
            raw = repository.grant(
                operation_id, operator_id, user_id, item_id, item_name, quality,
                quantity, snapshot.equipped, snapshot.bag, max_accessories,
                create_accessory, target_name=target_name,
            )
        else:
            raw = repository.destroy(
                operation_id, operator_id, user_id, item_id, item_name, quantity,
                snapshot.equipped, snapshot.bag, target_name=target_name,
            )
        data = asdict(raw) if is_dataclass(raw) else dict(vars(raw))
        return type("AdminAccessoryOutcome", (), {"data": data, "status": raw.status, "ok": raw.succeeded})()

    def find_running_accessory_batch(
        self,
        *,
        player_database: str | Path,
        action: str,
        operator_id: str,
        item_id: int,
        item_name: str,
        quality: int,
        quantity: int,
        max_accessories: int,
    ) -> str | None:
        return AdminAccessoryBatchSqlRepository(
            self.database, player_database
        ).find_running(
            action,
            operator_id,
            item_id,
            item_name,
            quality,
            quantity,
            max_accessories,
        )

    def grant_accessory_batch(
        self,
        operation_id: str,
        operator_id: str,
        user_ids,
        item_id: int,
        item_name: str,
        quality: int,
        quantity: int,
        max_accessories: int,
        create_accessory: Callable[[str], dict[str, Any]],
        *,
        player_database: str | Path,
        chunk_size: int = 100,
    ):
        return AdminAccessoryBatchSqlRepository(
            self.database, player_database
        ).grant(
            operation_id,
            operator_id,
            user_ids,
            item_id,
            item_name,
            quality,
            quantity,
            max_accessories,
            create_accessory,
            chunk_size=chunk_size,
        )

    def accessory_batch_target_count(self, operation_id: str, *, player_database: str | Path) -> int:
        return AdminAccessoryBatchSqlRepository(self.database, player_database).target_count(operation_id)

    def destroy_accessory_batch(
        self,
        operation_id: str,
        operator_id: str,
        user_ids,
        item_id: int,
        item_name: str,
        quantity: int,
        *,
        player_database: str | Path,
        chunk_size: int = 100,
    ):
        return AdminAccessoryBatchSqlRepository(
            self.database, player_database
        ).destroy(
            operation_id,
            operator_id,
            user_ids,
            item_id,
            item_name,
            quantity,
            chunk_size=chunk_size,
        )

    def find_running_item_batch(
        self,
        *,
        action: str,
        operator_id: str,
        item_id: int,
        item_name: str,
        item_type: str,
        quantity: int,
        max_goods_num: int = 0,
    ) -> str | None:
        return AdminItemBatchSqlRepository(self.database).find_running(
            action,
            operator_id,
            item_id,
            item_name,
            item_type,
            quantity,
            max_goods_num,
        )

    def adjust_item_batch(
        self,
        *,
        action: str,
        operation_id: str,
        operator_id: str,
        item_id: int,
        item_name: str,
        item_type: str,
        quantity: int,
        max_goods_num: int = 0,
        chunk_size: int = 100,
    ):
        return AdminItemBatchSqlRepository(self.database).adjust(
            action,
            operation_id,
            operator_id,
            item_id,
            item_name,
            item_type,
            quantity,
            max_goods_num,
            chunk_size=chunk_size,
        )

    def grant_item(
        self,
        *,
        operation_id: str,
        operator_id: str,
        user_id: str,
        item_id: int,
        item_name: str,
        item_type: str,
        quantity: int,
        expected_quantity: int,
        max_goods_num: int,
        target_name: str = "",
    ) -> OperationOutcome[dict[str, Any]]:
        action = "admin.item_grant"
        try:
            request = ItemGrantRequest(
                str(operation_id).strip(), str(operator_id).strip(), str(user_id).strip(),
                int(item_id), str(item_name), str(item_type), int(quantity),
                int(expected_quantity), int(max_goods_num), str(target_name),
            )
            request.validate()
        except (TypeError, ValueError) as exc:
            raise ValidationError(str(exc)) from exc
        payload = request.payload()
        with trace_context(operation_id=request.operation_id, user_scope=request.user_id):
            try:
                with DatabaseUnitOfWork(self.database, immediate=True) as uow:
                    payload, existing = self._begin_asset(
                        uow, request.operation_id, action, payload,
                        {key: payload[key] for key in ("operator_id", "user_id", "item_id", "quantity")},
                        "admin_item_grant_operations",
                        [request.operator_id, request.user_id, request.item_id, request.quantity],
                    )
                    if existing is not None:
                        previous = existing.outcome()
                        if previous is not None:
                            return previous.replay()
                        # A repository receipt recovers a commit interrupted
                        # before the operation-ledger result was saved.
                repository = self.item_repository or AdminItemSqlRepository(self.database)
                raw = repository.grant(
                    request.operation_id, request.operator_id, request.user_id, request.item_id,
                    request.item_name, request.item_type, request.quantity,
                    request.expected_quantity, request.max_goods_num, target_name=request.target_name,
                )
                status = str(getattr(raw, "status", None) or (raw.get("status") if isinstance(raw, dict) else "failed"))
                values = {
                    key: getattr(raw, key, None) if not isinstance(raw, dict) else raw.get(key)
                    for key in ("previous_quantity", "final_quantity", "granted_quantity")
                }
                result = ItemGrantResult(
                    status, request.operation_id, request.user_id, request.item_id,
                    int(values["previous_quantity"] or 0), int(values["final_quantity"] or 0), int(values["granted_quantity"] or 0),
                )
                data = result.to_dict()
                if status in {"granted", "duplicate"}:
                    outcome = OperationOutcome.applied(
                        request.operation_id, action, data=data,
                        before={"item_quantity": result.previous_quantity},
                        after={"item_quantity": result.final_quantity},
                        granted={"item_id": request.item_id, "quantity": result.granted_quantity},
                        audit_category="admin_asset",
                    )
                else:
                    messages = {
                        "inventory_full": "玩家背包已达到容量上限。",
                        "state_changed": "玩家背包数量已更新，请重新执行。",
                        "user_missing": "该玩家已不存在。",
                        "operation_conflict": "本次管理员操作与已记录事件冲突。",
                        "schema_missing": "管理员物品服务尚未就绪，请检查启动迁移。",
                        "not_ready": "管理员资产服务尚未就绪。",
                    }
                    outcome = OperationOutcome.rejected(
                        request.operation_id, action, messages.get(status, "物品发放未结算。"),
                        code=status, data=data, audit_category="admin_asset",
                    )
                with DatabaseUnitOfWork(self.database, immediate=True) as uow:
                    self.ledger.finish(uow, outcome)
                return outcome
            except DomainError:
                raise
            except Exception as exc:
                self.ledger.record_failure(self.database, request.operation_id, action, payload, str(exc))
                raise

    def destroy_item(self, *, operation_id: str, operator_id: str, user_id: str, item_id: int, item_name: str, item_type: str, quantity: int, expected_quantity: int, target_name: str = ""):
        raw = AdminItemDestroySqlRepository(self.database).destroy(operation_id, operator_id, user_id, item_id, item_name, item_type, quantity, expected_quantity, target_name=target_name)
        data = asdict(raw)
        return type("AdminItemDestroyOutcome", (), {"data": data, "status": raw.status, "ok": raw.succeeded})()

    def adjust_exp(self, *, operation_id: str, operator_id: str, user_id: str, expected_exp: int, requested_delta: int, target_name: str = ""):
        raw = AdminExpAdjustmentSqlRepository(self.database).adjust(operation_id, operator_id, user_id, expected_exp, requested_delta, target_name=target_name)
        data = asdict(raw)
        return type("AdminExpAdjustmentOutcome", (), {"data": data, "status": raw.status, "ok": raw.succeeded})()

    def adjust_exp_all(self, *, operation_id: str, operator_id: str, requested_delta: int):
        raw = AdminExpAdjustmentSqlRepository(self.database).adjust_all(
            operation_id, operator_id, requested_delta
        )
        data = asdict(raw)
        return type("AdminExpBatchAdjustmentOutcome", (), {"data": data, "status": raw.status, "ok": raw.succeeded})()

    def change_level(self, *, operation_id: str, operator_id: str, user_id: str, expected_snapshot, new_level: str, new_exp: int, level_spend: float, root_rate: float, target_name: str = ""):
        raw = AdminLevelChangeSqlRepository(self.database).change(operation_id, operator_id, user_id, expected_snapshot, new_level, new_exp, level_spend, root_rate, target_name=target_name)
        data = asdict(raw)
        return type("AdminLevelChangeOutcome", (), {"data": data, "status": raw.status, "ok": raw.succeeded})()

    def adapt_legacy_realms(
        self,
        *,
        operation_id: str,
        operator_id: str,
        level_mapping: Mapping[str, str],
    ):
        return AdminLegacyRealmAdaptationSqlRepository(self.database).adapt(
            operation_id, operator_id, level_mapping
        )

    def reset_novice_gifts(self, *, operation_id: str, operator_id: str):
        return AdminNoviceResetSqlRepository(self.database, ledger=self.ledger).reset(
            operation_id, operator_id
        )

    def change_root(self, *, operation_id: str, operator_id: str, user_id: str, expected_snapshot, root_id: int, level_spend: float, new_root_rate: float, target_name: str = ""):
        raw = AdminRootChangeSqlRepository(self.database).change(operation_id, operator_id, user_id, expected_snapshot, root_id, level_spend, new_root_rate, target_name=target_name)
        data = asdict(raw)
        return type("AdminRootChangeOutcome", (), {"data": data, "status": raw.status, "ok": raw.succeeded})()

    def reply(self, **kwargs: Any) -> ReplyPlan:
        outcome = self.adjust_stone(**kwargs)
        return ReplyPlan(outcome.message or outcome.data, reference=True)


__all__ = ["AdminAssetApplication"]
