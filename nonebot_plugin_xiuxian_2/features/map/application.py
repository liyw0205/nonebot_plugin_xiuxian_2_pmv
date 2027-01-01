from __future__ import annotations

import logging
import inspect
from ...core.numeric import as_int_like
from collections.abc import Awaitable, Mapping
from dataclasses import replace
import json
from pathlib import Path
from typing import Any, Protocol

from .._legacy_application import LegacyApplication
from ..combat_settlement.application import CombatSettlementApplication
from ...core.result import OperationOutcome
from ...core.errors import DomainError
from ...infrastructure.database import DatabaseUnitOfWork
from ...infrastructure.database.ledger import request_hash
from .schemas import MapNearbyTargetResult
from .nearby_display_query import select_nearby_display, select_nearby_display_for_user
from .nearby_display_repository import MapNearbyDisplayReadError, MapNearbyDisplaySqlQueryRepository
from .random_target_query import select_random_nearby_target
from .random_target_repository import MapRandomTargetSqlQueryRepository
from .repository import LegacyMapRepository, MapCombatLifecyclePlanSqlRepository, MapCombatLifecycleQueryRepository, MapCombatLifecycleStartSqlRepository, MapDongfuBuildSqlRepository, MapDongfuSqlQueryRepository, MapExploreSettlementSqlRepository, MapExploreStartSqlRepository, MapExploreStatusSqlQueryRepository, MapExploreStatusSqlWriteRepository, MapMissionClaimSqlRepository, MapMissionSqlQueryRepository, MapMissionSqlWriteRepository, MapNearbyPlayersSqlQueryRepository, MapProjectionSqlRepository, MapProjectionSqlWriteRepository, MapSeedPurchaseSqlRepository, MapHomeReturnSqlRepository, MapInteractiveFailureSqlRepository, MapInteractiveSettlementSqlRepository, MapInteractiveSqlQueryRepository, MapInteractiveStartSqlRepository, MapMovementSqlRepository, MapResourceRewardSqlRepository, MapStatusSqlQueryRepository, MapStatusSqlWriteRepository, MapRepository

logger = logging.getLogger(__name__)

_QUEUE_REFUSALS = {'battle_queue_full', 'battle_actor_busy', 'battle_wait_timeout', 'battle_queue_cancelled'}
_INTERRUPTIONS = {'battle_compute_timeout': '战斗计算超时', 'battle_cancelled': '战斗已取消'}


def combat_confirmation(user_id: str, snapshot: str) -> str:
    return request_hash([str(user_id), snapshot])[:12]


def _nearby_display_read_failure(exc: MapNearbyDisplayReadError) -> DomainError:
    is_status_read = exc.subject == "map_status"
    reason = "map_nearby_position_read_failed" if is_status_read else "map_nearby_display_read_failed"
    subject = "map_status" if is_status_read else "nearby_candidates"
    logger.error(
        "[map] nearby display read failed subject=%s",
        subject,
        exc_info=(type(exc), exc, exc.__traceback__),
    )
    return DomainError(
        reason,
        "nearby player data could not be read",
        {"reason": reason, "subject": subject},
    )

class MapCombatRunner(Protocol):
    def __call__(
        self,
        user_id: str,
        enemy: dict[str, Any],
        *,
        bot_id: Any,
    ) -> Awaitable[tuple[Any, ...]]: ...


# Receipt reconciliation replays an already committed claim; it never writes.
READ_ONLY_METHODS = ("reconcile_mission_claim_operation",)


class MapApplication(LegacyApplication):
    def __init__(
        self,
        game_database: str | Path,
        player_database: str | Path,
        *,
        repository: MapRepository | None = None,
        combat_runner: MapCombatRunner | None = None,
        game_event_effects: Any | None = None,
        history_capture=None,
    ) -> None:
        super().__init__(game_database, repository=repository, feature="map")
        self._explicit_repository = repository
        self.game_database = str(game_database)
        self.player_database = str(player_database)
        self._combat_runner = combat_runner
        self.game_event_effects = game_event_effects
        self.history_capture = history_capture
        self._combat_settlement_application = CombatSettlementApplication(
            self.game_database,
            self.player_database,
        )

    def _action(self, action: str, *, operation_id: str, user_id: str, **kwargs: Any):
        return self._execute(operation_id=operation_id, user_id=user_id, action=f"map.{action}", payload={"user_id": user_id, **kwargs}, call=lambda: self.repository.invoke(action, operation_id, user_id, **kwargs))

    def move(self, *, operation_id: str, user_id: str, **kwargs: Any):
        if self._explicit_repository is None:
            repository = MapMovementSqlRepository(self.game_database, self.player_database)
            return self._execute(
                operation_id=operation_id,
                user_id=user_id,
                action="map.move",
                payload={"user_id": user_id, **kwargs},
                call=lambda: None,
                uow_call=lambda uow: repository.move_in_uow(uow, operation_id, user_id, **kwargs),
                retryable_rejections=(
                    "map_move_position_write_rejected",
                    "map_move_stamina_write_rejected",
                    "map_move_receipt_write_rejected",
                    "map_move_receipt_invalid",
                ),
            )
        return self._action("move", operation_id=operation_id, user_id=user_id, **kwargs)
    def return_home(self, *, operation_id: str, user_id: str, **kwargs: Any):
        if self._explicit_repository is None:
            return self._execute(
                operation_id=operation_id,
                user_id=user_id,
                action="map.return_home",
                payload={"user_id": user_id, **kwargs},
                call=lambda: MapHomeReturnSqlRepository(self.player_database).return_home(operation_id, user_id),
                retryable_rejections=(
                    "map_home_return_position_write_rejected",
                    "map_home_return_receipt_write_rejected",
                    "map_home_return_receipt_invalid",
                ),
            )
        return self._action("return_home", operation_id=operation_id, user_id=user_id, **kwargs)

    def get_active(self, user_id: str) -> dict[str, Any] | None:
        if self._explicit_repository is None:
            return MapInteractiveSqlQueryRepository(self.player_database, self.game_database).get_active(user_id)
        return self.repository.get_active(user_id)

    def interactive_replay(self, operation_id: str, user_id: str, action_type: str):
        return MapInteractiveSqlQueryRepository(self.player_database, self.game_database).replay_start(operation_id, user_id, action_type)

    def daily_limit(self, user_id: str, today: str) -> dict[str, int | str]:
        return MapProjectionSqlRepository(self.player_database).daily_limit(user_id, today)

    def save_daily_limit(self, user_id: str, state: dict[str, Any]) -> dict[str, int | str]:
        return MapProjectionSqlWriteRepository(self.player_database).save_daily_limit(user_id, state)

    def cooldown_until(self, user_id: str, field: str) -> str | None:
        return MapProjectionSqlRepository(self.player_database).cooldown_until(user_id, field)

    def set_cooldown(self, user_id: str, field: str, value: str | None) -> str | None:
        return MapProjectionSqlWriteRepository(self.player_database).set_cooldown(user_id, field, value)

    def map_status(self, user_id: str) -> dict[str, Any] | None:
        return MapStatusSqlQueryRepository(self.player_database).get(user_id)

    def save_status(self, user_id: str, realm: str, heaven: str, node_id: str, visited_nodes: list[str]) -> dict[str, Any]:
        return MapStatusSqlWriteRepository(self.player_database).upsert(user_id, realm, heaven, node_id, visited_nodes)

    def explore_status(self, user_id: str) -> dict[str, Any] | None:
        return MapExploreStatusSqlQueryRepository(self.player_database).get(user_id)

    def save_explore_status(self, user_id: str, state: dict[str, Any]) -> dict[str, Any]:
        return MapExploreStatusSqlWriteRepository(self.player_database).save(user_id, state)

    def mission(self, user_id: str) -> dict[str, Any] | None:
        return MapMissionSqlQueryRepository(self.player_database).get(user_id)

    def save_mission(self, user_id: str, state: dict[str, Any]) -> dict[str, Any]:
        return MapMissionSqlWriteRepository(self.player_database).save(user_id, state)

    def dongfu(self, user_id: str) -> dict[str, Any] | None:
        return MapDongfuSqlQueryRepository(self.player_database).get(user_id)

    def nearby_players(self, realm: str, heaven: str, node_id: str) -> list[dict[str, Any]]:
        return MapNearbyPlayersSqlQueryRepository(self.player_database, self.game_database).list(realm, heaven, node_id)

    def nearby_target(
        self,
        realm: str,
        heaven: str,
        node_id: str,
        user_name: str,
        *,
        exclude_user_id: str | None = None,
        raise_on_error: bool = False,
    ) -> MapNearbyTargetResult:
        return MapNearbyPlayersSqlQueryRepository(self.player_database, self.game_database).find(
            realm=realm, heaven=heaven, node_id=node_id,
            user_name=user_name, exclude_user_id=exclude_user_id,
            raise_on_error=raise_on_error,
        )

    async def random_nearby_target(
        self,
        realm: str,
        heaven: str,
        node_id: str,
        *,
        exclude_user_id: str,
        random_source,
    ) -> dict[str, Any] | None:
        return await select_random_nearby_target(
            MapRandomTargetSqlQueryRepository(self.player_database, self.game_database),
            realm=realm, heaven=heaven, node_id=node_id,
            exclude_user_id=exclude_user_id, random_source=random_source,
        )

    async def nearby_display(
        self,
        realm: str,
        heaven: str,
        node_id: str,
        *,
        exclude_user_id: str,
        random_source,
        raise_on_error: bool = False,
    ) -> list[dict[str, Any]]:
        try:
            return await select_nearby_display(
                MapNearbyDisplaySqlQueryRepository(
                    self.player_database,
                    self.game_database,
                    optimized=True,
                ),
                realm=realm, heaven=heaven, node_id=node_id,
                exclude_user_id=exclude_user_id, random_source=random_source,
                raise_on_error=raise_on_error,
            )
        except MapNearbyDisplayReadError as exc:
            if not raise_on_error:
                raise
            raise _nearby_display_read_failure(exc) from exc

    async def nearby_display_for_user(
        self,
        *,
        user_id: str,
        exclude_user_id: str,
        status_validator,
        random_source,
        raise_on_error: bool = False,
    ):
        try:
            return await select_nearby_display_for_user(
                MapNearbyDisplaySqlQueryRepository(
                    self.player_database,
                    self.game_database,
                    optimized=True,
                ),
                user_id=user_id,
                exclude_user_id=exclude_user_id,
                status_validator=status_validator,
                random_source=random_source,
                raise_on_error=raise_on_error,
            )
        except MapNearbyDisplayReadError as exc:
            if not raise_on_error:
                raise
            raise _nearby_display_read_failure(exc) from exc

    def interactive_start(self, *, operation_id: str, user_id: str, **kwargs: Any):
        if self._explicit_repository is None:
            return self._execute(
                operation_id=operation_id,
                user_id=user_id,
                action="map.interactive_start",
                payload={"user_id": user_id, "action_type": kwargs.get("action_type", "")},
                call=lambda: MapInteractiveStartSqlRepository(self.game_database, self.player_database).start(operation_id, user_id, **kwargs),
                retryable_rejections=(
                    "map_interactive_stamina_write_rejected",
                    "map_interactive_action_write_rejected",
                    "map_interactive_terminal_action_write_rejected",
                    "map_interactive_terminal_cooldown_write_rejected",
                    "map_interactive_start_receipt_write_rejected",
                ),
            )
        return self._action("interactive_start", operation_id=operation_id, user_id=user_id, **kwargs)

    def interactive_failure(self, *, operation_id: str, user_id: str, action_id: str, outcome: str, cooldown_until: str):
        if self._explicit_repository is None:
            return self._execute(
                operation_id=operation_id,
                user_id=user_id,
                action="map.interactive_failure",
                payload={"user_id": user_id, "action_id": action_id, "outcome": outcome, "cooldown_until": cooldown_until},
                call=lambda: MapInteractiveFailureSqlRepository(self.player_database).finish_failure(operation_id, user_id, action_id, outcome, cooldown_until),
                retryable_rejections=(
                    "map_interactive_terminal_action_write_rejected",
                    "map_interactive_terminal_cooldown_write_rejected",
                    "map_interactive_terminal_receipt_write_rejected",
                ),
            )
        return self._action("interactive_failure", operation_id=operation_id, user_id=user_id, action_id=action_id, outcome=outcome, cooldown_until=cooldown_until)

    def interactive_settlement(self, *, operation_id: str, user_id: str, action_id: str, settlement: dict[str, Any]):
        if self._explicit_repository is None:
            return self._execute(
                operation_id=operation_id,
                user_id=user_id,
                action="map.interactive_settlement",
                payload={"user_id": user_id, "action_id": action_id, "settlement": settlement},
                call=lambda: MapInteractiveSettlementSqlRepository(self.player_database).save_settlement(user_id, action_id, settlement),
                retryable_rejections=(
                    "map_interactive_settlement_write_rejected",
                ),
            )
        return self._action("interactive_settlement", operation_id=operation_id, user_id=user_id, action_id=action_id, settlement=settlement)


    def interactive_finish(self, *, operation_id: str, user_id: str, action_id: str, settlement: dict[str, Any]):
        return self.interactive_settlement(
            operation_id=operation_id,
            user_id=user_id,
            action_id=action_id,
            settlement=settlement,
        )
    def combat_pending(self, user_id: str): return MapCombatLifecycleQueryRepository(self.game_database,self.player_database).get_pending(user_id)
    def combat_replay(self, operation_id: str, user_id: str): return MapCombatLifecycleQueryRepository(self.game_database,self.player_database).replay_start(operation_id,user_id)
    def combat_recover_note(self, operation_id: str, user_id: str, snapshot: str) -> bool:
        return MapCombatLifecycleQueryRepository(self.game_database, self.player_database).record_recover(
            operation_id, user_id, snapshot,
        )

    async def combat_battle(
        self,
        *,
        user_id: str,
        enemy: dict[str, Any],
        bot_id: Any,
        return_status: bool = False,
    ) -> tuple[Any, ...]:
        if self._combat_runner is None:
            raise RuntimeError("MapApplication requires a combat runner to execute battles")
        kwargs = {"bot_id": bot_id}
        if return_status:
            signature = inspect.signature(self._combat_runner)
            try:
                signature.bind(user_id, enemy, **kwargs, return_status=True)
            except TypeError:
                signature.bind(user_id, enemy, **kwargs)
            else:
                kwargs["return_status"] = True
        return await self._combat_runner(user_id, enemy, **kwargs)

    def combat_reserve(self, *, operation_id: str, user_id: str, snapshot: str):
        """Reserve once before awaiting the engine. An interrupted run needs review."""
        payload = {"user_id": user_id, "snapshot": snapshot}
        with DatabaseUnitOfWork(self.game_database, immediate=True) as uow:
            prior = self.ledger.begin(uow, operation_id, "map.combat_compute", payload)
            if prior is None:
                reservation = self.ledger.get(uow, operation_id, "map.combat_compute")
                if (not reservation or reservation.status != 'started' or reservation.result_json is not None
                        or reservation.request_hash != request_hash(payload)):
                    raise RuntimeError('map combat reservation was not saved')
                return None
            outcome = prior.outcome()
            if outcome and outcome.status == 'rejected' and outcome.code in _INTERRUPTIONS:
                return outcome
            plan = dict(outcome.data) if outcome and outcome.ok and outcome.data else {}
            # 战报只暂存于计算回执，不进入计划、结算快照及其请求哈希。
            plan.pop('_pending_report', None)
            return plan

    def combat_interrupted(self, *, operation_id: str, user_id: str, snapshot: str,
                           reason: str, message: str = '') -> str:
        """只有明确未提交给计算线程的请求可重新占用原任务。"""
        action = 'map.combat_compute'
        if reason in _QUEUE_REFUSALS:
            finish = OperationOutcome.failed
            message += '本局尚未开战，请稍后发送「节点战斗」继续原任务，不重复扣体力。'
        elif reason in _INTERRUPTIONS:
            finish = OperationOutcome.rejected
            message = _INTERRUPTIONS[reason] + '，本局不会重打。请联系管理员核对。'
        else:
            raise ValueError('unknown battle interruption')
        with DatabaseUnitOfWork(self.game_database, immediate=True) as uow:
            prior = self.ledger.get(uow, operation_id, action)
            if (not prior or prior.status != 'started' or prior.result_json is not None
                    or prior.request_hash != request_hash({'user_id': user_id, 'snapshot': snapshot})):
                return '本局已有其他处理记录，请发送「节点战斗」查看当前结果。'
            self.ledger.finish(uow, finish(
                operation_id, action, message, code=reason, audit_category='map',
                data={'reason': reason, 'subject': 'battle'},
            ))
        return message

    def combat_freeze(self, *, operation_id: str, user_id: str, snapshot: str, plan: dict[str, Any],
                      report_nodes=None, report_policy=None):
        action = "map.combat_compute"
        receipt = dict(plan)
        if report_nodes and report_policy is not None:
            # 临时战报不影响奖励冻结。异常或超大节点仍可在本次结算后直接发送。
            try:
                now, max_nodes, keep_hours = report_policy
                nodes = list(report_nodes[:max_nodes])
                encoded = json.dumps(nodes, ensure_ascii=False, sort_keys=True, allow_nan=False)
                if len(encoded.encode('utf-8')) <= 512 * 1024:
                    receipt['_pending_report'] = {
                        'owner': user_id, 'nodes': nodes, 'created_at': now,
                        'expires_at': now + keep_hours * 3600 if keep_hours > 0 else None,
                    }
                else:
                    logger.warning('节点战斗临时战报过大，跳过暂存')
            except (TypeError, ValueError, RecursionError):
                logger.warning('节点战斗临时战报格式异常，跳过暂存')
        with DatabaseUnitOfWork(self.game_database, immediate=True) as uow:
            prior = self.ledger.get(uow, operation_id, action)
            if not prior or prior.status != "started" or prior.request_hash != request_hash({"user_id": user_id, "snapshot": snapshot}):
                raise ValueError("combat computation is not reserved")
            if '_pending_report' in receipt:
                # 战斗计算期间可能已经确认放弃，迟到的结果不应重新留下临时战报。
                forfeited = self.ledger.get(uow, f"map-combat-forfeit:{plan['task_id']}", 'map.combat_forfeit')
                if forfeited and forfeited.status == 'applied':
                    receipt.pop('_pending_report')
            self.ledger.finish(uow, OperationOutcome.applied(
                operation_id, action, data=receipt, audit_category="map",
            ))

    def take_combat_report(self, *, operation_id: str, user_id: str, task_id: str,
                           report_policy=None, pending=False) -> list[Any]:
        """续结时剔除到期或已禁用的战报，任务结束后无条件移除本人的暂存字段。"""
        if not task_id or operation_id != f'map-combat-compute:{task_id}':
            return []
        with DatabaseUnitOfWork(self.game_database, immediate=True) as uow:
            record = self.ledger.get(uow, operation_id, 'map.combat_compute')
            if not record or record.status != 'applied' or not record.result_json:
                return []
            receipt = json.loads(record.result_json)
            data = receipt.get('data')
            if not isinstance(data, dict) or data.get('task_id') != task_id:
                return []
            report = data.get('_pending_report')
            if not isinstance(report, dict) or report.get('owner') != user_id:
                return []
            nodes = []
            if report_policy is not None and isinstance(report.get('nodes'), list):
                now, max_nodes, keep_hours = report_policy
                created = report.get('created_at')
                expires = report.get('expires_at')
                if (isinstance(created, (int, float)) and 'expires_at' in report
                        and (expires is None or isinstance(expires, (int, float)) and now < expires)
                        and (keep_hours <= 0 or now < created + keep_hours * 3600)):
                    nodes = report['nodes'][:max_nodes]
            if pending and nodes:
                return []
            MapCombatLifecyclePlanSqlRepository.clear_pending_report(uow, record)
            return nodes

    def combat_forfeit(self, *, operation_id: str, user_id: str, snapshot: str, confirmation: str):
        plan = json.loads(snapshot)
        if (not plan.get("task_id") or plan.get("status") not in {"running", "planned"}
                or operation_id != f"map-combat-forfeit:{plan['task_id']}"
                or confirmation != combat_confirmation(user_id, snapshot)):
            return OperationOutcome.rejected(
                operation_id, "map.combat_forfeit", "本局确认码无效，请重新查看待结算战斗。",
                code="operation_conflict", data={"reason": "operation_conflict", "subject": "actor"},
            )
        return self._execute(
            operation_id=operation_id, user_id=user_id, action="map.combat_forfeit",
            payload={"user_id": user_id, "snapshot": snapshot}, call=lambda: None,
            uow_call=lambda uow: MapCombatLifecyclePlanSqlRepository(self.player_database).forfeit_in_uow(
                uow, user_id, snapshot, plan,
            ),
            retryable_rejections=("map_combat_settlement_snapshot_write_rejected",),
        )

    def combat_save_plan(self, *, operation_id: str, user_id: str, task_id: str, plan: dict[str, Any]):
        if self._explicit_repository is None:
            return self._execute(
                operation_id=operation_id,
                user_id=user_id,
                action="map.combat_save_plan",
                payload={"user_id": user_id, "task_id": task_id, "plan": plan},
                call=lambda: MapCombatLifecyclePlanSqlRepository(self.player_database).save_plan(
                    operation_id, user_id, task_id, plan
                ),
                retryable_rejections=(
                    "map_combat_plan_snapshot_write_rejected",
                    "map_combat_plan_receipt_write_rejected",
                ),
            )
        return self._action("combat_save_plan",operation_id=operation_id,user_id=user_id,task_id=task_id,plan=plan)
    def combat_start(self, *, operation_id: str, user_id: str, **kwargs: Any):
        if self._explicit_repository is None:
            request_payload = {"user_id": user_id, **kwargs}
            task_identity = dict(request_payload.get("task") or {})
            for generated in ("started_at", "cooldown_until", "enemy", "decay"):
                task_identity.pop(generated, None)
            request_payload["task"] = task_identity
            return self._execute(
                operation_id=operation_id,
                user_id=user_id,
                action="map.combat_start",
                payload=request_payload,
                call=lambda: MapCombatLifecycleStartSqlRepository(
                    self.game_database, self.player_database
                ).start(operation_id, user_id, **kwargs),
                retryable_rejections=(
                    "map_combat_start_stamina_write_rejected",
                    "map_combat_start_cooldown_write_rejected",
                    "map_combat_start_snapshot_write_rejected",
                    "map_combat_start_receipt_write_rejected",
                ),
            )
        return self._action("combat_start",operation_id=operation_id,user_id=user_id,**kwargs)
    def combat_settle(self, *, operation_id: str, user_id: str, final_vitals: Mapping[str, Any] | None = None, **kwargs: Any):
        if final_vitals is not None:
            kwargs["final_vitals"] = final_vitals
        if self._explicit_repository is None:
            return self._combat_settlement_application.settle(
                operation_id=operation_id,
                user_id=user_id,
                **kwargs,
            )
        return self._action("combat_settle", operation_id=operation_id, user_id=user_id, **kwargs)
    def explore_start(self, *, operation_id: str, user_id: str, **kwargs: Any):
        if self._explicit_repository is None:
            request_payload = {"user_id": user_id, **kwargs}
            request_status = dict(kwargs.get("new_status") or {})
            for generated in ("start_time", "settlement"):
                request_status.pop(generated, None)
            request_payload["new_status"] = request_status
            request_payload.pop("cooldown_until", None)
            request_payload.pop("expected_cooldown", None)
            request_payload.pop("expected_stamina", None)
            return self._execute(
                operation_id=operation_id,
                user_id=user_id,
                action="map.explore_start",
                payload=request_payload,
                call=lambda: MapExploreStartSqlRepository(self.game_database, self.player_database).start(operation_id, user_id, **kwargs),
                retryable_rejections=(
                    "map_explore_start_stamina_write_rejected",
                    "map_explore_start_status_write_rejected",
                    "map_explore_start_cooldown_write_rejected",
                    "map_explore_start_receipt_write_rejected",
                    "map_explore_start_receipt_invalid",
                ),
            )
        return self._action("explore_start", operation_id=operation_id, user_id=user_id, **kwargs)
    def explore_settle(self, *, operation_id: str, user_id: str, clock: Any, **kwargs: Any):
        if self._explicit_repository is None:
            return self._execute(
                operation_id=operation_id,
                user_id=user_id,
                action="map.explore_settle",
                payload={"user_id": user_id, **kwargs},
                call=lambda: MapExploreSettlementSqlRepository(
                    self.game_database, self.player_database, clock=clock
                ).settle(operation_id, user_id, **kwargs),
                retryable_rejections=(
                    "map_explore_settlement_daily_write_rejected",
                    "map_explore_settlement_status_write_rejected",
                    "map_explore_settlement_stone_write_rejected",
                    "map_explore_settlement_inventory_write_rejected",
                    "map_explore_settlement_receipt_write_rejected",
                    "map_explore_settlement_receipt_invalid",
                    "map_explore_settlement_daily_invalid",
                    "map_explore_settlement_inventory_invalid",
                    "map_explore_settlement_stone_invalid",
                    "explore_changed",
                    "daily_changed",
                    "limit_reached",
                    "inventory_full",
                    "user_missing",
                ),
            )
        return self._action("explore_settle", operation_id=operation_id, user_id=user_id, **kwargs)

    def prepare_explore_settlement_snapshot(
        self, *, operation_id: str, user_id: str,
        expected_state: dict[str, Any], settlement: str
    ):
        return self._execute(
            operation_id=operation_id,
            user_id=user_id,
            action="map.explore_settlement_snapshot",
            payload={
                "user_id": user_id,
                "expected_state": expected_state,
                "settlement": settlement,
            },
            call=lambda: MapExploreSettlementSqlRepository(
                self.game_database, self.player_database, clock=None
            ).prepare_snapshot(user_id, expected_state, settlement),
            retryable_rejections=(
                "map_explore_settlement_snapshot_write_rejected",
                "explore_changed",
            ),
        )

    def resource_reward(self, *, operation_id: str, user_id: str, clock: Any = None, **kwargs: Any):
        if self._explicit_repository is None:
            return self._execute(
                operation_id=operation_id,
                user_id=user_id,
                action="map.resource_reward",
                payload={"user_id": user_id, **kwargs},
                call=lambda: MapResourceRewardSqlRepository(self.game_database, self.player_database, clock=clock).settle(operation_id, user_id, **kwargs),
                retryable_rejections=(
                    "map_resource_reward_daily_write_rejected",
                    "map_resource_reward_stone_write_rejected",
                    "map_resource_reward_inventory_write_rejected",
                    "map_resource_reward_action_write_rejected",
                    "map_resource_reward_cooldown_write_rejected",
                    "map_resource_reward_receipt_write_rejected",
                ),
            )
        return self._action("resource_reward", operation_id=operation_id, user_id=user_id, **kwargs)
    def mission_claim(self, *, operation_id: str, user_id: str, clock: Any, **kwargs: Any):
        if self._explicit_repository is None:
            request_payload = {
                "user_id": user_id,
                **{
                    key: value
                    for key, value in kwargs.items()
                    if key not in {"clock", "event_meta"}
                },
            }
            outcome = self._execute(
                operation_id=operation_id,
                user_id=user_id,
                action="map.mission_claim",
                payload=request_payload,
                call=lambda: MapMissionClaimSqlRepository(
                    self.game_database, self.player_database, clock=clock, history_capture=self.history_capture,
                ).claim(operation_id, user_id, **kwargs),
                retryable_rejections=(
                    "map_mission_claim_mission_write_rejected",
                    "map_mission_claim_stone_write_rejected",
                    "map_mission_claim_inventory_write_rejected",
                    "map_mission_claim_receipt_write_rejected",
                    "map_mission_claim_outbox_write_rejected",
                    "source_outbox_write_rejected",
                    "source_evidence_conflict",
                    "daily_evidence_invalid",
                ),
            )
            if outcome.ok and isinstance(outcome.data, dict) and outcome.data.get("effects_event_id") and self.game_event_effects is not None:
                if not self.game_event_effects.dispatch(str(outcome.data["effects_event_id"])):
                    return replace(outcome, message="委托奖励已发放，统计和进度正在补偿。")
            return outcome
        return self._action("mission_claim",operation_id=operation_id,user_id=user_id,**kwargs)

    def reconcile_mission_claim_operation(self, record: dict[str, Any]) -> OperationOutcome[dict[str, Any]]:
        operation_id = str(record["operation_id"])
        action = str(record.get("action") or "map.mission_claim")
        with DatabaseUnitOfWork(self.game_database, read_only=True) as uow:
            receipt = uow.query_one(
                "SELECT stone,rewards FROM map_mission_claim_operations WHERE operation_id=?",
                (operation_id,),
            )
            event = uow.query_one(
                "SELECT payload_json FROM domain_outbox WHERE event_id=?",
                (f"map.mission.effects:{operation_id}",),
            )
        if receipt is None:
            return OperationOutcome.failed(
                operation_id,
                action,
                "map mission claim receipt is missing; request may be retried",
                code="reconcile_receipt_missing",
                audit_category="map",
            )
        data = {
            "status": "applied",
            "stone": as_int_like(receipt["stone"]),
            "rewards": tuple(
                tuple(int(value) for value in row)
                for row in json.loads(str(receipt["rewards"]))
            ),
        }
        if event is not None:
            payload = json.loads(str(event["payload_json"]))
            data["effects_event_id"] = f"map.mission.effects:{operation_id}"
            data["occurred_at"] = str(payload["occurred_at"])
        return OperationOutcome.applied(
            operation_id,
            action,
            data=data,
            audit_category="map",
        )

    def purchase_seed(self, *, operation_id: str, user_id: str, clock: Any, **kwargs: Any):
        if self._explicit_repository is None:
            identity = {key: kwargs[key] for key in ("item_id", "item_name", "quantity", "unit_cost")}
            return self._execute(
                operation_id=operation_id,
                user_id=user_id,
                action="map.purchase_seed",
                payload={"user_id": user_id, **identity},
                call=lambda: MapSeedPurchaseSqlRepository(self.game_database, clock=clock).purchase(
                    operation_id, user_id, **kwargs
                ),
                retryable_rejections=(
                    "map_seed_purchase_stone_invalid",
                    "map_seed_purchase_stone_write_rejected",
                    "map_seed_purchase_inventory_invalid",
                    "map_seed_purchase_inventory_write_rejected",
                    "map_seed_purchase_receipt_write_rejected",
                    "map_seed_purchase_receipt_invalid",
                ),
            )
        return self._action("purchase_seed",operation_id=operation_id,user_id=user_id,**kwargs)
    def build_dongfu(self, *, operation_id: str, user_id: str, **kwargs: Any):
        if self._explicit_repository is None:
            return self._execute(
                operation_id=operation_id,
                user_id=user_id,
                action="map.build_dongfu",
                payload={"user_id": user_id, **kwargs},
                call=lambda: MapDongfuBuildSqlRepository(
                    self.game_database, self.player_database
                ).build(operation_id, user_id, **kwargs),
                retryable_rejections=(
                    "map_dongfu_build_position_changed",
                    "map_dongfu_build_stone_write_rejected",
                    "map_dongfu_build_state_write_rejected",
                    "map_dongfu_build_receipt_write_rejected",
                    "map_dongfu_build_receipt_invalid",
                ),
            )
        return self._action("build_dongfu",operation_id=operation_id,user_id=user_id,**kwargs)


__all__ = ["MapApplication"]
