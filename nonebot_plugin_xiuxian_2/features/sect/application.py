from __future__ import annotations

import logging
from dataclasses import asdict, is_dataclass, replace
from pathlib import Path
from typing import Any, Iterable, Mapping
from zoneinfo import ZoneInfo

from ...core.errors import ConflictError, DomainError, OperationConflictError, ValidationError
from ...core.player_reasons import reason_text
from ...core.result import OperationOutcome, ReplyPlan
from ...infrastructure.database import DatabaseUnitOfWork, OperationLedger
from ...infrastructure.clock import SystemClock
from ...infrastructure.random_source import SystemRandom
from ...infrastructure.observability import trace_context
from .repository import SectRenameSqlRepository, SectRepository
from .daily_maintenance_repository import SectDailyMaintenanceSqlRepository
from .close_mountain_repository import SectCloseMountainSqlRepository
from .owner_inherit_repository import SectOwnerInheritSqlRepository
from .join_state_repository import SectJoinStateSqlRepository
from .disband_repository import SectDisbandSqlRepository
from .owner_transfer_repository import SectOwnerTransferSqlRepository
from .scheduled_material_repository import SectScheduledMaterialSqlRepository
from .fairyland_repository import SectFairylandSqlRepository
from .elixir_room_repository import SectElixirRoomSqlRepository
from .buff_search_repository import SectBuffSearchSqlRepository
from .practice_repository import SectPracticeSqlRepository
from .task_settlement_repository import SectTaskSettlementSqlRepository
from .creation_repository import SectCreationSqlRepository
from .name_refresh_repository import SectNameRefreshSqlRepository
from .weekly_reward_repository import SectWeeklyRewardRepository, SectWeeklyRewardSqlRepository
from .weekly_progress_repository import SectWeeklyProgressSqlRepository
from .manual_disband_repository import SectManualDisbandSqlRepository
from .activity_repository import SectActivitySqlRepository
from .directory_repository import SectDirectorySqlRepository
from .inactive_owner_repository import SectInactiveOwnerSqlRepository
from .sect_info_repository import SectInfoSqlRepository
from .member_repository import SectMemberSqlRepository
from .task_state_repository import SectTaskStateSqlRepository
from .schema import table_ready


def _data(raw: Any) -> dict[str, Any]:
    if is_dataclass(raw):
        return dict(asdict(raw))
    if isinstance(raw, Mapping):
        return dict(raw)
    return dict(vars(raw))


class SectMutationResult(dict):
    @property
    def status(self) -> str:
        return str(self.get("status", ""))

    @property
    def applied(self) -> bool:
        # 真实成功状态由各 feature 仓储产出；`applied` 必须覆盖全部成功词表，
        # 否则玩家在成功后会被渲染成失败并被要求重试。
        return self.status in {
            "claimed", "closed", "disbanded", "duplicate", "granted", "inherited", "upgraded",
            "applied", "charged", "created", "opened", "transferred", "settled",
        }

    def __getattr__(self, name: str) -> Any:
        try:
            return self[name]
        except KeyError as exc:
            raise AttributeError(name) from exc


class SectApplication:
    def __init__(
        self,
        database: str | Path,
        *,
        repository: SectRepository | None = None,
        weekly_repository: SectWeeklyRewardRepository | None = None,
        weekly_progress_repository: SectWeeklyProgressSqlRepository | None = None,
        task_state_repository: SectTaskStateSqlRepository | None = None,
        player_database: str | Path | None = None,
        ledger: OperationLedger | None = None,
        clock=None,
        random_source=None,
        task_timezone=None,
        history_capture=None,
        game_event_effects=None,
    ) -> None:
        self.database = str(database)
        self.player_database = str(player_database) if player_database is not None else None
        self.repository = repository
        self.weekly_repository = weekly_repository
        self.weekly_progress_repository = weekly_progress_repository
        self.ledger = ledger or OperationLedger()
        self.clock = clock or SystemClock()
        self.random = random_source or SystemRandom()
        self.task_timezone = task_timezone or ZoneInfo('Asia/Shanghai')
        self.history_capture = history_capture
        self.game_event_effects = game_event_effects
        self.activity_repository = SectActivitySqlRepository(self.database)
        self.directory_repository = SectDirectorySqlRepository(self.database)
        self.inactive_owner_repository = SectInactiveOwnerSqlRepository(self.database)
        self.sect_info_repository = SectInfoSqlRepository(self.database)
        self.member_repository = SectMemberSqlRepository(self.database)
        self.scheduled_material_repository = SectScheduledMaterialSqlRepository(self.database)
        self.task_state_repository = task_state_repository or SectTaskStateSqlRepository(
            self.database
        )

    def list_sects_with_member_count(self) -> list[tuple[Any, ...]]:
        return self.directory_repository.list_with_member_count()

    def list_maintenance_sects(self) -> list[tuple[Any, ...]]:
        return self.directory_repository.list_maintenance_sects()

    def list_sect_join_display(self) -> list[dict[str, Any]]:
        return self.directory_repository.list_join_display()

    def list_active_sect_names(self) -> list[str | None]:
        return self.directory_repository.list_active_sect_names()

    def sect_scale_position(self, sect_id: int | str) -> int | None:
        return self.directory_repository.scale_position(sect_id)

    def list_sect_combat_power_rank(self) -> list[tuple[Any, ...]]:
        return self.directory_repository.list_combat_power_rank()

    def get_sect_info(self, sect_id: int | str) -> dict[str, Any] | None:
        return self.sect_info_repository.get_by_id(sect_id)

    def get_sect_id_by_name(self, sect_name: str) -> int | str | None:
        return self.sect_info_repository.get_id_by_name(sect_name)

    def get_inactive_owner_sect_state(self, sect_id: int) -> dict[str, Any] | None:
        return self.inactive_owner_repository.get_sect_state(sect_id)

    def list_sect_members(self, sect_id: int | str) -> list[dict[str, Any]]:
        return self.member_repository.list_by_sect_id(sect_id)

    def count_sect_members(self, sect_id: int | str) -> int:
        return self.member_repository.count_by_sect_id(sect_id)

    def get_user_profile(self, user_id: int | str) -> dict[str, Any] | None:
        return self.member_repository.get_user_profile(user_id)

    def get_user_profile_by_name(self, user_name: str) -> dict[str, Any] | None:
        return self.member_repository.get_user_profile_by_name(user_name)

    def _task_now(self):
        value = self.clock.now()
        return value.astimezone(self.task_timezone) if value.tzinfo is not None else value

    def task_claim_receipt(self, operation_id, user_id):
        return self.task_state_repository.claim_receipt(operation_id, user_id)

    def task_settlement_receipt(self, operation_id, user_id):
        return self._task_settlement_repository().settlement_receipt(operation_id, user_id)

    def _task_settlement_repository(self):
        return SectTaskSettlementSqlRepository(self.database, clock=self.clock, task_timezone=self.task_timezone,
                                                history_capture=self.history_capture)

    def dispatch_task_effects(self, result):
        event_id = result.get("effects_event_id")
        if event_id:
            try:
                return self.game_event_effects is not None and self.game_event_effects.dispatch(event_id)
            except Exception:
                return False
        return True

    def current_task_period(self) -> str:
        return self._task_now().strftime("%Y-%m-%d")

    def get_active_task(self, user_id: str | int) -> dict[str, Any] | None:
        return self.task_state_repository.get_active_task(
            user_id, self.current_task_period()
        )

    def accept_task(
        self,
        user_id: str | int,
        sect_id: str | int,
        task_config: Mapping[str, Mapping[str, Any]],
    ) -> dict[str, Any]:
        task_key = self.random.choice(list(task_config))
        task_data = dict(task_config[task_key])
        now = self._task_now()
        return self.task_state_repository.accept_task(
            user_id,
            sect_id,
            task_key,
            task_data,
            now.strftime("%Y-%m-%d"),
            now.strftime("%Y-%m-%d %H:%M:%S"),
        )

    def claim_task(
        self,
        operation_id: str,
        user_id: str | int,
        sect_id: str | int,
        task_config: Mapping[str, Mapping[str, Any]],
        daily_limit: int,
        *,
        replace_existing: bool = False,
    ) -> SectMutationResult:
        operation_id, user_id = str(operation_id).strip(), str(user_id).strip()
        try:
            sect_id, daily_limit = int(sect_id), int(daily_limit)
        except (TypeError, ValueError) as exc:
            raise ValidationError("sect_id and daily_limit must be integers") from exc
        if not operation_id or not user_id or sect_id <= 0 or not task_config:
            raise ValidationError("operation_id, user_id, sect_id and task_config are required")
        task_key = self.random.choice(list(task_config))
        task_data = dict(task_config[task_key])
        now = self._task_now()
        return SectMutationResult(
            self.task_state_repository.claim_task(
                operation_id,
                user_id,
                sect_id,
                task_key,
                task_data,
                now.strftime("%Y-%m-%d"),
                daily_limit,
                now.strftime("%Y-%m-%d %H:%M:%S"),
                replace_existing=replace_existing,
            )
        )

    def refresh_task(
        self,
        operation_id: str,
        user_id: str | int,
        sect_id: str | int,
        current_task: Mapping[str, Any],
        task_config: Mapping[str, Mapping[str, Any]],
        daily_limit: int,
    ) -> SectMutationResult:
        operation_id, user_id = str(operation_id).strip(), str(user_id).strip()
        try:
            sect_id, daily_limit = int(sect_id), int(daily_limit)
        except (TypeError, ValueError) as exc:
            raise ValidationError("sect_id and daily_limit must be integers") from exc
        task_key = self.random.choice(list(task_config))
        task_data = dict(task_config[task_key])
        now = self._task_now()
        if str(current_task.get('period') or now.strftime('%Y-%m-%d')) != now.strftime('%Y-%m-%d'):
            return SectMutationResult(status='state_changed', reason='sect_task_period_changed', subject=user_id)
        return SectMutationResult(
            self.task_state_repository.refresh_task(
                operation_id,
                user_id,
                sect_id,
                str(current_task.get("period") or now.strftime("%Y-%m-%d")),
                str(current_task.get("任务名称") or ""),
                dict(current_task.get("任务内容") or {}),
                task_key,
                task_data,
                daily_limit,
                now.strftime("%Y-%m-%d %H:%M:%S"),
            )
        )

    def complete_task(self, user_id: str | int) -> None:
        now = self._task_now()
        self.task_state_repository.complete_task(
            user_id,
            now.strftime("%Y-%m-%d"),
            now.strftime("%Y-%m-%d %H:%M:%S"),
        )

    def clear_task(self, user_id: str | int) -> None:
        self.task_state_repository.clear_task(user_id, self.current_task_period())

    def _weekly_progress_repository(self) -> SectWeeklyProgressSqlRepository:
        if self.weekly_progress_repository is None:
            self.weekly_progress_repository = SectWeeklyProgressSqlRepository(self.database)
        return self.weekly_progress_repository

    def assert_weekly_progress_schema(self) -> None:
        self._weekly_progress_repository().assert_schema_ready()

    def ensure_weekly_goals(
        self,
        sect_id: int | str,
        week_key: str,
        goals: Iterable[Mapping[str, Any]],
        updated_at: str,
    ) -> None:
        self._weekly_progress_repository().ensure_goals(sect_id, week_key, goals, updated_at)

    def list_weekly_goal_rows(
        self,
        sect_id: int | str,
        week_key: str,
        goals: Iterable[Mapping[str, Any]],
        updated_at: str,
    ) -> list[dict[str, Any]]:
        return self._weekly_progress_repository().list_goals(sect_id, week_key, goals, updated_at)

    def read_weekly_goal_rows(self, sect_id: int | str, week_key: str) -> list[dict[str, Any]]:
        return self._weekly_progress_repository().read_goals(sect_id, week_key)

    def record_weekly_progress(
        self,
        sect_id: int | str,
        week_key: str,
        user_id: int | str,
        amount: int,
        goals: Iterable[Mapping[str, Any]],
        updated_at: str,
        *,
        settlement_operation_id: str | None = None,
    ) -> list[dict[str, Any]]:
        return self._weekly_progress_repository().record_progress(
            sect_id,
            week_key,
            user_id,
            amount,
            goals,
            updated_at,
            settlement_operation_id=settlement_operation_id,
        )

    def weekly_rank(self, limit: int, week_key: str) -> list[dict[str, Any]]:
        return self._weekly_progress_repository().weekly_rank(limit, week_key)

    def get_inactive_owner_user_profile(self, owner_id: str) -> dict[str, Any] | None:
        return self.inactive_owner_repository.get_owner_profile(owner_id)

    def update_last_check_info_time(self, user_id: str) -> int:
        occurred_at = self.clock.now()
        if occurred_at.tzinfo is not None:
            # Legacy activity readers only accept local, timezone-naive timestamps.
            occurred_at = occurred_at.astimezone().replace(tzinfo=None)
        return self.activity_repository.update_last_check_info_time(
            str(user_id), occurred_at.isoformat(sep=" ")
        )

    def get_last_check_info_time(self, user_id: str):
        return self.activity_repository.get_last_check_info_time(str(user_id))

    def get_last_check_info_times(self, user_ids):
        return self.activity_repository.get_last_check_info_times(user_ids)

    def _repository(self) -> SectRepository:
        return self.repository or SectRenameSqlRepository(self.database, clock=self.clock)

    def rename(self, *, operation_id: str, user_id: str, sect_id: int, new_name: str, cost: int, card_id: int) -> OperationOutcome[dict[str, Any]]:
        payload = {"user_id": str(user_id), "sect_id": int(sect_id), "new_name": str(new_name), "cost": int(cost), "card_id": int(card_id)}
        return self._execute(operation_id=str(operation_id), user_id=str(user_id), action="sect.rename", payload=payload, call=lambda: self._repository().rename(operation_id, user_id, sect_id, new_name, cost, card_id))

    def leave(self, *, operation_id: str, user_id: str, owner_position: int = 0) -> OperationOutcome[dict[str, Any]]:
        payload = {"user_id": str(user_id), "owner_position": int(owner_position)}
        return self._execute(operation_id=str(operation_id), user_id=str(user_id), action="sect.leave", payload=payload, call=lambda: self._repository().leave(operation_id, user_id, owner_position=owner_position), retry_started=True)

    def kick(self, *, operation_id: str, user_id: str, target_id: str, manager_max_position: int) -> OperationOutcome[dict[str, Any]]:
        payload = {"user_id": str(user_id), "target_id": str(target_id), "manager_max_position": int(manager_max_position)}
        return self._execute(operation_id=str(operation_id), user_id=str(user_id), action="sect.kick", payload=payload, call=lambda: self._repository().kick(operation_id, user_id, target_id, manager_max_position=manager_max_position), retry_started=True)

    def change_position(self, *, operation_id: str, user_id: str, target_id: str, requested_position: int, position_limits: Mapping[str, Any], manager_max_position: int) -> OperationOutcome[dict[str, Any]]:
        payload = {"user_id": str(user_id), "target_id": str(target_id), "requested_position": int(requested_position), "position_limits": dict(position_limits), "manager_max_position": int(manager_max_position)}
        return self._execute(operation_id=str(operation_id), user_id=str(user_id), action="sect.position_change", payload=payload, call=lambda: self._repository().change_position(operation_id, user_id, target_id, requested_position, position_limits, manager_max_position=manager_max_position), retry_started=True)

    def donate(self, *, operation_id: str, user_id: str, sect_id: int, stone: int, materials: int, durable_effects: bool = False) -> OperationOutcome[dict[str, Any]]:
        """Opt in to atomic ledger/outbox writes when the host has no legacy post-writes."""
        payload = {"user_id": str(user_id), "sect_id": int(sect_id), "stone": int(stone), "materials": int(materials)}
        options = {"durable_effects": True} if durable_effects else {}
        outcome = self._execute(operation_id=str(operation_id), user_id=str(user_id), action="sect.donate", payload=payload, call=lambda: self._repository().donate(operation_id, user_id, sect_id, stone, materials, **options), retry_started=True)
        event_id = (outcome.data or {}).get("effects_event_id")
        if durable_effects and outcome.ok and event_id:
            try:
                completed = self.game_event_effects is not None and self.game_event_effects.dispatch(event_id)
            except Exception:
                logging.getLogger(__name__).exception("sect donation effects failed; event_id=%s", event_id)
                completed = False
            if not completed:
                outcome = replace(outcome, data={**outcome.data, "effects_pending": True})
        return outcome

    def reset_daily_maintenance(self, business_date: str, maintenance_costs: Mapping[int, int]):
        return SectDailyMaintenanceSqlRepository(self.database).settle(business_date, dict(maintenance_costs))

    def close_mountain(self, operation_id: str, actor_id: str, *, owner_position: int = 0, former_owner_position: int = 2, expected_sect_id: int | None = None):
        return SectMutationResult(SectCloseMountainSqlRepository(self.database).close(operation_id, actor_id, owner_position=owner_position, former_owner_position=former_owner_position, expected_sect_id=expected_sect_id))

    def inherit_owner(self, operation_id: str, actor_id: str, *, expected_sect_id: int | None = None, eligible_positions=(1, 2, 6, 7), eligible_user_ids=None, owner_position: int = 0):
        return SectMutationResult(SectOwnerInheritSqlRepository(self.database).inherit(operation_id, actor_id, expected_sect_id=expected_sect_id, eligible_positions=eligible_positions, eligible_user_ids=eligible_user_ids, owner_position=owner_position))

    def open_join(self, operation_id: str, actor_id: str, *, owner_position: int = 0, expected_sect_id: int | None = None):
        return SectMutationResult(SectJoinStateSqlRepository(self.database).open(operation_id, actor_id, owner_position=owner_position, expected_sect_id=expected_sect_id))

    def close_join(self, operation_id: str, actor_id: str, *, owner_position: int = 0, expected_sect_id: int | None = None):
        return SectMutationResult(SectJoinStateSqlRepository(self.database).close(operation_id, actor_id, owner_position=owner_position, expected_sect_id=expected_sect_id))

    def disband_inactive(self, operation_id: str, sect_id: int, reason: str, *, expected_sect_name: str, expected_owner_id: str | None, expected_closed: bool, expected_member_ids, expected_active_candidate_ids, checked_at, inactivity_days: int):
        return SectMutationResult(SectDisbandSqlRepository(self.database).disband_inactive(operation_id, sect_id, reason, expected_sect_name=expected_sect_name, expected_owner_id=expected_owner_id, expected_closed=expected_closed, expected_member_ids=expected_member_ids, expected_active_candidate_ids=expected_active_candidate_ids, checked_at=checked_at, inactivity_days=inactivity_days))

    def disband(self, operation_id: str, actor_id: str, *, expected_sect_id: int | None = None, owner_position: int = 0):
        return SectMutationResult(SectManualDisbandSqlRepository(self.database).disband(operation_id, actor_id, expected_sect_id=expected_sect_id, owner_position=owner_position))

    def transfer_owner(self, operation_id: str, actor_id: str, target_id: str, *, owner_position: int = 0, former_owner_position: int | None = None):
        return SectMutationResult(SectOwnerTransferSqlRepository(self.database).transfer(operation_id, actor_id, target_id, owner_position=owner_position, former_owner_position=former_owner_position))

    def grant_scheduled_materials(self, operation_id: str, sect_id: int, multiplier: int):
        return SectMutationResult(self.scheduled_material_repository.grant(operation_id, sect_id, multiplier))

    def list_scheduled_material_targets(self) -> list[tuple[Any, ...]]:
        return self.scheduled_material_repository.list_targets()

    def upgrade_fairyland(self, operation_id: str, actor_id: str, sect_id: int, expected_level: int, next_level: int, stone_cost: int, materials_cost: int, *, owner_position: int = 0):
        return SectMutationResult(SectFairylandSqlRepository(self.database).upgrade(operation_id, actor_id, sect_id, expected_level, next_level, stone_cost, materials_cost, owner_position=owner_position))

    def upgrade_elixir_room(self, operation_id: str, actor_id: str, sect_id: int, expected_level: int, next_level: int, stone_cost: int, scale_cost: int, *, owner_position: int = 0):
        return SectMutationResult(SectElixirRoomSqlRepository(self.database).upgrade(operation_id, actor_id, sect_id, expected_level, next_level, stone_cost, scale_cost, owner_position=owner_position))

    def apply_buff_search(self, operation_id: str, actor_id: str, sect_id: int, buff_type: str, previous_value: str, new_value: str, stone_cost: int, materials_cost: int, *, owner_position: int = 0):
        return SectMutationResult(SectBuffSearchSqlRepository(self.database).apply(operation_id, actor_id, sect_id, buff_type, previous_value, new_value, stone_cost, materials_cost, owner_position=owner_position))

    def upgrade_practice(self, operation_id: str, user_id: str, sect_id: int, practice_type: str, expected_level: int, next_level: int, stone_cost: int, materials_cost: int):
        return SectMutationResult(SectPracticeSqlRepository(self.database).upgrade(operation_id, user_id, sect_id, practice_type, expected_level, next_level, stone_cost, materials_cost))

    def settle_task(self, operation_id: str, user_id: str, sect_id: int, period: str, cost_type: str, cost: int, exp_reward: int, sect_reward: int, expected_task_key=None, expected_task_data=None, *, enforce_current_period: bool = False):
        repository = self._task_settlement_repository()
        result = SectMutationResult(
            repository.settle(
                operation_id,
                user_id,
                sect_id,
                period,
                cost_type,
                cost,
                exp_reward,
                sect_reward,
                expected_task_key,
                expected_task_data,
                current_period=self.current_task_period() if enforce_current_period else None,
            )
        )
        if not self.dispatch_task_effects(result):
            result["effects_pending"] = True
        return result

    def create_sect(self, operation_id: str, user_id: str, sect_name: str, stone_cost: int, owner_position: int):
        return SectMutationResult(SectCreationSqlRepository(self.database).create(operation_id, user_id, sect_name, stone_cost, owner_position))

    def charge_name_refresh(self, operation_id: str, user_id: str, stone_cost: int):
        return SectMutationResult(SectNameRefreshSqlRepository(self.database).charge(operation_id, user_id, stone_cost))

    def _execute(self, *, operation_id: str, user_id: str, action: str, payload: Mapping[str, Any], call, retry_started: bool = False) -> OperationOutcome[dict[str, Any]]:
        with trace_context(operation_id=operation_id, user_scope=user_id):
            try:
                with DatabaseUnitOfWork(self.database, immediate=True) as uow:
                    existing = self.ledger.begin(uow, operation_id, action, payload)
                    if existing is not None:
                        previous = existing.outcome()
                        if previous is not None:
                            return previous.replay()
                        if not retry_started:
                            raise ConflictError("操作正在处理中", reason="operation_pending")
                raw = _data(call())
                status = str(raw.get("status", "failed"))
                data = {"status": status, **raw}
                success_status = {
                    "sect.donate": "donated", "sect.rename": "renamed",
                    "sect.position_change": "changed", "sect.kick": "kicked",
                    "sect.leave": "left",
                }.get(action)
                if status in {"applied", "joined", "learned", "duplicate", success_status}:
                    outcome = OperationOutcome.applied(operation_id, action, data=data, audit_category="sect")
                elif action in {"sect.join", "sect.donate", "sect.rename", "sect.purchase", "sect.claim_elixir", "sect.learn_main", "sect.learn_secondary", "sect.position_change", "sect.kick", "sect.leave"} and str(data.get("reason", "")).endswith("_write_rejected"):
                    message = ("宗门捐献写入未完成，请稍后重试。" if action == "sect.donate"
                               else "宗门改名写入未完成，请稍后重试。" if action == "sect.rename"
                               else "加入宗门写入未完成，请稍后重试。" if action == "sect.join"
                               else "宗门兑换写入未完成，请稍后重试。" if action == "sect.purchase"
                               else "宗门丹药领取写入失败。" if action == "sect.claim_elixir"
                               else "宗门功法学习写入未完成，请稍后重试。" if action == "sect.learn_main"
                               else "宗门神通学习写入未完成，请稍后重试。" if action == "sect.learn_secondary"
                               else "宗门职位变更写入未完成，请稍后重试。" if action == "sect.position_change"
                               else "宗门踢出成员写入未完成，请稍后重试。" if action == "sect.kick"
                               else "退出宗门写入未完成，请稍后重试。")
                    outcome = OperationOutcome.failed(operation_id, action, message,
                                                       code=data["reason"], data=data, audit_category="sect")
                else:
                    message = None
                    if action == "sect.rename" and status == "name_exists" and data.get("reason"):
                        message = reason_text(str(data["reason"]))
                    message = message or (
                        "宗主无法直接退出宗门，如确有需要，请完成宗主传位后另行尝试。"
                        if action == "sect.leave" and data.get("reason") == "owner_cannot_leave"
                        else "宗门操作未完成。"
                    )
                    outcome = OperationOutcome.rejected(operation_id, action, message, code=status, data=data, audit_category="sect")
                try:
                    with DatabaseUnitOfWork(self.database, immediate=True) as uow:
                        self.ledger.finish(uow, outcome)
                except Exception as exc:
                    if action in {"sect.join", "sect.donate", "sect.rename", "sect.purchase", "sect.claim_elixir", "sect.learn_main", "sect.learn_secondary", "sect.position_change", "sect.kick", "sect.leave"} and not outcome.ok and data.get("reason"):
                        raise DomainError(data["reason"], outcome.message, data) from exc
                    raise
                return outcome
            except OperationConflictError:
                # Keep the first receipt immutable while exposing the concrete
                # idempotency conflict to the command reply.
                return OperationOutcome.rejected(
                    operation_id,
                    action,
                    "该操作号已用于不同内容的请求，请发送一条新命令。",
                    code="operation_conflict",
                    data={"status": "operation_conflict", "reason": "operation_conflict", "subject": "actor"},
                    audit_category="sect",
                )
            except DomainError:
                raise
            except Exception as exc:
                try:
                    self.ledger.record_failure(self.database, operation_id, action, payload, str(exc))
                except Exception as diagnostic_error:
                    if action == "sect.claim_elixir":
                        raise exc from diagnostic_error
                    raise
                raise

    def join(self, *, operation_id: str, user_id: str, sect_id: int, member_position: int = 12) -> OperationOutcome[dict[str, Any]]:
        if not str(operation_id).strip() or not str(user_id).strip() or int(sect_id) <= 0:
            raise ValidationError("operation_id, user_id and sect_id are required")
        payload = {"user_id": str(user_id), "sect_id": int(sect_id), "member_position": int(member_position)}
        return self._execute(operation_id=str(operation_id), user_id=str(user_id), action="sect.join", payload=payload, call=lambda: self._repository().join(operation_id, user_id, sect_id, member_position=member_position), retry_started=True)

    def purchase(self, *, operation_id: str, user_id: str, **kwargs: Any) -> OperationOutcome[dict[str, Any]]:
        if not str(operation_id).strip() or not str(user_id).strip():
            raise ValidationError("operation_id and user_id are required")
        payload = {"user_id": str(user_id), **kwargs}
        return self._execute(operation_id=str(operation_id), user_id=str(user_id), action="sect.purchase", payload=payload, call=lambda: self._repository().purchase(operation_id, user_id, **kwargs), retry_started=True)

    def weekly_shop_progress(self, user_id: str, *, item_ids=None, fallback=None) -> dict[str, int]:
        """本人本周宗门商店已购数量（只读；与限购判定同源，缺表返回空）。"""
        return self._repository().weekly_shop_progress(user_id, item_ids=item_ids, fallback=fallback)

    def learn_main(self, *, operation_id: str, user_id: str, **kwargs: Any) -> OperationOutcome[dict[str, Any]]:
        return self._learn(operation_id=operation_id, user_id=user_id, action="sect.learn_main", method="learn_main", kwargs=kwargs)

    def learn_secondary(self, *, operation_id: str, user_id: str, **kwargs: Any) -> OperationOutcome[dict[str, Any]]:
        return self._learn(operation_id=operation_id, user_id=user_id, action="sect.learn_secondary", method="learn_secondary", kwargs=kwargs)

    def _learn(self, *, operation_id: str, user_id: str, action: str, method: str, kwargs: Mapping[str, Any]) -> OperationOutcome[dict[str, Any]]:
        if not str(operation_id).strip() or not str(user_id).strip():
            raise ValidationError("operation_id and user_id are required")
        payload = {"user_id": str(user_id), **dict(kwargs)}
        return self._execute(operation_id=str(operation_id), user_id=str(user_id), action=action, payload=payload, call=lambda: getattr(self._repository(), method)(operation_id, user_id, **dict(kwargs)), retry_started=action == "sect.learn_main")

    def claim_elixir(self, *, operation_id: str, user_id: str, generated_rewards: bool = False, **kwargs: Any) -> OperationOutcome[dict[str, Any]]:
        if not str(operation_id).strip() or not str(user_id).strip():
            raise ValidationError("operation_id and user_id are required")
        payload = {"user_id": str(user_id), **kwargs}
        if generated_rewards:
            # Chat rewards are generated by the server, not part of the player's request.
            payload = {key: value for key, value in payload.items() if key != "rewards"}
        return self._execute(operation_id=str(operation_id), user_id=str(user_id), action="sect.claim_elixir", payload=payload, call=lambda: self._repository().claim_elixir(operation_id, user_id, **kwargs), retry_started=True)

    def elixir_claim_receipt(self, operation_id: str, user_id: str) -> dict[str, Any] | None:
        """Replay committed rewards and finish an interrupted diagnostic write."""
        receipt = SectRenameSqlRepository(self.database).elixir_claim_receipt(operation_id, user_id)
        if receipt is None:
            return None
        with DatabaseUnitOfWork(self.database, immediate=True) as uow:
            if table_ready(uow, "operation_ledger"):
                existing = self.ledger.get(uow, operation_id, "sect.claim_elixir")
                if existing is not None and existing.status in {"started", "failed", "needs_reconcile"}:
                    self.ledger.finish(uow, OperationOutcome.applied(operation_id, "sect.claim_elixir", data=receipt, audit_category="sect"))
        return receipt

    def claim_weekly(
        self,
        *,
        operation_id: str,
        user_id: str,
        sect_id: int,
        week_key: str,
        goals: Any,
        max_goods_num: int,
    ) -> OperationOutcome[dict[str, Any]]:
        operation_id = str(operation_id).strip()
        user_id = str(user_id).strip()
        try:
            sect_id = int(sect_id)
            week_key = str(week_key).strip()
            max_goods_num = int(max_goods_num)
            goals = [dict(goal) for goal in (goals or ())]
        except (TypeError, ValueError) as exc:
            raise ValidationError("weekly reward claim values are invalid") from exc
        if not operation_id or not user_id or sect_id <= 0 or not week_key or not goals or max_goods_num < 0:
            raise ValidationError("operation_id, user_id, sect_id and week_key are required")
        payload = {
            "user_id": user_id,
            "sect_id": sect_id,
            "week_key": week_key,
            "goals": goals,
            "max_goods_num": max_goods_num,
        }
        repository = self.weekly_repository
        if repository is None:
            if self.player_database is None:
                raise ValidationError("player_database is required for weekly reward claims")
            repository = SectWeeklyRewardSqlRepository(self.database, self.player_database, clock=self.clock)
            self.weekly_repository = repository
        # The repository receipt commits with both databases; an outer ledger could strand "started" after a crash.
        action = "sect.weekly_reward_claim"
        with trace_context(operation_id=operation_id, user_scope=user_id):
            raw = _data(
                repository.claim(
                    operation_id,
                    user_id,
                    sect_id,
                    week_key,
                    payload["goals"],
                    max_goods_num,
                )
            )
            status = str(raw.get("status", "failed"))
            data = {"status": status, **raw}
            if status in {"applied", "duplicate"}:
                return OperationOutcome.applied(
                    operation_id,
                    action,
                    data=data,
                    granted={"rewards": data.get("rewards", ())},
                    audit_category="sect",
                    replayed=status == "duplicate",
                    clock=self.clock,
                )
            if status == "write_rejected" and str(data.get("reason", "")).endswith("_write_rejected"):
                reason = str(data["reason"])
                subject = str(data.get("subject", ""))
                return OperationOutcome.failed(
                    operation_id,
                    action,
                    f"宗门周常奖励写入未完成（{reason}；对象：{subject}），请稍后重试。",
                    code=reason,
                    data=data,
                    audit_category="sect",
                    clock=self.clock,
                )
            return OperationOutcome.rejected(
                operation_id,
                action,
                "宗门周常奖励未完成。",
                code=status,
                data=data,
                audit_category="sect",
                clock=self.clock,
            )

    def reply(self, **kwargs: Any) -> ReplyPlan:
        action = str(kwargs.pop("action", "join"))
        result = getattr(self, action)(**kwargs)
        return ReplyPlan(result.data, reference=True)


__all__ = ["SectApplication"]
