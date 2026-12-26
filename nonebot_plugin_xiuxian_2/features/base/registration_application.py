from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable

from ...core.errors import OperationConflictError
from ...core.result import OperationOutcome
from ...infrastructure.database.ledger import OperationLedger, request_hash
from ...infrastructure.database.uow import DatabaseUnitOfWork


ACTION = "base.register"
ALREADY_REGISTERED = "您已踏入修仙世界，输入【我的修仙信息】查看数据吧！"
NAME_CONFLICT = "当前注册人数较多，道号生成冲突，请稍后重试。"


@dataclass(frozen=True)
class RegistrationProfile:
    root: str
    root_type: str
    power: int
    create_time: str
    user_stamina: int


class RegistrationRepository:
    def get(self, uow: DatabaseUnitOfWork, role_id: str) -> dict[str, Any] | None:
        return uow.query_one(
            "SELECT user_id, user_name FROM user_xiuxian WHERE user_id=? LIMIT 1",
            (role_id,),
        )

    def name_exists(self, uow: DatabaseUnitOfWork, user_name: str) -> bool:
        return uow.query_one(
            "SELECT 1 AS found FROM user_xiuxian WHERE user_name=? LIMIT 1",
            (user_name,),
        ) is not None

    def create(
        self,
        uow: DatabaseUnitOfWork,
        role_id: str,
        profile: RegistrationProfile,
        user_name: str,
    ) -> None:
        changed = uow.execute(
            "INSERT INTO user_xiuxian "
            "(user_id, stone, root, root_type, root_level, level, power, create_time, "
            "user_name, exp, hp, mp, atk, work_num, sect_id, sect_position, user_stamina, is_novice) "
            "VALUES (?, 0, ?, ?, 0, '江湖好手', ?, ?, ?, 100, 50, 100, 10, 5, NULL, NULL, ?, 0)",
            (
                role_id,
                profile.root,
                profile.root_type,
                int(profile.power),
                profile.create_time,
                user_name,
                int(profile.user_stamina),
            ),
        )
        if changed.rowcount != 1:
            raise RuntimeError("registration row was not inserted")
        # Pre-create user_cd row so new players never hit lazy-init gaps ('user_missing' on first 修炼).
        has_cd = uow.query_one(
            "SELECT 1 AS present FROM sqlite_master WHERE type='table' AND name='user_cd'"
        )
        if has_cd is not None:
            uow.execute(
                "INSERT INTO user_cd (user_id) SELECT ? WHERE NOT EXISTS (SELECT 1 FROM user_cd WHERE user_id=?)",
                (role_id, role_id),
            )


class RegistrationApplication:
    """Framework-neutral registration transaction with a replayable receipt."""

    def __init__(
        self,
        database: str | Path,
        *,
        profile_factory: Callable[[str], RegistrationProfile],
        name_factory: Callable[[], str],
        repository: RegistrationRepository | None = None,
        ledger: OperationLedger | None = None,
        max_name_attempts: int = 20,
        clock: Any | None = None,
    ) -> None:
        self.database = Path(database)
        self.profile_factory = profile_factory
        self.name_factory = name_factory
        self.repository = repository or RegistrationRepository()
        self.clock = clock
        self.ledger = ledger or OperationLedger(clock=clock)
        self.max_name_attempts = max(1, int(max_name_attempts))

    @staticmethod
    def _request(actor_id: Any, role_id: Any) -> dict[str, str]:
        actor = str(actor_id or "").strip()
        role = str(role_id or "").strip()
        if not actor or not role:
            raise ValueError("actor_id and role_id are required")
        return {"actor_id": actor, "role_id": role}

    def replay(self, operation_id: Any, *, actor_id: Any, role_id: Any) -> OperationOutcome | None:
        """Read a prior result without creating a receipt for ordinary existing users."""
        operation = str(operation_id or "").strip()
        if not operation:
            return None
        request = self._request(actor_id, role_id)
        with DatabaseUnitOfWork(self.database, read_only=True, require_exists=True) as uow:
            table = uow.query_one(
                "SELECT 1 AS found FROM sqlite_master WHERE type='table' AND name='operation_ledger'"
            )
            if table is None:
                return None
            record = self.ledger.get(uow, operation, ACTION)
            if record is None:
                return None
            if record.request_hash != request_hash(request):
                raise OperationConflictError(operation, ACTION)
            if record.status in {"failed", "needs_reconcile"}:
                return None
            outcome = record.outcome()
            if outcome is None:
                raise RuntimeError("registration operation has no persisted outcome")
            return outcome.replay()

    def register(
        self,
        operation_id: Any,
        *,
        actor_id: Any,
        role_id: Any,
    ) -> OperationOutcome[dict[str, Any]]:
        operation = str(operation_id or "").strip()
        try:
            request = self._request(actor_id, role_id)
        except ValueError:
            return OperationOutcome.rejected(
                operation,
                ACTION,
                "注册需要有效的原始操作者与角色身份。",
                code="registration_identity_required",
                data={"reason": "registration_identity_required", "subject": "role"},
                clock=self.clock,
            )
        if not operation:
            return OperationOutcome.rejected(
                operation,
                ACTION,
                "无法确认本次消息来源，注册未执行。",
                code="source_message_id_required",
                data={"reason": "source_message_id_required", "subject": request["role_id"]},
                clock=self.clock,
            )

        previous = self.replay(operation, actor_id=request["actor_id"], role_id=request["role_id"])
        if previous is not None:
            return previous
        with DatabaseUnitOfWork(self.database, read_only=True, require_exists=True) as uow:
            profile_exists = self.repository.get(uow, request["role_id"]) is not None
        profile = None if profile_exists else self.profile_factory(request["role_id"])

        with DatabaseUnitOfWork(self.database, immediate=True, require_exists=True) as uow:
            self.ledger.ensure_schema(uow)
            old = self.ledger.begin(uow, operation, ACTION, request)
            if old is not None:
                outcome = old.outcome()
                if outcome is None:
                    raise RuntimeError("registration operation has no persisted outcome")
                return outcome.replay()

            existing = self.repository.get(uow, request["role_id"])
            if existing is not None:
                outcome = OperationOutcome.rejected(
                    operation,
                    ACTION,
                    ALREADY_REGISTERED,
                    code="already_registered",
                    data={
                        "reason": "already_registered",
                        "subject": request["role_id"],
                        "role_id": request["role_id"],
                    },
                    clock=self.clock,
                )
                self.ledger.finish(uow, outcome)
                return outcome

            if profile is None:
                reservation = self.ledger.get(uow, operation, ACTION)
                if reservation is None:
                    raise RuntimeError("registration reservation disappeared")
                self.ledger.release_unsettled(uow, reservation)
                return OperationOutcome.failed(
                    operation,
                    ACTION,
                    "注册状态发生变化，请重试。",
                    code="registration_state_changed",
                    data={"reason": "registration_state_changed", "subject": request["role_id"]},
                    clock=self.clock,
                )

            for _ in range(self.max_name_attempts):
                user_name = str(self.name_factory()).strip()
                if not user_name or self.repository.name_exists(uow, user_name):
                    continue
                self.repository.create(uow, request["role_id"], profile, user_name)
                create_message = (
                    f"欢迎进入修仙世界的，你的灵根为：{profile.root},类型是：{profile.root_type},"
                    f"你的战力为：{int(profile.power)},当前境界：江湖好手"
                )
                data = {
                    "role_id": request["role_id"],
                    "root": profile.root,
                    "root_type": profile.root_type,
                    "power": int(profile.power),
                    "create_time": profile.create_time,
                    "user_name": user_name,
                    "create_message": create_message,
                }
                outcome = OperationOutcome.applied(
                    operation,
                    ACTION,
                    data=data,
                    after={"role_id": request["role_id"], "user_name": user_name},
                    audit_category="registration",
                    clock=self.clock,
                )
                self.ledger.finish(uow, outcome)
                return outcome

            reservation = self.ledger.get(uow, operation, ACTION)
            if reservation is None:
                raise RuntimeError("registration reservation disappeared")
            self.ledger.release_unsettled(uow, reservation)
            return OperationOutcome.failed(
                operation,
                ACTION,
                NAME_CONFLICT,
                code="registration_name_conflict",
                data={"reason": "registration_name_conflict", "subject": request["role_id"]},
                clock=self.clock,
            )


__all__ = [
    "ACTION",
    "ALREADY_REGISTERED",
    "NAME_CONFLICT",
    "RegistrationApplication",
    "RegistrationProfile",
    "RegistrationRepository",
]
