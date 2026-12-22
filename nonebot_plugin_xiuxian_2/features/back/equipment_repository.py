from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path

from ...infrastructure.database import DatabaseUnitOfWork
from .equipment_rank import required_equipment_rank


@dataclass(frozen=True)
class EquipmentChange:
    status: str
    user_id: str
    goods_id: int
    previous_id: int = 0
    reason: str = ""
    subject: str = ""

    @property
    def succeeded(self) -> bool:
        return self.status in {"equipped", "unequipped", "duplicate"}


class EquipmentSqlRepository:
    """Atomically update the selected equipment slot and inventory state."""

    SLOT_COLUMNS = {"法器": "faqi_buff", "防具": "armor_buff"}

    def __init__(self, database: str | Path) -> None:
        self.database = str(database)

    @staticmethod
    def _payload(user_id: str, goods_id: int, item_type: str, equip: bool) -> str:
        return json.dumps(
            [user_id, int(goods_id), str(item_type), bool(equip)],
            ensure_ascii=True,
            separators=(",", ":"),
        )

    @staticmethod
    def _payload_values(payload: str) -> tuple[str, int, str, bool] | None:
        try:
            value = json.loads(str(payload or ""))
            if not isinstance(value, list) or len(value) != 4:
                return None
            return str(value[0]), int(value[1]), str(value[2]), bool(value[3])
        except (TypeError, ValueError):
            return None

    @classmethod
    def _payload_matches(cls, stored: str, expected: str) -> bool:
        stored_values = cls._payload_values(stored)
        expected_values = cls._payload_values(expected)
        if stored_values is not None and expected_values is not None:
            return stored_values == expected_values
        return str(stored or "") == str(expected or "")

    @staticmethod
    def _item_subject(goods_id: int) -> str:
        return f"item:{int(goods_id)}"

    @staticmethod
    def _insert_receipt(
        uow: DatabaseUnitOfWork,
        *,
        operation_id: str,
        user_id: str,
        goods_id: int,
        equip: bool,
        previous_id: int,
        payload: str,
        outcome_status: str,
        result: EquipmentChange,
    ) -> None:
        uow.execute(
            "INSERT INTO equipment_operations "
            "(operation_id,user_id,goods_id,action,previous_id,payload,"
            "outcome_status,result_status,reason,subject) "
            "VALUES(?,?,?,?,?,?,?,?,?,?)",
            (
                operation_id,
                user_id,
                goods_id,
                "equip" if equip else "unequip",
                previous_id,
                payload,
                outcome_status,
                result.status,
                result.reason,
                result.subject,
            ),
        )

    @classmethod
    def _reject(
        cls,
        uow: DatabaseUnitOfWork,
        *,
        operation_id: str,
        user_id: str,
        goods_id: int,
        item_type: str,
        equip: bool,
        previous_id: int = 0,
        reason: str,
        subject: str,
    ) -> EquipmentChange:
        result = EquipmentChange(
            reason,
            user_id,
            goods_id,
            previous_id,
            reason=reason,
            subject=subject,
        )
        cls._insert_receipt(
            uow,
            operation_id=operation_id,
            user_id=user_id,
            goods_id=goods_id,
            equip=equip,
            previous_id=previous_id,
            payload=cls._payload(user_id, goods_id, item_type, equip),
            outcome_status="rejected",
            result=result,
        )
        return result

    @staticmethod
    def _replayed_rejection(previous: dict, user_id: str, goods_id: int) -> EquipmentChange | None:
        if str(previous.get("outcome_status") or "") != "rejected":
            return None
        status = str(previous.get("result_status") or "rejected")
        reason = str(previous.get("reason") or status)
        subject = str(previous.get("subject") or f"item:{int(goods_id)}")
        return EquipmentChange(
            status,
            user_id,
            goods_id,
            int(previous.get("previous_id") or 0),
            reason=reason,
            subject=subject,
        )

    def change(
        self,
        operation_id: str,
        user_id: str,
        goods_id: int,
        item_type: str,
        *,
        equip: bool,
        user_rank: int | None = None,
        item_rank: int | None = None,
        root_type: str = "",
        added_ranks: int | None = None,
    ) -> EquipmentChange:
        operation_id = str(operation_id).strip()
        user_id = str(user_id)
        goods_id = int(goods_id)
        item_type = str(item_type)
        equip = bool(equip)
        column = self.SLOT_COLUMNS.get(item_type)
        if column is None:
            return EquipmentChange(
                "unsupported_type",
                user_id,
                goods_id,
                reason="unsupported_type",
                subject=item_type,
            )
        if not operation_id:
            raise ValueError("operation_id must not be empty")

        payload = self._payload(user_id, goods_id, item_type, equip)
        with DatabaseUnitOfWork(self.database, immediate=True) as uow:
            previous = uow.query_one(
                "SELECT previous_id,payload,outcome_status,result_status,reason,subject "
                "FROM equipment_operations "
                "WHERE operation_id=?",
                (operation_id,),
            )
            if previous is not None:
                if not self._payload_matches(str(previous["payload"] or ""), payload):
                    return EquipmentChange(
                        "state_changed",
                        user_id,
                        goods_id,
                        int(previous["previous_id"] or 0),
                        reason="operation_conflict",
                        subject="operation",
                    )
                rejection = self._replayed_rejection(previous, user_id, goods_id)
                if rejection is not None:
                    return rejection
                return EquipmentChange("duplicate", user_id, goods_id, int(previous["previous_id"] or 0))

            inventory = uow.query_one(
                "SELECT goods_num,state FROM back WHERE user_id=? AND goods_id=?",
                (user_id, goods_id),
            )
            if inventory is None or int(inventory["goods_num"] or 0) <= 0:
                return self._reject(
                    uow,
                    operation_id=operation_id,
                    user_id=user_id,
                    goods_id=goods_id,
                    item_type=item_type,
                    equip=equip,
                    reason="item_missing",
                    subject=self._item_subject(goods_id),
                )

            if equip and any(value is not None for value in (user_rank, item_rank, added_ranks)):
                if user_rank is None or item_rank is None or added_ranks is None:
                    raise ValueError("equipment eligibility ranks must be provided together")
                required_rank = required_equipment_rank(item_rank, root_type, added_ranks)
                if required_rank <= int(user_rank):
                    return self._reject(
                        uow,
                        operation_id=operation_id,
                        user_id=user_id,
                        goods_id=goods_id,
                        item_type=item_type,
                        equip=equip,
                        reason="equipment_rank_insufficient",
                        subject=self._item_subject(goods_id),
                    )

            buff = uow.query_one(
                f"SELECT {column} AS equipped_id FROM BuffInfo WHERE user_id=?",
                (user_id,),
            )
            if buff is None:
                return self._reject(
                    uow,
                    operation_id=operation_id,
                    user_id=user_id,
                    goods_id=goods_id,
                    item_type=item_type,
                    equip=equip,
                    reason="buff_missing",
                    subject=f"BuffInfo:{user_id}",
                )
            previous_id = int(buff["equipped_id"] or 0)
            if equip and previous_id == goods_id and int(inventory["state"] or 0) == 1:
                return self._reject(
                    uow,
                    operation_id=operation_id,
                    user_id=user_id,
                    goods_id=goods_id,
                    item_type=item_type,
                    equip=equip,
                    previous_id=previous_id,
                    reason="already_equipped",
                    subject=self._item_subject(goods_id),
                )
            if not equip and previous_id != goods_id:
                return self._reject(
                    uow,
                    operation_id=operation_id,
                    user_id=user_id,
                    goods_id=goods_id,
                    item_type=item_type,
                    equip=equip,
                    previous_id=previous_id,
                    reason="not_equipped",
                    subject=self._item_subject(goods_id),
                )

            if previous_id:
                uow.execute(
                    "UPDATE back SET state=0,update_time=CURRENT_TIMESTAMP,"
                    "action_time=CURRENT_TIMESTAMP WHERE user_id=? AND goods_id=?",
                    (user_id, previous_id),
                )
            target_id = goods_id if equip else 0
            if equip:
                uow.execute(
                    "UPDATE back SET state=1,update_time=CURRENT_TIMESTAMP,"
                    "action_time=CURRENT_TIMESTAMP WHERE user_id=? AND goods_id=?",
                    (user_id, goods_id),
                )
            uow.execute(
                f"UPDATE BuffInfo SET {column}=? WHERE user_id=?",
                (target_id, user_id),
            )
            result = EquipmentChange(
                "equipped" if equip else "unequipped",
                user_id,
                goods_id,
                previous_id,
            )
            self._insert_receipt(
                uow,
                operation_id=operation_id,
                user_id=user_id,
                goods_id=goods_id,
                equip=equip,
                previous_id=previous_id,
                payload=payload,
                outcome_status="applied",
                result=result,
            )
            return result


__all__ = ["EquipmentChange", "EquipmentSqlRepository"]
