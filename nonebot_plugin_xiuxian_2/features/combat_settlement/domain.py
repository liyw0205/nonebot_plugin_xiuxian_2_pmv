from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any, Mapping


def read_combat_plan(snapshot: str) -> dict[str, Any]:
    try:
        value = json.loads(snapshot)
    except (TypeError, ValueError):
        return {}
    return value if isinstance(value, dict) else {}


def combat_vitals_valid(user_id: str, vitals: Any) -> bool:
    if not isinstance(vitals, Mapping) or set(vitals) != {user_id}:
        return False
    actor = vitals[user_id]
    if not isinstance(actor, Mapping):
        return False
    try:
        for key in ("hp", "mp", "expected_hp", "expected_mp"):
            int(actor[key])
    except (KeyError, TypeError, ValueError, OverflowError):
        return False
    return True


def plan_rejection(user_id: str, plan: Mapping[str, Any], final_vitals: Any) -> str:
    # 未结算的 planned 计划缺冻结血蓝时不能静默发奖，转核对与确认放弃。
    if plan.get("status") == "planned" and not combat_vitals_valid(user_id, plan.get("final_vitals")):
        return "combat_status_invalid"
    # Only legacy plans written before mandatory statuses may omit vitals.
    if final_vitals is None and not plan.get("vitals_required") and "final_vitals" not in plan:
        return ""
    if not combat_vitals_valid(user_id, final_vitals):
        return "combat_status_invalid"
    if plan.get("status") == "planned" or "final_vitals" in plan:
        frozen = plan.get("final_vitals")
        if not combat_vitals_valid(user_id, frozen):
            return "combat_status_invalid"
        if any(int(frozen[user_id][key]) != int(final_vitals[user_id][key])
               for key in ("hp", "mp", "expected_hp", "expected_mp")):
            return "combat_snapshot_changed"
    return ""


@dataclass(frozen=True)
class CombatSettlementRequest:
    operation_id: str
    user_id: str
    expected_daily: Mapping[str, Any]
    snapshot: str
    daily_limit: int
    stone: int
    items: tuple[Mapping[str, Any], ...]
    max_goods_num: int
    final_vitals: Mapping[str, Any] | None = None

    @classmethod
    def build(cls, **kwargs: Any) -> "CombatSettlementRequest":
        items = tuple(dict(item) for item in (kwargs.get("items") or ()))
        raw_vitals = kwargs.get("final_vitals")
        final_vitals = (
            {
                str(uid): {
                    "hp": max(1, int(v["hp"])),
                    "mp": max(1, int(v["mp"])),
                    **({"expected_hp": int(v["expected_hp"])} if v.get("expected_hp") is not None else {}),
                    **({"expected_mp": int(v["expected_mp"])} if v.get("expected_mp") is not None else {}),
                }
                for uid, v in dict(raw_vitals).items()
            }
            if raw_vitals is not None
            else None
        )
        request = cls(
            operation_id=str(kwargs.get("operation_id", "")).strip(),
            user_id=str(kwargs.get("user_id", "")).strip(),
            expected_daily=dict(kwargs.get("expected_daily") or {}),
            snapshot=str(kwargs.get("snapshot", "")),
            daily_limit=int(kwargs.get("daily_limit", 0)),
            stone=int(kwargs.get("stone", 0)),
            items=items,
            max_goods_num=int(kwargs.get("max_goods_num", 0)),
            final_vitals=final_vitals,
        )
        request.validate()
        return request

    def validate(self) -> None:
        if not self.operation_id or not self.user_id or not self.snapshot:
            raise ValueError("operation_id, user_id and snapshot are required")
        if not self.expected_daily.get("date"):
            raise ValueError("expected_daily.date is required")
        if min(self.daily_limit, self.stone, self.max_goods_num) < 0:
            raise ValueError("settlement quantities must not be negative")
        for item in self.items:
            if not {"id", "name", "type", "amount"}.issubset(item):
                raise ValueError("combat reward items require id, name, type and amount")
            if int(item["amount"]) < 0:
                raise ValueError("combat reward amount must not be negative")

    def payload(self) -> dict[str, Any]:
        payload = {
            "user_id": self.user_id,
            "expected_daily": dict(self.expected_daily),
            "snapshot": self.snapshot,
            "daily_limit": self.daily_limit,
            "stone": self.stone,
            "items": [dict(item) for item in self.items],
            "max_goods_num": self.max_goods_num,
        }
        if self.final_vitals is not None:
            payload["final_vitals"] = dict(self.final_vitals)
        return payload


__all__ = ["CombatSettlementRequest"]
