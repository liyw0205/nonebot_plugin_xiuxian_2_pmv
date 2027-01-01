from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any, Mapping, Sequence

from ...core.numeric import as_int_like


def combined_rewards(items):
    """同一物品的多次掉落共用一个库存上限。"""
    rewards = {}
    for item in items:
        item_id, amount = int(item['id']), int(item['amount'])
        if amount > 0:
            entry = rewards.setdefault(item_id, [item_id, str(item['name']), str(item['type']), 0])
            entry[3] += amount
    return tuple(tuple(entry) for entry in rewards.values())


@dataclass(frozen=True)
class TowerSettlementResult:
    status: str
    score: int = 0
    stone: int = 0
    exp: int = 0
    floor: int = 0
    challenge_succeeded: bool = True
    rewards: tuple = ()
    stamina_cost: int = 0
    reason: str = ''
    subject: str = ''
    failed_floor: int | None = None

    @property
    def succeeded(self) -> bool:
        return self.status in {'applied', 'duplicate'}

    @classmethod
    def rejected(cls, status, reason='', subject='actor'):
        return cls(status, reason=reason or status, subject=subject, challenge_succeeded=False)

    @classmethod
    def parse(cls, data, *, payload=None, replay=False):
        """读历史数组请求及新旧回执。不完整记录阻止重战，也不推断胜利。"""
        if isinstance(data, cls):
            return data
        corrupt = cls.rejected('state_changed', 'receipt_corrupt', 'receipt')
        try:
            if isinstance(data, (str, bytes)):
                data = json.loads(data)
            if not isinstance(data, Mapping) or not data:
                return corrupt
            status = str(data.get('status', 'applied'))
            if status not in {'applied', 'duplicate'}:
                if not status or 'status' not in data:
                    return corrupt
                reason = data.get('reason') or ('legacy_rejection' if status in {'state_changed', 'rejected'} else status)
                return cls.rejected(status, str(reason), str(data.get('subject') or 'actor'))
            if data.get('reason') or not {'score', 'challenge_succeeded'}.intersection(data):
                return corrupt
            if isinstance(payload, (str, bytes)):
                payload = json.loads(payload)
            if isinstance(payload, dict):
                payload = payload.get('request', [])
            if payload is not None and (not isinstance(payload, list) or len(payload) < 2):
                return corrupt
            floor = as_int_like(data.get('floor', payload[1] if payload else 0))
            cost = as_int_like(data.get('stamina_cost', payload[2] if payload and len(payload) > 2 else 0), -1)
            score, stone, exp = (as_int_like(data.get(key, 0), -1) for key in ('score', 'stone', 'exp'))
            won = str(data.get('challenge_succeeded', True)).lower()
            if floor <= 0 or min(cost, score, stone, exp) < 0 or won not in {'true', 'false', '0', '1'}:
                return corrupt
            failed_floor = data.get('failed_floor')
            if failed_floor is not None:
                failed_floor = as_int_like(failed_floor)
                if failed_floor <= 0:
                    return corrupt
            rewards = []
            for item in data.get('rewards') or ():
                if not isinstance(item, (list, tuple)) or len(item) < 4 or as_int_like(item[3]) <= 0:
                    return corrupt
                rewards.append((item[0], str(item[1]), str(item[2]), as_int_like(item[3])))
            return cls('duplicate' if replay else status, score, stone, exp, floor,
                       won in {'true', '1'}, tuple(rewards), cost, failed_floor=failed_floor)
        except (TypeError, ValueError, OverflowError):
            return corrupt


@dataclass(frozen=True)
class TowerPurchaseRequest:
    operation_id: str
    user_id: str
    item_id: int
    item_name: str
    item_type: str
    quantity: int
    unit_cost: int
    weekly_limit: int
    expected_score: int
    expected_weekly_purchases: Mapping[str, Any]
    max_goods_num: int
    bind_flag: int = 1
    today: Any = None

    def validate(self) -> None:
        if not self.operation_id or not self.user_id or not self.item_name or not self.item_type:
            raise ValueError("operation_id, user_id and item metadata are required")
        if self.item_id <= 0 or self.quantity <= 0:
            raise ValueError("item and quantity must be positive")
        if min(self.unit_cost, self.weekly_limit, self.expected_score, self.max_goods_num) < 0:
            raise ValueError("purchase limits must not be negative")
        if not isinstance(self.expected_weekly_purchases, Mapping):
            raise ValueError("expected_weekly_purchases must be an object")

    def payload(self) -> dict[str, Any]:
        return {
            "user_id": self.user_id,
            "item_id": self.item_id,
            "quantity": self.quantity,
            "unit_cost": self.unit_cost,
            "weekly_limit": self.weekly_limit,
            "bind_flag": self.bind_flag,
        }


@dataclass(frozen=True)
class TowerSettlementRequest:
    operation_id: str
    user_id: str
    expected_tower: Mapping[str, Any]
    floor: int
    score: int
    stone: int
    exp: int
    items: tuple[Mapping[str, Any], ...]
    max_goods_num: int
    expected_player: Mapping[str, Any] | None = None
    final_hp: int | None = None
    final_mp: int | None = None
    stamina_cost: int = 0
    challenge_succeeded: bool = True
    failed_floor: int | None = None

    def validate(self) -> None:
        if not self.operation_id or not self.user_id:
            raise ValueError("operation_id and user_id are required")
        if not all(key in self.expected_tower for key in ("current_floor", "max_floor", "score")):
            raise ValueError("expected tower state is incomplete")
        if self.floor <= 0 or min(self.score, self.stone, self.exp, self.max_goods_num, self.stamina_cost) < 0:
            raise ValueError("settlement quantities are invalid")
        if self.failed_floor is not None and self.failed_floor != self.floor + int(self.challenge_succeeded):
            raise ValueError('invalid failed floor')
        for item in self.items:
            if not {"id", "name", "type", "amount"}.issubset(item):
                raise ValueError("tower reward items require id, name, type and amount")
            if int(item["amount"]) < 0:
                raise ValueError("reward amount must not be negative")

    def payload(self) -> dict[str, Any]:
        return {
            "user_id": self.user_id,
            "expected_tower": dict(self.expected_tower),
            "floor": self.floor,
            "stamina_cost": self.stamina_cost,
            "challenge_succeeded": self.challenge_succeeded,
        }


__all__ = ["TowerPurchaseRequest", "TowerSettlementRequest", "TowerSettlementResult", "combined_rewards"]
