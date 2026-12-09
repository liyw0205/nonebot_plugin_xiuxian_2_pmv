from __future__ import annotations

import json
import random
import secrets
import time
from pathlib import Path

from ...core.errors import DomainError
from ...core.numeric import as_int_like
from ...infrastructure.database import DatabaseUnitOfWork
from .domain import DemonClaimRequest
from .reward_rules import DEMON_TALISMAN_ITEM_ID, find_user_records, has_user_claimed, record_reward_ready, sum_reward_contribution
from .reward_settlement import build_demon_reward_plan


UNAVAILABLE_REASONS = frozenset({
    "demon_reward_no_event", "demon_reward_no_contribution", "demon_reward_pending", "demon_reward_already_claimed",
})


def _json(value) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _unavailable(reason: str) -> None:
    raise DomainError(reason, "demon reward is not currently claimable", {"subject": "actor"})


class DemonRewardPlans:
    def __init__(self, game_database: str | Path, player_database: str | Path, *,
                 item_catalog=None, exp_policy=None, clock=None) -> None:
        self.game_database = str(game_database)
        self.player_database = str(player_database)
        self.item_catalog = item_catalog
        self.exp_policy = exp_policy or self._exp_policy
        self.clock = clock or time.time

    @staticmethod
    def _exp_policy(profile: dict, rate: float) -> tuple[int, int]:
        from ...infrastructure.database.number_binding import percent_exp_reward
        from ...infrastructure.config.main import XiuConfig
        from ..base.cultivation_rules import OtherSet

        reward = percent_exp_reward(max(as_int_like(profile["exp"]), 1), rate, profile["level"], anchor="gap")
        cap = int(int(OtherSet().set_closing_type(profile["level"])) * XiuConfig().closing_exp_upper_limit)
        return int(reward), cap

    def read_context(self, user_id: str, event_key: str = "global") -> dict:
        with DatabaseUnitOfWork(self.player_database, read_only=True, timeout=3) as uow:
            rows = uow.query_all(
                "SELECT event_id,period,status,participants,bosses,claimed FROM world_event_state WHERE user_id=? LIMIT 2",
                (event_key,),
            )
        if not rows:
            _unavailable("demon_reward_no_event")
        if len(rows) != 1:
            raise DomainError("demon_reward_state_invalid", "duplicate event rows", {"subject": "event"})
        state = dict(rows[0])
        if state["status"] not in {"active", "finished"} or not state["event_id"]:
            _unavailable("demon_reward_no_event")
        for field in ("participants", "bosses", "claimed"):
            try:
                state[field] = json.loads(state[field] or "{}")
                if not isinstance(state[field], dict):
                    raise ValueError("event field must be an object")
            except (ValueError, TypeError) as exc:
                raise DomainError("demon_reward_state_invalid", "event reward data cannot be read", {"subject": field}) from exc
        if any(not isinstance(value, dict) for value in state["participants"].values()) or any(
                not isinstance(value, dict) for value in state["bosses"].values()):
            raise DomainError("demon_reward_state_invalid", "invalid event records", {"subject": "event"})
        if has_user_claimed(state["claimed"], user_id):
            _unavailable("demon_reward_already_claimed")
        records = find_user_records(state, user_id)
        if not records:
            _unavailable("demon_reward_no_contribution")
        if not all(record_reward_ready(state, row) for _, row in records):
            _unavailable("demon_reward_pending")
        damage, contribution, first_wave, last_wave = sum_reward_contribution(state, records)
        if damage <= 0:
            _unavailable("demon_reward_no_contribution")
        return dict(event_key=event_key, event_id=str(state["event_id"]), user_id=str(user_id),
                    period=str(state["period"] or ""), records=dict(records), damage=damage,
                    raw_contribution=contribution, first_wave=first_wave, last_wave=last_wave,
                    realms=sorted({str(row.get("realm") or "") for _, row in records}))

    @staticmethod
    def _decode(encoded: str, event_key: str, event_id: str, user_id: str) -> dict:
        try:
            plan = json.loads(encoded)
            if (not isinstance(plan, dict) or plan["version"] != "demon_v1"
                    or (plan["event_key"], plan["event_id"], plan["user_id"]) != (event_key, event_id, user_id)):
                raise ValueError("invalid plan identity")
            request = plan["request"]
            if (request["event_key"], request["event_id"]) != (event_key, event_id):
                raise ValueError("invalid request identity")
            for key in ("stone", "exp", "max_exp"):
                if type(request[key]) is not int or request[key] < 0:
                    raise ValueError("invalid reward amount")
            if not isinstance(request["items"], list) or not isinstance(plan["records"], dict):
                raise ValueError("invalid reward records")
            for item in request["items"]:
                if (not isinstance(item, dict)
                        or any(type(item.get(key)) is not int or item[key] <= 0 for key in ("id", "amount"))
                        or any(not isinstance(item.get(key), str) or not item[key].strip() for key in ("name", "type"))):
                    raise ValueError("invalid reward item")
            DemonClaimRequest("validate", event_key, event_id, user_id,
                              request["expected_claimed"], request["stone"], request["exp"],
                              tuple(request["items"]), 0).validate()
            return plan
        except (ValueError, TypeError, KeyError) as exc:
            raise DomainError("demon_reward_plan_invalid", "saved demon rewards cannot be read", {"subject": "receipt"}) from exc

    def prepare(self, user_id: str, event_key: str = "global") -> dict:
        user_id = str(user_id)
        context = self.read_context(user_id, event_key)
        event_id = context["event_id"]
        with DatabaseUnitOfWork(self.game_database, read_only=True, timeout=3) as uow:
            old = uow.query_one("SELECT plan_json FROM demon_reward_plans WHERE event_key=? AND event_id=? AND user_id=?",
                                (event_key, event_id, user_id))
        if old is not None:
            return self._decode(old["plan_json"], event_key, event_id, user_id)
        from ...infrastructure.config.item_catalog import Items

        catalog = self.item_catalog() if callable(self.item_catalog) else self.item_catalog
        if catalog is None:
            catalog = Items().items
        talisman = catalog.get(DEMON_TALISMAN_ITEM_ID) or catalog.get(str(DEMON_TALISMAN_ITEM_ID))
        with DatabaseUnitOfWork(self.game_database, immediate=True, timeout=3) as uow:
            old = uow.query_one("SELECT plan_json FROM demon_reward_plans WHERE event_key=? AND event_id=? AND user_id=?",
                                (event_key, event_id, user_id))
            if old is not None:
                return self._decode(old["plan_json"], event_key, event_id, user_id)
            profiles = uow.query_all("SELECT exp,level FROM user_xiuxian WHERE user_id=? LIMIT 2", (user_id,))
            if len(profiles) != 1:
                raise DomainError("demon_reward_profile_invalid", "reward profile is missing or duplicated", {"subject": "actor"})
            reward = build_demon_reward_plan(raw_contribution=context["raw_contribution"],
                                            talisman_item=talisman, item_catalog=catalog,
                                            rng=random.Random(secrets.token_bytes(32)))
            if reward.talisman_count and (talisman is None or not talisman.get("name") or not talisman.get("type")):
                raise DomainError("demon_reward_item_missing", "talisman definition is missing", {"subject": str(DEMON_TALISMAN_ITEM_ID)})
            exp, max_exp = self.exp_policy(dict(profiles[0]), reward.exp_rate)
            plan = {**context, "version": "demon_v1", "contribution": reward.contribution,
                    "talisman_count": reward.talisman_count, "random_reward_text": reward.random_reward_text,
                    "request": dict(event_key=event_key, event_id=event_id, expected_claimed={},
                                    stone=reward.stone, exp=exp, max_exp=max_exp,
                                    items=[dict(item) for item in reward.items])}
            encoded = _json(plan)
            decoded = self._decode(encoded, event_key, event_id, user_id)
            changed = uow.execute(
                "INSERT INTO demon_reward_plans(event_key,event_id,user_id,plan_json,created_at) VALUES(?,?,?,?,?)",
                (event_key, event_id, user_id, encoded, self.clock()),
            )
            saved = uow.query_one("SELECT plan_json FROM demon_reward_plans WHERE event_key=? AND event_id=? AND user_id=?",
                                  (event_key, event_id, user_id))
            if changed.rowcount != 1 or saved is None or saved["plan_json"] != encoded:
                raise DomainError("demon_reward_plan_write_rejected", "demon plan was not saved", {"subject": "receipt"})
            return decoded
