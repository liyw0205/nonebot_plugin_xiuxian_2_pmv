from __future__ import annotations

import hashlib
import json
import random
import secrets
import time
from collections.abc import Callable, Mapping
from pathlib import Path

from ...core.errors import DomainError
from ...core.numeric import exact_crystal_integer
from ...infrastructure.database import DatabaseUnitOfWork


def _json(value) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)


def travel_identity(travel: Mapping) -> str:
    uid = travel.get("pet_uid")
    start, end = travel.get("start_at"), travel.get("end_at")
    if (not isinstance(uid, str) or not uid.strip()
            or any(isinstance(value, bool) or not isinstance(value, int) for value in (start, end))
            or start <= 0 or end <= start):
        raise DomainError("pet_travel_invalid", "travel identity is invalid", {"subject": "travel"})
    return hashlib.sha256(_json([uid, start, end]).encode()).hexdigest()


def decode_reward_plan(encoded: str, travel: Mapping) -> dict:
    identity = travel_identity(travel)
    try:
        plan = json.loads(encoded)
        if (not isinstance(plan, dict) or plan.get("reward_version") != "travel_v1"
                or plan.get("travel_id") != identity or plan.get("travel") != travel
                or not isinstance(plan.get("pet"), dict) or not isinstance(plan.get("story"), str)
                or not isinstance(plan.get("items"), list)
                or any(type(plan.get(key)) is not int or plan[key] < 0 for key in ("stone", "exp"))):
            raise ValueError("invalid plan header")
        seen = set()
        for item in plan["items"]:
            if (not isinstance(item, dict)
                    or any(type(item.get(key)) is not int or item[key] <= 0 for key in ("id", "amount"))
                    or any(not isinstance(item.get(key), str) or not item[key].strip() for key in ("name", "type"))
                    or item["id"] in seen):
                raise ValueError("invalid plan item")
            seen.add(item["id"])
        return plan
    except (ValueError, TypeError) as exc:
        raise DomainError("pet_travel_plan_invalid", "saved travel plan cannot be read", {"subject": identity}) from exc


class PetTravelRewardPlans:
    def __init__(self, game_database: str | Path, player_database: str | Path, *,
                 context_reader: Callable | None = None, reward_builder: Callable | None = None,
                 item_reader: Callable | None = None, clock: Callable | None = None) -> None:
        self.game_database = str(game_database)
        self.player_database = str(player_database)
        self.context_reader = context_reader or self._read_context
        self.reward_builder = reward_builder
        self.item_reader = item_reader
        self.clock = clock or time.time

    def _read_context(self, user_id: str):
        from . import storage

        with DatabaseUnitOfWork(self.player_database, read_only=True, timeout=3) as uow:
            rows = uow.query_all("SELECT travel FROM player_pet WHERE user_id=? LIMIT 2", (user_id,))
            if len(rows) > 1:
                raise DomainError("pet_travel_owner_ambiguous", "duplicate pet metadata rows", {"subject": "actor"})
            if not rows or rows[0]["travel"] in (None, "", "null"):
                return None
            try:
                travel = json.loads(rows[0]["travel"])
            except (ValueError, TypeError) as exc:
                raise DomainError("pet_travel_invalid", "travel cannot be decoded", {"subject": "travel"}) from exc
            if travel is None or travel == {}:
                return None
            if not isinstance(travel, dict):
                raise DomainError("pet_travel_invalid", "travel must be an object", {"subject": "travel"})
            travel_identity(travel)
            if (travel.get("scene", "forage") not in storage.PET_TRAVEL_ITEM_POOLS
                    or type(travel.get("duration_hours", 1)) is not int
                    or not storage.PET_TRAVEL_MIN_HOURS <= travel.get("duration_hours", 1) <= storage.PET_TRAVEL_MAX_HOURS):
                raise DomainError("pet_travel_invalid", "travel scene or duration is invalid", {"subject": "travel"})
            pets = uow.query_all(
                "SELECT pet_id,stars FROM player_pet_item WHERE user_id=? AND uid=? LIMIT 2", (user_id, travel["pet_uid"]),
            )
        if not pets:
            raise DomainError("pet_missing", "travel pet is missing", {"subject": travel["pet_uid"]})
        if len(pets) != 1:
            raise DomainError("pet_travel_owner_ambiguous", "duplicate travel pet rows", {"subject": travel["pet_uid"]})
        pet = pets[0]
        template = storage.load_pet_pool().get(str(pet.get("pet_id", "")))
        if template is None:
            raise DomainError("pet_template_missing", "travel pet template is missing", {"subject": travel["pet_uid"]})
        stars = exact_crystal_integer(pet["stars"])
        if stars is None or not 1 <= stars <= storage.get_rarity_max_stars(template["rarity"]):
            raise DomainError("pet_travel_pet_stars_invalid", "travel pet stars are invalid", {"subject": travel["pet_uid"]})
        # Only the reward-relevant fields are needed; full normalization can repair or randomize pets.
        return {"travel": travel, "pet": {
            "uid": travel["pet_uid"], "name": travel.get("pet_name", template.get("name", "")),
            "rarity": template["rarity"], "stars": stars,
        }}

    def prepare(self, user_id: str) -> dict | None:
        user_id = str(user_id)
        context = self.context_reader(user_id)
        if context is None:
            return None
        travel = dict(context["travel"])
        identity = travel_identity(travel)
        if travel["end_at"] > self.clock():
            return None
        travel_json = _json(travel)
        with DatabaseUnitOfWork(self.game_database, read_only=True, timeout=3) as uow:
            old = uow.query_one(
                "SELECT travel_json,plan_json FROM pet_travel_reward_plans WHERE user_id=? AND travel_id=?",
                (user_id, identity),
            )
        if old is not None:
            if old["travel_json"] != travel_json:
                raise DomainError("pet_travel_plan_conflict", "saved travel differs", {"subject": identity})
            return decode_reward_plan(old["plan_json"], travel)

        from .storage import build_pet_travel_reward
        from ...infrastructure.config.item_catalog import Items

        builder = self.reward_builder or build_pet_travel_reward
        item_reader = self.item_reader or Items().get_data_by_item_id
        with DatabaseUnitOfWork(self.game_database, immediate=True, timeout=3) as uow:
            old = uow.query_one(
                "SELECT travel_json,plan_json FROM pet_travel_reward_plans WHERE user_id=? AND travel_id=?",
                (user_id, identity),
            )
            if old is not None:
                if old["travel_json"] != travel_json:
                    raise DomainError("pet_travel_plan_conflict", "saved travel differs", {"subject": identity})
                return decode_reward_plan(old["plan_json"], travel)
            result = builder(travel, dict(context["pet"]), random_source=random.Random(secrets.token_bytes(32)))
            rewards = []
            for item in result["items"]:
                item_id, amount = int(item["id"]), int(item["amount"])
                info = item_reader(item_id)
                if info is None or amount <= 0:
                    raise DomainError("pet_travel_reward_invalid", "travel reward is invalid", {"subject": str(item_id)})
                rewards.append({"id": item_id, "amount": amount, "name": info["name"], "type": info["type"]})
            plan = {**result, "items": rewards, "travel_id": identity, "reward_version": "travel_v1"}
            encoded = _json(plan)
            decoded = decode_reward_plan(encoded, travel)
            changed = uow.execute(
                "INSERT INTO pet_travel_reward_plans(user_id,travel_id,travel_json,plan_json,created_at) VALUES(?,?,?,?,?)",
                (user_id, identity, travel_json, encoded, self.clock()),
            )
            saved = uow.query_one(
                "SELECT plan_json FROM pet_travel_reward_plans WHERE user_id=? AND travel_id=?", (user_id, identity),
            )
            if changed.rowcount != 1 or saved is None or saved["plan_json"] != encoded:
                raise DomainError("pet_travel_plan_write_rejected", "travel reward plan was not saved", {"subject": identity})
            return decoded
