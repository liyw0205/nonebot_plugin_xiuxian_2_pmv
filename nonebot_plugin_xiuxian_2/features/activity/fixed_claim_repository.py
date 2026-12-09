"""Fixed stage/rank rewards; assets, legacy claims and receipts share game_db."""

from __future__ import annotations

from collections import Counter

import hashlib
import json
from pathlib import Path
from typing import Any, Callable

from ...core.errors import DomainError, OperationConflictError
from ...core.numeric import bind_sqlite_param, require_exact_integer
from ...infrastructure.database import DatabaseUnitOfWork
from ..base.inventory_repository import PlayerInventorySqlRepository


_PLAN_KEY_COUNTS = {
    "task": 3,
    "pass": 1,
    "boss_milestone": 1,
    "boss_rank": 1,
    "stage": 1,
    "rank": 2,
}


def encoded(value: Any) -> str:
    return json.dumps(value, ensure_ascii=True, sort_keys=True, separators=(",", ":"))


def refuse(reason: str, message: str, subject: str = "actor") -> None:
    raise DomainError(reason, message, {"reason": reason, "subject": subject})


def invalid_plan(subject: str) -> None:
    refuse("activity_claim_plan_invalid", "活动奖励计划中的字段无效，请联系管理员核对。", subject)


def plan_integer(value, subject, minimum=0):
    if isinstance(value, bool) or not isinstance(value, (int, str)):
        invalid_plan(subject)
    try:
        number = require_exact_integer(value, field="claim_plan", subject=subject)
    except (DomainError, ValueError, TypeError):
        invalid_plan(subject)
    if number < minimum:
        invalid_plan(subject)
    return number


def plan_text(value, subject):
    if not isinstance(value, str) or not value.strip():
        invalid_plan(subject)


def validate_rewards(rewards, subject="rewards"):
    if not isinstance(rewards, list) or not rewards:
        invalid_plan(subject)
    metadata = {}
    for index, reward in enumerate(rewards):
        field = f"{subject}[{index}]"
        if not isinstance(reward, dict):
            invalid_plan(field)
        plan_text(reward.get("type"), field + ".type")
        plan_integer(reward.get("quantity"), field + ".quantity", 1)
        if reward["type"] == "stone":
            continue
        key = plan_integer(reward.get("id"), field + ".id", 1)
        plan_text(reward.get("name"), field + ".name")
        definition = reward["name"], reward["type"]
        if key in metadata and metadata[key] != definition:
            invalid_plan(field + ".id")
        metadata[key] = definition


def decoded(payload, reason, subject):
    try:
        return json.loads(payload)
    except (ValueError, TypeError):
        refuse(reason, "活动领奖记录无法读取，请联系管理员核对。", subject)


def write_required(cursor: Any, part: str) -> None:
    if cursor.rowcount != 1:
        write_failed(part)


def write_failed(part: str) -> None:
    labels = {"plan": "奖励计划", "request": "领取请求", "stone": "奖励灵石",
              "item": "奖励物品", "claim": "领取标记", "receipt": "领取回执"}
    refuse(f"activity_fixed_{part}_write_rejected", f"{labels[part]}保存失败，请稍后重试原请求。", part)


class ActivityFixedClaimRepository:
    def __init__(self, database: str | Path) -> None:
        self.database = Path(database)
        self.inventory = PlayerInventorySqlRepository(database)

    @staticmethod
    def _request(uow, operation_id, user_id, kind, query):
        row = uow.query_one(
            "SELECT * FROM activity_fixed_claim_requests WHERE operation_id=?", (operation_id,),
        )
        if row is not None and (row["user_id"], row["kind"]) != (user_id, kind):
            raise OperationConflictError(operation_id, f"activity.{kind}.claim")
        if row is not None:
            instances = ActivityFixedClaimRepository._instances(row, user_id, kind)
            if row["query"].strip() != query.strip():
                plans = ActivityFixedClaimRepository._plans_in_uow(uow, instances)
                if (ActivityFixedClaimRepository._selection_key(row["query"], kind, plans)
                        != ActivityFixedClaimRepository._selection_key(query, kind, plans)):
                    raise OperationConflictError(operation_id, f"activity.{kind}.claim")
            if row["result_json"]:
                result = ActivityFixedClaimRepository._receipt(row["result_json"], aggregate=True)
                ActivityFixedClaimRepository._verify_aggregate_receipt(uow, instances, result)
        return row

    @staticmethod
    def _selection_key(query, kind, plans):
        query = query.strip()
        if not query:
            return ("all",)
        if kind == "task":
            scope = {"daily": "daily", "每日": "daily", "weekly": "weekly", "每周": "weekly"}.get(query)
            if scope is not None:
                return ("group", scope)
        matches = []
        for plan in plans:
            if kind == "task":
                task = plan["request"]["tasks"][0]
                names = {task[0], task[6]}
            elif kind == "pass":
                level = plan["keys"][0]
                names = {str(level), f"Lv.{level}", f"lv.{level}", plan["request"]["rewards"][0]["name"]}
            elif kind in {"boss_milestone", "boss_rank"}:
                names = {plan["activity_key"]}
            else:
                return ("text", query)
            if query in names:
                identity = (plan["activity_key"],) if kind.startswith("boss_") else (
                    plan["activity_key"], *plan["keys"])
                matches.append(identity)
        identities = set(matches)
        if len(identities) == 1:
            return ("exact", next(iter(identities)))
        return ("text", query)

    @classmethod
    def _plans_in_uow(cls, uow, instances):
        plans = []
        for identity in instances:
            saved = uow.query_one(
                "SELECT plan_json FROM activity_fixed_claim_plans "
                "WHERE user_id=? AND activity_key=? AND kind=? AND instance_key=?", identity,
            )
            if saved is None:
                refuse("activity_claim_plan_unreadable", "原领取请求缺少对应的奖励计划。", "request.instances")
            plans.append(cls._read_plan(saved["plan_json"], identity))
        return tuple(plans)

    @classmethod
    def _verify_aggregate_receipt(cls, uow, instances, result):
        expected = []
        for identity in instances:
            saved = uow.query_one("SELECT plan_json,result_json FROM activity_fixed_claim_plans "
                                  "WHERE user_id=? AND activity_key=? AND kind=? AND instance_key=?", identity)
            if saved is None:
                refuse("activity_claim_receipt_unreadable", "领奖回执缺少原实例计划。", "receipt.instance")
            plan = cls._read_plan(saved["plan_json"], identity)
            table, where, _ = cls._claim_spec(plan)
            claim = uow.query_one(f"SELECT reward FROM {table} WHERE activity_key=? AND user_id=? AND {where}",
                                  (identity[1], identity[0], *plan["keys"]))
            if claim is None:
                refuse("activity_claim_receipt_unreadable", "领奖回执缺少对应实例的结算记录。", "receipt.claim")
            if saved["result_json"]:
                child = cls._receipt(saved["result_json"])
                if child["status"] == "applied" and (child["rewards"] != plan["rewards"]
                        or child["reward_text"] != plan["reward_text"] or claim["reward"] != child["reward_text"]):
                    refuse("activity_claim_receipt_unreadable", "实例领奖结果与原计划不一致。", "receipt.instance")
            else:
                child = {"status": "already_claimed", "label": plan["label"], "rewards": []}
            expected.append(child)
        if Counter(encoded(child) for child in result["results"]) != Counter(encoded(child) for child in expected):
            refuse("activity_claim_receipt_unreadable", "领奖回执的实例集合或奖励结果不一致。", "receipt.results")

    @staticmethod
    def _instances(row, user_id, kind):
        reason = "activity_claim_request_unreadable"
        instances = decoded(row["instances_json"], reason, "request.instances")
        if not isinstance(instances, list) or not instances:
            refuse(reason, "领取请求中的奖励实例清单无效。", "request.instances")
        seen = set()
        for identity in instances:
            if (not isinstance(identity, list) or len(identity) != 4
                    or any(not isinstance(value, str) or not value for value in identity)
                    or identity[0] != user_id or identity[2] != kind):
                refuse(reason, "领取请求中的角色或奖励实例不一致。", "request.instances")
            keys = decoded(identity[3], reason, "request.keys")
            ActivityFixedClaimRepository._keys(kind, keys)
            if encoded(keys) != identity[3] or tuple(identity) in seen:
                refuse(reason, "领取请求中的奖励实例重复或标识无效。", "request.instances")
            seen.add(tuple(identity))
        return instances

    @staticmethod
    def _receipt(payload, *, aggregate=False):
        reason = "activity_claim_receipt_unreadable"
        result = decoded(payload, reason, "receipt")
        if not isinstance(result, dict) or result.get("status") not in {"applied", "already_claimed"}:
            refuse(reason, "活动领奖回执的状态或格式无效。", "receipt")
        if aggregate:
            children = result.get("results")
            if not isinstance(children, list) or not children:
                refuse(reason, "活动领奖回执缺少实际实例结果。", "receipt.results")
            for child in children:
                ActivityFixedClaimRepository._receipt(encoded(child))
            expected = "applied" if any(child["status"] == "applied" for child in children) else "already_claimed"
            if result["status"] != expected:
                refuse(reason, "活动领奖回执与实例结果不一致。", "receipt.status")
        else:
            try:
                plan_text(result.get("label"), "receipt.label")
                if result["status"] == "applied":
                    plan_text(result.get("operation_id"), "receipt.operation_id")
                    plan_text(result.get("reward_text"), "receipt.reward_text")
                    validate_rewards(result.get("rewards"), "receipt.rewards")
                elif result.get("rewards") != []:
                    invalid_plan("receipt.rewards")
            except DomainError as exc:
                refuse(reason, "活动领奖回执中的奖励字段无效。", exc.details["subject"])
        return result

    def request(self, operation_id: str, user_id: str, kind: str, query: str):
        with DatabaseUnitOfWork(self.database, read_only=True) as uow:
            return self._request(uow, operation_id, user_id, kind, query)

    def request_plans(self, operation_id: str, user_id: str, kind: str, query: str):
        with DatabaseUnitOfWork(self.database, read_only=True) as uow:
            row = self._request(uow, operation_id, user_id, kind, query)
            if row is None:
                return None
            return self._plans_in_uow(uow, self._instances(row, user_id, kind))

    def saved_plan(self, user_id, activity_key, kind, keys):
        with DatabaseUnitOfWork(self.database, read_only=True) as uow:
            return self.saved_plan_in_uow(uow, user_id, activity_key, kind, keys)

    @classmethod
    def saved_plan_in_uow(cls, uow, user_id, activity_key, kind, keys):
        cls._keys(kind, keys)
        identity = (str(user_id), activity_key, kind, encoded(keys))
        row = uow.query_one(
            "SELECT plan_json FROM activity_fixed_claim_plans "
            "WHERE user_id=? AND activity_key=? AND kind=? AND instance_key=?", identity,
        )
        return cls._read_plan(row["plan_json"], identity) if row else None

    @classmethod
    def _read_plan(cls, payload, identity):
        plan = decoded(payload, "activity_claim_plan_unreadable", "plan_json")
        if not isinstance(plan, dict):
            refuse("activity_claim_plan_unreadable", "活动奖励计划不是有效对象。", "plan_json")
        cls._validate_plan(identity[0], identity[2], plan)
        if cls._identity(identity[0], plan) != tuple(identity):
            refuse("activity_claim_identity_invalid", "保存的奖励计划与实际实例不一致。", "keys")
        return plan

    @staticmethod
    def _identity(user_id, plan):
        return (str(user_id), plan["activity_key"], plan["kind"], encoded(plan["keys"]))

    @staticmethod
    def _keys(kind, keys):
        if (kind not in _PLAN_KEY_COUNTS or not isinstance(keys, list)
                or len(keys) != _PLAN_KEY_COUNTS[kind]):
            refuse("activity_claim_identity_invalid", "奖励计划中的实例标识无效。", "keys")
        if kind == "pass":
            if isinstance(keys[0], bool) or not isinstance(keys[0], int) or keys[0] <= 0:
                refuse("activity_claim_identity_invalid", "战令奖励等级标识无效。", "keys")
        elif any(not isinstance(key, str) or not key.strip() for key in keys):
            refuse("activity_claim_identity_invalid", "奖励计划中的实例标识无效。", "keys")

    @staticmethod
    def _fingerprint(plan):
        rules = {key: plan[key] for key in ("kind", "activity_key", "keys", "max_goods_num")}
        if plan["kind"] in {"stage", "rank"}:
            rules.update(reward_text=plan["reward_text"], rewards=plan["rewards"])
        else:
            rules["request"] = {key: value for key, value in plan["request"].items()
                                if key not in {"user_id", "current_level", "activity_key", "max_goods_num"}}
        return hashlib.sha256(encoded(rules).encode()).hexdigest()

    @classmethod
    def _validate_plan(cls, user_id, kind, plan):
        if not isinstance(plan, dict) or plan.get("kind") != kind or kind not in _PLAN_KEY_COUNTS:
            refuse("activity_claim_identity_invalid", "奖励计划类型与当前请求不一致。", "kind")
        activity_key = plan.get("activity_key")
        keys = plan.get("keys")
        evidence = plan.get("evidence")
        if (not isinstance(activity_key, str) or not activity_key
                or not isinstance(evidence, dict) or evidence.get("user_id") != str(user_id)
                or ("user_id" in plan and plan["user_id"] != str(user_id))):
            refuse("activity_claim_identity_invalid", "奖励计划的角色或活动标识不一致。", "actor")
        cls._keys(kind, keys)
        plan_integer(plan.get("max_goods_num"), "max_goods_num")
        version = plan.get("plan_version", 0)
        if isinstance(version, bool) or not isinstance(version, int) or version not in {0, 1}:
            invalid_plan("plan_version")
        if kind in {"stage", "rank"}:
            plan_text(plan.get("label"), "label")
            plan_text(plan.get("reward_text"), "reward_text")
            validate_rewards(plan.get("rewards"))
            if kind == "stage":
                window = evidence.get("window")
                if (not isinstance(window, (list, tuple)) or len(window) != 2
                        or any(bound is not None and not isinstance(bound, str) for bound in window)):
                    invalid_plan("evidence.window")
            else:
                plan_text(evidence.get("source"), "evidence.source")
                position = plan_integer(evidence.get("position"), "evidence.position", 1)
                tiers = evidence.get("tiers")
                if not isinstance(tiers, list) or not tiers:
                    invalid_plan("evidence.tiers")
                matched = False
                for tier in tiers:
                    if not isinstance(tier, dict):
                        invalid_plan("evidence.tiers")
                    low = plan_integer(tier.get("rank_min"), "evidence.tiers.rank_min", 1)
                    high = plan_integer(tier.get("rank_max"), "evidence.tiers.rank_max", low)
                    matched |= tier.get("key") == keys[1] and low <= position <= high
                if not matched:
                    invalid_plan("evidence.position")
        else:
            request = plan.get("request")
            if not isinstance(request, dict):
                invalid_plan("request")
            for field in ("user_id", "activity_key", "max_goods_num"):
                if field in request and request[field] != plan.get(field, user_id if field == "user_id" else None):
                    invalid_plan("request." + field)
            name = {"task": "tasks", "pass": "rewards", "boss_milestone": "milestones", "boss_rank": "tiers"}[kind]
            rows = request.get(name)
            if not isinstance(rows, list) or len(rows) != 1:
                invalid_plan("request." + name)
            row = rows[0]
            if kind == "task":
                if not isinstance(row, (list, tuple)) or len(row) != 7:
                    invalid_plan("request.tasks")
                key, scope, period, target, text, rewards, label = row
                if [scope, period, key] != keys:
                    invalid_plan("request.tasks.keys")
                required = plan_integer(target, "request.tasks.target", 1)
                if (plan_integer(evidence.get("target"), "evidence.target", 1) != required
                        or plan_integer(evidence.get("progress"), "evidence.progress") < required):
                    invalid_plan("evidence.progress")
                plan_text(text, "request.tasks.reward")
                plan_text(label, "request.tasks.name")
                validate_rewards(rewards, "request.tasks.rewards")
            else:
                if not isinstance(row, dict):
                    invalid_plan("request." + name)
                plan_text(row.get("name"), "request." + name + ".name")
                plan_text(row.get("reward"), "request." + name + ".reward")
                validate_rewards(row.get("reward_items"), "request." + name + ".reward_items")
                if kind == "pass":
                    if row.get("level") != keys[0]:
                        invalid_plan("request.rewards.level")
                    plan_integer(request.get("current_level"), "request.current_level", keys[0])
                    plan_integer(evidence.get("total_exp"), "evidence.total_exp")
                elif kind == "boss_milestone":
                    if row.get("key") != keys[0] or evidence.get("unlocked") is not True:
                        invalid_plan("evidence.unlocked")
                else:
                    low = plan_integer(row.get("rank_min"), "request.tiers.rank_min", 1)
                    high = plan_integer(row.get("rank_max"), "request.tiers.rank_max", low)
                    rank = plan_integer(evidence.get("rank"), "evidence.rank", 1)
                    if keys[0] != f"{low}-{high}" or not low <= rank <= high:
                        invalid_plan("evidence.rank")
        if version == 1 and plan.get("config_fingerprint") != cls._fingerprint(plan):
            invalid_plan("config_fingerprint")

    def _freeze_in_uow(self, uow, user_id, kind, plans):
        saved_plans = []
        seen = set()
        for plan in plans:
            if not isinstance(plan, dict):
                invalid_plan("plan")
            if plan.get("kind") != kind or plan.get("user_id", user_id) != user_id:
                refuse("activity_claim_identity_invalid", "活动奖励实例身份不一致。", "actor")
            plan_text(plan.get("activity_key"), "activity_key")
            self._keys(kind, plan.get("keys"))
            identity = self._identity(user_id, plan)
            if identity in seen:
                raise ValueError("duplicate activity claim instance")
            seen.add(identity)
            existing = uow.query_one(
                "SELECT plan_json FROM activity_fixed_claim_plans "
                "WHERE user_id=? AND activity_key=? AND kind=? AND instance_key=?", identity,
            )
            if existing is None:
                self._validate_plan(user_id, kind, plan)
                plan = dict(plan)
                plan["plan_version"] = 1
                plan["config_fingerprint"] = self._fingerprint(plan)
                payload = encoded(plan)
                write_required(uow.execute(
                    "INSERT INTO activity_fixed_claim_plans"
                    "(user_id,activity_key,kind,instance_key,plan_json) VALUES(?,?,?,?,?)",
                    (*identity, payload),
                ), "plan")
            else:
                payload = existing["plan_json"]
                self._read_plan(payload, identity)
            saved_plans.append((identity, payload))
        self._verify_plans(uow, saved_plans)
        return saved_plans

    @staticmethod
    def _verify_plans(uow, saved_plans):
        for identity, expected in saved_plans:
            saved = uow.query_one(
                "SELECT plan_json FROM activity_fixed_claim_plans "
                "WHERE user_id=? AND activity_key=? AND kind=? AND instance_key=?", identity,
            )
            if saved is None or saved["plan_json"] != expected:
                write_failed("plan")

    def freeze_plans(self, user_id: str, kind: str, plans: list[dict]) -> tuple[dict, ...]:
        if not user_id or kind not in _PLAN_KEY_COUNTS:
            raise ValueError("a fixed claim actor and kind are required")
        if not plans:
            return ()
        with DatabaseUnitOfWork(self.database, immediate=True) as uow:
            saved = self._freeze_in_uow(uow, user_id, kind, plans)
            return tuple(json.loads(payload) for _, payload in saved)

    def prepare(self, operation_id: str, user_id: str, kind: str, query: str, plans: list[dict]) -> None:
        if not operation_id or not user_id or kind not in _PLAN_KEY_COUNTS or not plans:
            raise ValueError("a fixed activity claim request is required")
        with DatabaseUnitOfWork(self.database, immediate=True) as uow:
            previous = self._request(uow, operation_id, user_id, kind, query)
            if previous is not None:
                identities = [self._identity(user_id, plan) for plan in plans]
                if previous["instances_json"] != encoded(identities):
                    raise OperationConflictError(operation_id, f"activity.{kind}.claim")
                return
            saved_plans = self._freeze_in_uow(uow, user_id, kind, plans)
            identities = [identity for identity, _ in saved_plans]
            payload = encoded(identities)
            write_required(uow.execute(
                "INSERT INTO activity_fixed_claim_requests(operation_id,user_id,kind,query,instances_json) "
                "VALUES(?,?,?,?,?)", (operation_id, user_id, kind, query, payload),
            ), "request")
            saved = self._request(uow, operation_id, user_id, kind, query)
            if saved is None or saved["instances_json"] != payload:
                write_failed("request")
            self._verify_plans(uow, saved_plans)

    @staticmethod
    def _claim_spec(plan):
        if plan["kind"] == "stage" and len(plan["keys"]) == 1:
            return "activity_stage_claim", "stage_key=?", "stage_key"
        if plan["kind"] == "rank" and len(plan["keys"]) == 2:
            return "activity_rank_claim", "board_key=? AND tier_key=?", "board_key,tier_key"
        raise ValueError("invalid fixed claim plan")

    @staticmethod
    def _item_row(uow, user_id, item_id):
        rows = uow.query_all(
            "SELECT goods_num,bind_num,goods_name,goods_type FROM back WHERE user_id=? AND goods_id=?",
            (user_id, item_id),
        )
        if len(rows) > 1:
            refuse("activity_reward_inventory_duplicate", "该奖励物品存在重复背包记录，暂不能领取。", f"item:{item_id}")
        if not rows:
            return None
        row = rows[0]
        for field in ("goods_num", "bind_num"):
            row[field] = require_exact_integer(row[field] or 0, field=field, subject=f"item:{item_id}")
        if not 0 <= row["bind_num"] <= row["goods_num"]:
            refuse("activity_reward_inventory_invalid", "该奖励物品的数量或绑定数量异常，暂不能领取。", f"item:{item_id}")
        return row

    def settle(self, operation_id: str, user_id: str, kind: str, query: str,
               validate: Callable[[DatabaseUnitOfWork, dict], None], timestamp: str) -> dict:
        with DatabaseUnitOfWork(self.database, immediate=True) as uow:
            request = self._request(uow, operation_id, user_id, kind, query)
            if request is None:
                raise RuntimeError("activity fixed claim request is missing")
            if request["result_json"]:
                result = self._receipt(request["result_json"], aggregate=True)
                for identity in self._instances(request, user_id, kind):
                    keys = decoded(identity[3], "activity_claim_request_unreadable", "request.keys")
                    table, where, _ = self._claim_spec({"kind": kind, "keys": keys})
                    if uow.query_one(f"SELECT 1 FROM {table} WHERE activity_key=? AND user_id=? AND {where}",
                                     (identity[1], user_id, *keys)) is None:
                        refuse("activity_claim_receipt_unreadable", "领奖回执缺少对应实例的结算记录。", "receipt.claim")
                return result
            instances = self._instances(request, user_id, kind)
            pending, results, checks, original_plans = [], [], [], []
            for identity in instances:
                if identity[0] != user_id or identity[2] != kind:
                    raise RuntimeError("activity fixed claim request identity is invalid")
                row = uow.query_one(
                    "SELECT plan_json,result_json FROM activity_fixed_claim_plans "
                    "WHERE user_id=? AND activity_key=? AND kind=? AND instance_key=?", identity,
                )
                if row is None:
                    raise RuntimeError("activity fixed reward plan is missing")
                plan = self._read_plan(row["plan_json"], identity)
                original_plans.append((identity, row["plan_json"]))
                table, where, columns = self._claim_spec(plan)
                claim_key = (plan["activity_key"], user_id, *plan["keys"])
                previous = uow.query_one(
                    f"SELECT reward FROM {table} WHERE activity_key=? AND user_id=? AND {where}", claim_key,
                )
                if row["result_json"]:
                    result = self._receipt(row["result_json"])
                    if (previous is None or (result["status"] == "applied"
                            and (result["rewards"] != plan["rewards"] or result["reward_text"] != plan["reward_text"]))):
                        refuse("activity_claim_receipt_unreadable", "奖励回执与原计划或结算记录不一致。", "receipt.claim")
                    results.append(result)
                    continue
                if previous is not None:
                    results.append({"status": "already_claimed", "label": plan["label"], "rewards": []})
                    continue
                validate(uow, plan)
                pending.append((identity, row["plan_json"], plan, table, where, columns, claim_key))

            # Preflight the whole request; no row may be partly delivered.
            stone, items = 0, {}
            for _, _, plan, *_ in pending:
                for reward in plan["rewards"]:
                    amount = require_exact_integer(reward["quantity"], field="reward_quantity", subject="reward")
                    if amount <= 0:
                        raise ValueError("reward quantities must be positive")
                    if reward["type"] == "stone":
                        stone += amount
                        continue
                    key = int(reward["id"])
                    old = items.get(key)
                    metadata = reward["name"], reward["type"]
                    if old and (old["name"], old["type"]) != metadata:
                        refuse("activity_reward_item_conflict", "奖励中同一物品的定义不一致，请联系管理员检查奖励配置。", f"item:{key}")
                    item = items.setdefault(key, {**reward, "quantity": 0, "limit": plan["max_goods_num"]})
                    item["quantity"] += amount
                    item["limit"] = min(item["limit"], plan["max_goods_num"])
            users = uow.query_all("SELECT stone FROM user_xiuxian WHERE user_id=?", (user_id,)) if pending else []
            if pending and len(users) != 1:
                refuse("activity_reward_user_missing" if not users else "activity_reward_user_duplicate",
                       "角色不存在。" if not users else "角色存在重复资产记录，暂不能领取奖励。")
            original_stone = users[0]["stone"] if users else None
            expected_stone = (require_exact_integer(original_stone, field="stone", subject="actor") + stone) if stone else original_stone
            expected_items = {}
            for key, item in items.items():
                before = self._item_row(uow, user_id, key) or {"goods_num": 0, "bind_num": 0}
                total = before["goods_num"] + item["quantity"]
                if total > item["limit"]:
                    refuse("inventory_full", f"{item['name']}超过背包数量上限，本次奖励未领取。", f"item:{key}")
                expected_items[key] = dict(goods_num=total, bind_num=before["bind_num"] + item["quantity"],
                                           goods_name=item["name"], goods_type=item["type"])
            if stone:
                write_required(uow.execute(
                    "UPDATE user_xiuxian SET stone=xiuxian_int_store(?,'stone','actor') WHERE user_id=?",
                    (bind_sqlite_param(expected_stone, exact=True), user_id),
                ), "stone")
            for key, item in items.items():
                result = self.inventory.grant(user_id, key, item["name"], item["type"], item["quantity"],
                                              bind_flag=1, max_goods_num=item["limit"], require_full=True, uow=uow)
                if not result.succeeded or result.applied != item["quantity"]:
                    write_failed("item")
            for identity, payload, plan, table, where, columns, claim_key in pending:
                reward_text = plan["reward_text"]
                write_required(uow.execute(
                    f"INSERT INTO {table}(activity_key,user_id,{columns},reward,create_time) "
                    f"VALUES({','.join('?' for _ in range(len(claim_key) + 2))})",
                    (*claim_key, reward_text, timestamp),
                ), "claim")
                result = {"status": "applied", "operation_id": operation_id,
                          "label": plan["label"], "rewards": plan["rewards"],
                          "reward_text": reward_text}
                receipt = encoded(result)
                write_required(uow.execute(
                    "UPDATE activity_fixed_claim_plans SET result_json=? "
                    "WHERE user_id=? AND activity_key=? AND kind=? AND instance_key=? AND result_json=''",
                    (receipt, *identity),
                ), "receipt")
                results.append(result)
                checks.append((identity, payload, receipt, table, where, claim_key, reward_text))
            result = {"results": results, "status": "applied" if any(r["status"] == "applied" for r in results) else "already_claimed"}
            receipt = encoded(result)
            write_required(uow.execute(
                "UPDATE activity_fixed_claim_requests SET result_json=? WHERE operation_id=? AND result_json=''",
                (receipt, operation_id),
            ), "receipt")
            # Verify after every statement, including triggers on claims/receipts.
            if pending:
                saved = uow.query_all("SELECT stone FROM user_xiuxian WHERE user_id=?", (user_id,))
                if len(saved) != 1:
                    write_failed("stone")
                actual = require_exact_integer(saved[0]["stone"], field="stone", subject="actor") if stone else saved[0]["stone"]
                if actual != expected_stone or (not stone and type(actual) is not type(expected_stone)):
                    write_failed("stone")
            for key, expected in expected_items.items():
                if self._item_row(uow, user_id, key) != expected:
                    write_failed("item")
            for identity, payload, result_json, table, where, key, reward in checks:
                saved = uow.query_one(f"SELECT reward FROM {table} WHERE activity_key=? AND user_id=? AND {where}", key)
                if saved is None or saved["reward"] != reward:
                    write_failed("claim")
                saved = uow.query_one(
                    "SELECT plan_json,result_json FROM activity_fixed_claim_plans "
                    "WHERE user_id=? AND activity_key=? AND kind=? AND instance_key=?", identity,
                )
                if saved is None or saved != {"plan_json": payload, "result_json": result_json}:
                    write_failed("receipt")
            for identity, payload in original_plans:
                saved = uow.query_one(
                    "SELECT plan_json FROM activity_fixed_claim_plans "
                    "WHERE user_id=? AND activity_key=? AND kind=? AND instance_key=?", identity,
                )
                if saved is None or saved["plan_json"] != payload:
                    write_failed("plan")
            saved = self._request(uow, operation_id, user_id, kind, query)
            if saved is None or saved["result_json"] != receipt or saved["instances_json"] != request["instances_json"]:
                write_failed("receipt")
            return result
