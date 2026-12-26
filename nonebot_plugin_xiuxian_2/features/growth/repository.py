from __future__ import annotations

import json
from dataclasses import asdict

from ...core.numeric import require_exact_integer
from ...core.result import OperationOutcome
from ...infrastructure.database import DatabaseUnitOfWork, OperationLedger
from ...infrastructure.database.ledger import request_hash
from .domain import BASIC, CATALOG, OPTIONAL, VERSION, GrowthClaimResult, reject


ACTION = "growth.claim"


def encode(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)


def require_write(cursor, subject):
    if cursor.rowcount != 1:
        reject("growth_write_rejected", subject)


def claim_result(row, *, replayed=False):
    try:
        result = GrowthClaimResult(**json.loads(row["result_json"]))
        reward = json.loads(row["reward_json"])
    except (TypeError, ValueError, KeyError):
        reject("growth_receipt_invalid", "receipt")
    if (result.state != "applied" or result.goal_key != row["goal_key"] or result.operation_id != row["operation_id"]
            or row["definition_version"] != VERSION or result.goal_key not in CATALOG
            or reward != {"stone": result.reward_text}):
        reject("growth_receipt_invalid", "receipt")
    return result.replay() if replayed else result


def ledger_outcome(record):
    if record is None:
        return None
    try:
        outcome = record.outcome()
        result = GrowthClaimResult(**outcome.data) if outcome is not None else None
    except (TypeError, ValueError, KeyError, AttributeError):
        reject("growth_receipt_invalid", "ledger")
    if outcome is None:
        if record.status != "started":
            reject("growth_receipt_invalid", "ledger")
        return None
    if (outcome.status not in ("applied", "rejected") or record.status != outcome.status
            or outcome.operation_id != record.operation_id or outcome.action != ACTION
            or result.state != outcome.status or result.goal_key not in CATALOG
            or (result.state == "rejected" and (not result.reason or result.operation_id != record.operation_id))):
        reject("growth_receipt_invalid", "ledger")
    return outcome


class GrowthRepository:
    def __init__(self, player_database, game_database, *, clock):
        self.player_database, self.game_database = str(player_database), str(game_database)
        self.clock = clock
        self.ledger = OperationLedger(clock=clock)

    def prepare_reward(self, actor, operation_id, key, reward):
        with DatabaseUnitOfWork(self.game_database, immediate=True, require_exists=True) as unit:
            row = unit.query_one("SELECT * FROM growth_claim_plans WHERE operation_id=?", (operation_id,))
            identity = (actor.namespace, actor.user_id, key, VERSION)
            if row is not None:
                if tuple(row[field] for field in ("namespace", "user_id", "goal_key", "definition_version")) != identity:
                    reject("operation_conflict", "goal")
                saved = require_exact_integer(row["reward_text"], field="stone", subject="plan")
                if saved < 0:
                    reject("growth_receipt_invalid", "plan")
                return saved
            if type(reward) is not int or reward < 0:
                reject("growth_configuration_invalid", "reward")
            require_write(unit.execute("INSERT INTO growth_claim_plans VALUES(?,?,?,?,?,?)",
                                       (operation_id, *identity, str(reward))), "plan")
            return reward

    def player_status(self, user_id):
        with DatabaseUnitOfWork(self.player_database, read_only=True, require_exists=True) as unit:
            profile = unit.query_one("SELECT * FROM growth_profiles WHERE user_id=?", (user_id,))
            progress = unit.query_all("SELECT goal_key,amount FROM growth_progress WHERE user_id=?", (user_id,)) if profile else ()
        return profile, {row["goal_key"]: row["amount"] for row in progress}

    def claims(self, user_id):
        with DatabaseUnitOfWork(self.game_database, read_only=True, require_exists=True) as unit:
            return self.claims_in_unit(unit, user_id)

    def claims_in_unit(self, unit, user_id):
        rows = unit.query_all("SELECT * FROM growth_claims WHERE user_id=? ORDER BY claimed_at,goal_key LIMIT 9", (user_id,))
        for row in rows:
            self.verify_claim(unit, row)
        return rows

    def verify_claim(self, unit, row):
        result = claim_result(row)
        receipt = self.ledger.get(unit, row["operation_id"], ACTION)
        outcome = ledger_outcome(receipt)
        if outcome is None or not outcome.ok or outcome.data != asdict(result):
            reject("growth_receipt_invalid", "ledger")
        before = require_exact_integer(result.before_text, field="stone", subject="receipt")
        after = require_exact_integer(result.after_text, field="stone", subject="receipt")
        reward = require_exact_integer(result.reward_text, field="stone", subject="receipt")
        if reward < 0 or after != before + reward:
            reject("growth_receipt_invalid", "stone")
        return result

    def replay(self, actor, operation_id, key):
        if not isinstance(operation_id, str) or not operation_id.strip():
            reject("operation_invalid", "operation")
        payload = dict(namespace=actor.namespace, user_id=actor.user_id, goal_key=key)
        with DatabaseUnitOfWork(self.game_database, immediate=True, require_exists=True) as unit:
            record = self.ledger.get(unit, operation_id, ACTION)
            outcome = None
            if record:
                if record.request_hash != request_hash(payload):
                    reject("operation_conflict", "goal")
                outcome = ledger_outcome(record)
                if outcome is not None:
                    result = GrowthClaimResult(**outcome.data)
                    if result.goal_key != key or result.state not in ("applied", "rejected"):
                        reject("growth_receipt_invalid", "ledger")
                    if result.state == "rejected":
                        return result.replay()
            row = unit.query_one("SELECT * FROM growth_claims WHERE user_id=? AND goal_key=?", (actor.user_id, key))
            if row:
                original = self.verify_claim(unit, row)
                if outcome is None:
                    self.ledger.begin(unit, operation_id, ACTION, payload)
                    self.ledger.finish(unit, OperationOutcome.applied(operation_id, ACTION, data=asdict(original), audit_category="growth"))
                elif outcome.data != asdict(original):
                    reject("growth_receipt_invalid", "ledger")
                return original.replay()
            if outcome is not None:
                reject("growth_receipt_invalid", "claim")

    @staticmethod
    def blocked(key, claimed, progress):
        # New-user friendly: basic rewards can be claimed in ANY order once completed
        # (new users do tasks at their own pace and should never be told "先领前面的" for basic goals).
        # Optional gameplay goals unlock after all 4 basic rewards are claimed (or after finishing 4 basics).
        basics_done = all(prior in claimed for prior in BASIC)
        basics_done_any_way = len(claimed & set(BASIC)) >= 4
        if key in OPTIONAL and not (basics_done or basics_done_any_way):
            missing = next((prior for prior in BASIC if prior not in claimed), BASIC[0])
            return "growth_prerequisite_missing", missing
        optional_count = sum(prior in claimed for prior in OPTIONAL)
        if key in OPTIONAL and optional_count >= 2:
            return "growth_optional_limit", key
        if key == "graduation":
            return ("growth_graduation_incomplete", key) if optional_count < 2 else ("", "")
        if progress.get(key, 0) < CATALOG[key].target:
            return "growth_goal_incomplete", key
        return "", ""

    def claim(self, actor, operation_id, key, progress, *, initialized, enabled, reward):
        payload = dict(namespace=actor.namespace, user_id=actor.user_id, goal_key=key)
        with DatabaseUnitOfWork(self.game_database, immediate=True, require_exists=True) as unit:
            record = self.ledger.begin(unit, operation_id, ACTION, payload)
            outcome = ledger_outcome(record)
            if outcome is not None:
                return GrowthClaimResult(**outcome.data).replay()
            reservation = self.ledger.get(unit, operation_id, ACTION)
            if reservation is None or reservation.request_hash != request_hash(payload):
                reject("growth_write_rejected", "ledger")
            prior = unit.query_one("SELECT * FROM growth_claims WHERE user_id=? AND goal_key=?", (actor.user_id, key))
            if prior:
                original = self.verify_claim(unit, prior)
                self.ledger.finish(unit, OperationOutcome.applied(operation_id, ACTION, data=asdict(original), audit_category="growth"))
                return original.replay()
            claimed = {row["goal_key"] for row in self.claims_in_unit(unit, actor.user_id)}
            reason, subject = self.blocked(key, claimed, progress)
            if not enabled:
                reason, subject = "growth_disabled", "growth"
            elif not initialized:
                reason, subject = "growth_not_initialized", "growth"
            if reason:
                result = GrowthClaimResult(operation_id, key, "rejected", reason=reason, subject=subject)
                self.ledger.finish(unit, OperationOutcome.rejected(operation_id, ACTION, reason, code=reason,
                                                                  data=asdict(result), audit_category="growth"))
                return result
            users = unit.query_all("SELECT stone FROM user_xiuxian WHERE user_id=?", (actor.user_id,))
            if len(users) != 1:
                reject("user_missing" if not users else "actor_profile_conflict", "actor")
            before = require_exact_integer(users[0]["stone"], field="stone", subject="actor")
            if before < 0:
                reject("stone_negative_balance", "actor")
            after = before + reward
            require_write(unit.execute("UPDATE user_xiuxian SET stone=xiuxian_int_store(?) WHERE user_id=?",
                                       (str(after), actor.user_id)), "stone")
            saved = unit.query_one("SELECT stone FROM user_xiuxian WHERE user_id=?", (actor.user_id,))
            if saved is None or require_exact_integer(saved["stone"], field="stone", subject="actor") != after:
                reject("growth_write_rejected", "stone")
            result = GrowthClaimResult(operation_id, key, "applied", str(reward), str(before), str(after))
            now = self.clock.now().isoformat()
            require_write(unit.execute("INSERT INTO growth_claims(user_id,goal_key,operation_id,definition_version,reward_json,"
                                       "status,result_json,claimed_at) VALUES(?,?,?,?,?,'applied',?,?)",
                                       (actor.user_id, key, operation_id, VERSION, encode({"stone": str(reward)}), encode(asdict(result)), now)), "claim")
            require_write(unit.execute("INSERT INTO economy_log(user_id,source,action,stone_delta,detail,trace_id,event_id,created_at) "
                                       "VALUES(?,'growth','claim',xiuxian_int_store(?),?,?,?,?)",
                                       (actor.user_id, str(reward), encode({"goal_key": key}), operation_id, f"growth:{actor.user_id}:{key}", now)), "economy_log")
            self.ledger.finish(unit, OperationOutcome.applied(operation_id, ACTION, data=asdict(result),
                               before={"stone": str(before)}, after={"stone": str(after)}, granted={"stone": str(reward)},
                               audit_category="growth", occurred_at=now))
            row = unit.query_one("SELECT * FROM growth_claims WHERE user_id=? AND goal_key=?", (actor.user_id, key))
            if row is None or self.verify_claim(unit, row) != result:
                reject("growth_write_rejected", "claim")
            return result
