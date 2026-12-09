from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timedelta
from hashlib import sha256
from typing import Any, Mapping, Sequence

from ...core.errors import DomainError
from .domain import DailyActor, encode
from .history_evidence import BUSINESS_ZONE, PROJECT_TASKS, RecoveryRule

RECOVERY_ACTION = "daily.recover"
CONFIRM_ACTION = "daily.recovery.confirm"


def reject(reason: str, subject: str = "preview", **details) -> None:
    raise DomainError(reason, "daily recovery rejected", {**details, "reason": reason, "subject": subject})


def amount(text: Any) -> int:
    if (type(text) is not str or not text.isascii() or not text.isdecimal()
            or len(text) > 1024 or text != str(int(text))):
        raise ValueError("recovery amounts must be canonical non-negative decimal strings")
    return int(text)


def yesterday(now: int) -> str:
    return (datetime.fromtimestamp(now, BUSINESS_ZONE).date() - timedelta(days=1)).isoformat()


def rule_fingerprint(rule: RecoveryRule, preview_seconds: int) -> str:
    if type(preview_seconds) is not int or not 1 <= preview_seconds <= 300:
        raise ValueError("recovery preview lifetime must be from 1 to 300 seconds")
    return sha256(encode({"rule": rule.snapshot(), "preview_seconds": preview_seconds}).encode()).hexdigest()


def selection(keys: str | Sequence[str]) -> tuple[str, ...]:
    if keys == "all":
        return tuple(PROJECT_TASKS)
    values = (keys,) if isinstance(keys, str) else tuple(keys)
    if not values or any(type(key) is not str or key not in PROJECT_TASKS for key in values):
        raise ValueError("select one to three registered recovery projects")
    return tuple(key for key in PROJECT_TASKS if key in values)


def validate_plan(plan: Mapping) -> dict:
    value = dict(plan)
    items = value["projects"]
    if not isinstance(items, list) or not 1 <= len(items) <= 3:
        raise ValueError("a recovery plan requires one to three projects")
    keys = [item["project_key"] for item in items]
    if tuple(keys) != selection(keys) or not value["rules_fingerprint"]:
        raise ValueError("recovery projects must be unique and in canonical order")
    if datetime.fromisoformat(value["period"]).date().isoformat() != value["period"]:
        raise ValueError("a recovery plan requires a business date")
    for item in items:
        if (item["task_key"] != PROJECT_TASKS[item["project_key"]] or item["period"] != value["period"]
                or not item["rule_version"] or type(item["snapshot_revision"]) is not int
                or item["snapshot_revision"] < 1 or item["eligibility"] != "true"
                or type(item["target"]) is not int or item["target"] < 1
                or type(item["progress"]) is not int or not 0 <= item["progress"] < item["target"]
                or type(item["claimed"]) is not int or item["claimed"] != 0):
            raise ValueError("invalid frozen recovery evidence")
        rule = item["recovery_rule"]
        if (type(rule["rate_bp"]) is not int or not 0 <= rule["rate_bp"] <= 10000
                or not isinstance(rule["version"], str) or not rule["version"]
                or amount(item["cost_text"]) != amount(rule["cost_text"])
                or amount(item["reward_text"]) != amount(rule["base_stone_text"]) * rule["rate_bp"] // 10000):
            raise ValueError("recovery amounts differ from their frozen rule")
    if (amount(value["cost_text"]) != sum(amount(item["cost_text"]) for item in items)
            or amount(value["reward_text"]) != sum(amount(item["reward_text"]) for item in items)):
        raise ValueError("recovery totals differ from their frozen projects")
    encode(value)
    return value


@dataclass(frozen=True)
class RecoveryFailure:
    project_key: str
    reason: str
    subject: str
    details: Mapping[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class RecoveryPreview:
    actor: DailyActor
    token: str
    period: str
    state: str
    expires_at: int
    plan: Mapping[str, Any] = field(default_factory=dict)
    failures: tuple[RecoveryFailure, ...] = ()
    operation_id: str = ""


@dataclass(frozen=True)
class RecoveryOperation:
    operation_id: str
    actor: DailyActor
    preview_token: str
    state: str
    plan: Mapping[str, Any]
    data: Mapping[str, Any]
    reason: str = ""
    subject: str = ""
    last_error: str = ""
    release_pending: bool = False
    next_retry_at: int = 0
    attempts: int = 0
