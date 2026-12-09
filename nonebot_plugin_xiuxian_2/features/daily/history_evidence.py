from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from hashlib import sha256
import json
import sqlite3
from pathlib import Path
from zoneinfo import ZoneInfo

from ...core.errors import DomainError
from ...infrastructure.database import DatabaseUnitOfWork
from ..map.eligibility import map_mission_eligibility
from ..sect.eligibility import sect_task_eligibility
from ..work.eligibility import work_eligibility
from .domain import encode

PROJECT_TASKS = {
    "work": "daily_work",
    "sect_task": "daily_sect_task_complete",
    "map_mission": "daily_map_mission_complete",
}
BUSINESS_ZONE = ZoneInfo("Asia/Shanghai")
SOURCE_KEYS = frozenset({"sign_in", "work", "sect_task", "map_mission"})


def business_moment(value: datetime | str) -> datetime:
    moment = datetime.fromisoformat(value) if isinstance(value, str) else value
    if not isinstance(moment, datetime) or moment.tzinfo is None or moment.utcoffset() is None:
        raise ValueError("daily evidence requires a timezone-aware source time")
    return moment.astimezone(BUSINESS_ZONE)


def _integer(value, *, nullable=False):
    if nullable and value is None:
        return None
    if type(value) is not int or value < 0:
        raise ValueError("daily evidence requires a non-negative integer")
    return value


def task_facts(progress_json, claimed_json, task_key: str, target: int):
    try:
        progress = json.loads(progress_json)
        claimed = json.loads(claimed_json)
        if not isinstance(progress, dict) or not isinstance(claimed, list) or any(type(key) is not str for key in claimed):
            return None, None
        amount = _integer(progress.get(task_key, 0))
        return min(amount, target), int(task_key in claimed)
    except (TypeError, ValueError):
        return None, None


@dataclass(frozen=True)
class RecoveryRule:
    base_stone: int = 10000
    rate_bp: int = 6000
    cost: int = 2000
    version: str = "recovery_v1"

    def snapshot(self):
        _integer(self.base_stone)
        _integer(self.cost)
        if _integer(self.rate_bp) > 10000 or not self.version:
            raise ValueError("invalid daily recovery rule")
        return {"version": self.version, "base_stone_text": str(self.base_stone),
                "rate_bp": self.rate_bp, "cost_text": str(self.cost)}


def recovery_rule(settings=None) -> RecoveryRule:
    settings = settings if settings is not None else {}
    rule = RecoveryRule(base_stone=settings.get("daily_recovery_base_stone", 10000),
                        rate_bp=settings.get("daily_recovery_rate_bp", 6000),
                        cost=settings.get("daily_recovery_cost", 2000))
    rule.snapshot()
    return rule


def validate_evidence(raw: Mapping) -> dict:
    try:
        value = json.loads(encode(dict(raw)))
        if type(value["schema_version"]) is not int or value["schema_version"] != 1:
            raise ValueError("unsupported evidence version")
        for key in ("source_key", "source_operation_id", "user_id", "namespace"):
            if type(value[key]) is not str or not value[key].strip():
                raise ValueError(f"invalid evidence {key}")
        if value["source_key"] not in SOURCE_KEYS:
            raise ValueError("unknown daily evidence source")
        if type(value["scene"]) is not str:
            raise ValueError("invalid evidence scene")
        moment = business_moment(value["occurred_at"])
        if value["period"] != moment.date().isoformat():
            raise ValueError("evidence period does not match source time")
        value["occurred_at"] = moment.isoformat()
        projects = value["projects"]
        if (not isinstance(projects, list) or any(not isinstance(p, dict) for p in projects)
                or [p["project_key"] for p in projects] != list(PROJECT_TASKS)):
            raise ValueError("evidence requires the three ordered projects")
        for project in projects:
            if project["task_key"] != PROJECT_TASKS[project["project_key"]]:
                raise ValueError("invalid project task key")
            if project["eligibility"] not in ("unknown", "false", "true"):
                raise ValueError("invalid eligibility")
            for key in ("reason", "subject", "rule_version"):
                if type(project[key]) is not str:
                    raise ValueError(f"invalid project {key}")
            if not project["rule_version"] or business_moment(project["checked_at"]) != moment:
                raise ValueError("invalid rule version or original check time")
            project["checked_at"] = moment.isoformat()
            target = _integer(project["target"])
            progress = _integer(project["progress"], nullable=True)
            claimed = _integer(project["claimed"], nullable=True)
            if target < 1 or (progress is not None and progress > target) or claimed not in (None, 0, 1):
                raise ValueError("invalid task facts")
            reward = project["normal_reward"]
            if not isinstance(reward, dict) or set(reward) != {"items"} or not isinstance(reward["items"], list):
                raise ValueError("invalid task rewards")
            item_ids = set()
            for item in reward["items"]:
                if not isinstance(item, dict) or set(item) != {"id", "amount"}:
                    raise ValueError("invalid task reward item")
                item_id, amount = _integer(item["id"]), _integer(item["amount"])
                if item_id < 1 or amount < 1 or item_id in item_ids:
                    raise ValueError("invalid or duplicate task reward item")
                item_ids.add(item_id)
            rule = project["recovery_rule"]
            for key in ("base_stone_text", "cost_text"):
                text = rule[key]
                if type(text) is not str or not text.isascii() or not text.isdecimal() or len(text) > 1024:
                    raise ValueError("invalid recovery amount")
                if text != str(int(text)):
                    raise ValueError("recovery amount must be canonical")
            if type(rule["version"]) is not str or not rule["version"] or _integer(rule["rate_bp"]) > 10000:
                raise ValueError("invalid recovery rule")
        return value
    except (KeyError, TypeError, ValueError, OverflowError) as exc:
        raise DomainError("daily_evidence_invalid", "invalid original daily evidence",
                          {"reason": "daily_evidence_invalid", "subject": "source_evidence"}) from exc


def evidence_digest(evidence: Mapping) -> str:
    return sha256(encode(dict(evidence)).encode("utf-8")).hexdigest()


class DailyHistoryCapture:
    def __init__(self, player_database: str | Path, *, settings=None, rank_reader=None,
                 rule: RecoveryRule | None = None, namespace: str = "server", availability_reader=None):
        self.player_database = str(player_database)
        self.settings = settings
        self.rank_reader = rank_reader
        self.rule = rule
        self.namespace = namespace
        self.availability_reader = availability_reader

    def capture(self, uow, *, source_key: str, operation_id: str, user_id: str,
                occurred_at: datetime, scene: str = "", profile: Mapping | None = None,
                availability: Mapping | None = None) -> dict:
        moment = business_moment(occurred_at)
        period = moment.date().isoformat()
        conflicting_profile = False
        if profile is None:
            rows = uow.query_all("SELECT user_id,level,sect_id FROM user_xiuxian WHERE user_id=?", (user_id,))
            profile = rows[0] if rows else None
            conflicting_profile = any((r["level"], r["sect_id"]) != (profile["level"], profile["sect_id"]) for r in rows)
        if availability is None and self.availability_reader is not None:
            availability = self.availability_reader(uow, self.namespace)
        available = {key: availability.get(key) if availability is not None else None
                     for key in ("work", "sect", "map")}
        sect_exists = None
        if profile and profile["sect_id"] and uow.query_one("SELECT 1 FROM sqlite_master WHERE type='table' AND name='sects'"):
            sect_exists = uow.query_one("SELECT 1 FROM sects WHERE sect_id=?", (profile["sect_id"],)) is not None
        rank_reader = self.rank_reader
        if rank_reader is None:
            from ...infrastructure.config.main import convert_rank

            rank_reader = convert_rank
        eligibility = {
            "work": work_eligibility(profile, available["work"], rank_reader),
            "sect_task": sect_task_eligibility(profile, available["sect"], sect_exists=sect_exists),
            "map_mission": map_mission_eligibility(profile, available["map"]),
        }
        row = self._task_row(uow, user_id)
        from ..tasks.definitions import TASKS

        definitions = {task.key: task for task in TASKS if task.cycle == "daily"}
        projects = []
        rule = (self.rule or recovery_rule(self.settings)).snapshot()
        for key, task_key in PROJECT_TASKS.items():
            task = definitions[task_key]
            progress, claimed = task_facts(row["daily_progress"], row["daily_claimed"], task_key, task.target) if row and row["daily_period"] == period else (None, None)
            eligible, reason, subject = eligibility[key]
            if conflicting_profile:
                eligible, reason, subject = "unknown", "actor_profile_conflict", "actor"
            definition = {"target": task.target, "rewards": task.rewards, "recovery_rule": rule}
            projects.append({"project_key": key, "task_key": task_key, "eligibility": eligible,
                             "reason": reason, "subject": subject, "checked_at": moment.isoformat(),
                             "rule_version": evidence_digest(definition), "target": task.target,
                             "normal_reward": task.rewards, "recovery_rule": rule,
                             "progress": progress, "claimed": claimed})
        return validate_evidence({"schema_version": 1, "source_key": source_key,
                                  "source_operation_id": operation_id, "user_id": str(user_id),
                                  "namespace": self.namespace, "scene": scene, "period": period,
                                  "occurred_at": moment.isoformat(), "projects": projects})

    def _task_row(self, uow, user_id):
        try:
            for database in uow.query_all("PRAGMA database_list"):
                if (database["name"] == "player_data" and
                        Path(database["file"]).resolve() == Path(self.player_database).resolve()):
                    return uow.query_one("SELECT daily_period,daily_progress,daily_claimed "
                                         "FROM player_data.xiuxian_tasks WHERE user_id=?", (user_id,))
            with DatabaseUnitOfWork(self.player_database, read_only=True, timeout=5) as player:
                return player.query_one("SELECT daily_period,daily_progress,daily_claimed "
                                         "FROM xiuxian_tasks WHERE user_id=?", (user_id,))
        except FileNotFoundError:
            return None
        except sqlite3.OperationalError as exc:
            if "no such table" not in str(exc).lower():
                raise
            return None
