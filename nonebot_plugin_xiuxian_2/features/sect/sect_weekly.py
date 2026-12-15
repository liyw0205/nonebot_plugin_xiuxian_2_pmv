from __future__ import annotations

import json
from datetime import datetime
from typing import Any
from zoneinfo import ZoneInfo

from ...core.errors import DomainError
from ...core.numeric import require_exact_integer
from ...infrastructure.filesystem.json_store import safe_json_loads
from ...infrastructure.database import DatabaseUnitOfWork, OutboxStore
from ...core.periods import get_weekly_key
from .weekly_progress_repository import SectWeeklyProgressSqlRepository


from .definitions import (
    SectWeeklyGoalDefinition, SECT_WEEKLY_GOALS, SECT_WEEKLY_GOALS_BY_KEY, SECT_WEEKLY_EVENT_MAP,
)


def _now_text() -> str:
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def _json_loads(text: str | None, default: Any):
    return safe_json_loads(text, default, type(default))


def _donation_event_time(value: str) -> tuple[str, str]:
    moment = datetime.fromisoformat(str(value))
    if moment.tzinfo is not None and moment.utcoffset() is not None:
        moment = moment.astimezone(ZoneInfo("Asia/Shanghai"))
    return get_weekly_key(moment), moment.replace(tzinfo=None).strftime("%Y-%m-%d %H:%M:%S")


def _record_donation_weekly_event(application, *, event_id, user_id, sect_id, amount,
                                  occurred_at, week_key, updated_at, goals):
    database = application.database
    repository = SectWeeklyProgressSqlRepository(database)
    goal_values = repository._goal_values(goals)
    receipt_id = f"{event_id}:projection:sect_weekly"
    receipt_payload = {
        "event_id": str(event_id), "event_key": "sect_donate", "user_id": str(user_id),
        "sect_id": int(sect_id), "amount": str(amount), "occurred_at": str(occurred_at),
        "week_key": str(week_key),
    }
    outbox = OutboxStore()
    with DatabaseUnitOfWork(database, immediate=True, require_exists=True) as uow:
        prior = outbox.get(uow, receipt_id)
        if prior is not None:
            try:
                saved_payload = json.loads(str(prior["payload_json"]))
            except (TypeError, ValueError) as exc:
                raise DomainError("sect_weekly_event_receipt_invalid", "invalid sect weekly receipt",
                                  {"reason": "sect_weekly_event_receipt_invalid", "subject": event_id}) from exc
            if (prior["event_type"] != "game_event.projection.receipt"
                    or prior["aggregate_type"] != "sect_weekly"
                    or str(prior["aggregate_id"]) != str(sect_id)
                    or saved_payload != receipt_payload):
                raise DomainError("sect_weekly_event_conflict", "sect weekly event receipt conflicts",
                                  {"reason": "sect_weekly_event_conflict", "subject": event_id})
            if prior["status"] != "sent":
                raise DomainError("sect_weekly_event_receipt_pending", "sect weekly receipt is incomplete",
                                  {"reason": "sect_weekly_event_receipt_pending", "subject": event_id})
            return []

        repository._ensure_goals(uow, int(sect_id), week_key, goal_values, updated_at)
        updated = []
        for goal_key, target in goal_values:
            row = uow.query_one(
                "SELECT * FROM sect_weekly_goal WHERE sect_id=? AND week_key=? AND goal_key=?",
                (int(sect_id), week_key, goal_key),
            )
            subject = f"{sect_id}/{week_key}/{goal_key}"
            if row is None:
                raise RuntimeError("weekly goal disappeared during donation projection")
            old_progress = require_exact_integer(row["progress"], field="sect_weekly_progress", subject=subject)
            try:
                participants = json.loads(str(row["participants"] or "{}"))
            except (TypeError, ValueError) as exc:
                raise DomainError("sect_weekly_progress_data_invalid", "invalid weekly participants",
                                  {"reason": "sect_weekly_progress_data_invalid", "subject": subject}) from exc
            if not isinstance(participants, dict):
                raise DomainError("sect_weekly_progress_data_invalid", "invalid weekly participants",
                                  {"reason": "sect_weekly_progress_data_invalid", "subject": subject})
            participant_total = require_exact_integer(participants.get(str(user_id), 0),
                                                      field="sect_weekly_participant", subject=subject)
            participants[str(user_id)] = participant_total + amount
            new_progress = min(old_progress + amount, target)
            encoded_participants = json.dumps(participants, ensure_ascii=False)
            changed = uow.execute(
                "UPDATE sect_weekly_goal SET progress=?,participants=?,updated_at=? "
                "WHERE sect_id=? AND week_key=? AND goal_key=?",
                (new_progress, encoded_participants, updated_at, int(sect_id), week_key, goal_key),
            )
            expected = {**row, "progress": new_progress, "participants": encoded_participants,
                        "updated_at": updated_at}
            if changed.rowcount != 1:
                raise DomainError("sect_weekly_progress_goal_write_rejected", "weekly goal write rejected",
                                  {"reason": "sect_weekly_progress_goal_write_rejected", "subject": subject})
            repository._verify_goal(uow, int(sect_id), week_key, goal_key, expected)
            updated.append({"goal_key": goal_key, "old_progress": old_progress, "progress": new_progress,
                            "target": target, "completed": old_progress < target <= new_progress})

        outbox.append(uow, event_id=receipt_id, aggregate_type="sect_weekly", aggregate_id=str(sect_id),
                      event_type="game_event.projection.receipt", payload=receipt_payload)
        outbox.mark_sent(uow, receipt_id)
        saved = outbox.get(uow, receipt_id)
        if (saved is None or saved["status"] != "sent"
                or json.loads(str(saved["payload_json"])) != receipt_payload):
            raise DomainError("sect_weekly_event_receipt_write_rejected", "weekly receipt write rejected",
                              {"reason": "sect_weekly_event_receipt_write_rejected", "subject": event_id})
        return updated


def _sect_application():
    from .presentation.sect_commands import sect_application

    return sect_application


class SectWeeklyGoalManager:
    table_name = "sect_weekly_goal"

    def __init__(self):
        self.sql_message = None

    @staticmethod
    def current_week_key() -> str:
        return get_weekly_key()

    def ensure_table(self) -> None:
        _sect_application().assert_weekly_progress_schema()

    @staticmethod
    def _goal_rows() -> tuple[dict[str, Any], ...]:
        return tuple({"key": goal.key, "target": goal.target} for goal in SECT_WEEKLY_GOALS)

    def ensure_goals(self, sect_id: int | str, week_key: str | None = None) -> None:
        week_key = week_key or self.current_week_key()
        _sect_application().ensure_weekly_goals(
            sect_id, week_key, self._goal_rows(), _now_text()
        )

    def list_goals(self, sect_id: int | str, week_key: str | None = None) -> list[dict[str, Any]]:
        week_key = week_key or self.current_week_key()
        rows = _sect_application().list_weekly_goal_rows(
            sect_id, week_key, self._goal_rows(), _now_text()
        )
        row_map = {row["goal_key"]: row for row in rows or []}
        result = []
        for goal in SECT_WEEKLY_GOALS:
            row = row_map.get(goal.key) or {}
            progress = int(row.get("progress", 0) or 0)
            claimed_users = _json_loads(row.get("claimed_users"), [])
            result.append(
                {
                    "key": goal.key,
                    "name": goal.name,
                    "desc": goal.desc,
                    "target": goal.target,
                    "progress": min(progress, goal.target),
                    "raw_progress": progress,
                    "rewards": goal.rewards,
                    "claimed_users": [str(item) for item in claimed_users],
                    "completed": progress >= goal.target,
                }
            )
        return result

    def resolve_goal_key(self, key_or_name: str) -> str | None:
        text = str(key_or_name or "").strip()
        if not text:
            return None
        if text in SECT_WEEKLY_GOALS_BY_KEY:
            return text
        for goal in SECT_WEEKLY_GOALS:
            if text == goal.name or text in goal.name:
                return goal.key
        return None

    def record_event(
        self,
        user_id: str | int,
        event_key: str,
        amount: int = 1,
        meta: dict[str, Any] | None = None,
    ) -> list[dict[str, Any]]:
        goals = SECT_WEEKLY_EVENT_MAP.get(str(event_key), ())
        if not goals:
            return []

        meta = meta or {}
        application = meta.get("_sect_application")
        sect_id = meta.get("sect_id")
        if not sect_id:
            application = application or _sect_application()
            user_info = application.get_user_profile(str(user_id)) or {}
            sect_id = user_info.get("sect_id")
        if not sect_id:
            return []

        amount = max(0, int(amount or 0))
        if amount <= 0:
            return []

        occurred_at = meta.get("occurred_at")
        event_id = str(meta.get("event_id") or "").strip()
        if str(event_key) == "sect_donate" and event_id and application is not None:
            if not occurred_at:
                raise ValueError("sect donation projection requires frozen occurred_at")
            week_key, now_text = _donation_event_time(str(occurred_at))
            rows = _record_donation_weekly_event(
                application, event_id=event_id, user_id=str(user_id), sect_id=sect_id,
                amount=amount, occurred_at=str(occurred_at), week_key=week_key,
                updated_at=now_text, goals=({"key": goal.key, "target": goal.target} for goal in goals),
            )
            goal_by_key = {goal.key: goal for goal in goals}
            return [{**row, "name": goal_by_key[row["goal_key"]].name} for row in rows]
        if occurred_at and meta.get("daily_evidence") is not None:
            from ..daily.history_evidence import business_moment

            moment = business_moment(occurred_at)
            week_key = get_weekly_key(moment)
            now_text = moment.replace(tzinfo=None).strftime("%Y-%m-%d %H:%M:%S")
        else:
            week_key, now_text = self.current_week_key(), _now_text()
        application = application or _sect_application()
        rows = application.record_weekly_progress(
            sect_id,
            week_key,
            user_id,
            amount,
            ({"key": goal.key, "target": goal.target} for goal in goals),
            now_text,
            settlement_operation_id=(
                str(meta["settlement_operation_id"])
                if meta.get("settlement_operation_id")
                else None
            ),
        )
        goal_by_key = {goal.key: goal for goal in goals}
        return [{**row, "name": goal_by_key[row["goal_key"]].name} for row in rows]

    def weekly_rank(self, limit: int = 10, week_key: str | None = None) -> list[dict[str, Any]]:
        week_key = week_key or self.current_week_key()
        limit = max(1, min(int(limit or 10), 50))
        return _sect_application().weekly_rank(limit, week_key)


sect_weekly_goal_manager = SectWeeklyGoalManager()


def record_sect_weekly_event(
    user_id: str | int,
    event_key: str,
    amount: int = 1,
    meta: dict[str, Any] | None = None,
) -> list[dict[str, Any]]:
    return sect_weekly_goal_manager.record_event(user_id, event_key, amount, meta)
