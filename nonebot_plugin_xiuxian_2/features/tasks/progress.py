from __future__ import annotations

import json
import sqlite3
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from pathlib import Path

from ...infrastructure.database import DatabaseUnitOfWork
from ...core.errors import DomainError
from .history import DailyTaskHistoryRepository, TaskHistoryRepository
from ..daily.history_evidence import validate_evidence


def _require_progress_write(cursor, reason: str) -> None:
    if cursor.rowcount != 1:
        raise DomainError(reason, "task progress write count mismatch",
                          {"reason": reason, "subject": "actor"})


@dataclass(frozen=True)
class TaskProgressEventResult:
    status: str
    completed: tuple[str, ...] = ()

    @property
    def succeeded(self) -> bool:
        return self.status in {"applied", "duplicate"}


class TasksProgressRepository:
    """Persist daily and weekly progress in the player database."""

    _cycles = ("daily", "weekly")

    def __init__(self, database: str | Path) -> None:
        self.database = str(database)

    @staticmethod
    def _decode(value: object, default: dict | list) -> dict | list:
        if value in (None, ""):
            return default
        try:
            decoded = json.loads(str(value))
        except (TypeError, ValueError, json.JSONDecodeError):
            return default
        return decoded if isinstance(decoded, type(default)) else default

    @staticmethod
    def _json(value: object) -> str:
        return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))

    @classmethod
    def _normalize_periods(
        cls, periods: Mapping[str, str], required_cycles: Iterable[str]
    ) -> dict[str, str]:
        required = set(required_cycles)
        normalized = {
            cycle: str(periods.get(cycle, "")).strip()
            for cycle in cls._cycles
            if cycle in required
        }
        if set(normalized) != required or any(not value for value in normalized.values()):
            raise ValueError("current task periods are required")
        return normalized

    @staticmethod
    def _normalize_events(events: Iterable[tuple[str, int]]) -> tuple[dict, ...]:
        normalized = []
        seen = set()
        for raw_key, raw_amount in events:
            key = str(raw_key).strip()
            amount = int(raw_amount)
            if not key or amount <= 0:
                raise ValueError("positive task event updates are required")
            if key in seen:
                raise ValueError("task event keys must be unique")
            seen.add(key)
            normalized.append({"key": key, "amount": amount})
        if not normalized:
            raise ValueError("at least one task event update is required")
        return tuple(normalized)

    @classmethod
    def _normalize_tasks(cls, tasks: Iterable[Mapping]) -> tuple[dict, ...]:
        normalized = []
        seen = set()
        for raw in tasks:
            task = dict(raw)
            key = str(task.get("key", "")).strip()
            cycle = str(task.get("cycle", "")).strip()
            name = str(task.get("name", "")).strip()
            target = int(task.get("target", 0))
            amount = int(task.get("amount", 0))
            identity = (cycle, key)
            if (
                not key
                or cycle not in cls._cycles
                or not name
                or target <= 0
                or amount <= 0
                or identity in seen
            ):
                raise ValueError("valid unique task updates are required")
            seen.add(identity)
            normalized.append(
                {
                    "key": key,
                    "cycle": cycle,
                    "name": name,
                    "target": target,
                    "amount": amount,
                }
            )
        return tuple(normalized)

    @classmethod
    def _load_row(cls, uow: DatabaseUnitOfWork, user_id: str) -> dict[str, object]:
        fields = [
            f"{cycle}_{suffix}"
            for cycle in cls._cycles
            for suffix in ("period", "progress", "claimed")
        ]
        row = uow.query_one(
            "SELECT " + ",".join(fields) + " FROM xiuxian_tasks WHERE user_id=?",
            (user_id,),
        )
        if row is None:
            changed = uow.execute("INSERT INTO xiuxian_tasks(user_id) VALUES(?)", (user_id,))
            _require_progress_write(changed, "task_progress_write_rejected")
            return {field: None for field in fields}
        return row

    @classmethod
    def _cycle_state(cls, values: Mapping[str, object], cycle: str, period: str, *, strict: bool = False):
        if str(values.get(f"{cycle}_period") or "") != period:
            return {}, []
        if strict:
            try:
                progress = json.loads(str(values.get(f"{cycle}_progress") or "{}"))
                claimed = json.loads(str(values.get(f"{cycle}_claimed") or "[]"))
            except (TypeError, ValueError) as exc:
                raise DomainError("task_history_invalid", "current task projection is invalid",
                                  {"reason": "task_history_invalid", "subject": cycle}) from exc
            if not isinstance(progress, dict) or not isinstance(claimed, list):
                raise DomainError("task_history_invalid", "current task projection has invalid types",
                                  {"reason": "task_history_invalid", "subject": cycle})
        else:
            progress = cls._decode(values.get(f"{cycle}_progress"), {})
            claimed = cls._decode(values.get(f"{cycle}_claimed"), [])
        return progress, [str(key) for key in claimed]

    @classmethod
    def _write_states(
        cls,
        uow: DatabaseUnitOfWork,
        user_id: str,
        states: Mapping[str, tuple[str, dict, list]],
    ) -> None:
        assignments = []
        parameters = []
        for cycle in cls._cycles:
            state = states.get(cycle)
            if state is None:
                continue
            period, progress, claimed = state
            assignments.extend(
                (
                    f"{cycle}_period=?",
                    f"{cycle}_progress=?",
                    f"{cycle}_claimed=?",
                )
            )
            parameters.extend((period, cls._json(progress), cls._json(claimed)))
        if assignments:
            parameters.append(user_id)
            changed = uow.execute(
                "UPDATE xiuxian_tasks SET " + ",".join(assignments) + " WHERE user_id=?",
                tuple(parameters),
            )
            _require_progress_write(changed, "task_progress_write_rejected")

    def get_states(
        self, user_id: str, periods: Mapping[str, str]
    ) -> dict[str, tuple[dict[str, int], list[str], str]]:
        user_id = str(user_id).strip()
        selected = tuple(cycle for cycle in self._cycles if cycle in periods)
        normalized_periods = self._normalize_periods(periods, selected)
        if not user_id or not selected:
            raise ValueError("user and selected task periods are required")

        with DatabaseUnitOfWork(self.database, immediate=True) as uow:
            values = self._load_row(uow, user_id)
            states = {}
            result = {}
            for cycle in selected:
                period = normalized_periods[cycle]
                if str(values.get(f"{cycle}_period") or "") > period:
                    if not TaskHistoryRepository.available(uow):
                        raise DomainError("task_history_unavailable", "historical task schema is missing",
                                          {"reason": "task_history_unavailable", "subject": cycle})
                    progress, claimed = TaskHistoryRepository.load(uow, user_id, cycle, period)
                    result[cycle] = (progress, claimed, period)
                    continue
                progress, claimed = self._cycle_state(values, cycle, period)
                states[cycle] = (period, progress, claimed)
                result[cycle] = (progress, claimed, period)
            self._write_states(uow, user_id, states)
            return result

    def read_states(
        self, user_id: str, periods: Mapping[str, str], *, strict: bool = False
    ) -> dict[str, tuple[dict[str, int], list[str], str]]:
        """Read the current projection without request-time writes or DDL."""
        user_id = str(user_id).strip()
        selected = tuple(cycle for cycle in self._cycles if cycle in periods)
        normalized_periods = self._normalize_periods(periods, selected)
        if not user_id or not selected:
            raise ValueError("user and selected task periods are required")

        result = {
            cycle: ({}, [], normalized_periods[cycle])
            for cycle in selected
        }
        fields = [
            f"{cycle}_{suffix}"
            for cycle in selected
            for suffix in ("period", "progress", "claimed")
        ]
        try:
            with DatabaseUnitOfWork(self.database, read_only=True) as uow:
                row = uow.query_one(
                    "SELECT " + ",".join(fields) + " FROM xiuxian_tasks WHERE user_id=?",
                    (user_id,),
                )
                if row is not None:
                    for cycle in selected:
                        period = normalized_periods[cycle]
                        if str(row.get(f"{cycle}_period") or "") > period and TaskHistoryRepository.available(uow):
                            progress, claimed = TaskHistoryRepository.load(uow, user_id, cycle, period)
                            result[cycle] = (progress, claimed, period)
        except (FileNotFoundError, sqlite3.OperationalError) as exc:
            if strict:
                raise
            message = str(exc).lower()
            if all(
                marker not in message
                for marker in ("unable to open database", "no such table", "no such column")
            ):
                raise
            return result

        if row is None:
            return result
        for cycle in selected:
            period = normalized_periods[cycle]
            if str(row.get(f"{cycle}_period") or "") > period:
                continue
            progress, claimed = self._cycle_state(row, cycle, period, strict=strict)
            result[cycle] = (progress, claimed, period)
        return result

    def record(
        self,
        operation_id: str,
        user_id: str,
        events: Iterable[tuple[str, int]],
        periods: Mapping[str, str],
        tasks: Iterable[Mapping],
        *,
        daily_evidence: Mapping | None = None,
    ) -> TaskProgressEventResult:
        operation_id = str(operation_id).strip()
        user_id = str(user_id).strip()
        normalized_events = self._normalize_events(events)
        normalized_tasks = self._normalize_tasks(tasks)
        cycles = tuple(
            cycle
            for cycle in self._cycles
            if any(task["cycle"] == cycle for task in normalized_tasks)
        )
        normalized_periods = self._normalize_periods(periods, cycles)
        if not operation_id or not user_id:
            raise ValueError("operation and user are required")

        evidence = validate_evidence(daily_evidence) if daily_evidence is not None else None
        if evidence is not None and evidence["user_id"] != user_id:
            raise DomainError("source_evidence_actor_mismatch", "daily evidence actor does not match task event",
                              {"reason": "source_evidence_actor_mismatch", "subject": "actor"})

        request = {"user_id": user_id, "events": list(normalized_events)}
        saved_payload = {"request": request, "periods": normalized_periods, "tasks": normalized_tasks}
        if evidence is not None:
            saved_payload["daily_evidence"] = evidence
        payload = self._json(saved_payload)
        with DatabaseUnitOfWork(self.database, immediate=True) as uow:
            previous = uow.query_one(
                "SELECT payload,result_json FROM task_progress_event_operations "
                "WHERE operation_id=?",
                (operation_id,),
            )
            if previous is not None:
                try:
                    previous_payload = json.loads(str(previous["payload"]))
                    previous_result = json.loads(str(previous["result_json"]))
                except (TypeError, ValueError, json.JSONDecodeError) as exc:
                    raise RuntimeError("invalid stored task progress operation") from exc
                if (previous_payload.get("request") != request or
                        previous_payload.get("daily_evidence") != evidence):
                    return TaskProgressEventResult("operation_conflict")
                return TaskProgressEventResult(
                    "duplicate",
                    tuple(str(name) for name in previous_result.get("completed", [])),
                )

            if (evidence is not None and "daily" in normalized_periods and
                    normalized_periods["daily"] != evidence["period"]):
                raise DomainError("source_evidence_period_mismatch", "daily evidence period does not match task event",
                                  {"reason": "source_evidence_period_mismatch", "subject": "daily"})

            completed = []
            if normalized_tasks:
                values = self._load_row(uow, user_id)
                states = {}
                for cycle in cycles:
                    period = normalized_periods[cycle]
                    historical = str(values.get(f"{cycle}_period") or "") > period
                    if historical:
                        if not TaskHistoryRepository.available(uow):
                            raise DomainError("task_history_unavailable", "late task event requires history schema",
                                              {"reason": "task_history_unavailable", "subject": cycle})
                        progress, claimed = TaskHistoryRepository.load(uow, user_id, cycle, period)
                    else:
                        progress, claimed = self._cycle_state(values, cycle, period, strict=True)
                    claimed_set = set(claimed)
                    for task in normalized_tasks:
                        if task["cycle"] != cycle:
                            continue
                        old_value = max(0, int(progress.get(task["key"], 0) or 0))
                        new_value = min(old_value + task["amount"], task["target"])
                        if new_value != old_value:
                            progress[task["key"]] = new_value
                        if (
                            old_value < task["target"] <= new_value
                            and task["key"] not in claimed_set
                        ):
                            completed.append(task["name"])
                    if historical:
                        TaskHistoryRepository.save(uow, user_id, cycle, period, progress, claimed)
                    else:
                        states[cycle] = (period, progress, claimed)
                self._write_states(uow, user_id, states)

            if evidence is not None:
                DailyTaskHistoryRepository().project(uow, evidence, user_id=user_id)

            result_json = self._json({"completed": completed})
            receipt = uow.execute(
                "INSERT INTO task_progress_event_operations(operation_id,payload,result_json) "
                "VALUES(?,?,?)",
                (operation_id, payload, result_json),
            )
            _require_progress_write(receipt, "task_progress_receipt_write_rejected")
            return TaskProgressEventResult("applied", tuple(completed))


__all__ = ["TaskProgressEventResult", "TasksProgressRepository"]
