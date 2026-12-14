"""Title eligibility rules and automatic unlock coordination without a host."""

from __future__ import annotations

import json
import re
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from ...core.errors import DomainError


Condition = tuple[str, str, str]


def parse_condition(condition_str: str) -> list[Condition]:
    conditions = []
    for part in condition_str.split(";"):
        match = re.match(r"(.+?)(>=|<=|!=|>|<|==)(.+)", part.strip())
        if match:
            conditions.append((match.group(1).strip(), match.group(2), match.group(3).strip()))
    return conditions


def compare_values(actual: Any, operator: str, expected: Any) -> bool:
    try:
        actual_number = float(actual) if actual is not None else 0
        expected_number = float(expected)
        if operator == ">=":
            return actual_number >= expected_number
        if operator == "<=":
            return actual_number <= expected_number
        if operator == ">":
            return actual_number > expected_number
        if operator == "<":
            return actual_number < expected_number
        if operator == "==":
            return actual_number == expected_number
        if operator == "!=":
            return actual_number != expected_number
    except (TypeError, ValueError):
        pass
    actual_text = str(actual) if actual is not None else ""
    if operator == "==":
        return actual_text == str(expected)
    if operator == "!=":
        return actual_text != str(expected)
    return False


def normalize_realm_target(value: str, *, levels: Sequence[str]) -> str:
    target = str(value).strip()
    if target not in levels and not target.endswith(("初期", "中期", "圆满")):
        target += "圆满"
    return target


def compare_realm(user_level: str, operator: str, target_level: str, *, levels: Sequence[str]) -> bool:
    if user_level not in levels or target_level not in levels:
        return False
    return compare_values(levels.index(user_level), operator, levels.index(target_level))


def title_conditions(title_catalog: Mapping[str, Mapping[str, Any]]) -> dict[str, list[Condition]]:
    return {
        str(title_id): parse_condition(str(title.get("condition", "")).strip())
        for title_id, title in title_catalog.items()
        if str(title.get("condition", "")).strip()
    }


def condition_keys(title_catalog: Mapping[str, Mapping[str, Any]]) -> set[str]:
    return {
        key for conditions in title_conditions(title_catalog).values()
        for key, _, _ in conditions if key
    }


def condition_matches(
    conditions: Iterable[Condition],
    snapshot: Any,
    *,
    levels: Sequence[str],
    declared_keys: Iterable[str],
    on_unknown_key: Callable[[str], None] | None = None,
    on_unknown_realm: Callable[[str, str], None] | None = None,
) -> bool:
    conditions = tuple(conditions)
    declared = set(declared_keys)
    for key, operator, expected in conditions:
        statistics_value = snapshot.statistics.get(key)
        if statistics_value not in (None, {}):
            if not compare_values(statistics_value, operator, expected):
                return False
            continue
        if key in {"通天塔最高层", "通天塔积分"}:
            tower_value = snapshot.tower.get("max_floor" if key == "通天塔最高层" else "score")
            if tower_value is not None:
                if not compare_values(tower_value, operator, expected):
                    return False
                continue
        if key == "境界":
            user_level = (snapshot.profile or {}).get("level")
            target = normalize_realm_target(expected, levels=levels)
            if user_level not in levels or target not in levels:
                if user_level and on_unknown_realm is not None:
                    on_unknown_realm(str(user_level), expected)
                return False
            if not compare_realm(user_level, operator, target, levels=levels):
                return False
            continue
        profile_value = (snapshot.profile or {}).get(key)
        if profile_value is not None:
            if not compare_values(profile_value, operator, expected):
                return False
            continue
        if key in declared:
            if not compare_values(0, operator, expected):
                return False
            continue
        if on_unknown_key is not None:
            on_unknown_key(key)
        return False
    return bool(conditions)


def find_unlockable_titles(
    *,
    title_catalog: Mapping[str, Mapping[str, Any]],
    snapshot: Any,
    unlocked_title_ids: Iterable[str],
    levels: Sequence[str],
) -> list[dict[str, Any]]:
    unlocked = {str(title_id) for title_id in unlocked_title_ids}
    conditions_by_title = title_conditions(title_catalog)
    declared = condition_keys(title_catalog)
    titles = []
    for title_id, title in title_catalog.items():
        title_id = str(title_id)
        conditions = conditions_by_title.get(title_id)
        if title_id in unlocked or not conditions:
            continue
        if condition_matches(conditions, snapshot, levels=levels, declared_keys=declared):
            titles.append({**title, "id": title_id})
            unlocked.add(title_id)
    return titles


def format_new_title_message(newly_unlocked: Sequence[Mapping[str, Any]]) -> str:
    if not newly_unlocked:
        return ""
    return "\n".join([
        "", "【新称号解锁】",
        *(f"【{title.get('name', '未知称号')}】{title.get('desc', '')}" for title in newly_unlocked),
    ])


@dataclass(frozen=True)
class TitleAutoUnlockResult:
    newly_unlocked: tuple[dict[str, Any], ...]
    outcome: Any | None = None
    message: str = ""

    def require_success(self) -> None:
        if self.outcome is None or self.outcome.ok:
            return
        data = self.outcome.data if isinstance(self.outcome.data, Mapping) else {}
        reason = str(data.get("reason") or self.outcome.code or "title_auto_unlock_rejected")
        subject = str(data.get("subject") or data.get("title_id") or "title")
        raise DomainError(reason, self.outcome.message or reason, {"reason": reason, "subject": subject})


class TitleAutoUnlockApplication:
    """Read one eligibility snapshot and persist an idempotent unlock batch.

    The caller supplies the complete catalog, including seasonal definitions,
    and resolves any impersonated statistics identity before calling.
    """

    def __init__(
        self,
        *,
        title_catalog: Mapping[str, Mapping[str, Any]],
        levels: Sequence[str],
        eligibility_application: Any,
        title_application: Any,
        formatter: Callable[[Sequence[Mapping[str, Any]]], str],
    ) -> None:
        self.title_catalog = title_catalog
        self.levels = tuple(levels)
        self.eligibility_application = eligibility_application
        self.title_application = title_application
        self.formatter = formatter

    def unlock(
        self,
        user_id: str,
        *,
        statistics_user_id: str | None = None,
        snapshot: Any = None,
        unlocked_title_ids: Iterable[str] | None = None,
    ) -> TitleAutoUnlockResult:
        user_id = str(user_id)
        if unlocked_title_ids is None:
            state = self.title_application.get_state(user_id) or {}
            unlocked_title_ids = state.get("unlocked") or []
            if isinstance(unlocked_title_ids, str):
                try:
                    unlocked_title_ids = json.loads(unlocked_title_ids)
                except (TypeError, ValueError):
                    unlocked_title_ids = []
            if not isinstance(unlocked_title_ids, list):
                unlocked_title_ids = []
        expected = list(unlocked_title_ids)
        keys = condition_keys(self.title_catalog)
        if not keys:
            return TitleAutoUnlockResult(())
        if snapshot is None:
            snapshot = self.eligibility_application.read_snapshot(
                user_id=user_id,
                statistics_user_id=user_id if statistics_user_id is None else str(statistics_user_id),
                condition_keys=keys,
            )
        titles = find_unlockable_titles(
            title_catalog=self.title_catalog, snapshot=snapshot,
            unlocked_title_ids=expected, levels=self.levels,
        )
        if not titles:
            return TitleAutoUnlockResult(())
        title_ids = [title["id"] for title in titles]
        outcome = self.title_application.execute(
            operation_id="title-auto-unlock:" + user_id + ":" + ",".join(sorted(title_ids)),
            user_id=user_id,
            payload={"action": "unlock_batch", "expected_unlocked": expected, "title_ids": title_ids},
        )
        return TitleAutoUnlockResult(tuple(titles), outcome, self.formatter(titles) if outcome.ok else "")

    def refresh(self, user_id: str, *, statistics_user_id: str | None = None) -> str:
        result = self.unlock(user_id, statistics_user_id=statistics_user_id)
        result.require_success()
        return result.message


__all__ = [
    "TitleAutoUnlockApplication", "TitleAutoUnlockResult", "compare_realm", "compare_values",
    "condition_keys", "condition_matches", "find_unlockable_titles", "format_new_title_message",
    "normalize_realm_target", "parse_condition", "title_conditions",
]
