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


def _achievement_actual_value(key: str, snapshot: Any) -> Any:
    if key == "境界":
        return (snapshot.profile or {}).get("level")

    statistics_value = snapshot.statistics.get(key)
    if statistics_value not in (None, {}):
        return statistics_value

    if key in {"通天塔最高层", "通天塔积分"}:
        tower_value = snapshot.tower.get(
            "max_floor" if key == "通天塔最高层" else "score"
        )
        if tower_value is not None:
            return tower_value

    if snapshot.profile:
        return snapshot.profile.get(key)
    return None


def _achievement_progress(
    conditions: Iterable[Condition], snapshot: Any, *, levels: Sequence[str]
) -> list[dict[str, Any]]:
    progress = []
    for key, operator, expected in conditions:
        actual = _achievement_actual_value(key, snapshot)
        if key == "境界":
            if not actual:
                satisfied = False
                ratio = 0
            else:
                target_level = normalize_realm_target(expected, levels=levels)
                if actual not in levels or target_level not in levels:
                    satisfied = False
                    ratio = 0
                else:
                    actual_index = levels.index(actual)
                    target_index = levels.index(target_level)
                    satisfied = compare_values(actual_index, operator, target_index)
                    if satisfied:
                        ratio = 1
                    elif operator in (">=", ">") and target_index > 0:
                        ratio = max(min(actual_index / target_index, 1), 0)
                    elif operator in ("<=", "<") and actual_index > 0:
                        ratio = max(min(target_index / actual_index, 1), 0)
                    else:
                        ratio = 0
            progress.append({
                "key": key,
                "operator": operator,
                "actual": str(actual or "无"),
                "expected": str(expected),
                "display": f"{actual or '无'} / {expected}",
                "ratio": ratio,
                "satisfied": satisfied,
            })
            continue

        actual_value = actual if actual not in (None, "") else 0
        satisfied = compare_values(actual_value, operator, expected)
        try:
            actual_number = float(actual_value)
        except (TypeError, ValueError):
            actual_number = None
        try:
            expected_number = float(expected)
        except (TypeError, ValueError):
            expected_number = None

        if actual_number is not None and expected_number not in (None, 0):
            if operator in (">=", ">"):
                ratio = max(min(actual_number / expected_number, 1), 0)
            elif operator in ("<=", "<"):
                ratio = 1 if satisfied else max(
                    min(expected_number / max(actual_number, 1), 1), 0
                )
            else:
                ratio = 1 if satisfied else 0
        else:
            ratio = 1 if satisfied else 0

        def format_number(value: Any) -> str:
            try:
                number = float(value)
            except (TypeError, ValueError):
                return str(value) if value not in (None, "") else "0"
            if number.is_integer():
                return str(int(number))
            return f"{number:.2f}".rstrip("0").rstrip(".")

        progress.append({
            "key": key,
            "operator": operator,
            "actual": format_number(actual_value),
            "expected": format_number(expected),
            "display": f"{format_number(actual_value)} / {format_number(expected)}",
            "ratio": ratio,
            "satisfied": satisfied,
        })
    return progress


def _achievement_category(condition: str) -> str:
    rules = (
        ("境界突破", ("境界", "突破", "渡劫", "心魔劫")),
        ("战斗挑战", ("讨伐世界BOSS", "通天塔", "切磋", "秘境打怪")),
        ("生活修行", ("炼丹", "鉴石", "闭关", "修仙签到", "灵石修炼", "虚神界")),
        ("探索任务", ("历练", "秘境次数", "悬赏", "宗门任务", "寻心")),
        ("社交传承", ("双修", "拜师", "收徒", "传功", "传承")),
        ("资源交互", ("送灵石", "偷灵石", "抢灵石")),
    )
    for category, keys in rules:
        if any(key in condition for key in keys):
            return category
    return "综合成就"


def build_title_achievement_records(
    title_catalog: Mapping[str, Mapping[str, Any]],
    snapshot: Any,
    unlocked_title_ids: Iterable[str],
    levels: Sequence[str],
) -> list[dict[str, Any]]:
    """Project title definitions and one supplied snapshot into achievement rows."""
    unlocked = {str(title_id) for title_id in unlocked_title_ids}

    def sort_key(item: tuple[Any, Any]) -> tuple[int, Any]:
        title_id = str(item[0])
        return (0, int(title_id)) if title_id.isdigit() else (1, title_id)

    records = []
    for raw_title_id, title in sorted(title_catalog.items(), key=sort_key):
        title_id = str(raw_title_id)
        condition = str(title.get("condition", "")).strip()
        if not condition:
            continue
        progress = _achievement_progress(
            parse_condition(condition), snapshot, levels=levels
        )
        satisfied = bool(progress) and all(item["satisfied"] for item in progress)
        is_unlocked = title_id in unlocked
        if is_unlocked or satisfied:
            ratio = 1
        elif progress:
            ratio = min(item["ratio"] for item in progress)
        else:
            ratio = 0
        records.append({
            "id": title_id,
            "name": title.get("name", title_id),
            "desc": title.get("desc", ""),
            "condition": condition,
            "category": _achievement_category(condition),
            "progress": progress,
            "ratio": ratio,
            "satisfied": satisfied,
            "unlocked": is_unlocked,
        })
    return records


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
    "build_title_achievement_records", "condition_keys", "condition_matches",
    "find_unlockable_titles", "format_new_title_message", "normalize_realm_target",
    "parse_condition", "title_conditions",
]
