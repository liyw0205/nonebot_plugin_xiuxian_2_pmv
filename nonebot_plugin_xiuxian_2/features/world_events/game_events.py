from __future__ import annotations

from datetime import datetime
from typing import Any

try:
    from loguru import logger
except Exception:  # pragma: no cover
    logger = None

EVENT_STAT_KEYS: dict[str, tuple[str, ...]] = {
    "sign_in": ("修仙签到",),
    "cultivation_minute": ("修炼时长",),
    "out_closing_minute": ("闭关时长",),
    "xu_out_closing_minute": ("虚神界闭关时长",),
    "work_complete": ("悬赏令结算次数",),
    "boss_attack": ("世界BOSS讨伐次数",),
    "world_event_attack": ("世界事件参与",),
    "sect_task_complete": ("宗门任务", "宗门任务完成"),
    "pet_travel_claim": ("宠物游历领取",),
    "map_mission_complete": ("地图委托完成",),
    "dongfu_harvest": ("洞府收获",),
    "dungeon_clear": ("副本通关",),
    "trade_buy": ("交易购买", "拍卖成交"),
    "trade_sell": ("交易出售", "拍卖成交"),
    "mix_elixir_complete": ("炼丹次数",),
}

EVENT_TASK_KEYS: dict[str, tuple[tuple[str, int | None], ...]] = {
    "sign_in": (("sign_in", 1),),
    "cultivation_minute": (("cultivation_time", None),),
    "out_closing_minute": (("out_closing", None),),
    "xu_out_closing_minute": (("xu_out_closing", None),),
    "work_complete": (("work", 1),),
    "boss_attack": (("boss", 1),),
    "sect_task_complete": (("sect_task_complete", None),),
    "pet_travel_claim": (("pet_travel_claim", None),),
    "map_mission_complete": (("map_mission_complete", None),),
    "dongfu_harvest": (("dongfu_harvest", None),),
    "dungeon_clear": (("dungeon_clear", None),),
    "mix_elixir_complete": (("mix_elixir_complete", None),),
}

ECONOMY_EVENT_KEYS = {
    "sect_task_complete",
    "pet_travel_claim",
    "map_mission_complete",
    "dongfu_harvest",
    "dungeon_clear",
    "trade_buy",
    "trade_sell",
    "world_event_attack",
}


def _log_warning(message: str) -> None:
    if logger:
        logger.warning(message)


def _to_int(value: Any, default: int = 0) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def _extract_economy_delta(meta: dict[str, Any]) -> dict[str, Any]:
    reward = meta.get("reward")
    if not isinstance(reward, dict):
        reward = {}

    return {
        "stone_delta": _to_int(meta.get("stone_delta", reward.get("stone", 0))),
        "exp_delta": _to_int(meta.get("exp_delta", reward.get("exp", 0))),
        "sect_contribution_delta": _to_int(
            meta.get("sect_contribution_delta", reward.get("sect_contribution", 0))
        ),
        "sect_scale_delta": _to_int(meta.get("sect_scale_delta", reward.get("sect_scale", 0))),
        "sect_materials_delta": _to_int(
            meta.get("sect_materials_delta", reward.get("sect_materials", 0))
        ),
        "item_delta": meta.get("item_delta", reward.get("items", [])),
    }


def _record_statistics(user_id: str, event_key: str, amount: int, meta: dict[str, Any]) -> list[str]:
    stat_keys = list(EVENT_STAT_KEYS.get(event_key, ()))
    extra_keys = meta.get("stat_keys")
    if isinstance(extra_keys, str):
        stat_keys.append(extra_keys)
    elif isinstance(extra_keys, (list, tuple, set)):
        stat_keys.extend(str(key) for key in extra_keys if key)

    explicit_increments = meta.get("stat_increments")
    if isinstance(explicit_increments, dict):
        stat_keys.extend(str(key) for key in explicit_increments if key)

    if meta.get("event_id"):
        increments = {
            stat_key: _to_int(
                explicit_increments.get(stat_key, amount)
                if isinstance(explicit_increments, dict) else amount,
                amount,
            )
            for stat_key in dict.fromkeys(stat_keys)
        }
        try:
            repository = meta.get("_statistics_repository")
            legacy = repository is None or meta.get("_explicit_paths") is False
            statistics_user = str(user_id)
            if legacy:
                from ..game_events.statistics import GameEventStatisticsRepository
                from ...paths import get_paths
                from ..admin.impersonation_state import _impersonating_users
                from ...infrastructure.database.player_data_access import invalidate_player_data_cache

                repository = repository or GameEventStatisticsRepository(get_paths().player_db)
                statistics_user = str(_impersonating_users.get(str(user_id), user_id))
            changed = repository.record(
                event_id=str(meta["event_id"]),
                user_id=statistics_user,
                increments=increments,
                occurred_at=str(meta.get("occurred_at") or datetime.now().astimezone().isoformat()),
            )
            if changed and legacy:
                invalidate_player_data_cache("statistics", tuple(increments))
            return list(increments)
        except Exception as exc:
            if meta.get("require_effects") is True:
                raise
            _log_warning(f"记录统计失败：user_id={user_id}, event={event_key}, error={exc}")
            return []

    try:
        from ..info.statistics_service import update_statistics_value
    except Exception as exc:
        if meta.get("require_effects") is True:
            raise
        _log_warning(f"加载统计入口失败：{exc}")
        return []

    updated: list[str] = []
    for stat_key in dict.fromkeys(stat_keys):
        try:
            update_statistics_value(user_id, stat_key, increment=amount)
            updated.append(stat_key)
        except Exception as exc:
            _log_warning(f"记录统计失败：user_id={user_id}, event={event_key}, stat={stat_key}, error={exc}")
    return updated


def _record_task_progress(user_id: str, event_key: str, amount: int, meta: dict[str, Any]) -> list[str]:
    mappings = list(EVENT_TASK_KEYS.get(event_key, ()))
    task_key = meta.get("task_key")
    if task_key:
        mappings.append((str(task_key), None))
    extra_task_keys = meta.get("task_keys")
    if isinstance(extra_task_keys, (list, tuple, set)):
        mappings.extend((str(key), None) for key in extra_task_keys if key)

    updates = []
    seen: set[str] = set()
    for mapped_key, mapped_amount in mappings:
        if mapped_key in seen:
            continue
        seen.add(mapped_key)
        updates.append(
            (mapped_key, amount if mapped_amount is None else mapped_amount)
        )
    if not updates:
        return []

    trace_id = str(meta.get("trace_id") or "").strip()
    operation_id = (
        f"game-event:{trace_id}:{user_id}:{event_key}" if trace_id else None
    )
    try:
        application = meta.get("_task_progress_application")
        if meta.get("event_id") and application is not None and meta.get("_explicit_paths", True):
            from ..tasks.progress_plan import (
                normalize_progress_events, build_task_progress_updates, task_progress_periods,
            )

            normalized = normalize_progress_events(updates)
            tasks = build_task_progress_updates(normalized)
            options = {"daily_evidence": meta["daily_evidence"]} if meta.get("daily_evidence") is not None else {}
            result = application.record(
                operation_id or f"game-event:{meta['event_id']}:{user_id}:{event_key}",
                str(user_id), normalized, task_progress_periods(tasks, str(meta["occurred_at"])),
                tasks, **options,
            )
            if result.status not in {"applied", "duplicate", "ignored"}:
                raise RuntimeError(f"task progress projection failed: {result.status}")
            return list(result.completed)

        from ..tasks.task_data import record_task_progress_event

        if meta.get("event_id"):
            from ..tasks.task_data import record_task_progress_event_strict
            from ..activity.service import record_activity_event

            options = {}
            if meta.get("daily_evidence") is not None:
                options["daily_evidence"] = meta["daily_evidence"]
            if meta.get("_task_progress_application") is not None:
                options["application"] = meta["_task_progress_application"]
            completed = record_task_progress_event_strict(
                user_id,
                updates,
                operation_id=operation_id or f"game-event:{meta['event_id']}:{user_id}:{event_key}",
                occurred_at=str(meta.get("occurred_at") or datetime.now().astimezone().isoformat()),
                **options,
            )
            record_activity_event(
                user_id,
                event_key,
                amount,
                event_id=f"{meta['event_id']}:activity:{event_key}",
                occurred_at=str(meta.get("occurred_at") or datetime.now().astimezone().isoformat()),
            )
            return completed
        return record_task_progress_event(user_id, updates, operation_id)
    except Exception as exc:
        if meta.get("require_effects") is True:
            raise
        _log_warning(
            f"记录任务进度失败：user_id={user_id}, event={event_key}, error={exc}"
        )
        return []


def _check_titles(user_id: str, meta: dict[str, Any]) -> list[str]:
    if meta.get("check_titles") is False:
        return []
    title_auto_unlock = meta.get("_title_auto_unlock")
    if title_auto_unlock is not None:
        result = title_auto_unlock.unlock(
            user_id,
            statistics_user_id=str(meta.get("statistics_user_id") or user_id),
        )
        result.require_success()
        return [dict(title) for title in result.newly_unlocked]
    try:
        from ..title.title_data import check_and_unlock_titles
    except Exception:
        if meta.get("require_effects") is True:
            raise
        return []

    try:
        unlocked = check_and_unlock_titles(user_id)
        return unlocked if isinstance(unlocked, list) else []
    except Exception as exc:
        if meta.get("require_effects") is True:
            raise
        _log_warning(f"检查称号成就失败：user_id={user_id}, error={exc}")
        return []


def _record_sect_weekly_progress(
    user_id: str,
    event_key: str,
    amount: int,
    meta: dict[str, Any],
) -> list[dict[str, Any]]:
    if meta.get("skip_sect_weekly") is True:
        return []
    try:
        from ..sect.sect_weekly import record_sect_weekly_event
    except Exception as exc:
        if meta.get("require_effects") is True or meta.get("require_sect_weekly") is True:
            raise
        _log_warning(f"加载宗门周常入口失败：{exc}")
        return []

    try:
        return record_sect_weekly_event(user_id, event_key, amount, meta)
    except Exception as exc:
        if meta.get("require_effects") is True or meta.get("require_sect_weekly") is True:
            raise
        _log_warning(f"记录宗门周常失败：user_id={user_id}, event={event_key}, error={exc}")
        return []


def _record_season_rank_progress(
    user_id: str,
    event_key: str,
    amount: int,
    meta: dict[str, Any],
) -> list[dict[str, Any]]:
    if meta.get("skip_season_rank") is True:
        return []
    try:
        from ..base.season_rank_service import record_event_season_scores
    except Exception as exc:
        if meta.get("require_effects") is True:
            raise
        _log_warning(f"加载赛季积分入口失败：{exc}")
        return []

    try:
        occurred_at = meta.get("occurred_at")
        event_time = datetime.fromisoformat(str(occurred_at)) if occurred_at else None
        return record_event_season_scores(
            user_id,
            event_key,
            amount,
            meta,
            idempotency_key=str(meta["event_id"]) if meta.get("event_id") else None,
            now=event_time,
            **({"database": meta["_season_rank_database"]}
               if meta.get("_season_rank_database") is not None else {}),
        )
    except Exception as exc:
        if meta.get("require_effects") is True:
            raise
        _log_warning(f"记录赛季积分失败：user_id={user_id}, event={event_key}, error={exc}")
        return []


def record_game_event(
    user_id: str,
    event_key: str,
    amount: int = 1,
    meta: dict[str, Any] | None = None,
) -> dict[str, Any]:
    user_id = str(user_id)
    event_key = str(event_key)
    amount = max(0, _to_int(amount, 1))
    meta = meta or {}
    result: dict[str, Any] = {
        "user_id": user_id,
        "event_key": event_key,
        "amount": amount,
        "statistics": [],
        "tasks": [],
        "titles": [],
        "sect_weekly": [],
        "season_rank": [],
        "economy_log_id": 0,
    }

    if amount <= 0:
        return result

    if meta.get("skip_statistics") is not True:
        result["statistics"] = _record_statistics(user_id, event_key, amount, meta)
    result["tasks"] = _record_task_progress(user_id, event_key, amount, meta)
    result["titles"] = _check_titles(user_id, meta)
    if meta.get("require_sect_weekly") is not True:
        result["sect_weekly"] = _record_sect_weekly_progress(user_id, event_key, amount, meta)
    result["season_rank"] = _record_season_rank_progress(user_id, event_key, amount, meta)

    if meta.get("log_economy") or event_key in ECONOMY_EVENT_KEYS:
        economy_recorder = meta.get("_economy_recorder")
        if economy_recorder is None:
            from ...infrastructure.observability.economy_log import safe_log_economy_change

            economy_recorder = safe_log_economy_change

        economy_delta = _extract_economy_delta(meta)
        result["economy_log_id"] = economy_recorder(
            user_id=user_id,
            sect_id=meta.get("sect_id"),
            source=str(meta.get("source") or event_key),
            action=str(meta.get("action") or "event"),
            detail={"event_key": event_key, "amount": amount, **dict(meta.get("detail") or {})},
            trace_id=meta.get("trace_id"),
            event_id=str(meta["event_id"]) if meta.get("event_id") else None,
            **({"created_at": str(meta["occurred_at"])} if meta.get("_explicit_paths") is True else {}),
            **economy_delta,
        )
        if meta.get("require_effects") is True and not result["economy_log_id"]:
            raise RuntimeError("economy event projection was not persisted")

    if meta.get("require_sect_weekly") is True:
        result["sect_weekly"] = _record_sect_weekly_progress(user_id, event_key, amount, meta)

    return result


def safe_record_game_event(
    user_id: str,
    event_key: str,
    amount: int = 1,
    meta: dict[str, Any] | None = None,
) -> dict[str, Any]:
    try:
        return record_game_event(user_id, event_key, amount, meta)
    except Exception as exc:
        if meta and (
            meta.get("require_effects") is True
            or meta.get("require_sect_weekly") is True
        ):
            raise
        _log_warning(f"记录玩法事件失败：user_id={user_id}, event={event_key}, error={exc}")
        return {
            "user_id": str(user_id),
            "event_key": str(event_key),
            "amount": amount,
            "statistics": [],
            "tasks": [],
            "titles": [],
            "sect_weekly": [],
            "season_rank": [],
            "economy_log_id": 0,
        }


def record_required_sect_weekly_event(
    user_id: str,
    event_key: str,
    amount: int = 1,
    meta: dict[str, Any] | None = None,
) -> list[dict[str, Any]]:
    required_meta = dict(meta or {})
    required_meta["require_sect_weekly"] = True
    return _record_sect_weekly_progress(
        str(user_id), str(event_key), amount, required_meta
    )
