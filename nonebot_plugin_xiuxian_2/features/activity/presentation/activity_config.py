import json
from copy import deepcopy
from datetime import datetime
from pathlib import Path
from ....paths import get_paths
from ....infrastructure.filesystem.json_store import load_json_file, safe_json_loads, save_json_file
from ..config_event_service import (
    ActivityConfigEventService,
    ActivityConfigMutationResult,
    ActivityConfigState,
)

from ..helpers import default_stage_features as _default_stage_features
from ..activity_utils import _as_float, _as_int, _clean_text, _normalize_activity_key, sanitize_activity_display_config
from ..activity_views import STAGE_FEATURES

BASE_DIR = get_paths().data / "activity"
CONFIG_PATH = BASE_DIR / "activity_config.json"
DEFAULT_CONFIG_PATH = Path(__file__).parent / "activity_config.json"
CONFIG_DB_PATH = BASE_DIR / "activity.db"
_activity_config_event_service_instance = None


def _activity_config_event_service():
    global _activity_config_event_service_instance
    if _activity_config_event_service_instance is None:
        _activity_config_event_service_instance = ActivityConfigEventService(CONFIG_DB_PATH)
    return _activity_config_event_service_instance

DATE_FMT = "%Y-%m-%d"
TIME_FMT = "%Y-%m-%d %H:%M:%S"

DEFAULT_PASS_EVENT_RULES = [
    {"event": "sign_in", "exp": 30, "daily_limit": 30},
    {"event": "work", "exp": 12, "daily_limit": 72},
    {"event": "boss", "exp": 6, "daily_limit": 120},
    {"event": "sect_task_complete", "exp": 14, "daily_limit": 70},
    {"event": "pet_travel_claim", "exp": 12, "daily_limit": 36},
    {"event": "dongfu_harvest", "exp": 12, "daily_limit": 36},
    {"event": "map_mission_complete", "exp": 16, "daily_limit": 80},
    {"event": "mix_elixir_complete", "exp": 10, "daily_limit": 60},
    {"event": "dungeon_clear", "exp": 24, "daily_limit": 96},
]
DEFAULT_ACTIVITY_PASS = {
    "enabled": True,
    "name": "节日战令",
    "exp_name": "活跃值",
    "level_exp": 100,
    "max_level": 12,
    "catchup_enabled": True,
    "catchup_start_day": 5,
    "catchup_level_gap": 3,
    "catchup_multiplier": 1.5,
    "event_rules": DEFAULT_PASS_EVENT_RULES,
    "level_rewards": [
        {"level": 1, "name": "初入庆典", "reward": "灵石x80000"},
        {"level": 2, "name": "勤修补给", "reward": "灵石x120000"},
        {"level": 3, "name": "历练补给", "reward": "灵石x160000"},
        {"level": 4, "name": "伏魔补给", "reward": "灵石x220000"},
        {"level": 5, "name": "小成礼盒", "reward": "灵石x300000,渡厄丹x1"},
        {"level": 6, "name": "进阶补给", "reward": "灵石x360000"},
        {"level": 7, "name": "宗门馈赠", "reward": "灵石x420000"},
        {"level": 8, "name": "秘境馈赠", "reward": "灵石x500000,渡厄丹x1"},
        {"level": 9, "name": "庆典宝匣", "reward": "灵石x650000"},
        {"level": 10, "name": "十阶大礼", "reward": "灵石x800000,渡厄丹x2"},
        {"level": 11, "name": "巅峰补给", "reward": "灵石x1000000"},
        {"level": 12, "name": "圆满庆典", "reward": "灵石x1200000,渡厄丹x3"},
    ],
}
STAGE_TYPE_LABELS = {
    "warmup": "预热期",
    "open": "正式期",
    "boss": "攻坚期",
    "settlement": "结算期",
    "closed": "关闭期",
}
DEFAULT_ACTIVITY_STAGES = [
    {
        "key": "open",
        "name": "正式期",
        "stage_type": "open",
        "start_time": "0",
        "end_time": "无限",
        "features": ["sign", "task", "pass", "points", "collect", "boss", "lottery", "community", "shop", "claim", "exchange"],
        "multiplier": 1.0,
    },
]
RANK_BOARD_SOURCES = ("sign", "points", "collect", "pass", "boss")
RANK_BOARD_LABELS = {
    "sign": "签到榜",
    "points": "积分榜",
    "collect": "集字榜",
    "pass": "战令榜",
    "boss": "首领榜",
}
DEFAULT_RANK_BOARDS = [
    {"key": "sign", "label": "签到榜", "source": "sign", "limit": 10},
]


def _ensure_activity_files():
    from ..activity_storage import ensure_activity_files

    ensure_activity_files()


def _now_dt() -> datetime:
    return datetime.now()


def _load_default_config() -> dict:
    with open(DEFAULT_CONFIG_PATH, "r", encoding="utf-8") as f:
        return json.load(f)


def _defaults_for_existing_config() -> dict:
    defaults = _load_default_config()
    # Backfilling old gameplay must not opt an existing installation into conversion.
    for activity in defaults.get("gameplay_activities", []):
        activity.pop("synthesis", None)
    return defaults


def _migrate_config(config: dict) -> tuple[dict, bool]:
    if config.get("template_type") == "festival_sign":
        default_config = _defaults_for_existing_config()
        changed = False
        for key, default_value in (
            ("template_key", default_config.get("template_key", "festival_sign")),
            ("daily_tasks", default_config.get("daily_tasks", [])),
            ("weekly_tasks", default_config.get("weekly_tasks", [])),
            ("gameplay_activities", default_config.get("gameplay_activities", [])),
        ):
            if key not in config:
                config[key] = deepcopy(default_value)
                changed = True
        if not isinstance(config.get("gameplay_activities"), list):
            config["gameplay_activities"] = []
            changed = True
        extensions = config.get("extensions")
        if not isinstance(extensions, dict):
            extensions = {}
            config["extensions"] = extensions
            changed = True
        for key, default in (
            ("repeat_last_daily_reward", True),
            ("activity_info_mode", "brief"),
            ("sign_reply_mode", "minimal"),
            ("activity_pass", deepcopy(DEFAULT_ACTIVITY_PASS)),
            ("stages", deepcopy(DEFAULT_ACTIVITY_STAGES)),
        ):
            if key not in extensions:
                extensions[key] = default
                changed = True
        return config, changed

    default_config = _defaults_for_existing_config()
    migrated = deepcopy(default_config)
    for key in ("enabled", "start_time", "end_time"):
        if key in config:
            migrated[key] = config[key]

    legacy_keys = {"point_name", "daily_sign", "tasks", "shop"}
    if not legacy_keys.intersection(config.keys()):
        for key in (
            "festival_name",
            "name",
            "description",
            "sign_command",
            "daily_rewards",
            "milestone_rewards",
            "daily_tasks",
            "weekly_tasks",
            "extra_rules",
            "extensions",
            "gameplay_activities",
        ):
            if key in config:
                migrated[key] = config[key]
    if not isinstance(migrated.get("gameplay_activities"), list):
        migrated["gameplay_activities"] = []
    return migrated, True


def _save_config_projection(config: dict):
    BASE_DIR.mkdir(parents=True, exist_ok=True)
    save_json_file(CONFIG_PATH, config, indent=2)


def _load_legacy_config() -> dict:
    _ensure_activity_files()
    config = load_json_file(CONFIG_PATH, _load_default_config(), dict)
    config, changed = _migrate_config(config)
    if changed:
        _save_config_projection(config)
    return config


def _load_config_projection_readonly(*, strict: bool = False, config_path: Path | None = None) -> dict:
    path = CONFIG_PATH if config_path is None else config_path
    if not path.is_file():
        return _load_default_config()
    try:
        config = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(config, dict):
            if strict:
                from ....core.errors import DomainError

                raise DomainError(
                    "activity_config_invalid", "活动配置格式异常，请联系管理员核对。",
                    {"reason": "activity_config_invalid", "subject": "activity_config"},
                )
            return _load_default_config()
    except (FileNotFoundError, json.JSONDecodeError, UnicodeDecodeError):
        if strict:
            from ....core.errors import DomainError

            raise DomainError(
                "activity_config_invalid", "活动配置文件无法解析，请联系管理员核对。",
                {"reason": "activity_config_invalid", "subject": "activity_config"},
            )
        return _load_default_config()
    return _migrate_config(config)[0]


def load_config_state() -> ActivityConfigState:
    return _activity_config_event_service().load_or_import(_load_legacy_config())


def read_config_state(*, strict: bool = False, data_root: Path | None = None) -> ActivityConfigState:
    if data_root is None:
        service = _activity_config_event_service()
        config_path = CONFIG_PATH
    else:
        base = Path(data_root) / "activity"
        service = ActivityConfigEventService(base / "activity.db")
        config_path = base / "activity_config.json"
    state = service.read_state()
    return state or ActivityConfigState(0, _load_config_projection_readonly(strict=strict, config_path=config_path))


def load_config() -> dict:
    return sanitize_activity_display_config(read_config_state().config)


def replay_config_event(
    operation_id, request_identity
) -> ActivityConfigMutationResult | None:
    result = _activity_config_event_service().replay(operation_id, request_identity)
    if result is not None and result.succeeded and result.config is not None:
        _save_config_projection(result.config)
    return result


def save_config(
    config: dict,
    *,
    operation_id,
    request_identity,
    expected_revision,
    result_text: str = "",
) -> ActivityConfigMutationResult:
    result = _activity_config_event_service().replace(
        operation_id,
        request_identity,
        expected_revision,
        config,
        result_text=result_text,
    )
    if result.succeeded and result.config is not None:
        _save_config_projection(result.config)
    return result


def parse_time(value, *, is_start: bool):
    if value in (None, "", "0"):
        return None
    if isinstance(value, str) and value.strip() == "无限":
        return None
    text = str(value).strip()
    for fmt in (TIME_FMT, DATE_FMT):
        try:
            parsed = datetime.strptime(text, fmt)
            if fmt == DATE_FMT and not is_start:
                return parsed.replace(hour=23, minute=59, second=59)
            return parsed
        except ValueError:
            pass
    return None


def activity_state(config: dict | None = None, *, at_time: datetime | None = None) -> tuple[bool, str]:
    cfg = config if config is not None else load_config()
    if not cfg.get("enabled", False):
        return False, "活动未开启"

    # `at_time` 让调用方注入时钟：同一张活动卡片里的主活动与各玩法必须用同一个
    # 时刻判定生命周期，否则会出现"主活动进行中、玩法已结束"这种自相矛盾的展示，
    # 也会让固定时钟的测试在真实日期跨过 end_time 后失效。
    now = at_time or _now_dt()
    start_time = parse_time(cfg.get("start_time"), is_start=True)
    end_time = parse_time(cfg.get("end_time"), is_start=False)
    if start_time and now < start_time:
        return False, f"活动尚未开始，开始时间：{start_time.strftime(TIME_FMT)}"
    if end_time and now > end_time:
        return False, f"活动已结束，结束时间：{end_time.strftime(TIME_FMT)}"
    return True, ""


def _activity_elapsed_days(config: dict, at_time: datetime | None = None) -> int:
    start_time = parse_time(config.get("start_time"), is_start=True)
    if not start_time:
        return 1
    now = at_time or _now_dt()
    if now < start_time:
        return 0
    return max(1, (now.date() - start_time.date()).days + 1)


def _normalize_stage_features(value, default: list[str] | None = None) -> list[str]:
    if isinstance(value, str):
        source = value.replace("\n", ",").split(",")
    elif isinstance(value, list):
        source = value
    else:
        source = default or []

    features: list[str] = []
    seen: set[str] = set()
    for item in source:
        feature = _clean_text(item.get("value") if isinstance(item, dict) else item)
        if not feature:
            continue
        alias_map = {
            "activity": "task",
            "tasks": "task",
            "activity_pass": "pass",
            "event_points": "points",
            "collect_words": "collect",
            "activity_boss": "boss",
            "festival_lottery": "lottery",
            "community_goal": "community",
            "reward": "claim",
            "rewards": "claim",
            "buy": "shop",
        }
        feature = alias_map.get(feature, feature)
        if feature not in STAGE_FEATURES or feature in seen:
            continue
        seen.add(feature)
        features.append(feature)
    return features


def _normalize_stage_rewards(value) -> list[dict]:
    """Normalize a stage's optional reward rows; empty rows are dropped."""
    if not isinstance(value, list):
        return []
    rewards: list[dict] = []
    seen: set[str] = set()
    for index, row in enumerate(value, 1):
        if isinstance(row, dict):
            reward_text = _clean_text(row.get("reward"))
            name = _clean_text(row.get("name"))
            key = _clean_text(row.get("key")) or f"reward_{index}"
        else:
            reward_text = _clean_text(row)
            name = ""
            key = f"reward_{index}"
        if not reward_text or key in seen:
            continue
        seen.add(key)
        rewards.append({"key": key, "name": name, "reward": reward_text})
    return rewards


def _activity_stages_config(config: dict | None = None) -> list[dict]:
    cfg = config if config is not None else load_config()
    raw = _get_extensions(cfg).get("stages")
    if not isinstance(raw, list):
        raw = DEFAULT_ACTIVITY_STAGES

    stages: list[dict] = []
    seen_keys: set[str] = set()
    for index, row in enumerate(raw, 1):
        if not isinstance(row, dict):
            continue
        stage_type = _clean_text(row.get("stage_type") or row.get("type"), "open")
        if stage_type not in STAGE_TYPE_LABELS:
            stage_type = "open"
        key = _normalize_activity_key(row.get("key") or stage_type or f"stage_{index}", f"stage_{index}")
        if key in seen_keys:
            key = f"{key}_{index}"
        seen_keys.add(key)
        features = _normalize_stage_features(row.get("features"), _default_stage_features(stage_type))
        start_text = _clean_text(row.get("start_time"), "0")
        end_text = _clean_text(row.get("end_time"), "无限")
        stages.append({
            "key": key,
            "name": _clean_text(row.get("name"), STAGE_TYPE_LABELS.get(stage_type, "活动阶段")),
            "stage_type": stage_type,
            "start_time": start_text,
            "end_time": end_text,
            "features": features,
            "multiplier": max(0.0, _as_float(row.get("multiplier"), 1.0)),
            "description": _clean_text(row.get("description")),
            "rewards": _normalize_stage_rewards(row.get("rewards")),
        })
    return stages


def _normalize_rank_boards(value) -> list[dict]:
    """Normalize the optional rank board list; absent config keeps the sign board."""
    if not isinstance(value, list):
        return [dict(row) for row in DEFAULT_RANK_BOARDS]
    if not value:
        return []
    boards: list[dict] = []
    seen_sources: set[str] = set()
    seen_keys: set[str] = set()
    for index, row in enumerate(value, 1):
        if not isinstance(row, dict):
            continue
        source = _clean_text(row.get("source") or row.get("key"))
        if source not in RANK_BOARD_SOURCES or source in seen_sources:
            continue
        seen_sources.add(source)
        key = _normalize_activity_key(row.get("key") or source, source)
        if key in seen_keys:
            key = f"{key}_{index}"
        seen_keys.add(key)
        boards.append({
            "key": key,
            "label": _clean_text(row.get("label"), RANK_BOARD_LABELS.get(source, source)),
            "source": source,
            "limit": max(1, min(_as_int(row.get("limit"), 10), 100)),
        })
    return boards or [dict(row) for row in DEFAULT_RANK_BOARDS]


def _normalize_rank_rewards(value) -> list[dict]:
    """Normalize optional rank reward tiers; empty or invalid rows are dropped."""
    if not isinstance(value, list):
        return []
    rewards: list[dict] = []
    seen: set[tuple[str, int, int]] = set()
    for row in value:
        if not isinstance(row, dict):
            continue
        board = _clean_text(row.get("board") or row.get("source"))
        if board not in RANK_BOARD_SOURCES:
            continue
        rank_min = max(1, _as_int(row.get("rank_min"), 1))
        rank_max = max(rank_min, _as_int(row.get("rank_max"), rank_min))
        reward_text = _clean_text(row.get("reward"))
        if not reward_text:
            continue
        marker = (board, rank_min, rank_max)
        if marker in seen:
            continue
        seen.add(marker)
        rewards.append({
            "board": board,
            "rank_min": rank_min,
            "rank_max": rank_max,
            "key": _clean_text(row.get("key")) or f"{board}_{rank_min}_{rank_max}",
            "name": _clean_text(row.get("name"), f"第{rank_min}-{rank_max}名"),
            "reward": reward_text,
        })
    return rewards


def activity_rank_config(config: dict | None = None) -> dict:
    """Return the normalized optional rank section (boards + reward tiers)."""
    cfg = config if config is not None else load_config()
    raw = _get_extensions(cfg).get("rank")
    if not isinstance(raw, dict):
        raw = {}
    return {
        "boards": _normalize_rank_boards(raw.get("boards")),
        "rewards": _normalize_rank_rewards(raw.get("rewards")),
    }


def _configured_stage_features(config: dict, features) -> list[str]:
    extensions = config.get("extensions") or {}
    sign_available = not extensions.get("sign_activity_removed", False) and extensions.get("sign_activity_enabled", True)
    return [feature for feature in features if sign_available or feature not in {"sign", "task"}]


def activity_runtime_state(config: dict | None = None, at_time: datetime | None = None) -> dict:
    cfg = config if config is not None else load_config()
    ok, reason = activity_state(cfg, at_time=at_time)
    if not ok:
        return {
            "ok": False,
            "reason": reason,
            "stage": None,
            "stage_key": "",
            "stage_name": reason,
            "stage_type": "closed",
            "features": [],
            "multiplier": 0.0,
            "next_stage": None,
            "can_produce": False,
        }

    now = at_time or _now_dt()
    stages = _activity_stages_config(cfg)
    active_stage = None
    future_stages = []
    for stage in stages:
        start_time = parse_time(stage.get("start_time"), is_start=True)
        end_time = parse_time(stage.get("end_time"), is_start=False)
        if start_time and now < start_time:
            future_stages.append((start_time, stage))
            continue
        if end_time and now > end_time:
            continue
        active_stage = stage
        break

    if not active_stage:
        if stages:
            stage = {
                "key": "closed",
                "name": "关闭期",
                "stage_type": "closed",
                "features": [],
                "multiplier": 0.0,
            }
        else:
            stage = {
                "key": "open",
                "name": "进行中",
                "stage_type": "open",
                "features": _configured_stage_features(cfg, _default_stage_features("open")),
                "multiplier": 1.0,
            }
        next_stage = min(future_stages, key=lambda item: item[0])[1] if future_stages else None
        return {
            "ok": bool(stage["features"]),
            "reason": "" if stage["features"] else "当前不在活动开放阶段",
            "stage": stage,
            "stage_key": stage["key"],
            "stage_name": stage["name"],
            "stage_type": stage["stage_type"],
            "features": list(stage["features"]),
            "multiplier": stage["multiplier"],
            "next_stage": next_stage,
            "can_produce": bool({"task", "pass", "points", "collect", "boss", "lottery", "community"} & set(stage["features"])),
        }

    next_candidates = []
    for stage in stages:
        start_time = parse_time(stage.get("start_time"), is_start=True)
        if start_time and start_time > now:
            next_candidates.append((start_time, stage))
    next_stage = min(next_candidates, key=lambda item: item[0])[1] if next_candidates else None
    features = _configured_stage_features(cfg, active_stage.get("features") or [])
    return {
        "ok": True,
        "reason": "",
        "stage": active_stage,
        "stage_key": active_stage.get("key", ""),
        "stage_name": active_stage.get("name", "进行中"),
        "stage_type": active_stage.get("stage_type", "open"),
        "features": features,
        "multiplier": max(0.0, _as_float(active_stage.get("multiplier"), 1.0)),
        "next_stage": next_stage,
        "can_produce": bool({"task", "pass", "points", "collect", "boss", "lottery", "community"} & set(features)),
    }


def _runtime_allows(config: dict, feature: str) -> bool:
    runtime = activity_runtime_state(config)
    return runtime.get("ok", False) and feature in set(runtime.get("features") or [])


def _runtime_feature_refusal(config: dict, feature: str, label: str, *, at_time: datetime | None = None) -> str:
    """Refusal text when the running stage does not open ``feature``.

    Mirrors the wording the legacy claim paths already return so that every
    claim path refuses identically inside the same stage.
    """
    runtime = activity_runtime_state(config, at_time=at_time)
    if not runtime.get("ok"):
        return str(runtime.get("reason") or "活动未开放")
    if feature not in set(runtime.get("features") or []):
        return f"当前阶段【{runtime.get('stage_name', '活动阶段')}】不开放{label}"
    return ""


def _get_extensions(config: dict) -> dict:
    extensions = config.get("extensions")
    return extensions if isinstance(extensions, dict) else {}


def _activity_config_key(config: dict | None = None) -> str:
    cfg = config if config is not None else load_config()
    return _normalize_activity_key(
        cfg.get("template_key") or cfg.get("name") or "festival_sign",
        "festival_sign",
    )


def _sign_reply_mode(config: dict | None = None) -> str:
    cfg = config if config is not None else load_config()
    mode = _clean_text(_get_extensions(cfg).get("sign_reply_mode"), "minimal")
    return mode if mode in ("minimal", "normal", "verbose") else "minimal"


def _activity_info_mode(config: dict | None = None) -> str:
    cfg = config if config is not None else load_config()
    mode = _clean_text(_get_extensions(cfg).get("activity_info_mode"), "brief")
    return mode if mode in ("brief", "full") else "brief"


def _reward_by_day(config: dict, day_index: int) -> dict:
    rewards = config.get("daily_rewards") or []
    if not rewards:
        return {}

    for reward in rewards:
        if _as_int(reward.get("day")) == day_index:
            return reward

    repeat_last = bool(_get_extensions(config).get("repeat_last_daily_reward", True))
    if repeat_last:
        ordered = sorted(rewards, key=lambda item: _as_int(item.get("day")))
        return ordered[-1] if ordered else {}
    return {}


def _milestone_by_days(config: dict, sign_days: int) -> dict:
    for reward in config.get("milestone_rewards") or []:
        if _as_int(reward.get("days")) == sign_days:
            return reward
    return {}
