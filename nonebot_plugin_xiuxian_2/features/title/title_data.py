"""
称号数据管理模块
- 加载称号定义
- 条件解析与判定
- 称号解锁/装备/卸下
"""
try:
    import ujson as json
except ImportError:
    import json
from pathlib import Path
from typing import Optional, List, Dict, Tuple, Set
from loguru import logger
from ...paths import get_paths
from ...core.errors import DomainError
from ..base.season_reward_domain import TITLE_DEFINITIONS

from ...infrastructure.config.main import XiuConfig, convert_rank
from .auto_unlock import (
    TitleAutoUnlockApplication,
    compare_realm,
    compare_values as _compare,
    condition_keys,
    condition_matches,
    find_unlockable_titles as _find_unlockable_titles,
    format_new_title_message,
    normalize_realm_target,
    parse_condition,
    title_conditions,
)

READPATH = get_paths().data
TITLE_JSONPATH = READPATH / "修炼物品" / "称号.json"

# 全局缓存
_TITLE_CACHE: Dict[str, dict] = {}
_TITLE_CONDITION_KEY_CACHE: Set[str] = set()
_UNKNOWN_CONDITION_KEYS_LOGGED: Set[str] = set()
_TITLE_ID_UNSET = object()


def load_title_data() -> Dict[str, dict]:
    """加载称号数据"""
    global _TITLE_CACHE
    if _TITLE_CACHE:
        _TITLE_CACHE.update(TITLE_DEFINITIONS)
        return _TITLE_CACHE
    try:
        with open(TITLE_JSONPATH, "r", encoding="UTF-8") as f:
            _TITLE_CACHE = json.loads(f.read())
        logger.opt(colors=True).info(f"<green>称号数据加载完成，共{len(_TITLE_CACHE)}个称号</green>")
    except FileNotFoundError:
        logger.warning(f"称号数据文件未找到: {TITLE_JSONPATH}")
        _TITLE_CACHE = {}
    except json.JSONDecodeError as e:
        logger.error(f"称号数据JSON解析错误: {e}")
        _TITLE_CACHE = {}
    _TITLE_CACHE.update(TITLE_DEFINITIONS)
    return _TITLE_CACHE


def get_title_by_id(title_id: str) -> Optional[dict]:
    """通过ID获取称号数据"""
    data = load_title_data()
    return data.get(str(title_id))


def get_all_titles() -> Dict[str, dict]:
    """获取所有称号数据"""
    return load_title_data()


def find_title_id_by_name_or_id(name_or_id: str) -> Optional[str]:
    """通过称号ID或名称查找称号ID"""
    all_titles = load_title_data()
    key = str(name_or_id).strip()

    if key in all_titles:
        return key

    for tid, tdata in all_titles.items():
        if tdata.get("name") == key:
            return tid
    return None


def get_title_condition_keys() -> Set[str]:
    """获取称号配置中声明过的所有条件键。"""
    global _TITLE_CONDITION_KEY_CACHE
    if _TITLE_CONDITION_KEY_CACHE:
        return _TITLE_CONDITION_KEY_CACHE

    _TITLE_CONDITION_KEY_CACHE = condition_keys(load_title_data())
    return _TITLE_CONDITION_KEY_CACHE


def _log_unknown_condition_key_once(key: str) -> None:
    if key in _UNKNOWN_CONDITION_KEYS_LOGGED:
        return
    _UNKNOWN_CONDITION_KEYS_LOGGED.add(key)
    logger.debug(f"称号条件未知键: {key}")


def check_condition_for_user(user_id: str, condition_str: str) -> bool:
    """
    检查用户是否满足指定条件
    condition_str: 如 "修仙签到>=100;历练次数>=50"
    """
    conditions = parse_condition(condition_str)
    if not conditions:
        return False
    return _condition_matches(
        conditions, _read_condition_snapshot(str(user_id), conditions)
    )


def _safe_float(value):
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _format_progress_number(value) -> str:
    number = _safe_float(value)
    if number is None:
        return str(value) if value not in (None, "") else "0"
    if number.is_integer():
        return str(int(number))
    return f"{number:.2f}".rstrip("0").rstrip(".")


def _normalize_realm_target(value: str) -> str:
    return normalize_realm_target(value, levels=convert_rank("江湖好手")[1])


def _compare_realm(user_level: str, operator: str, target_level: str) -> bool:
    return compare_realm(user_level, operator, target_level, levels=convert_rank("江湖好手")[1])


def _read_condition_snapshot(user_id: str, conditions: List[Tuple[str, str, str]]):
    from ..admin.impersonation_state import get_impersonating_target
    from .presentation.title_commands import title_eligibility_application

    statistics_user_id = get_impersonating_target(str(user_id)) or str(user_id)
    return title_eligibility_application.read_snapshot(
        user_id=str(user_id),
        statistics_user_id=str(statistics_user_id),
        condition_keys=(key for key, _, _ in conditions),
    )


def get_title_condition_snapshot(user_id: str):
    titles = load_title_data()
    conditions = [
        condition
        for title_data in titles.values()
        if str(title_data.get("condition", "")).strip()
        for condition in parse_condition(str(title_data.get("condition", "")).strip())
    ]
    if not conditions:
        return None
    return _read_condition_snapshot(str(user_id), conditions)


def _condition_matches(conditions: List[Tuple[str, str, str]], snapshot) -> bool:
    return condition_matches(
        conditions, snapshot, levels=convert_rank("江湖好手")[1],
        declared_keys=get_title_condition_keys(),
        on_unknown_key=_log_unknown_condition_key_once,
        on_unknown_realm=lambda user, target: logger.warning(f"境界条件无法识别: user={user}, target={target}"),
    )


def _get_condition_actual_value(key: str, snapshot):

    if key == "境界":
        return snapshot.profile.get("level") if snapshot.profile else None

    stats_val = snapshot.statistics.get(key)
    if stats_val not in (None, {}):
        return stats_val

    if key in {"通天塔最高层", "通天塔积分"}:
        field = "max_floor" if key == "通天塔最高层" else "score"
        value = snapshot.tower.get(field)
        if value is not None:
            return value

    if snapshot.profile:
        return snapshot.profile.get(key)
    return None


def _infer_achievement_category(condition_str: str) -> str:
    rules = (
        ("境界突破", ("境界", "突破", "渡劫", "心魔劫")),
        ("战斗挑战", ("讨伐世界BOSS", "通天塔", "切磋", "秘境打怪")),
        ("生活修行", ("炼丹", "鉴石", "闭关", "修仙签到", "灵石修炼", "虚神界")),
        ("探索任务", ("历练", "秘境次数", "悬赏", "宗门任务", "寻心")),
        ("社交传承", ("双修", "拜师", "收徒", "传功", "传承")),
        ("资源交互", ("送灵石", "偷灵石", "抢灵石")),
    )
    for category, keys in rules:
        if any(key in condition_str for key in keys):
            return category
    return "综合成就"


def get_condition_progress_for_user(user_id: str, condition_str: str) -> List[dict]:
    """返回条件进度，用于成就列表展示。"""
    conditions = parse_condition(condition_str)
    snapshot = _read_condition_snapshot(str(user_id), conditions)
    return _condition_progress(conditions, snapshot)


def _condition_progress(conditions: List[Tuple[str, str, str]], snapshot) -> List[dict]:
    progress = []

    for key, op, expected in conditions:
        actual = _get_condition_actual_value(key, snapshot)

        if key == "境界":
            if not actual:
                satisfied = False
                ratio = 0
            else:
                target_level = _normalize_realm_target(expected)
                all_levels = convert_rank("江湖好手")[1]
                if actual not in all_levels or target_level not in all_levels:
                    satisfied = False
                    ratio = 0
                else:
                    actual_index = all_levels.index(actual)
                    target_index = all_levels.index(target_level)
                    satisfied = _compare(actual_index, op, target_index)
                    if satisfied:
                        ratio = 1
                    elif op in (">=", ">") and target_index > 0:
                        ratio = max(min(actual_index / target_index, 1), 0)
                    elif op in ("<=", "<") and actual_index > 0:
                        ratio = max(min(target_index / actual_index, 1), 0)
                    else:
                        ratio = 0

            progress.append({
                "key": key,
                "operator": op,
                "actual": str(actual or "无"),
                "expected": str(expected),
                "display": f"{actual or '无'} / {expected}",
                "ratio": ratio,
                "satisfied": satisfied,
            })
            continue

        actual_value = actual if actual not in (None, "") else 0
        satisfied = _compare(actual_value, op, expected)
        actual_num = _safe_float(actual_value)
        expected_num = _safe_float(expected)

        if actual_num is not None and expected_num not in (None, 0):
            if op in (">=", ">"):
                ratio = max(min(actual_num / expected_num, 1), 0)
            elif op in ("<=", "<"):
                ratio = 1 if satisfied else max(min(expected_num / max(actual_num, 1), 1), 0)
            else:
                ratio = 1 if satisfied else 0
        else:
            ratio = 1 if satisfied else 0

        progress.append({
            "key": key,
            "operator": op,
            "actual": _format_progress_number(actual_value),
            "expected": _format_progress_number(expected),
            "display": f"{_format_progress_number(actual_value)} / {_format_progress_number(expected)}",
            "ratio": ratio,
            "satisfied": satisfied,
        })

    return progress


def get_title_achievement_records(
    user_id: str,
    *,
    snapshot=None,
    unlocked_title_ids=None,
) -> List[dict]:
    """将有条件的称号视为成就，返回用户解锁和进度状态。"""
    if unlocked_title_ids is None:
        unlocked_title_ids = get_user_unlocked_titles(user_id)
    unlocked_ids = set(str(tid) for tid in unlocked_title_ids)
    titles = load_title_data()
    conditions_by_title = {
        str(title_id): parse_condition(str(title_data.get("condition", "")).strip())
        for title_id, title_data in titles.items()
        if str(title_data.get("condition", "")).strip()
    }
    if snapshot is None and conditions_by_title:
        all_conditions = [
            condition for values in conditions_by_title.values() for condition in values
        ]
        if all_conditions:
            snapshot = _read_condition_snapshot(str(user_id), all_conditions)
    records = []

    def sort_key(item):
        title_id = str(item[0])
        return (0, int(title_id)) if title_id.isdigit() else (1, title_id)

    for title_id, title_data in sorted(titles.items(), key=sort_key):
        condition = str(title_data.get("condition", "")).strip()
        if not condition:
            continue

        progress = _condition_progress(conditions_by_title[str(title_id)], snapshot)
        satisfied = bool(progress) and all(item["satisfied"] for item in progress)
        unlocked = str(title_id) in unlocked_ids
        if unlocked or satisfied:
            ratio = 1
        elif progress:
            ratio = min(item["ratio"] for item in progress)
        else:
            ratio = 0

        records.append({
            "id": str(title_id),
            "name": title_data.get("name", str(title_id)),
            "desc": title_data.get("desc", ""),
            "condition": condition,
            "category": _infer_achievement_category(condition),
            "progress": progress,
            "ratio": ratio,
            "satisfied": satisfied,
            "unlocked": unlocked,
        })

    return records


def find_unlockable_titles(
    user_id: str,
    *,
    snapshot=None,
    unlocked_title_ids=None,
) -> List[dict]:
    """
    检查用户是否有新的可解锁称号
    返回: 新解锁的称号列表
    """
    if unlocked_title_ids is None:
        unlocked_title_ids = get_user_unlocked_titles(user_id)
    all_titles = load_title_data()
    conditions_by_title = title_conditions(all_titles)
    if snapshot is None and conditions_by_title:
        all_conditions = [
            condition for values in conditions_by_title.values() for condition in values
        ]
        if all_conditions:
            snapshot = _read_condition_snapshot(str(user_id), all_conditions)
    return _find_unlockable_titles(
        title_catalog=all_titles, snapshot=snapshot,
        unlocked_title_ids=unlocked_title_ids, levels=convert_rank("江湖好手")[1],
    )


def check_and_unlock_titles(user_id: str) -> List[dict]:
    """Compatibility wrapper for non-command callers."""
    from ..admin.impersonation_state import get_impersonating_target
    from .presentation.title_commands import title_application, title_eligibility_application

    application = TitleAutoUnlockApplication(
        title_catalog=load_title_data(), levels=convert_rank("江湖好手")[1],
        eligibility_application=title_eligibility_application,
        title_application=title_application, formatter=format_new_title_message,
    )
    result = application.unlock(
        str(user_id), statistics_user_id=get_impersonating_target(str(user_id)) or str(user_id),
    )
    result.require_success()
    return list(result.newly_unlocked)


def get_user_unlocked_titles(user_id: str) -> List[str]:
    """获取用户已解锁的称号ID列表"""
    from .presentation.title_commands import title_application

    state = title_application.get_state(str(user_id)) or {}
    unlocked_str = state.get("unlocked")
    if not unlocked_str:
        return []
    if isinstance(unlocked_str, str):
        try:
            return json.loads(unlocked_str)
        except Exception:
            return []
    elif isinstance(unlocked_str, list):
        return unlocked_str
    return []


def get_user_equipped_title(user_id: str) -> Optional[str]:
    """获取用户当前装备的称号ID"""
    from .presentation.title_commands import title_application

    state = title_application.get_state(str(user_id)) or {}
    equipped = state.get("equipped")
    if isinstance(equipped, str):
        try:
            equipped = json.loads(equipped)
        except (TypeError, ValueError):
            pass
    return str(equipped) if equipped else None


def grant_title_to_user(user_id: str, title_id: str) -> Tuple[bool, str]:
    """给用户增加称号（不自动装备）"""
    from ...infrastructure.database.game_storage import player_data_manager

    title_data = get_title_by_id(str(title_id))
    if not title_data:
        return False, "称号ID不存在"

    unlocked = get_user_unlocked_titles(user_id)
    unlocked_set = set(str(x) for x in unlocked)

    if str(title_id) in unlocked_set:
        return False, f"用户已拥有称号【{title_data['name']}】"

    unlocked_set.add(str(title_id))
    player_data_manager.update_or_write_data(
        str(user_id), "title", "unlocked",
        json.dumps(list(unlocked_set), ensure_ascii=False)
    )
    return True, f"已赠送称号【{title_data['name']}】"


def equip_title(user_id: str, title_id: str) -> Tuple[bool, str]:
    """装备称号"""
    from ...infrastructure.database.game_storage import player_data_manager

    # 检查称号是否存在
    title_data = get_title_by_id(title_id)
    if not title_data:
        # 尝试通过名称查找
        all_titles = load_title_data()
        for tid, tdata in all_titles.items():
            if tdata['name'] == title_id:
                title_id = tid
                title_data = tdata
                break
        if not title_data:
            return False, "称号不存在！"

    # 检查是否已解锁
    unlocked = get_user_unlocked_titles(user_id)
    if str(title_id) not in unlocked:
        return False, "你还未解锁该称号！"

    # 装备
    player_data_manager.update_or_write_data(
        str(user_id), "title", "equipped", str(title_id)
    )
    return True, f"成功装备称号【{title_data['name']}】！"


def unequip_title(user_id: str) -> Tuple[bool, str]:
    """卸下称号"""
    from ...infrastructure.database.game_storage import player_data_manager

    equipped = get_user_equipped_title(user_id)
    if not equipped:
        return False, "你当前没有装备任何称号！"

    title_data = get_title_by_id(equipped)
    name = title_data['name'] if title_data else equipped

    player_data_manager.update_or_write_data(
        str(user_id), "title", "equipped", ""
    )
    return True, f"成功卸下称号【{name}】！"


def get_equipped_title_display(user_id: str, *, title_id=_TITLE_ID_UNSET) -> str:
    """
    获取用户当前装备称号的显示名称
    如果没有装备称号，返回空字符串
    """
    equipped_id = (
        get_user_equipped_title(user_id)
        if title_id is _TITLE_ID_UNSET
        else title_id
    )
    if not equipped_id:
        return ""
    title_data = get_title_by_id(equipped_id)
    if title_data:
        return title_data['name']
    return ""


def get_equipped_title_id(user_id: str) -> Optional[str]:
    """获取用户当前装备称号的ID"""
    return get_user_equipped_title(user_id)


def get_title_info_text(title_id: str) -> str:
    """获取称号详细信息文本"""
    title_data = get_title_by_id(title_id)
    if not title_data:
        return "未知称号"
    return f"称号：{title_data['name']}\n描述：{title_data['desc']}\n获取条件：{title_data['condition']}"


def refresh_title_cache():
    """刷新称号数据缓存"""
    global _TITLE_CACHE, _TITLE_CONDITION_KEY_CACHE
    try:
        with open(TITLE_JSONPATH, "r", encoding="UTF-8") as f:
            refreshed = json.loads(f.read())
    except FileNotFoundError as exc:
        raise DomainError(
            "title_data_missing", "称号配置文件缺失",
            {"reason": "title_data_missing", "subject": "title_catalog"},
        ) from exc
    except (json.JSONDecodeError, TypeError, ValueError) as exc:
        logger.opt(exception=exc).error("称号数据JSON解析失败，保留最近有效缓存")
        raise DomainError(
            "title_data_invalid", "称号数据JSON格式错误",
            {"reason": "title_data_invalid", "subject": "title_catalog"},
        ) from exc
    if not isinstance(refreshed, dict) or any(not isinstance(item, dict) for item in refreshed.values()):
        raise DomainError(
            "title_data_invalid", "称号数据结构格式错误",
            {"reason": "title_data_invalid", "subject": "title_catalog"},
        )
    _TITLE_CACHE.clear()
    _TITLE_CACHE.update(refreshed)
    _TITLE_CONDITION_KEY_CACHE.clear()
    logger.info("称号数据缓存已刷新")
