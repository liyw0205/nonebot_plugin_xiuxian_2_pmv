import random
from datetime import datetime, timedelta, timezone
from threading import RLock
import time
from zoneinfo import ZoneInfo

from nonebot import require
from nonebot.log import logger
from nonebot.permission import SUPERUSER

from ....adapters.nonebot.event_bridge import Bot, GroupMessageEvent, PrivateMessageEvent
from ....adapters.nonebot.matchers import on_command
from ....infrastructure.config.game_catalog import jsondata
from ....adapters.nonebot.cooldown import Cooldown, assign_bot
from ...combat_settlement.engine import Boss_fight
from ....adapters.nonebot.player_checks import check_user
from ....adapters.nonebot.player_checks import check_user_type
from ....adapters.nonebot.message_helpers import handle_send
from ....infrastructure.observability.player_logs import log_message
from ....core.number_format import number_to
from ....adapters.nonebot.message_helpers import send_help_message
from ....adapters.nonebot.message_helpers import send_msg_handler
from ....adapters.nonebot.player_checks import update_last_check_info_time
from ....infrastructure.config.item_catalog import Items
from ....infrastructure.database.game_storage import (
    PlayerDataManager,
    XiuxianDateManage,
    leave_harm_time,
)
from ....paths import get_paths
from ....infrastructure.ids import UUIDGenerator
from ....infrastructure.clock import SystemClock
from ....infrastructure.random_source import SystemRandom
from ....infrastructure.config.main import XiuConfig
from ...base.cultivation_rules import OtherSet
from ....infrastructure.database.number_binding import percent_exp_reward
from ..application import DemonClaimApplication
from ..application import DemonWaveRefreshApplication
from ..application import SpiritVeinLifecycleApplication
from ..attack_application import DemonAttackApplication
from ..contribution_view import (
    latest_wave,
    render_personal_contribution,
)
from ..application import DemonEventLifecycleApplication
from ..repository import WorldEventClaimSqlRepository
from ..reward_rules import (
    DEMON_EXP_REWARD_CAP_RATE,
    DEMON_STONE_REWARD_CAP,
    DEMON_TALISMAN_ITEM_ID,
    boss_reward_multiplier as _boss_reward_multiplier_rule,
    format_contribution_percent as _format_contribution_percent_rule,
    is_random_reward_item as _is_random_reward_item_rule,
    is_wushang_reward_item as _is_wushang_reward_item_rule,
    pick_random_reward as _pick_random_reward_rule,
    random_reward_pool as _random_reward_pool_rule,
    record_reward_base_hp as _record_reward_base_hp_rule,
    record_reward_contribution as _record_reward_contribution_rule,
    record_reward_multiplier as _record_reward_multiplier_rule,
    record_wave as _record_wave_rule,
    reward_contribution as _reward_contribution_rule,
    sum_reward_contribution as _sum_reward_contribution_rule,
    talisman_reward_count as _demon_talisman_reward_count_rule,
)
from ..reward_settlement import build_demon_reward_plan
from ...player_state.application import PlayerStateApplication


scheduler = require("nonebot_plugin_apscheduler").scheduler
_sql_message_instance = None
_player_data_manager_instance = None
_items_instance = None
demon_claim_application = DemonClaimApplication(
    get_paths().game_db,
    get_paths().player_db,
    repository=WorldEventClaimSqlRepository(get_paths().game_db, get_paths().player_db),
)
player_state_application = PlayerStateApplication(get_paths().player_db)


demon_attack_application = DemonAttackApplication(get_paths().player_db)
demon_event_lifecycle_application = DemonEventLifecycleApplication(get_paths().player_db)
demon_wave_refresh_application = DemonWaveRefreshApplication(get_paths().player_db)
spirit_vein_lifecycle_application = SpiritVeinLifecycleApplication(get_paths().player_db)
runtime_ids = UUIDGenerator()
runtime_clock = SystemClock()
runtime_random = SystemRandom()


def _resolve_player_data_manager():
    global _player_data_manager_instance
    if _player_data_manager_instance is None:
        _player_data_manager_instance = PlayerDataManager()
    return _player_data_manager_instance


class _LazyPlayerDataManager:
    def __getattr__(self, name):
        return getattr(_resolve_player_data_manager(), name)


player_data_manager = _LazyPlayerDataManager()


def _player_data_manager():
    return player_data_manager


def _sql_message():
    global _sql_message_instance
    if _sql_message_instance is None:
        _sql_message_instance = XiuxianDateManage()
    return _sql_message_instance


def _items():
    """Load the shared item catalog only when an event reward needs it."""
    global _items_instance
    if _items_instance is None:
        _items_instance = Items()
    return _items_instance


def _initialize_player_state(user_id: str, profile=None):
    # Compatibility fallback remains available as _sql_message().update_user_hp(user_id).
    result = player_state_application.initialize_if_empty(
        user_id,
        fallback=lambda value: _sql_message().update_user_hp(value),
    )
    if profile is not None and result.hp is not None:
        profile["hp"], profile["mp"], profile["atk"] = result.hp, result.mp, result.atk
    return result

EVENT_TABLE = "world_event_state"
EVENT_KEY = "global"
SPIRIT_VEIN_EVENT_KEY = "spirit_vein"
TIME_FORMAT = "%Y-%m-%d %H:%M:%S"
EVENT_START_HOUR = 18
EVENT_END_HOUR = 22
BOSS_REAL_HP_MULTIPLIER = 10000
MAX_SINGLE_DAMAGE_RATIO = 0.2
MAX_PURSUIT_DAMAGE_RATIO = 0.1
DEMON_ATTACK_LIMIT = 3
DEMON_CHIEF_WAVE = EVENT_END_HOUR - EVENT_START_HOUR + 1
DEMON_CHIEF_HP_MULTIPLIER = 100
DEMON_CHIEF_ATK_MULTIPLIER = 10
DEMON_CHIEF_REWARD_MULTIPLIER = 1.5
SPIRIT_VEIN_TRIGGER_CHANCE = 0.10
SPIRIT_VEIN_MIN_DURATION = 30
SPIRIT_VEIN_MAX_DURATION = 180
SPIRIT_VEIN_EXP_BONUS_RATE = 0.20
SPIRIT_VEIN_TIANTI_BONUS_RATE = 0.20

REALM_LIST = [
    "感气境",
    "练气境",
    "筑基境",
    "结丹境",
    "金丹境",
    "元神境",
    "化神境",
    "炼神境",
    "返虚境",
    "大乘境",
    "虚道境",
    "斩我境",
    "遁一境",
    "至尊境",
    "微光境",
    "星芒境",
    "月华境",
    "耀日境",
    "祭道境",
    "自在境",
    "破虚境",
    "无界境",
    "混元境",
    "造化境",
    "永恒境",
]

DEMON_NAMES = [
    "血衣魔修",
    "噬魂魔君",
    "玄阴散人",
    "赤煞道人",
    "无相魔影",
    "黑莲魔尊",
]
DEMON_CHIEF_NAMES = [
    "万劫魔尊",
    "玄冥魔主",
    "无相天魔",
]

_state_lock = RLock()


world_event_help = on_command("世界事件帮助", priority=5, block=True)
world_event_info = on_command("魔修入侵", aliases={"魔修入侵状态"}, priority=6, block=True)
spirit_vein_info = on_command("天降灵脉", aliases={"天降灵脉状态"}, priority=6, block=True)
start_demon_invasion = on_command("开启魔修入侵", aliases={"魔修入侵开启"}, permission=SUPERUSER, priority=5, block=True)
close_world_event = on_command("关闭魔修入侵", aliases={"魔修入侵关闭"}, permission=SUPERUSER, priority=5, block=True)
start_spirit_vein = on_command("开启天降灵脉", aliases={"天降灵脉开启"}, permission=SUPERUSER, priority=5, block=True)
close_spirit_vein = on_command("关闭天降灵脉", aliases={"天降灵脉关闭"}, permission=SUPERUSER, priority=5, block=True)
attack_demon_invasion = on_command("讨伐魔修", aliases={"攻击魔修", "魔修讨伐"}, priority=6, block=True)
claim_demon_reward = on_command("领取魔修奖励", priority=6, block=True)


__world_event_help__ = f"""
**世界事件帮助**
---
**魔修入侵**
- 开启时间
> 每日 {EVENT_START_HOUR}:00 至 {EVENT_END_HOUR}:00
- 讨伐魔修
> 按自身境界挑战对应境界魔修
- 领取魔修奖励
> 入侵结束或本境魔修被击退后，按贡献领取奖励
- 每期最多讨伐{DEMON_ATTACK_LIMIT}次，每期领取一次
- 当前境界魔修被击退或入侵结束后可领取奖励
- 每小时30分刷新已击退的魔修，已记录贡献会保留到本期领奖
- 第{DEMON_CHIEF_WAVE}波为魔修首领，气血x{DEMON_CHIEF_HP_MULTIPLIER}、攻击x{DEMON_CHIEF_ATK_MULTIPLIER}、贡献结算x{DEMON_CHIEF_REWARD_MULTIPLIER:g}
- 奖励按本期累计贡献结算，领取后不能继续讨伐

**天降灵脉**
- 每小时30分有{int(SPIRIT_VEIN_TRIGGER_CHANCE * 100)}%概率开启
- 每次持续{SPIRIT_VEIN_MIN_DURATION}-{SPIRIT_VEIN_MAX_DURATION}分钟
- 持续期间修炼、出关、虚神界出关获得修为+{int(SPIRIT_VEIN_EXP_BONUS_RATE * 100)}%
- 持续期间炼体结算获得炼体气血+{int(SPIRIT_VEIN_TIANTI_BONUS_RATE * 100)}%
- 天降灵脉
> 查看当前灵脉状态

**规则**
> 每个境界会生成独立魔修。
> 战斗血条只用于对战，真实BOSS血条为战斗血条的{BOSS_REAL_HP_MULTIPLIER}倍。
> 伤害按真实削减血量记录贡献。
> 天降灵脉持续期间再次触发会自动跳过，不刷新持续时间。
""".strip()


def _now() -> datetime:
    return runtime_clock.now()


def _event_timezone():
    """Return the APScheduler timezone used for event business windows."""
    configured = getattr(scheduler, "timezone", None)
    if configured is None:
        return timezone.utc
    if isinstance(configured, str):
        try:
            return ZoneInfo(configured)
        except (KeyError, ValueError):
            logger.warning("世界事件调度器时区无效，回退 UTC：{}", configured)
            return timezone.utc
    return configured


def _event_now(value: datetime | None = None) -> datetime:
    """Project the runtime clock into the scheduler's business timezone."""
    value = value or _now()
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(_event_timezone())


def _current_period() -> str:
    return _event_now().strftime("%Y-%m-%d")


def _format_time(value: datetime) -> str:
    return value.strftime(TIME_FORMAT)


def _parse_time(value) -> datetime | None:
    """把库内墙钟解析成与 ``_now()`` 同一时区帧的 datetime。

    ``_format_time`` 用 ``strftime`` 落库，会丢掉 tz 偏移；读回来是 **naive**，
    而 ``_now()``（``SystemClock``）是 **aware UTC**。两侧直接比较会抛

        TypeError: can't compare offset-naive and offset-aware datetimes

    这正是线上「虚神界出关」等结算法在灵脉加成处崩溃的原因。墙钟一直由同一个 UTC
    时钟写入，所以 naive 一律按 UTC 解释；aware 值统一换算回 UTC，比较与展示都不变。
    """
    if not value:
        return None
    parsed: datetime | None = None
    if isinstance(value, datetime):
        parsed = value
    else:
        for fmt in (TIME_FORMAT, "%Y-%m-%d %H:%M:%S.%f"):
            try:
                parsed = datetime.strptime(str(value), fmt)
                break
            except ValueError:
                continue
    if parsed is None:
        return None
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _to_int(value, default: int = 0) -> int:
    try:
        return int(float(value))
    except (TypeError, ValueError):
        return default


def _to_float(value, default: float = 0.0) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def _reward_contribution(contribution: float) -> float:
    """Compat shim: the rule lives in ``features.world_events.reward_rules``."""
    return _reward_contribution_rule(contribution)


def _is_demon_chief_wave(wave: int) -> bool:
    return max(_to_int(wave, 1), 1) >= DEMON_CHIEF_WAVE


def _format_contribution_percent(contribution: float, reward_multiplier: float = 1.0) -> str:
    """Compat shim: the formatter lives in ``features.world_events.reward_rules``."""
    return _format_contribution_percent_rule(contribution, reward_multiplier)


def _demon_talisman_reward_count(contribution: float) -> int:
    """Compat shim: the tier rule lives in ``features.world_events.reward_rules``."""
    return _demon_talisman_reward_count_rule(contribution)


def _is_wushang_reward_item(item: dict) -> bool:
    """Compat shim: the 无上 rule lives in ``features.world_events.reward_rules``."""
    return _is_wushang_reward_item_rule(item)


def _is_demon_random_reward_item(item: dict, contribution: float) -> bool:
    """Compat shim: pool filtering lives in ``features.world_events.reward_rules``."""
    return _is_random_reward_item_rule(item, contribution)


def _get_demon_random_reward_pool(contribution: float) -> list:
    """Compat shim: the pool is built by ``features.world_events.reward_rules``."""
    return list(_random_reward_pool_rule(_items().items, contribution))


def _pick_demon_random_reward(contribution: float):
    """Compat shim: the 无上 1% re-roll lives in ``features.world_events.reward_rules``."""
    return _pick_random_reward_rule(_get_demon_random_reward_pool(contribution), runtime_random)


def _load_state(event_key: str = EVENT_KEY) -> dict:
    state = _player_data_manager().get_fields(event_key, EVENT_TABLE) or {}
    state.pop("user_id", None)
    state.setdefault("active", 0)
    state.setdefault("status", "idle")
    state.setdefault("event_id", "")
    state.setdefault("event_type", "demon_invasion")
    state.setdefault("name", "魔修入侵")
    state.setdefault("period", "")
    state.setdefault("manual", 0)
    state.setdefault("bosses", {})
    state.setdefault("participants", {})
    state.setdefault("claimed", {})
    state.setdefault("started_at", "")
    state.setdefault("ends_at", "")
    state.setdefault("last_result", "")
    if not isinstance(state.get("bosses"), dict):
        state["bosses"] = {}
    if not isinstance(state.get("participants"), dict):
        state["participants"] = {}
    if not isinstance(state.get("claimed"), dict):
        state["claimed"] = {}
    return state


def _event_id(period: str) -> str:
    return f"demon_invasion:{period}"


def _require_transition_applied(result, operation_id: str) -> None:
    """Do not let a persisted transition failure look like a successful job."""
    status = str(getattr(result, "status", ""))
    if status != "applied":
        raise RuntimeError(
            f"世界事件状态变更失败：operation_id={operation_id} status={status or 'unknown'}"
        )


def _spirit_vein_event_id(started_at: datetime) -> str:
    return f"spirit_vein:{started_at.strftime('%Y%m%d%H%M')}"


def _get_level_power(realm: str) -> int:
    level_data = jsondata.level_data()
    for suffix in ("中期", "初期", "圆满"):
        key = f"{realm}{suffix}"
        if key in level_data:
            return max(_to_int(level_data[key].get("power"), 1), 1)
    return 100000


def _normalize_realm(level: str) -> str:
    level = str(level or "")
    for suffix in ("初期", "中期", "后期", "圆满"):
        if level.endswith(suffix):
            return level[: -len(suffix)]
    if level in REALM_LIST:
        return level
    for realm in REALM_LIST:
        if level.startswith(realm):
            return realm
    return "感气境"


def _create_demon_boss(realm: str, wave: int = 1) -> dict:
    wave = max(1, int(wave))
    is_chief = _is_demon_chief_wave(wave)
    power = _get_level_power(realm)
    battle_hp = int(power * runtime_random.randint(32, 42))
    battle_mp = int(power * runtime_random.randint(6, 9))
    battle_atk = int(power * runtime_random.uniform(3.8, 5.2))
    if is_chief:
        battle_hp *= DEMON_CHIEF_HP_MULTIPLIER
        battle_atk *= DEMON_CHIEF_ATK_MULTIPLIER
    real_hp = battle_hp * BOSS_REAL_HP_MULTIPLIER
    name_pool = DEMON_CHIEF_NAMES if is_chief else DEMON_NAMES
    name = f"{runtime_random.choice(name_pool)}·{realm}"
    return {
        "name": name,
        "jj": realm,
        "wave": wave,
        "气血": battle_hp,
        "总血量": battle_hp,
        "真元": battle_mp,
        "攻击": battle_atk,
        "battle_hp": battle_hp,
        "battle_max_hp": battle_hp,
        "boss_hp": real_hp,
        "boss_max_hp": real_hp,
        "max_stone": DEMON_STONE_REWARD_CAP,
        "stone": DEMON_STONE_REWARD_CAP,
        "monster_type": "boss",
        "is_chief": 1 if is_chief else 0,
        "reward_multiplier": DEMON_CHIEF_REWARD_MULTIPLIER if is_chief else 1.0,
    }


def _create_all_bosses() -> dict:
    return {realm: _create_demon_boss(realm) for realm in REALM_LIST}


def _build_active_state(period: str | None = None, manual: bool = False) -> dict:
    period = period or _current_period()
    now = _event_now()
    return {
        "active": 1,
        "status": "active",
        "event_id": _event_id(period),
        "event_type": "demon_invasion",
        "name": "魔修入侵",
        "period": period,
        "manual": 1 if manual else 0,
        "bosses": _create_all_bosses(),
        "participants": {},
        "claimed": {},
        "started_at": _format_time(now.replace(hour=EVENT_START_HOUR, minute=0, second=0, microsecond=0)),
        "ends_at": _format_time(now.replace(hour=EVENT_END_HOUR, minute=0, second=0, microsecond=0)),
        "last_result": "",
    }


def _build_spirit_vein_state(
    duration_minutes: int | None = None,
    manual: bool = False,
    now: datetime | None = None,
    event_id: str | None = None,
) -> dict:
    now = now or _now()
    duration_minutes = duration_minutes or runtime_random.randint(SPIRIT_VEIN_MIN_DURATION, SPIRIT_VEIN_MAX_DURATION)
    duration_minutes = max(SPIRIT_VEIN_MIN_DURATION, min(int(duration_minutes), SPIRIT_VEIN_MAX_DURATION))
    ends_at = now + timedelta(minutes=duration_minutes)
    return {
        "active": 1,
        "status": "active",
        "event_id": event_id or _spirit_vein_event_id(now),
        "event_type": "spirit_vein",
        "name": "天降灵脉",
        "period": now.strftime("%Y-%m-%d"),
        "manual": 1 if manual else 0,
        "bosses": {},
        "participants": {},
        "claimed": {},
        "started_at": _format_time(now),
        "ends_at": _format_time(ends_at),
        "last_result": f"天降灵脉已开启，持续{duration_minutes}分钟。",
    }


def _is_auto_window(now: datetime | None = None) -> bool:
    now = _event_now(now)
    return EVENT_START_HOUR <= now.hour < EVENT_END_HOUR


def _ensure_spirit_vein_state(now: datetime | None = None) -> dict:
    now = now or _now()
    state = _load_state(SPIRIT_VEIN_EVENT_KEY)
    if state.get("event_type") != "spirit_vein" and not state.get("event_id"):
        state["event_type"] = "spirit_vein"
        state["name"] = "天降灵脉"

    ends_at = _parse_time(state.get("ends_at"))
    if state.get("status") == "active" and ends_at and now >= ends_at:
        operation_id = (
            f"spirit-vein:expire:{state.get('event_id')}:"
            f"{ends_at.strftime('%Y%m%d%H%M%S')}"
        )
        replay = spirit_vein_lifecycle_application.replay(operation_id)
        if replay is not None:
            return replay.state or state
        target = dict(state)
        target["active"] = 0
        target["status"] = "finished"
        target["last_result"] = f"天降灵脉已于{ends_at.strftime('%H:%M')}消散。"
        result = spirit_vein_lifecycle_application.transition(
            operation_id,
            SPIRIT_VEIN_EVENT_KEY,
            "expire",
            state,
            target,
        )
        _require_transition_applied(result, operation_id)
        state = result.state or state
    return state


def _is_spirit_vein_active(now: datetime | None = None) -> bool:
    now = now or _now()
    with _state_lock:
        state = _ensure_spirit_vein_state(now)
    ends_at = _parse_time(state.get("ends_at"))
    return state.get("status") == "active" and bool(ends_at) and now < ends_at


def get_spirit_vein_exp_multiplier() -> float:
    return 1 + SPIRIT_VEIN_EXP_BONUS_RATE if _is_spirit_vein_active() else 1.0


def get_spirit_vein_tianti_multiplier() -> float:
    return 1 + SPIRIT_VEIN_TIANTI_BONUS_RATE if _is_spirit_vein_active() else 1.0


def get_spirit_vein_exp_bonus_msg() -> str:
    if not _is_spirit_vein_active():
        return ""
    return f"\n天降灵脉加成：修为+{int(SPIRIT_VEIN_EXP_BONUS_RATE * 100)}%"


def get_spirit_vein_tianti_bonus_msg() -> str:
    if not _is_spirit_vein_active():
        return ""
    return f"\n天降灵脉加成：炼体气血+{int(SPIRIT_VEIN_TIANTI_BONUS_RATE * 100)}%"


def _build_spirit_vein_message(state: dict) -> str:
    if state.get("status") == "active":
        ends_at = _parse_time(state.get("ends_at"))
        now = _now()
        left_minutes = max(0, int(((ends_at or now) - now).total_seconds() // 60))
        return (
            "【天降灵脉】\n"
            "状态：进行中\n"
            f"开始时间：{state.get('started_at') or '未知'}\n"
            f"结束时间：{state.get('ends_at') or '未知'}\n"
            f"剩余时间：约{left_minutes}分钟\n"
            f"修为加成：+{int(SPIRIT_VEIN_EXP_BONUS_RATE * 100)}%\n"
            f"炼体加成：+{int(SPIRIT_VEIN_TIANTI_BONUS_RATE * 100)}%"
        )
    last_result = state.get("last_result") or "当前没有开启中的天降灵脉。"
    return (
        f"{last_result}\n"
        f"触发规则：每小时30分有{int(SPIRIT_VEIN_TRIGGER_CHANCE * 100)}%概率开启。\n"
        f"开启后持续{SPIRIT_VEIN_MIN_DURATION}-{SPIRIT_VEIN_MAX_DURATION}分钟。"
    )


def _try_start_auto_spirit_vein() -> tuple[dict, str]:
    now = _now()
    state = _ensure_spirit_vein_state(now)
    # The trigger fires in the scheduler's business timezone, while the
    # persisted wall-clock timestamps remain the historical UTC frame.
    slot = _event_now(now).strftime("%Y%m%d%H30")
    operation_id = f"spirit-vein:auto-trigger:{slot}"
    replay = spirit_vein_lifecycle_application.replay(operation_id)
    if replay is not None:
        state = replay.state or state
        if replay.action == "auto_skip":
            return state, "天降灵脉仍在持续，本次触发检查自动跳过。"
        if replay.action == "auto_miss":
            return state, "天降灵脉触发检查完成，本次未开启。"
        return state, f"天降灵脉已自动开启，持续至{state.get('ends_at')}。"

    if state.get("status") == "active":
        action = "auto_skip"
        target = state
    elif runtime_random.random() >= SPIRIT_VEIN_TRIGGER_CHANCE:
        action = "auto_miss"
        target = state
    else:
        action = "auto_start"
        target = _build_spirit_vein_state(
            now=now,
            event_id=f"spirit_vein:{operation_id}",
        )
    result = spirit_vein_lifecycle_application.transition(
        operation_id,
        SPIRIT_VEIN_EVENT_KEY,
        action,
        state,
        target,
    )
    if result.status not in {"applied", "already_active", "not_triggered"}:
        raise RuntimeError(
            f"灵脉自动触发状态变更失败：operation_id={operation_id} "
            f"status={getattr(result, 'status', 'unknown')}"
        )
    state = result.state or state
    if result.action == "auto_skip":
        return state, "天降灵脉仍在持续，本次触发检查自动跳过。"
    if result.action == "auto_miss":
        return state, "天降灵脉触发检查完成，本次未开启。"
    return state, f"天降灵脉已自动开启，持续至{state.get('ends_at')}。"


def _start_spirit_vein_manual(
    operation_id: str,
    duration_minutes: int | None = None,
):
    now = _now()
    state = _ensure_spirit_vein_state(now)
    replay = spirit_vein_lifecycle_application.replay(operation_id)
    if replay is not None:
        return replay
    if state.get("status") == "active":
        action = "manual_start_skip"
        target = state
    else:
        action = "manual_start"
        target = _build_spirit_vein_state(
            duration_minutes=duration_minutes,
            manual=True,
            now=now,
            event_id=f"spirit_vein:{operation_id}",
        )
    return spirit_vein_lifecycle_application.transition(
        operation_id,
        SPIRIT_VEIN_EVENT_KEY,
        action,
        state,
        target,
    )


def _close_spirit_vein_manual(operation_id: str):
    state = _ensure_spirit_vein_state()
    replay = spirit_vein_lifecycle_application.replay(operation_id)
    if replay is not None:
        return replay
    if state.get("status") == "active":
        action = "manual_finish"
        target = dict(state)
        target["active"] = 0
        target["status"] = "finished"
        target["manual"] = 1
        target["last_result"] = "天降灵脉已手动关闭。"
    else:
        action = "manual_finish_skip"
        target = state
    return spirit_vein_lifecycle_application.transition(
        operation_id,
        SPIRIT_VEIN_EVENT_KEY,
        action,
        state,
        target,
    )


def _ensure_daily_state() -> dict:
    state = _load_state()
    period = _current_period()
    is_manual = bool(_to_int(state.get("manual"), 0))
    if _is_auto_window():
        if state.get("status") != "active" or state.get("period") != period:
            return _start_auto_demon_invasion()
    elif state.get("status") == "active" and not is_manual:
        operation_id = f"demon-lifecycle:auto-finish:{state.get('event_id')}"
        replay = demon_event_lifecycle_application.replay(operation_id)
        if replay is not None:
            return replay.state or state
        target = dict(state)
        target["active"] = 0
        target["status"] = "finished"
        target["last_result"] = "今日魔修入侵已于22:00结束。"
        result = demon_event_lifecycle_application.transition(operation_id, EVENT_KEY, "auto_finish", state, target)
        _require_transition_applied(result, operation_id)
        return result.state or state
    return state


def _format_participant_rank(
    participants: dict,
    realm: str | None = None,
    wave: int | None = None,
    limit: int = 5,
) -> str:
    rows = []
    for item in participants.values():
        if realm and item.get("realm") != realm:
            continue
        if wave is not None and _record_wave(item) != wave:
            continue
        rows.append(item)
    rows.sort(key=lambda item: _to_int(item.get("damage"), 0), reverse=True)
    if not rows:
        return "暂无贡献记录"

    lines = []
    for index, item in enumerate(rows[:limit], 1):
        name = item.get("name") or item.get("user_id") or "未知道友"
        damage = _to_int(item.get("damage"), 0)
        attacks = _to_int(item.get("attacks"), 0)
        contribution = _to_float(item.get("reward_contribution"), 0.0)
        base_contribution = _to_float(item.get("base_contribution"), contribution)
        contribution_text = f"，贡献{_format_contribution_percent(base_contribution, _record_reward_multiplier_rule(item))}" if contribution > 0 else ""
        lines.append(f"{index}. {name}：{number_to(damage)}真实伤害{contribution_text}，出手{attacks}次")
    return "\n".join(lines)


def _get_user_boss(state: dict, user_info: dict, create_missing: bool = True) -> tuple[str, dict | None]:
    realm = _normalize_realm(user_info.get("level", ""))
    bosses = state.setdefault("bosses", {})
    boss_info = bosses.get(realm)
    if boss_info is None and create_missing and realm in REALM_LIST:
        boss_info = _create_demon_boss(realm)
        bosses[realm] = boss_info
    elif boss_info is not None:
        boss_info.setdefault("wave", 1)
    return realm, boss_info


def _build_state_message(state: dict, user_info: dict | None = None) -> str:
    status = state.get("status")
    if status == "idle":
        return f"当前没有开启中的魔修入侵。\n开启时间：每日{EVENT_START_HOUR}:00-{EVENT_END_HOUR}:00。"
    if status == "closed":
        return state.get("last_result") or "今日魔修入侵已结束。"

    lines = [
        f"【{state.get('name') or '魔修入侵'}】",
        f"状态：{'进行中' if status == 'active' else '已结束'}",
        f"时间：每日{EVENT_START_HOUR}:00-{EVENT_END_HOUR}:00",
        f"本期：{state.get('period') or _current_period()}",
        f"结束时间：{state.get('ends_at') or '22:00'}",
    ]

    if user_info:
        realm, boss_info = _get_user_boss(state, user_info, create_missing=status == "active")
        if boss_info:
            boss_hp = max(_to_int(boss_info.get("boss_hp"), 0), 0)
            boss_max_hp = max(_to_int(boss_info.get("boss_max_hp"), 0), 1)
            battle_hp = max(_to_int(boss_info.get("battle_hp", boss_info.get("气血")), 0), 0)
            battle_max_hp = max(_to_int(boss_info.get("battle_max_hp", boss_info.get("总血量")), 0), 1)
            boss_title = "魔修首领" if _to_int(boss_info.get("is_chief"), 0) == 1 else "魔修"
            reward_multiplier = _boss_reward_multiplier_rule(boss_info)
            reward_text = "奖励：按贡献结算，可能获得珍稀奖励"
            if reward_multiplier > 1:
                reward_text = f"奖励：首领贡献结算x{reward_multiplier:g}，可能获得珍稀奖励"
            lines.extend(
                [
                    "",
                    f"你的境界{boss_title}：{boss_info.get('name', realm)}（第{max(_to_int(boss_info.get('wave'), 1), 1)}波）",
                    f"真实血条：{number_to(boss_hp)} / {number_to(boss_max_hp)}",
                    f"对战血条：{number_to(battle_hp)} / {number_to(battle_max_hp)}",
                    reward_text,
                    "",
                    "本境界本波贡献排行：",
                    _format_participant_rank(
                        state.get("participants", {}),
                        realm,
                        max(_to_int(boss_info.get("wave"), 1), 1),
                    ),
                ]
            )

    if status == "active":
        lines.append("")
        lines.append("发送【讨伐魔修】参与战斗。")
    else:
        lines.append("")
        lines.append("发送【领取魔修奖励】领取本期贡献奖励。")
    return "\n".join(lines + list(_personal_panel_lines(state, user_info, status)))


def _extract_total_damage(status_list: list, user_id: str) -> int:
    total_damage = 0
    for item in status_list or []:
        for _, stats in item.items():
            if stats.get("team_id") == 0 and str(stats.get("user_id")) == str(user_id):
                total_damage += max(0, _to_int(stats.get("total_dmg"), 0))
    return total_damage


def _participant_key(user_id: str, realm: str, wave: int | None = None) -> str:
    if wave is None:
        return f"{realm}:{user_id}"
    return f"{realm}:{max(_to_int(wave, 1), 1)}:{user_id}"


def _record_wave(record: dict | None) -> int:
    """Compat shim: the wave default lives in the feature domain."""
    return _record_wave_rule(record)


def _find_participant_record(
    state: dict,
    user_id: str,
    preferred_realm: str | None = None,
    preferred_wave: int | None = None,
) -> tuple[str, dict | None]:
    participants = state.get("participants", {})
    if preferred_realm:
        if preferred_wave is not None:
            record_key = _participant_key(user_id, preferred_realm, preferred_wave)
            record = participants.get(record_key)
            if record:
                return record_key, record

        record_key = _participant_key(user_id, preferred_realm)
        record = participants.get(record_key)
        if record and (preferred_wave is None or _record_wave(record) == max(_to_int(preferred_wave, 1), 1)):
            return record_key, record

    for record_key, record in participants.items():
        if str(record.get("user_id")) != str(user_id):
            continue
        if preferred_realm and record.get("realm") != preferred_realm:
            continue
        if preferred_wave is not None and _record_wave(record) != max(_to_int(preferred_wave, 1), 1):
            continue
        return record_key, record
    return "", None


def _has_user_claimed(claimed: dict, user_id: str, record_key: str | None = None) -> bool:
    if claimed.get(str(user_id)):
        return True
    if record_key and claimed.get(record_key):
        return True
    suffix = f":{user_id}"
    for key, value in claimed.items():
        if value and str(key).endswith(suffix):
            return True
    return False


def _claim_key(user_id: str) -> str:
    return str(user_id)


def _record_reward_ready(state: dict, record: dict | None) -> bool:
    if not record:
        return False
    if state.get("status") == "finished":
        return True
    if _to_int(record.get("reward_ready"), 0) == 1:
        return True

    realm = record.get("realm")
    boss_info = state.get("bosses", {}).get(realm)
    if not boss_info:
        return False
    return _record_wave(record) == max(_to_int(boss_info.get("wave"), 1), 1) and _to_int(boss_info.get("boss_hp"), 0) <= 0


def _record_participant(
    state: dict,
    user_info: dict,
    realm: str,
    wave: int,
    damage: int,
    contribution: float,
    reward_multiplier: float,
    killed: bool,
    boss_max_hp: int,
    pursuit_mode: bool,
) -> None:
    user_id = str(user_info["user_id"])
    participants = state.setdefault("participants", {})
    wave = max(1, int(wave))
    record_key = _participant_key(user_id, realm, wave)
    record = participants.get(record_key, {})
    legacy_key, legacy_record = _find_participant_record(state, user_id, realm, wave)
    if legacy_record and legacy_key != record_key:
        record = participants.pop(legacy_key)
    record["user_id"] = user_id
    record["realm"] = realm
    record["wave"] = wave
    record["name"] = user_info.get("user_name") or user_info.get("user_id") or user_id
    record["damage"] = _to_int(record.get("damage"), 0) + max(0, int(damage))
    record["attacks"] = _to_int(record.get("attacks"), 0) + 1
    record["reward_base_hp"] = max(_to_int(record.get("reward_base_hp"), 0), _to_int(boss_max_hp, 0), 1)
    record["reward_total_damage"] = record["reward_base_hp"]
    reward_multiplier = max(_to_float(reward_multiplier, 1.0), 1.0)
    settlement_contribution = max(0.0, float(contribution)) * reward_multiplier
    record["reward_multiplier"] = max(_record_reward_multiplier_rule(record), reward_multiplier)
    record["base_contribution"] = min(
        _to_float(record.get("base_contribution"), 0.0) + max(0.0, float(contribution)),
        1.0,
    )
    record["reward_contribution"] = min(_to_float(record.get("reward_contribution"), 0.0) + settlement_contribution, 1.0)
    if pursuit_mode:
        record["pursuit_damage"] = _to_int(record.get("pursuit_damage"), 0) + max(0, int(damage))
        record["pursuit_contribution"] = min(
            _to_float(record.get("pursuit_contribution"), 0.0) + settlement_contribution,
            1.0,
        )
        record["pursuit_attacks"] = _to_int(record.get("pursuit_attacks"), 0) + 1
    else:
        record["normal_damage"] = _to_int(record.get("normal_damage"), 0) + max(0, int(damage))
        record["normal_contribution"] = min(
            _to_float(record.get("normal_contribution"), 0.0) + settlement_contribution,
            1.0,
        )
        record["normal_attacks"] = _to_int(record.get("normal_attacks"), 0) + 1
    if killed:
        record["last_hit"] = 1
    participants[record_key] = record


def _mark_wave_reward_ready(state: dict, realm: str, wave: int) -> int:
    participants = state.setdefault("participants", {})
    boss_info = state.get("bosses", {}).get(realm, {})
    reward_base_hp = max(_to_int(boss_info.get("boss_max_hp"), 0), 1)
    for item in participants.values():
        if item.get("realm") != realm or _record_wave(item) != wave:
            continue
        if _to_int(item.get("damage"), 0) <= 0:
            continue
        item["reward_ready"] = 1
        item["reward_wave"] = wave
        item["reward_base_hp"] = max(_to_int(item.get("reward_base_hp"), 0), reward_base_hp)
        item["reward_total_damage"] = item["reward_base_hp"]
        if "reward_contribution" not in item:
            base_contribution = min(max(_to_int(item.get("damage"), 0) / max(_to_int(item.get("reward_base_hp"), 0), 1), 0.0), 1.0)
            item["base_contribution"] = base_contribution
            item["reward_contribution"] = min(base_contribution * _record_reward_multiplier_rule(item), 1.0)
    return reward_base_hp


def _record_reward_base_hp(state: dict, record: dict | None, realm: str, wave: int) -> int:
    """Compat shim: the contribution denominator lives in the feature domain."""
    return _record_reward_base_hp_rule(state, record, realm, wave)


def _record_reward_contribution(state: dict, record: dict | None, realm: str, wave: int) -> float:
    """Compat shim: per-record contribution lives in the feature domain."""
    return _record_reward_contribution_rule(state, record, realm, wave)


def _find_user_records(state: dict, user_id: str, preferred_realm: str | None = None) -> list[tuple[str, dict]]:
    participants = state.get("participants", {})
    records: list[tuple[str, dict]] = []

    for record_key, record in participants.items():
        if str(record.get("user_id")) != str(user_id):
            continue
        if _to_int(record.get("damage"), 0) <= 0:
            continue
        records.append((record_key, record))

    def sort_key(item: tuple[str, dict]) -> tuple[int, str]:
        record_key, record = item
        preferred_sort = 0 if preferred_realm and record.get("realm") == preferred_realm else 1
        return preferred_sort, _record_wave(record), record_key

    return sorted(records, key=sort_key)


def _count_user_attacks(state: dict, user_id: str) -> int:
    total = 0
    for record in state.get("participants", {}).values():
        if str(record.get("user_id")) != str(user_id):
            continue
        total += max(_to_int(record.get("attacks"), 0), 0)
    return total


def _sum_reward_contribution(state: dict, records: list[tuple[str, dict]]) -> tuple[int, float, int, int]:
    """Compat shim: the aggregate lives in the feature domain."""
    return _sum_reward_contribution_rule(state, records)


def _start_auto_demon_invasion() -> dict:
    period = _current_period()
    expected = _load_state()
    if expected.get("period") == period and (
        expected.get("status") == "active"
        or (expected.get("status") == "finished" and _to_int(expected.get("manual"), 0))
    ):
        return expected
    operation_id = f"demon-lifecycle:auto-start:{period}"
    replay = demon_event_lifecycle_application.replay(operation_id)
    if replay is not None:
        _require_transition_applied(replay, operation_id)
        if expected.get("event_id") != (replay.state or {}).get("event_id"):
            raise RuntimeError(f"世界事件状态变更失败：operation_id={operation_id} status=state_changed")
        # A receipt proves the start happened; its snapshot is not current state.
        return expected
    target = _build_active_state(period)
    result = demon_event_lifecycle_application.transition(operation_id, EVENT_KEY, "auto_start", expected, target)
    _require_transition_applied(result, operation_id)
    return result.state or expected


def _finish_auto_demon_invasion() -> tuple[dict, bool]:
    state = _load_state()
    if state.get("status") != "active":
        return state, False

    operation_id = f"demon-lifecycle:auto-finish:{state.get('event_id')}"
    replay = demon_event_lifecycle_application.replay(operation_id)
    if replay is not None:
        return replay.state or state, replay.status == "applied"
    target = dict(state)
    target["active"] = 0
    target["status"] = "finished"
    target["last_result"] = "今日魔修入侵已于22:00结束。"
    result = demon_event_lifecycle_application.transition(operation_id, EVENT_KEY, "auto_finish", state, target)
    _require_transition_applied(result, operation_id)
    return result.state or state, result.status == "applied"


def _refresh_defeated_demon_bosses() -> tuple[dict, list[str]]:
    state = _ensure_daily_state()
    if state.get("status") != "active":
        return state, []

    slot = _event_now().strftime("%Y%m%d%H30")
    operation_id = f"demon-wave-refresh:{state.get('event_id')}:{slot}"
    replay = demon_wave_refresh_application.replay(operation_id)
    if replay is not None:
        return replay.state or state, list(replay.refreshed_realms)
    next_bosses = {}
    for realm, boss_info in state.get("bosses", {}).items():
        if _to_int(boss_info.get("boss_hp"), 0) <= 0:
            next_bosses[realm] = _create_demon_boss(realm, wave=max(_to_int(boss_info.get("wave"), 1), 1) + 1)
    realms = list(next_bosses)
    last_result = f"每小时30分刷新检查：{', '.join(realms)}魔修已重新入侵。"
    result = demon_wave_refresh_application.refresh(
        operation_id, EVENT_KEY, state, next_bosses, last_result
    )
    _require_transition_applied(result, operation_id)
    return result.state or state, list(result.refreshed_realms)


@scheduler.scheduled_job(
    "cron",
    hour=f"{EVENT_START_HOUR},{EVENT_END_HOUR}",
    minute=0,
    id="demon_invasion_schedule",
    coalesce=True,
    max_instances=1,
    misfire_grace_time=300,
)
async def demon_invasion_schedule_job():
    now = _event_now()
    with _state_lock:
        if now.hour == EVENT_START_HOUR:
            state = _start_auto_demon_invasion()
            if state.get("status") == "active":
                log_text = f"每日魔修入侵已自动开启，本期生成{len(state.get('bosses', {}))}个境界魔修。"
            else:
                log_text = "每日魔修入侵开启检查完成，保留本期已结束状态。"
        elif now.hour == EVENT_END_HOUR:
            _, finished = _finish_auto_demon_invasion()
            log_text = "每日魔修入侵已自动结束。" if finished else "每日魔修入侵结束检查完成，当前无进行中的入侵。"
        else:
            log_text = ""

    if log_text:
        logger.info(log_text)


@scheduler.scheduled_job(
    "cron",
    hour=f"{EVENT_START_HOUR}-{EVENT_END_HOUR - 1}",
    minute=30,
    second=0,
    id="demon_invasion_refresh_schedule",
    misfire_grace_time=300,
    coalesce=True,
    max_instances=1,
)
async def demon_invasion_refresh_schedule_job():
    with _state_lock:
        _, refreshed_realms = _refresh_defeated_demon_bosses()
    if refreshed_realms:
        logger.info(f"魔修入侵刷新检查完成，刷新境界：{', '.join(refreshed_realms)}")
    else:
        logger.info("魔修入侵刷新检查完成，暂无已击退魔修需要刷新。")


@scheduler.scheduled_job(
    "cron",
    minute=30,
    second=0,
    id="spirit_vein_schedule",
    misfire_grace_time=300,
    coalesce=True,
    max_instances=1,
)
async def spirit_vein_schedule_job():
    with _state_lock:
        _, log_text = _try_start_auto_spirit_vein()
    logger.info(log_text)


@world_event_help.handle(parameterless=[Cooldown(cd_time=0)])
async def world_event_help_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    await send_help_message(
        bot,
        event,
        __world_event_help__,
        k1="状态",
        v1="魔修入侵状态",
        k2="灵脉",
        v2="天降灵脉",
        k3="讨伐",
        v3="讨伐魔修",
    )
    await world_event_help.finish()


@world_event_info.handle(parameterless=[Cooldown(cd_time=0)])
async def world_event_info_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    is_user, user_info, _ = check_user(event)
    with _state_lock:
        state = _ensure_daily_state()
        msg = _build_state_message(state, user_info if is_user else None)
    await handle_send(
        bot,
        event,
        msg,
        md_type="世界事件",
        k1="讨伐",
        v1="讨伐魔修",
        k2="领奖",
        v2="领取魔修奖励",
        k3="帮助",
        v3="世界事件帮助",
    )
    await world_event_info.finish()


@spirit_vein_info.handle(parameterless=[Cooldown(cd_time=0)])
async def spirit_vein_info_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    with _state_lock:
        state = _ensure_spirit_vein_state()
        msg = _build_spirit_vein_message(state)
    await handle_send(
        bot,
        event,
        msg,
        md_type="世界事件",
        k1="修炼",
        v1="修炼",
        k2="出关",
        v2="出关",
        k3="炼体",
        v3="炼体结算",
    )
    await spirit_vein_info.finish()


@start_demon_invasion.handle(parameterless=[Cooldown(cd_time=0)])
async def start_demon_invasion_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    with _state_lock:
        expected = _load_state()
        message_id = getattr(event, "message_id", "") or getattr(event, "id", "") or runtime_ids.new_id()
        operation_id = f"demon-lifecycle:manual-start:{message_id}"
        replay = demon_event_lifecycle_application.replay(operation_id)
        if replay is not None:
            state = replay.state or expected
        else:
            target = _build_active_state(_current_period(), manual=True)
            result = demon_event_lifecycle_application.transition(operation_id, EVENT_KEY, "manual_start", expected, target)
            state = result.state or expected
    if state.get("status") == "active":
        msg = (
            "魔修入侵已手动开启。\n"
            f"本期生成{len(state.get('bosses', {}))}个境界魔修。\n"
            "玩家发送【讨伐魔修】会自动挑战自身境界魔修。"
        )
    else:
        msg = "魔修入侵未开启：本期状态冲突。"
    await handle_send(bot, event, msg, md_type="世界事件", k1="状态", v1="魔修入侵状态")
    await start_demon_invasion.finish()


@start_spirit_vein.handle(parameterless=[Cooldown(cd_time=0)])
async def start_spirit_vein_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    with _state_lock:
        message_id = getattr(event, "message_id", "") or getattr(event, "id", "") or runtime_ids.new_id()
        operation_id = f"spirit-vein:manual-start:{message_id}"
        result = _start_spirit_vein_manual(operation_id)
        state = result.state or {}
    if result.action == "manual_start" and result.status == "applied":
        msg = (
            "天降灵脉已手动开启。\n"
            f"持续至：{state.get('ends_at')}\n"
            f"修为加成：+{int(SPIRIT_VEIN_EXP_BONUS_RATE * 100)}%\n"
            f"炼体加成：+{int(SPIRIT_VEIN_TIANTI_BONUS_RATE * 100)}%"
        )
    elif result.status == "already_active":
        msg = f"天降灵脉仍在持续，结束时间保持为：{state.get('ends_at')}"
    else:
        msg = "天降灵脉未开启：本期状态冲突。"
    await handle_send(bot, event, msg, md_type="世界事件", k1="状态", v1="天降灵脉状态")
    await start_spirit_vein.finish()


@close_world_event.handle(parameterless=[Cooldown(cd_time=0)])
async def close_world_event_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    with _state_lock:
        state = _load_state()
        message_id = getattr(event, "message_id", "") or getattr(event, "id", "") or runtime_ids.new_id()
        operation_id = f"demon-lifecycle:manual-finish:{message_id}"
        replay = demon_event_lifecycle_application.replay(operation_id)
        if replay is not None:
            result = replay
        else:
            target = dict(state)
            target["active"] = 0
            target["status"] = "finished"
            target["manual"] = 1
            target["last_result"] = "魔修入侵已手动结束。"
            result = demon_event_lifecycle_application.transition(
                operation_id, EVENT_KEY, "manual_finish", state, target
            )
    msg = "魔修入侵已手动结束。" if result.state and result.state.get("status") == "finished" else "当前没有进行中的魔修入侵。"
    await handle_send(bot, event, msg, md_type="世界事件", k1="状态", v1="魔修入侵状态")
    await close_world_event.finish()


@close_spirit_vein.handle(parameterless=[Cooldown(cd_time=0)])
async def close_spirit_vein_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    with _state_lock:
        message_id = getattr(event, "message_id", "") or getattr(event, "id", "") or runtime_ids.new_id()
        operation_id = f"spirit-vein:manual-finish:{message_id}"
        result = _close_spirit_vein_manual(operation_id)
    msg = (
        "天降灵脉已手动关闭。"
        if result.action == "manual_finish" and result.status == "applied"
        else "当前没有开启中的天降灵脉。"
    )
    await handle_send(bot, event, msg, md_type="世界事件", k1="状态", v1="天降灵脉状态")
    await close_spirit_vein.finish()


@attack_demon_invasion.handle(parameterless=[Cooldown(cd_time=30)])
async def attack_demon_invasion_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    is_user, user_info, msg = check_user(event)
    if not is_user:
        await handle_send(bot, event, msg, md_type="我要修仙")
        await attack_demon_invasion.finish()

    user_id = str(user_info["user_id"])
    event_message_id = str(getattr(event, "message_id", "") or getattr(event, "id", "") or "").strip()
    # 先回放：成功后次数/HP 会挡住同事件幂等，且避免二次开战。
    # event_id 在 operation 里，先用 get_result 扫近期不可行；用 stable op 前缀后在 settle 内按 op_id 查。
    # 这里在拿到 event_id 前无法完整 op_id，故在 settle 后处理 duplicate；同时把 op_id 构造前移到开战前。
    is_type, msg = check_user_type(user_id, 0)
    if not is_type:
        await handle_send(bot, event, msg, md_type="世界事件", k1="帮助", v1="世界事件帮助")
        await attack_demon_invasion.finish()

    update_last_check_info_time(user_id)
    if user_info["hp"] is None or user_info["hp"] == 0:
        _initialize_player_state(user_id, user_info)
        user_info = _sql_message().get_user_info_with_id(user_id)

    if user_info["hp"] <= user_info["exp"] / 10:
        harm_time = leave_harm_time(user_id)
        msg = (
            f"重伤未愈，动弹不得！距离脱离危险还需要{harm_time}分钟！\n"
            f"请道友进行闭关，或者使用药品恢复气血。"
        )
        await handle_send(bot, event, msg, md_type="世界事件", k1="状态", v1="我的状态")
        await attack_demon_invasion.finish()

    with _state_lock:
        state = _ensure_daily_state()
        no_active_event = state.get("status") != "active"
        attack_limit_msg = ""
        realm = ""
        boss_snapshot = {}
        expected_boss_snapshot = {}
        event_snapshot = {}
        participants_snapshot = {}
        battle_hp = 1
        pursuit_mode = False
        if not no_active_event:
            realm, boss_info = _get_user_boss(state, user_info)
            if boss_info is None:
                no_active_event = True
            else:
                boss_wave = max(_to_int(boss_info.get("wave"), 1), 1)
                record_key, _ = _find_participant_record(state, user_id, realm, boss_wave)
                existing_attacks = _count_user_attacks(state, user_id)
                boss_defeated = _to_int(boss_info.get("boss_hp"), 0) <= 0
                already_claimed = _has_user_claimed(state.get("claimed", {}), user_id, record_key)
                if already_claimed:
                    attack_limit_msg = "你已领取本期魔修奖励，不能继续讨伐。"
                elif existing_attacks >= DEMON_ATTACK_LIMIT:
                    attack_limit_msg = f"你本期已经讨伐魔修{DEMON_ATTACK_LIMIT}次，不能继续出手。"
                else:
                    pursuit_mode = boss_defeated
                    boss_snapshot = dict(boss_info)
                    expected_boss_snapshot = dict(boss_info)
                    event_snapshot = {"status": state.get("status"), "event_id": state.get("event_id")}
                    participants_snapshot = dict(state.get("participants", {}))
                    battle_hp = max(_to_int(boss_snapshot.get("battle_max_hp", boss_snapshot.get("battle_hp")), 0), 1)
                    boss_snapshot["气血"] = battle_hp
                    boss_snapshot["总血量"] = max(_to_int(boss_snapshot.get("battle_max_hp", boss_snapshot.get("总血量")), 0), 1)

    if no_active_event:
        msg = f"当前没有正在进行的魔修入侵。\n开启时间：每日{EVENT_START_HOUR}:00-{EVENT_END_HOUR}:00。"
        await handle_send(bot, event, msg, md_type="世界事件", k1="状态", v1="魔修入侵状态")
        await attack_demon_invasion.finish()
    if attack_limit_msg:
        await handle_send(bot, event, attack_limit_msg, md_type="世界事件", k1="领奖", v1="领取魔修奖励")
        await attack_demon_invasion.finish()

    operation_id = (
        f"demon-attack:{event_snapshot.get('event_id')}:{user_id}:{event_message_id}"
        if event_message_id
        else f"demon-attack:{event_snapshot.get('event_id')}:{user_id}:{runtime_ids.new_id()}"
    )
    prior_attack = demon_attack_application.get_result(operation_id)
    if prior_attack is not None and prior_attack.status in {"applied", "duplicate"}:
        msg = (
            f"讨伐已结算（重放）。\n"
            f"本次贡献：{number_to(prior_attack.real_damage)}\n"
            f"该讨伐请求已经处理，无需重复提交。"
        )
        await handle_send(bot, event, msg, md_type="世界事件", k1="领奖", v1="领取魔修奖励", k2="状态", v2="魔修入侵状态")
        await attack_demon_invasion.finish()

    result, victor, bossinfo_new, status_list = await Boss_fight(
        user_id,
        boss_snapshot,
        bot_id=bot.self_id,
        return_status=True,
    )

    total_damage = _extract_total_damage(status_list, user_id)

    real_damage = 0
    boss_now_hp = 0
    boss_all_hp = 1
    killed = False
    contribution_ratio = 0.0
    reward_multiplier = 1.0
    total_contribution = 0.0
    attack_duplicate_after_fight = False
    with _state_lock:
        settlement = demon_attack_application.settle(
            operation_id=operation_id, user_id=str(user_id), event_key=EVENT_KEY,
            user_name=user_info.get("user_name", user_id), realm=realm,
            total_damage=total_damage, expected_event=event_snapshot,
            expected_boss=expected_boss_snapshot, expected_participants=participants_snapshot,
            attack_limit=DEMON_ATTACK_LIMIT, real_hp_multiplier=BOSS_REAL_HP_MULTIPLIER,
            max_damage_ratio=MAX_SINGLE_DAMAGE_RATIO, max_pursuit_ratio=MAX_PURSUIT_DAMAGE_RATIO,
        )
    if settlement.status == "duplicate":
        msg = (
            f"讨伐已结算（重放）。\n"
            f"本次贡献：{number_to(settlement.real_damage)}\n"
            f"该讨伐请求已经处理，无需重复提交。"
        )
        await handle_send(bot, event, msg, md_type="世界事件", k1="领奖", v1="领取魔修奖励", k2="状态", v2="魔修入侵状态")
        await attack_demon_invasion.finish()
    battle_closed = settlement.status != "applied"
    attack_duplicate_after_fight = settlement.status == "already_settled"
    if not battle_closed:
        real_damage = settlement.real_damage
        boss_now_hp = settlement.boss_now_hp
        boss_all_hp = settlement.boss_all_hp
        killed = settlement.killed
        pursuit_mode = settlement.pursuit_mode
        contribution_ratio = settlement.contribution_ratio
        reward_multiplier = settlement.reward_multiplier
        total_contribution = settlement.total_contribution

    if battle_closed:
        msg = "你本期次数已用尽或已领取本期奖励，本次战斗未重复计入贡献。" if attack_duplicate_after_fight else "本场魔修入侵已经结束或已刷新，本次战斗未计入贡献。"
        await handle_send(bot, event, msg, md_type="世界事件", k1="领奖", v1="领取魔修奖励")
        await attack_demon_invasion.finish()

    try:
        await send_msg_handler(bot, event, result)
    except Exception:
        msg = "对战消息发送错误，可能被风控。\n"
    else:
        msg = ""

    if pursuit_mode:
        msg += (
            f"道友追击已败退的{boss_snapshot.get('name', '魔修')}。\n"
            f"本次战斗造成伤害：{number_to(total_damage)}\n"
            f"本次追击贡献：{number_to(real_damage)}（{_format_contribution_percent(contribution_ratio, reward_multiplier)}）\n"
            f"本期总贡献：{total_contribution * 100:.2f}%\n"
            f"{realm}魔修真实血量：{number_to(boss_now_hp)} / {number_to(boss_all_hp)}"
        )
    elif killed:
        msg += (
            f"恭喜道友击退{boss_snapshot.get('name', '魔修')}！\n"
            f"本次战斗造成伤害：{number_to(total_damage)}\n"
            f"本次贡献：{number_to(real_damage)}（{_format_contribution_percent(contribution_ratio, reward_multiplier)}）\n"
            f"本期总贡献：{total_contribution * 100:.2f}%\n"
            f"参与者可发送【领取魔修奖励】按本期累计贡献领取奖励，领取后不能继续讨伐。"
        )
    else:
        result_text = "战胜了魔修化身" if victor == "群友赢了" else "不敌魔修，负伤退走"
        msg += (
            f"道友{result_text}。\n"
            f"本次战斗造成伤害：{number_to(total_damage)}\n"
            f"本次贡献：{number_to(real_damage)}（{_format_contribution_percent(contribution_ratio, reward_multiplier)}）\n"
            f"本期总贡献：{total_contribution * 100:.2f}%\n"
            f"{realm}魔修真实血量：{number_to(boss_now_hp)} / {number_to(boss_all_hp)}"
        )

    await handle_send(
        bot,
        event,
        msg,
        md_type="世界事件",
        k1="领奖",
        v1="领取魔修奖励",
        k2="状态",
        v2="魔修入侵状态",
        k3="帮助",
        v3="世界事件帮助",
    )
    log_message(user_id, msg)
    await attack_demon_invasion.finish()


@claim_demon_reward.handle(parameterless=[Cooldown(cd_time=0)])
async def claim_demon_reward_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    is_user, user_info, msg = check_user(event)
    if not is_user:
        await handle_send(bot, event, msg, md_type="我要修仙")
        await claim_demon_reward.finish()

    user_id = str(user_info["user_id"])
    event_message_id = str(getattr(event, "message_id", "") or getattr(event, "id", "") or "").strip()
    # claim op_id needs event_id; replay lookup happens before reward generation.
    with _state_lock:
        state = _ensure_daily_state()
        preferred_realm = _normalize_realm(user_info.get("level", ""))
        records = _find_user_records(state, user_id, preferred_realm)
        realms = sorted({record.get("realm") or preferred_realm for _, record in records})
        realm = "、".join(realms) if realms else preferred_realm
        damage, raw_contribution, first_wave, last_wave = _sum_reward_contribution(state, records)
        reward_ready = bool(records) and all(_record_reward_ready(state, record) for _, record in records)
        no_reward_event = state.get("status") not in ("active", "finished")
        no_contribution = not records or damage <= 0
        reward_pending = state.get("status") == "active" and not no_contribution and not reward_ready

        claimed = state.setdefault("claimed", {})
        claim_key = _claim_key(user_id)
        claim_event_id_preview = str(state.get("event_id", ""))
        claim_op_preview = (
            f"demon-claim:{claim_event_id_preview}:{user_id}:{event_message_id}"
            if event_message_id
            else ""
        )
        prior_claim = demon_claim_application.get_result(claim_op_preview) if claim_op_preview else None
        already_claimed = _has_user_claimed(claimed, user_id, claim_key) if not no_reward_event else False
        plan = None
        random_reward_text = "未获得"
        max_exp_reward: int | None = None
        exp_reward = 0

        if prior_claim is None and not (reward_pending or no_reward_event or no_contribution or already_claimed):
            plan = build_demon_reward_plan(
                raw_contribution=raw_contribution,
                talisman_item=_items().get_data_by_item_id(DEMON_TALISMAN_ITEM_ID),
                item_catalog=_items().items,
                rng=runtime_random,
            )
            contribution = plan.contribution
            stone_reward = plan.stone
            # 最高约 5%×贡献，再按境界 rank 压制（与双修/塔一致）
            exp_reward = percent_exp_reward(
                max(_to_int(user_info.get("exp"), 0), 1),
                plan.exp_rate,
                user_info.get("level"),
                anchor="gap",
            )
            # 与其他修为发放路径一致：单次奖励不得越过本境修为上限。
            max_exp_reward = int(
                int(OtherSet().set_closing_type(user_info["level"]))
                * XiuConfig().closing_exp_upper_limit
            )
            talisman_reward = plan.talisman_count
            random_reward_text = plan.random_reward_text

            expected_claimed = dict(claimed)
            claim_event_id = str(state.get("event_id", ""))

    if prior_claim is not None:
        if prior_claim.ok:
            claim_data = prior_claim.data or {}
            claim_result_stone = int(claim_data.get("stone", 0) or 0)
            claim_result_exp = int(claim_data.get("exp", 0) or 0)
            msg = (
                f"领取魔修入侵奖励成功！\n"
                f"获得灵石：{number_to(claim_result_stone)}\n"
                f"获得修为：{number_to(claim_result_exp)}\n"
                f"该领奖请求已经处理，无需重复提交。"
            )
        else:
            msg = prior_claim.message or "魔修入侵奖励暂时无法领取。"
        await handle_send(bot, event, msg, md_type="世界事件", k1="状态", v1="魔修入侵状态")
        await claim_demon_reward.finish()

    if reward_pending:
        msg = f"你参与的{realm}魔修尚未被击退，暂不能领取奖励。"
        await handle_send(bot, event, msg, md_type="世界事件", k1="讨伐", v1="讨伐魔修")
        await claim_demon_reward.finish()
    if no_reward_event:
        msg = "当前没有可领取奖励的魔修入侵。"
        await handle_send(bot, event, msg, md_type="世界事件", k1="状态", v1="魔修入侵状态")
        await claim_demon_reward.finish()
    if no_contribution:
        msg = f"你没有本期{realm}魔修入侵的有效贡献，无法领取奖励。"
        await handle_send(bot, event, msg, md_type="世界事件", k1="状态", v1="魔修入侵状态")
        await claim_demon_reward.finish()
    if already_claimed:
        msg = "你已经领取过本期魔修入侵奖励了。"
        await handle_send(bot, event, msg, md_type="世界事件", k1="状态", v1="魔修入侵状态")
        await claim_demon_reward.finish()

    reward_items = [dict(item) for item in (plan.items if plan is not None else ())]

    operation_id = (
        f"demon-claim:{claim_event_id}:{user_id}:{event_message_id}"
        if event_message_id
        else f"demon-claim:{claim_event_id}:{user_id}:{runtime_ids.new_id()}"
    )
    claim_outcome = demon_claim_application.claim(
        operation_id=operation_id,
        event_key=EVENT_KEY,
        event_id=claim_event_id,
        user_id=user_id,
        expected_claimed=expected_claimed,
        stone=stone_reward,
        exp=exp_reward,
        items=reward_items,
        max_goods_num=XiuConfig().max_goods_num,
        max_exp=max_exp_reward,
    )
    claim_data = claim_outcome.data or {}
    claim_result_status = str(claim_data.get("status", "failed"))
    claim_result_stone = int(claim_data.get("stone", stone_reward) or 0)
    claim_result_exp = int(claim_data.get("exp", exp_reward) or 0)
    if claim_outcome.ok and (claim_result_status == "duplicate" or claim_outcome.replayed):
        msg = (
            f"领取魔修入侵奖励成功！\n"
            f"获得灵石：{number_to(claim_result_stone)}\n"
            f"获得修为：{number_to(claim_result_exp)}\n"
            f"该领奖请求已经处理，无需重复提交。"
        )
        await handle_send(bot, event, msg, md_type="世界事件", k1="状态", v1="魔修入侵状态")
        await claim_demon_reward.finish()
    if claim_result_status == "already_claimed":
        await handle_send(bot, event, "你已经领取过本期魔修入侵奖励了。")
        await claim_demon_reward.finish()
    if claim_result_status == "inventory_full":
        await handle_send(bot, event, "背包物品已达上限，本期奖励尚未领取。")
        await claim_demon_reward.finish()
    if claim_result_status in {"state_changed", "user_missing"}:
        await handle_send(bot, event, claim_outcome.message or "领奖未完成：贡献或领奖状态已更新，请重新领取。")
        await claim_demon_reward.finish()
    if not claim_outcome.ok:
        await handle_send(bot, event, claim_outcome.message or "魔修入侵奖励暂时无法领取。")
        await claim_demon_reward.finish()

    contribution_text = f"{raw_contribution * 100:.2f}%"
    if abs(contribution - raw_contribution) > 1e-12:
        contribution_text += f"（按{contribution * 100:.2f}%结算）"
    if first_wave <= 0:
        wave_text = "未知"
    elif first_wave == last_wave:
        wave_text = f"第{first_wave}波"
    else:
        wave_text = f"第{first_wave}-{last_wave}波"

    msg = (
        f"领取魔修入侵奖励成功！\n"
        f"对应境界：{realm}\n"
        f"对应波次：{wave_text}\n"
        f"贡献伤害：{number_to(damage)}\n"
        f"贡献占比：{contribution_text}\n"
        f"获得灵石：{number_to(stone_reward)}\n"
        f"获得修为：{number_to(claim_result_exp)}"
        + ("（已达本境修为上限，超出部分未发放）" if claim_result_exp < exp_reward else "")
        + "\n"
        f"获得灵签宝箓：{talisman_reward}个\n"
        f"珍稀奖励：{random_reward_text}"
    )
    await handle_send(
        bot,
        event,
        msg,
        md_type="世界事件",
        k1="状态",
        v1="魔修入侵状态",
        k2="任务",
        v2="我的任务",
        k3="成就",
        v3="我的成就",
    )
    await claim_demon_reward.finish()


def _personal_panel_lines(
    state: dict, user_info: dict | None, status: str | None
) -> tuple[str, ...]:
    if not user_info:
        return ()
    realm = _normalize_realm(user_info.get("level", ""))
    user_id = str(user_info.get("user_id", ""))
    boss_info = (state.get("bosses") or {}).get(realm) or {}
    wave = max(_to_int(boss_info.get("wave"), 1), 1)
    if not boss_info:
        wave = latest_wave(state.get("participants", {}), user_id, realm)
    return (
        "",
        *render_personal_contribution(
            state.get("participants", {}),
            state.get("claimed", {}),
            user_id,
            realm,
            wave,
            active=status == "active",
            number=number_to,
        ),
    )
