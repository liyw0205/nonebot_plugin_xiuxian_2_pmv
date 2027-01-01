try:
    import ujson as json
except ImportError:
    import json

import asyncio
import hashlib
from datetime import datetime, timedelta
from ....core.errors import DomainError
from ....core.result import OperationOutcome
from ....paths import get_paths
from ....adapters.nonebot.matchers import on_command
from ....compatibility.framework import logger, MatcherException, ProcessException
from ....compatibility.framework import CommandArg

from ....adapters.nonebot.event_bridge import Bot, Message, GroupMessageEvent, PrivateMessageEvent
from ....adapters.nonebot.cooldown import assign_bot, Cooldown
from ....adapters.nonebot.markdown import build_md_command_link
from ....adapters.nonebot.player_checks import check_user
from ..eligibility import map_mission_eligibility
from ....adapters.nonebot.message_helpers import handle_send
from ....core.number_format import number_to
from ....adapters.nonebot.message_helpers import send_msg_handler
from ....adapters.nonebot.message_helpers import send_help_message
from ....infrastructure.config.item_catalog import Items
from ....infrastructure.config.main import XiuConfig, base_rank
from ....core.quantity import parse_quantity
from ..schemas import (
    MapCombatLifecycleResult,
    MapDongfuBuildResult,
    MapExploreSettlementResult,
    MapExploreStartResult,
    MapInteractiveActionResult,
    MapMissionClaimResult,
    SeedPurchaseResult,
)

from ...combat_settlement.application import CombatSettlementApplication
from ...combat_settlement.engine import resolve_final_user_statuses
from ..application import MapApplication, combat_confirmation
from ..domain import decide_interactive_action, decide_interactive_reward
from ..rewards import MapRewardResolver
from ..static_data import MapStaticDataProvider
from ....compatibility.legacy_map_battle import build_legacy_map_battle_runner
from ..._legacy_application import result_data
from ....adapters.nonebot.command_guard import guard_command, report_exception, result_failure
from ....infrastructure.clock import SystemClock
from ....infrastructure.random_source import SystemRandom
from ....infrastructure.json_document import JsonDocumentReader
from ....infrastructure.ids import UUIDGenerator

combat_settlement_application = CombatSettlementApplication(
    get_paths().game_db,
    get_paths().player_db,
)
map_application = MapApplication(
    get_paths().game_db,
    get_paths().player_db,
    combat_runner=build_legacy_map_battle_runner(),
)
dao_battle_application = CombatSettlementApplication(
    get_paths().game_db,
    get_paths().player_db,
)

runtime_clock = SystemClock()
runtime_random = SystemRandom()
runtime_ids = UUIDGenerator()


def configure_map_application(application: MapApplication) -> None:
    global map_application
    map_application = application


class _LazyMapItemCatalog:
    def __init__(self):
        self._catalog = None

    def _get_catalog(self):
        if self._catalog is None:
            self._catalog = Items()
        return self._catalog

    def get_data_by_item_id(self, item_id):
        return self._get_catalog().get_data_by_item_id(item_id)

    def get_random_id_list_by_rank_and_item_type(self, rank, item_type):
        return self._get_catalog().get_random_id_list_by_rank_and_item_type(
            rank,
            item_type,
        )


map_item_catalog = _LazyMapItemCatalog()


def _combat_lifecycle_result(data):
    if data is None:
        return None
    return MapCombatLifecycleResult(str(data.get("status", "state_changed")), int(data.get("stamina", 0) or 0), data.get("task") or {}, str(data.get("snapshot", "")), reason=str(data.get("reason") or (data.get("task") or {}).get("_rejection_reason") or ("legacy_rejection" if data.get("status") == "state_changed" else "")), subject=str(data.get("subject", "actor")))


def _finish_interactive_failure(operation_id, user_id, action_id, outcome, cooldown_until):
    result = map_application.interactive_failure(
        operation_id=operation_id,
        user_id=user_id,
        action_id=action_id,
        outcome=outcome,
        cooldown_until=cooldown_until,
    )
    return MapInteractiveActionResult(
        str(result.data.get("status", result.code)),
        action=result.data.get("action", {}),
        reason=str(result.data.get("reason", "")),
        subject=str(result.data.get("subject", "actor")),
    )

MAP_FILE = get_paths().data / "地图.json"
map_data_provider = MapStaticDataProvider(
    reader=JsonDocumentReader(),
    path=MAP_FILE,
)
MAP_TABLE = "map_status"
MAP_MISSION_TABLE = "map_mission"
DONGFU_TABLE = "dongfu_status"
EXPLORE_TABLE = "map_explore_status"

# 持久化限制表
MAP_LIMIT_TABLE = "map_daily_limit"
MAP_CD_TABLE = "map_cooldown"

# =========================================
# 洞府配置
# =========================================
DONGFU_COST = 100000000
FORBIDDEN_DONGFU_TYPES = {"坊市", "渡口", "驿站", "交通", "关隘", "情报", "宫殿", "试炼"}
EXPLORE_START_COOLDOWN_SEC = 30

# =========================================
# 地图移动
# =========================================
TRAVEL_NODE_TYPES = {"交通", "渡口", "驿站"}
SEED_SHOP_TYPES = {"坊市", "城池", "驿站"}


def _map_event_id(event) -> str:
    return str(getattr(event, 'message_id', '') or '').strip() or str(getattr(event, 'id', '') or '').strip()


def _map_operation_id(event, action: str, *identifiers) -> str:
    event_id = _map_event_id(event)
    suffix = ":".join(str(value) for value in identifiers)
    return f"map-{action}:{event_id or runtime_ids.new_id()}:{suffix}"


def _map_movement_failure(result) -> str:
    result_info = result_data(result.data)
    if result_info.get("reason") and result_info.get("reason") != "stamina_insufficient":
        return result_failure(
            "地图移动",
            result_info,
            subjects={"map_status": "地图位置", "stamina": "移动体力", "receipt": "移动记录"},
        )
    if result.code == "stamina_insufficient" or result_info.get("status") == "stamina_insufficient":
        return "体力不足，无法移动。"
    if result.code == "state_changed":
        return "移动未完成：所在节点已更新，请重新移动。"
    return f"无法移动（{result.code}）。"


# =========================================
# 每日限制配置
# =========================================
DAILY_LIMIT_CONFIG = {
    "gather": 10,
    "combat": 4,
    "explore": 3,
}

# 收益衰减配置（按当日总资源行为次数）
REWARD_DECAY_STEPS = [
    (20, 1.00),
    (30, 0.70),
    (999999, 0.35),
]

MAP_MISSION_CONFIG = {
    "gather": {
        "name": "采集委托",
        "count_key": "gather_count",
        "targets": [5, 8, 10],
        "desc": lambda n: f"今日完成采集 {n} 次",
    },
    "combat": {
        "name": "战斗委托",
        "count_key": "combat_count",
        "targets": [1, 2, 3],
        "desc": lambda n: f"今日完成节点战斗 {n} 次",
    },
    "explore": {
        "name": "探索委托",
        "count_key": "explore_count",
        "targets": [1, 2, 3],
        "desc": lambda n: f"今日发起探索 {n} 次",
    },
}

# =========================================
# 种子商店配置
# =========================================
SEED_CONFIG = {
    21001: {"name": "青灵草种", "price": 500000, "pool": "herb_mid", "minutes": 180},
    21002: {"name": "玄木灵种", "price": 3000000, "pool": "herb_mid", "minutes": 240},
    21003: {"name": "星砂神种", "price": 15000000, "pool": "god_low", "minutes": 360},
    21004: {"name": "混元神种", "price": 80000000, "pool": "god_low", "minutes": 720},
}

# =========================================
# 地图掉落池
# =========================================
ACTION_ITEM_POOLS = {
    # 水域掉落：偏灵草、果实、灵液感
    "fish": [
        3001, 3002, 3004, 3006,
        3037, 3038, 3040, 3042,
        3053, 3074, 3078
    ],

    # 矿脉掉落：偏根茎、矿质、硬质材料感
    "ore": [
        3005, 3007, 3013, 3016,
        3073, 3086, 3093, 3105,
        3106, 3026, 3034
    ],

    # 低阶采药
    "herb_low": [
        3001, 3002, 3003, 3004, 3005, 3006,
        3037, 3038, 3039, 3040, 3041, 3042,
        3073, 3074, 3075, 3076, 3077, 3078
    ],

    # 中阶采药
    "herb_mid": [
        3009, 3010, 3011, 3012, 3013, 3014, 3015, 3016,
        3045, 3046, 3047, 3048, 3049, 3050, 3051, 3052,
        3081, 3082, 3083, 3084, 3085, 3086, 3087, 3088
    ],

    # 灵石奖励
    "stone_low": ["LS_150000", "LS_180000", "LS_1100000"],
    "stone_mid": ["LS_1500000", "LS_2200000", "LS_3000000"],
    "stone_high": ["LS_5000000", "LS_8000000"],

    # 额外资源
    "wash_stone_low": [20023],
    "arena_ticket_low": [20024],
    "token_common": [20001, 20012, 20014],
    "token_rare": [20005, 20007, 20013, 20018],
    "dongfu_water": [21005],
    "dongfu_soil": [21006],
    "dongfu_array": [21007],
    "dongfu_deed": [21008],

    # 神物碎片/高阶资源池
    "god_frag": [15000, 15001, 15002, 15003, 15004],
    "tianti_god": [15016, 15017, 15018],

    # 饰品礼包池
    "acc_pack_low": [
        18121, 18131, 18132, 18133, 18134,
        18135, 18136, 18159, 18160,
        18163, 18164
    ],

    # 宠物资源池：跟随饰品礼包同概率掉落
    "pet_resource_low": [
        20033, 20033, 20033, 20033, 20033, 20033,
        20034, 20034, 20034, 20034, 20034,
        20035, 20035, 20035,
        20036, 20036,
        20037,
        20027, 20027, 20027, 20027, 20027, 20027,
        20028, 20028, 20028, 20028,
        20029, 20029,
        20030,
        20031,
        20032
    ],
}

# =========================================
# 技能/装备掉落配置
# =========================================
SKILL_EQUIP_TYPES = ["功法", "神通", "辅修功法", "法器", "防具", "身法", "瞳术"]

MAP_EXTRA_DROP_RATE = {
    "gather": 0.06,
    "combat_trial": 0.12,
    "combat_risk": 0.18,
    "explore_normal": 0.08,
    "explore_rare": 0.22,
}

ARENA_TICKET_DROP_RATIO = 0.30

map_reward_resolver = MapRewardResolver(
    reward_pools=ACTION_ITEM_POOLS,
    item_catalog=map_item_catalog,
    rank_for_level=base_rank,
    format_number=number_to,
    skill_equip_types=SKILL_EQUIP_TYPES,
    arena_ticket_drop_ratio=ARENA_TICKET_DROP_RATIO,
)

# =========================================
# 交互采集玩法
# =========================================
INTERACTIVE_ACTION_CONFIG = {
    "钓鱼": {
        "start_msg": "你抛下鱼钩，静候水波……",
        "wait_min": 10,
        "wait_max": 25,
        "trigger_msg": "🎣 鱼上钩了！请在20秒内发送【收杆】",
        "resolve_cmd": "收杆",
        "resolve_timeout": 20,
        "cooldown_sec": 25,
        "success_rate": 0.78,
    },
    "挖矿": {
        "start_msg": "你举镐探脉，细听地鸣……",
        "wait_min": 8,
        "wait_max": 20,
        "trigger_msg": "⛏️ 矿脉显形！请在20秒内发送【落镐】",
        "resolve_cmd": "落镐",
        "resolve_timeout": 20,
        "cooldown_sec": 25,
        "success_rate": 0.80,
    },
    "采集": {
        "start_msg": "你凝神寻药，分辨灵机……",
        "wait_min": 6,
        "wait_max": 18,
        "trigger_msg": "🌿 灵草现形！请在20秒内发送【采收】",
        "resolve_cmd": "采收",
        "resolve_timeout": 20,
        "cooldown_sec": 22,
        "success_rate": 0.84,
    },
}

NODE_ACTION_CONFIG = {
    "水域": {"cmd": "钓鱼", "cost": 4, "pool_key": "fish", "desc": "垂钓灵鱼"},
    "矿脉": {"cmd": "挖矿", "cost": 5, "pool_key": "ore", "desc": "开采灵矿"},
    "灵林": {"cmd": "采集", "cost": 3, "pool_key": "herb_low", "desc": "采集灵草"},
    "仙山": {"cmd": "采集", "cost": 4, "pool_key": "herb_mid", "desc": "探寻灵材"},
}

# =========================================
# 战斗节点玩法
# =========================================
COMBAT_NODE_TYPES = {"试炼", "险地"}

COMBAT_CONFIG = {
    "试炼": {
        "stamina_cost": 8,
        "cooldown_sec": 30,
        "reward_plan_win": [
            ("stone_mid", 1, 2, 1.0),
            ("wash_stone_low", 1, 1, 0.35),
            ("token_common", 1, 1, 0.10),
            ("tianti_god", 1, 1, 0.02),
        ],
        "reward_plan_big_win": [
            ("stone_high", 1, 1, 1.0),
            ("wash_stone_low", 1, 2, 0.65),
            ("token_common", 1, 1, 0.15),
            ("acc_pack_low", 1, 1, 0.05),
            ("tianti_god", 1, 1, 0.04),
        ],
        "fail_msg": "试炼失利，你负伤而退。",
    },
    "险地": {
        "stamina_cost": 12,
        "cooldown_sec": 45,
        "reward_plan_win": [
            ("stone_high", 1, 2, 1.0),
            ("wash_stone_low", 1, 2, 0.30),
            ("token_common", 1, 1, 0.15),
            ("token_rare", 1, 1, 0.10),
            ("tianti_god", 1, 1, 0.03),
        ],
        "reward_plan_big_win": [
            ("stone_high", 2, 2, 1.0),
            ("wash_stone_low", 2, 3, 0.65),
            ("token_common", 1, 2, 0.40),
            ("token_rare", 1, 1, 0.10),
            ("god_frag", 1, 1, 0.04),
            ("acc_pack_low", 1, 1, 0.10),
            ("tianti_god", 1, 1, 0.06),
        ],
        "fail_msg": "险地凶险万分，你仓促脱身。",
    },
}

COMBAT_CD_STATE = {}

# =========================================
# 长时间探索：事件流
# =========================================
EXPLORE_NODE_TYPES = {"遗迹", "情报", "宫殿"}

EXPLORE_CONFIG = {
    "遗迹": {
        "stamina_cost": 6,
        "duration_min": 20,
        "max_duration_min": 120,
        "base_interval_min": 20,
        "event_weights": {
            "normal": 55,
            "good": 22,
            "battle": 13,
            "empty": 7,
            "rare": 3,
        }
    },
    "情报": {
        "stamina_cost": 5,
        "duration_min": 15,
        "max_duration_min": 90,
        "base_interval_min": 15,
        "event_weights": {
            "normal": 58,
            "good": 20,
            "battle": 8,
            "empty": 11,
            "rare": 3,
        }
    },
    "宫殿": {
        "stamina_cost": 10,
        "duration_min": 30,
        "max_duration_min": 180,
        "base_interval_min": 30,
        "event_weights": {
            "normal": 45,
            "good": 22,
            "battle": 18,
            "empty": 8,
            "rare": 7,
        }
    },
}

# =========================================
# 命令注册
# =========================================
map_help = on_command("地图帮助", priority=8, block=True)
map_info = on_command("地图", priority=8, block=True)
my_pos = on_command("我的位置", priority=8, block=True)
map_go = on_command("前往", priority=8, block=True)

build_dongfu = on_command("建设洞府", priority=8, block=True)
go_home = on_command("回府", priority=8, block=True)

nearby_users_cmd = on_command("附近道友", priority=8, block=True)
dao_qc = on_command("论道切磋", priority=8, block=True)
dao_view = on_command("论道查看", priority=8, block=True)

seed_shop = on_command("种子商店", priority=8, block=True)
buy_seed = on_command("购买种子", priority=8, block=True)

fishing_cmd = on_command("钓鱼", priority=8, block=True)
mining_cmd = on_command("挖矿", priority=8, block=True)
gathering_cmd = on_command("采集", priority=8, block=True)
fish_pull_cmd = on_command("收杆", priority=8, block=True)
mine_hit_cmd = on_command("落镐", priority=8, block=True)
gather_pick_cmd = on_command("采收", priority=8, block=True)

node_combat_cmd = on_command("节点战斗", aliases={"试炼挑战", "险地挑战"}, priority=8, block=True)

start_explore_cmd = on_command("开始探索", aliases={"节点探索"}, priority=8, block=True)
settle_explore_cmd = on_command("探索结算", priority=8, block=True)

map_mission_cmd = on_command("地图委托", priority=8, block=True)
map_mission_accept_cmd = on_command("接取委托", priority=8, block=True)
map_mission_claim_cmd = on_command("委托完成", priority=8, block=True)

_MAP_MISSION_COMMAND_REJECTIONS = (
    "source_outbox_write_rejected",
    "source_evidence_conflict",
    "daily_evidence_invalid",
    "map_mission_schema_missing",
    "map_mission_state_write_rejected",
    "map_mission_claim_mission_write_rejected",
    "map_mission_claim_stone_write_rejected",
    "map_mission_claim_inventory_write_rejected",
    "map_mission_claim_receipt_write_rejected",
    "map_mission_claim_outbox_write_rejected",
)

# =========================================
# 限制/冷却工具
# =========================================
def _today_str(*, clock=None):
    return (clock or runtime_clock).now().strftime("%Y-%m-%d")


def _parse_dt(s: str | None):
    if not s:
        return None
    if isinstance(s, datetime):
        return s
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M:%S.%f"):
        try:
            return datetime.strptime(str(s), fmt)
        except Exception:
            continue
    return None


def _get_daily_limit(uid: str):
    return map_application.daily_limit(uid, _today_str())


def _save_daily_limit(uid: str, d: dict):
    return map_application.save_daily_limit(uid, d)


def _inc_daily_count(uid: str, key: str, n: int = 1):
    d = _get_daily_limit(uid)
    d[key] = int(d.get(key, 0)) + n
    if key in ("gather_count", "combat_count", "explore_count"):
        d["resource_total_count"] = int(d.get("resource_total_count", 0)) + n
    _save_daily_limit(uid, d)
    return d


def _check_daily_cap(uid: str, key: str, cap: int):
    d = _get_daily_limit(uid)
    cur = int(d.get(key, 0))
    return cur < cap, cur, cap


def _get_reward_decay(uid: str, daily: dict | None = None):
    d = daily if daily is not None else _get_daily_limit(uid)
    n = int(d.get("resource_total_count", 0))
    for threshold, ratio in REWARD_DECAY_STEPS:
        if n <= threshold:
            return ratio
    return 0.3


def _get_cd(uid: str, cd_key: str):
    s = map_application.cooldown_until(uid, cd_key)
    return _parse_dt(s)


def _set_cd(uid: str, cd_key: str, seconds: int):
    t = runtime_clock.now().replace(tzinfo=None) + timedelta(seconds=seconds)
    map_application.set_cooldown(uid, cd_key, t.strftime("%Y-%m-%d %H:%M:%S"))
    return t


def _default_map_mission():
    return {
        "date": _today_str(),
        "mission_type": "",
        "target": 0,
        "claimed": 0,
        "settlement": "",
    }


def _get_map_mission(uid: str):
    d = map_application.mission(str(uid)) or {}
    default = _default_map_mission()

    # 跨天重置
    if d.get("date") != _today_str():
        d = default.copy()
        return _save_map_mission(uid, d)

    for k, v in default.items():
        if k not in d or d.get(k) is None:
            d[k] = v
    return _save_map_mission(uid, d)


def _save_map_mission(uid: str, d: dict):
    result = map_application.save_mission(str(uid), d)
    if result.get("status") == "schema_missing":
        reason = "map_mission_schema_missing"
        raise DomainError(reason, reason, {"reason": reason, "subject": "map_mission"})
    return result


def _map_subject_labels(exc_or_reason, *, include_item_id: bool = False) -> dict[str, str]:
    subject = str(
        exc_or_reason.details.get("subject", "")
        if hasattr(exc_or_reason, "details") and isinstance(exc_or_reason.details, dict)
        else exc_or_reason
    )
    labels = {
        "map_mission": "地图委托记录",
        "receipt": "委托记录",
        "stone_wallet": "灵石",
        "domain_outbox": "奖励统计回执",
        "item": "背包物品",
    }
    label = labels.get(subject, "")
    if subject.startswith("item:"):
        label = f"背包物品（ID {subject[5:]}）" if include_item_id else "背包物品"
    return {subject: label} if label else {}


def _roll_new_map_mission(uid: str, *, random_source=None, clock=None):
    random_source = random_source or runtime_random
    mission_type = random_source.choice(list(MAP_MISSION_CONFIG.keys()))
    conf = MAP_MISSION_CONFIG[mission_type]
    target = random_source.choice(conf["targets"])
    d = {
        "date": _today_str(clock=clock),
        "mission_type": mission_type,
        "target": target,
        "claimed": 0,
        "settlement": "",
    }
    _save_map_mission(uid, d)
    return d


def _get_map_mission_progress(uid: str, mission_data: dict):
    mission_type = mission_data.get("mission_type")
    if not mission_type or mission_type not in MAP_MISSION_CONFIG:
        return 0

    daily = _get_daily_limit(uid)
    count_key = MAP_MISSION_CONFIG[mission_type]["count_key"]
    return int(daily.get(count_key, 0))


def _get_mission_desc(mission_data: dict):
    mission_type = mission_data.get("mission_type")
    target = int(mission_data.get("target", 0))
    if not mission_type or mission_type not in MAP_MISSION_CONFIG:
        return "暂无委托"
    return MAP_MISSION_CONFIG[mission_type]["desc"](target)


# =========================================
# 地图工具
# =========================================
def _load_map_data():
    try:
        return map_data_provider.load()
    except FileNotFoundError as exc:
        raise FileNotFoundError(f"未找到地图文件：{MAP_FILE}") from exc


def _all_realms(map_data):
    return [k for k in map_data.keys() if k != "meta"]


def _heaven_names(map_data, realm: str):
    return list(map_data[realm]["heavens"].keys())


def _nodes(map_data, realm: str, heaven_name: str):
    return map_data[realm]["heavens"].get(heaven_name, [])


def _resolve_heaven_alias(map_data, realm: str, heaven_name: str):
    aliases = map_data.get("meta", {}).get("legacy_heaven_aliases", {})
    return aliases.get(realm, {}).get(heaven_name, heaven_name)


def _find_node_by_id(map_data, realm: str, heaven_name: str, node_id: str):
    for n in _nodes(map_data, realm, heaven_name):
        if n["id"] == node_id:
            return n
    return None


def _find_node_by_name(map_data, node_name: str):
    for realm in _all_realms(map_data):
        for heaven_name, node_list in map_data[realm]["heavens"].items():
            for n in node_list:
                if n["name"] == node_name:
                    return realm, heaven_name, n
    return None


def _get_realm_heaven_order(map_data, realm: str):
    order_cfg = map_data.get("meta", {}).get("heaven_order", {})
    order = order_cfg.get(realm)
    if order and isinstance(order, list):
        return order
    return _heaven_names(map_data, realm)


def _save_player_map_status(user_id: str, realm: str, heaven: str, node_id: str, visited_nodes: list[str]):
    result = map_application.save_status(user_id, realm, heaven, node_id, visited_nodes)
    if result.get("status") == "schema_missing":
        raise DomainError(
            "schema_missing", "map status schema is not initialized",
            {"reason": "map_status_schema_missing", "subject": "map_status"},
        )
    return result


def _get_player_map_status(user_id: str, map_data: dict):
    data = map_application.map_status(str(user_id))
    if data is None:
        return _init_player_map_status(user_id, map_data)
    if data and data.get("realm") and data.get("heaven") and data.get("node_id"):
        realm = data.get("realm")
        if realm not in _all_realms(map_data):
            return _init_player_map_status(user_id, map_data)

        heaven = data.get("heaven")
        if realm == "仙域" and heaven == "九天天":
            heaven = "九重天"
        heaven = _resolve_heaven_alias(map_data, realm, heaven)

        if heaven not in map_data[realm]["heavens"]:
            order = _get_realm_heaven_order(map_data, realm)
            heaven = order[0]

        node_id = data.get("node_id")
        if not _find_node_by_id(map_data, realm, heaven, node_id):
            node = _nodes(map_data, realm, heaven)[0]
            node_id = node["id"]

        if heaven != data.get("heaven") or node_id != data.get("node_id"):
            data = _save_player_map_status(
                str(user_id), realm, heaven, node_id, data.get("visited_nodes", [])
            )

        return data
    return _init_player_map_status(user_id, map_data)


def _is_canonical_map_status(status: dict[str, str], map_data: dict) -> bool:
    realm, heaven, node_id = (status.get(key, "") for key in ("realm", "heaven", "node_id"))
    if realm not in _all_realms(map_data):
        return False
    if heaven not in map_data.get(realm, {}).get("heavens", {}):
        return False
    return _find_node_by_id(map_data, realm, heaven, node_id) is not None


def _init_player_map_status(user_id: str, map_data: dict, *, random_source=None):
    random_source = random_source or runtime_random
    realm = random_source.choice(_all_realms(map_data))
    heaven = random_source.choice(_heaven_names(map_data, realm))
    node = random_source.choice(_nodes(map_data, realm, heaven))

    init_data = {
        "realm": realm,
        "heaven": heaven,
        "node_id": node["id"],
        "visited_nodes": [node["id"]],
    }
    return _save_player_map_status(
        str(user_id), init_data["realm"], init_data["heaven"], init_data["node_id"], init_data["visited_nodes"]
    )


def _parse_map_query(map_data, text: str):
    q = (text or "").strip()
    if not q:
        return None, None
    for realm in _all_realms(map_data):
        if q == realm:
            return "realm", realm
    for realm in _all_realms(map_data):
        heavens = _heaven_names(map_data, realm)
        if q in heavens:
            return "heaven", (realm, q)
    aliases = map_data.get("meta", {}).get("legacy_heaven_aliases", {})
    for realm, realm_aliases in aliases.items():
        if q in realm_aliases:
            return "heaven", (realm, realm_aliases[q])
    return None, None


def _is_seed_shop_node(node_type: str):
    return node_type in SEED_SHOP_TYPES


def get_player_current_node(user_id: str) -> dict | None:
    map_data = _load_map_data()
    status = _get_player_map_status(str(user_id), map_data)
    return _find_node_by_id(map_data, status["realm"], status["heaven"], status["node_id"])


def get_current_node_name(user_id: str) -> str | None:
    node = get_player_current_node(user_id)
    return node["name"] if node else None


def get_player_current_position(user_id: str) -> dict | None:
    """获取玩家当前完整地图位置。"""
    map_data = _load_map_data()
    status = _get_player_map_status(str(user_id), map_data)
    node = _find_node_by_id(map_data, status["realm"], status["heaven"], status["node_id"])
    if not node:
        return None
    return {
        "realm": status["realm"],
        "heaven": status["heaven"],
        "node_id": node["id"],
        "node_name": node["name"],
        "node_type": node.get("type", ""),
    }


def get_random_trial_node(*, random_source=None) -> dict | None:
    """从地图所有试炼节点中随机获取一个。"""
    random_source = random_source or runtime_random
    map_data = _load_map_data()
    trial_nodes = []
    for realm in _all_realms(map_data):
        for heaven in _heaven_names(map_data, realm):
            for node in _nodes(map_data, realm, heaven):
                if node.get("type") == "试炼":
                    trial_nodes.append({
                        "realm": realm,
                        "heaven": heaven,
                        "node_id": node["id"],
                        "node_name": node["name"],
                        "node_type": node.get("type", ""),
                    })
    return random_source.choice(trial_nodes) if trial_nodes else None


def get_random_trial_nodes_by_realm(*, random_source=None) -> list[dict]:
    """每一界随机获取一个试炼节点。"""
    random_source = random_source or runtime_random
    map_data = _load_map_data()
    realms = map_data.get("meta", {}).get("realms") or _all_realms(map_data)
    result = []

    for realm in realms:
        if realm not in map_data:
            continue

        trial_nodes = []
        for heaven in _heaven_names(map_data, realm):
            for node in _nodes(map_data, realm, heaven):
                if node.get("type") == "试炼":
                    trial_nodes.append({
                        "realm": realm,
                        "heaven": heaven,
                        "node_id": node["id"],
                        "node_name": node["name"],
                        "node_type": node.get("type", ""),
                    })

        if trial_nodes:
            result.append(random_source.choice(trial_nodes))

    return result


def _build_go_link(name: str) -> str:
    return build_md_command_link(name, f"前往 {name}")


def _map_link(name: str) -> str:
    return build_md_command_link(name, f"地图 {name}")


def _position_text(st, node, *, markdown=False):
    realm, heaven = st["realm"], st["heaven"]
    if markdown:
        realm, heaven = _map_link(realm), _map_link(heaven)
    text = f"当前位置：{realm}·{heaven}"
    if node:
        name = _build_go_link(node["name"]) if markdown else node["name"]
        text += f"·{name}（{node['type']}）"
    return text


async def _send_map_command(bot, event, prefix, label, suffix, command=None):
    await handle_send(
        bot, event, prefix + build_md_command_link(label, command) + suffix,
        native_markdown=True, fallback_msg=prefix + label + suffix,
    )


async def _send_travel_nodes(bot, event, map_data, st, action):
    names = [n["name"] for n in _nodes(map_data, st["realm"], st["heaven"]) if n["type"] in TRAVEL_NODE_TYPES]
    if not names:
        await handle_send(bot, event, f"本天暂无交通节点，无法{action}。")
        return
    prefix = f"{action}需通过【交通/渡口/驿站】节点。\n请先前往："
    await handle_send(
        bot, event, prefix + "、".join(map(_build_go_link, names)),
        native_markdown=True, fallback_msg=prefix + "、".join(names),
    )


def _merge_reward_text(rewards: list[str]) -> str:
    if not rewards:
        return "无"
    return "、".join(rewards[:80])

# =========================================
# 洞府
# =========================================
@build_dongfu.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("建设洞府")
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    bot, _ = await assign_bot(bot=bot, event=event)
    is_user, user_info, msg = check_user(event)
    if not is_user:
        await handle_send(bot, event, msg, md_type="我要修仙")
        return

    user_id = str(user_info["user_id"])
    map_data = _load_map_data()
    status = _get_player_map_status(user_id, map_data)

    dongfu_data = map_application.dongfu(user_id) or {}
    if int(dongfu_data.get("built", 0)) == 1:
        await handle_send(bot, event, f"你已建立洞府：{dongfu_data.get('node_name', '未知节点')}，无需重复建设。")
        return

    realm = status["realm"]
    heaven = status["heaven"]
    node_id = status["node_id"]
    node = _find_node_by_id(map_data, realm, heaven, node_id)
    if not node:
        await handle_send(bot, event, "当前位置异常，无法建设洞府。")
        return

    node_type = node.get("type", "")
    if node_type in FORBIDDEN_DONGFU_TYPES:
        buildable_names = []
        for n in _nodes(map_data, realm, heaven):
            if n.get("type", "") not in FORBIDDEN_DONGFU_TYPES:
                buildable_names.append(n["name"])

        if buildable_names:
            await handle_send(bot, event, f"当前节点【{node['name']}】（{node_type}）不可建设洞府。\n当前天可建设节点：{'、'.join(buildable_names)}")
        else:
            await handle_send(bot, event, f"当前节点【{node['name']}】（{node_type}）不可建设洞府。")
        return

    if int(user_info.get("stone", 0)) < DONGFU_COST:
        await handle_send(bot, event, f"建设洞府需要{number_to(DONGFU_COST)}灵石，你当前灵石不足。")
        return

    save_data = {
        "built": 1,
        "realm": realm,
        "heaven": heaven,
        "node_id": node["id"],
        "node_name": node["name"],
        "node_type": node.get("type", ""),
    }
    event_message_id = str(getattr(event, "message_id", "") or getattr(event, "id", "") or "").strip()
    outcome = map_application.build_dongfu(
        operation_id=f"map-dongfu-build:{user_id}:{event_message_id or runtime_ids.new_id()}",
        user_id=user_id,
        expected_stone=int(user_info.get("stone", 0)),
        cost=DONGFU_COST,
        expected_position={"realm": realm, "heaven": heaven, "node_id": node_id},
        dongfu=save_data,
    )
    data = result_data(outcome.data)
    result = MapDongfuBuildResult(
        str(data.get("status") or outcome.code),
        int(data.get("stone", 0) or 0),
        str(data.get("reason", "") or ""),
        str(data.get("subject", "") or ""),
    )
    if result.status == "already_built":
        await handle_send(bot, event, "你已建立洞府，无需重复建设。")
        return
    if result.status == "stone_insufficient":
        await handle_send(bot, event, f"建设洞府需要{number_to(DONGFU_COST)}灵石，你当前灵石不足。")
        return
    if not result.succeeded:
        if result.reason or result.status == "user_missing":
            await handle_send(bot, event, result_failure(
                "建设洞府",
                result,
                subjects={
                    "stone_wallet": "灵石",
                    "dongfu_status": "洞府状态",
                    "map_position": "地图位置", "map_status": "地图位置",
                    "receipt": "建设记录",
                },
            ))
            return
        await handle_send(bot, event, "建设洞府未完成：洞府状态已更新，请重新建设。")
        return

    await handle_send(bot, event, f"洞府建设成功！\n位置：{realm}·{heaven}·{node['name']}\n消耗灵石：{number_to(DONGFU_COST)}")


@go_home.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("回府")
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    bot, _ = await assign_bot(bot=bot, event=event)
    is_user, user_info, msg = check_user(event)
    if not is_user:
        await handle_send(bot, event, msg, md_type="我要修仙")
        return

    user_id = str(user_info["user_id"])
    outcome = map_application.return_home(
        operation_id=_map_operation_id(event, "home", user_id), user_id=user_id
    )
    result = result_data(outcome.data)
    if not outcome.ok and result.get("reason"):
        await handle_send(
            bot,
            event,
            result_failure(
                "回府",
                result,
                subjects={"map_status": "地图位置", "receipt": "回府记录"},
            ),
        )
        return
    if not outcome.ok and outcome.code == "dongfu_missing":
        await handle_send(bot, event, "你尚未建设洞府，请先使用【建设洞府】。")
        return
    if not outcome.ok and outcome.code == "dongfu_invalid":
        await handle_send(bot, event, "洞府数据异常，请联系管理员处理。")
        return
    if not outcome.ok and outcome.code == "position_missing":
        await handle_send(bot, event, "地图位置数据异常，请联系管理员处理。")
        return
    if not outcome.ok and outcome.code == "operation_conflict":
        await handle_send(bot, event, "该事件已用于其他回府操作。")
        return
    if not outcome.ok:
        await handle_send(
            bot,
            event,
            f"回府未完成：操作状态为{outcome.code}，地图位置未确认改变，请核对后重试。",
        )
        return
    await handle_send(
        bot,
        event,
        f"你已回到洞府：{outcome.data.get('realm', '')}·{outcome.data.get('heaven', '')}·{outcome.data.get('node_name', '')}",
    )

# =========================================
# 地图基础
# =========================================
@map_help.handle(parameterless=[Cooldown(cd_time=0)])
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    bot, _ = await assign_bot(bot=bot, event=event)
    msg = (
        "**地图帮助**\n"
        "---\n"
        "**移动**\n"
        "- 地图帮助 / 地图 / 我的位置 / 前往\n"
        "> 用法：地图 [界名/天名]；前往 节点名/天名/界名\n"
        "- 建设洞府 / 回府\n"
        "> 在当前节点建设洞府，或返回洞府\n"
        "- 附近道友 / 论道切磋 / 论道查看\n"
        "> 用法：论道切磋 [道号]；论道查看 [道号]\n"
        "\n"
        "**资源与战斗**\n"
        "- 钓鱼 / 挖矿 / 采集\n"
        "> 含每日上限，可产出洞府材料\n"
        "- 收杆 / 落镐 / 采收\n"
        "> 分别在钓鱼、挖矿、采集触发交互时使用\n"
        "- 节点战斗 / 试炼挑战 / 险地挑战\n"
        "> 含每日上限\n"
        "- 开始探索 / 节点探索 / 探索结算\n"
        "> 用法：开始探索 [分钟]；节点探索 [分钟]，含每日上限\n"
        "- 种子商店 / 购买种子\n"
        "> 用法：购买种子 种子名 数量\n"
        "\n"
        "**洞府与委托**\n"
        "- 洞府帮助\n"
        "- 我的洞府 / 洞府地脉 / 洞府巡山 / 洞府种植 / 洞府收获\n"
        "- 洞府施肥 / 洞府催熟 / 洞府扩建 / 洞府布阵 / 潜入洞府\n"
        "- 地图委托 / 接取委托 / 委托完成\n"
        "> 接取并完成地图委托\n"
        "\n"
        "> 地图收益有日内衰减；钓鱼/采集/挖矿/探索可产出洞府材料。"
    )
    await send_help_message(
        bot, event, msg,
        k1="地图", v1="地图",
        k2="位置", v2="我的位置",
        k3="洞府", v3="洞府帮助"
    )


@map_info.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command(
    "地图",
    known_rejections=(
        "map_status_schema_missing",
        "map_status_write_rejected",
    ),
    subjects=lambda exc: {"map_status": "地图位置"},
)
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    bot, _ = await assign_bot(bot=bot, event=event)
    is_user, user_info, msg = check_user(event)
    if not is_user:
        await handle_send(bot, event, msg, md_type="我要修仙")
        return

    uid = str(user_info["user_id"])
    map_data = _load_map_data()
    query = args.extract_plain_text().strip()
    kind, parsed = _parse_map_query(map_data, query) if query else (None, None)
    if query and kind is None:
        await handle_send(bot, event, f"未识别参数【{query}】，可输入界名或天名。")
        return

    st = _get_player_map_status(uid, map_data)
    if not query:
        cur_node = _find_node_by_id(map_data, st["realm"], st["heaven"], st["node_id"])
        lines = [
            "【地图信息】",
            _position_text(st, cur_node),
            "—— 当前天可前往节点 ——"
        ]
        md_lines = [
            "【地图信息】",
            _position_text(st, cur_node, markdown=True),
            "—— 当前天可前往节点 ——"
        ]
        for n in _nodes(map_data, st["realm"], st["heaven"]):
            mark = "📍" if n["id"] == st["node_id"] else "▫"
            lines.append(f"{mark} {n['name']}（{n['type']}）")
            md_lines.append(f"{mark} {_build_go_link(n['name'])}（{n['type']}）")
        await handle_send(
            bot,
            event,
            "\n".join(md_lines),
            native_markdown=True,
            fallback_msg="\n".join(lines),
        )
        return

    if kind == "realm":
        heavens = _get_realm_heaven_order(map_data, parsed)
        lines = [f"【地图 - {parsed}】", "—— 天层列表 ——"]
        md_lines = [f"【地图 - {_build_go_link(parsed)}】", "—— 天层列表 ——"]
        for h in heavens:
            mark = "📍" if st["heaven"] == h else "▫"
            lines.append(f"{mark} {h}")
            md_lines.append(f"{mark} {_build_go_link(h)}")
        await handle_send(
            bot,
            event,
            "\n".join(md_lines),
            native_markdown=True,
            fallback_msg="\n".join(lines),
        )
        return

    if kind == "heaven":
        r, h = parsed
        lines = [f"【地图 - {r}·{h}】", "—— 节点列表 ——"]
        md_lines = [f"【地图 - {_map_link(r)}·{_build_go_link(h)}】", "—— 节点列表 ——"]
        for n in _nodes(map_data, r, h):
            mark = "📍" if st["realm"] == r and st["heaven"] == h and st["node_id"] == n["id"] else "▫"
            lines.append(f"{mark} {n['name']}（{n['type']}）")
            md_lines.append(f"{mark} {_build_go_link(n['name'])}（{n['type']}）")
        await handle_send(
            bot,
            event,
            "\n".join(md_lines),
            native_markdown=True,
            fallback_msg="\n".join(lines),
        )
        return


@my_pos.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command(
    "我的位置",
    known_rejections=(
        "map_status_schema_missing",
        "map_status_write_rejected",
    ),
    subjects=lambda exc: {"map_status": "地图位置"},
)
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    bot, _ = await assign_bot(bot=bot, event=event)
    is_user, user_info, msg = check_user(event)
    if not is_user:
        await handle_send(bot, event, msg, md_type="我要修仙")
        return

    uid = str(user_info["user_id"])
    map_data = _load_map_data()
    st = _get_player_map_status(uid, map_data)
    node = _find_node_by_id(map_data, st["realm"], st["heaven"], st["node_id"])
    await handle_send(bot, event, _position_text(st, node, markdown=True),
                      native_markdown=True, fallback_msg=_position_text(st, node))


@map_go.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("地图移动")
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    bot, _ = await assign_bot(bot=bot, event=event)
    is_user, user_info, msg = check_user(event)
    if not is_user:
        await handle_send(bot, event, msg, md_type="我要修仙")
        return

    uid = str(user_info["user_id"])
    target_text = args.extract_plain_text().strip()
    if not target_text:
        await handle_send(bot, event, "请使用：前往 [节点名/天名/界名]")
        return

    map_data = _load_map_data()
    st = _get_player_map_status(uid, map_data)
    meta = map_data.get("meta", {})
    cost_cfg = meta.get("move_cost", {})

    stamina = int(user_info.get("user_stamina", 0))
    cur_node = _find_node_by_id(map_data, st["realm"], st["heaven"], st["node_id"])
    if not cur_node:
        await handle_send(bot, event, "当前位置节点数据异常。")
        return

    t_type, t_data = None, None
    if target_text in _all_realms(map_data):
        t_type, t_data = "realm", target_text
    else:
        found_heaven = False
        for r in _all_realms(map_data):
            if target_text in _heaven_names(map_data, r):
                t_type, t_data = "heaven", (r, target_text)
                found_heaven = True
                break
        if not found_heaven:
            found_node = _find_node_by_name(map_data, target_text)
            if found_node:
                t_type, t_data = "node", found_node
            else:
                await handle_send(bot, event, f"未找到地点【{target_text}】")
                return

    if t_type == "realm":
        tar_realm = t_data
        if st["realm"] == tar_realm:
            await handle_send(bot, event, "你已在此界。")
            return
        if cur_node["type"] not in TRAVEL_NODE_TYPES:
            await _send_travel_nodes(bot, event, map_data, st, "跨界")
            return

        first_heaven = _get_realm_heaven_order(map_data, tar_realm)[0]
        tar_node = _nodes(map_data, tar_realm, first_heaven)[0]
        cost = int(cost_cfg.get("cross_realm", 300))
        if stamina < cost:
            await handle_send(bot, event, f"跨界体力不足！需{cost}，当前{stamina}。")
            return

        result = map_application.move(
            operation_id=_map_operation_id(event, "move", uid),
            user_id=uid,
            expected_position=st,
            target_position={"realm": tar_realm, "heaven": first_heaven, "node_id": tar_node["id"]},
            expected_stamina=stamina,
            cost=cost,
        )
        if not result.ok:
            await handle_send(bot, event, _map_movement_failure(result))
            return
        await handle_send(bot, event, f"🚀 跨界成功！\n已抵达 {tar_realm}·{first_heaven}·{tar_node['name']}\n消耗体力：{cost}")
        return

    if t_type == "heaven":
        tar_realm, tar_heaven = t_data
        if st["realm"] != tar_realm:
            await _send_map_command(bot, event, "请先前往【", tar_realm, "】。", f"前往 {tar_realm}")
            return
        if st["heaven"] == tar_heaven:
            await handle_send(bot, event, "你已在此天。")
            return
        if cur_node["type"] not in TRAVEL_NODE_TYPES:
            await _send_travel_nodes(bot, event, map_data, st, "跨天")
            return

        tar_node = _nodes(map_data, tar_realm, tar_heaven)[0]
        cost = int(cost_cfg.get("cross_heaven", 50))
        if stamina < cost:
            await handle_send(bot, event, f"跨天体力不足！需{cost}，当前{stamina}。")
            return

        result = map_application.move(
            operation_id=_map_operation_id(event, "move", uid),
            user_id=uid,
            expected_position=st,
            target_position={"realm": tar_realm, "heaven": tar_heaven, "node_id": tar_node["id"]},
            expected_stamina=stamina,
            cost=cost,
        )
        if not result.ok:
            await handle_send(bot, event, _map_movement_failure(result))
            return
        await handle_send(bot, event, f"☁️ 跨天成功！\n已抵达 {tar_realm}·{tar_heaven}·{tar_node['name']}\n消耗体力：{cost}")
        return

    if t_type == "node":
        tar_realm, tar_heaven, tar_node = t_data
        if tar_realm != st["realm"]:
            await _send_map_command(bot, event, "该节点位于【", tar_realm, "】，请先前往该界。", f"前往 {tar_realm}")
            return
        if tar_heaven != st["heaven"]:
            await _send_map_command(bot, event, "该节点位于【", tar_heaven, "】，请先前往该天。", f"前往 {tar_heaven}")
            return

        nodes_list = _nodes(map_data, tar_realm, tar_heaven)
        all_ids = [n["id"] for n in nodes_list]
        idx_cur = all_ids.index(cur_node["id"])
        idx_tar = all_ids.index(tar_node["id"])
        steps = abs(idx_tar - idx_cur)

        if steps == 0:
            await handle_send(bot, event, "你已在该节点。")
            return

        cost = steps * int(cost_cfg.get("cross_node", 5))
        if stamina < cost:
            await handle_send(bot, event, f"移动体力不足！需{cost}，当前{stamina}。")
            return

        result = map_application.move(
            operation_id=_map_operation_id(event, "move", uid),
            user_id=uid,
            expected_position=st,
            target_position={"realm": tar_realm, "heaven": tar_heaven, "node_id": tar_node["id"]},
            expected_stamina=stamina,
            cost=cost,
        )
        if not result.ok:
            await handle_send(bot, event, _map_movement_failure(result))
            return
        await handle_send(bot, event, f"👣 移动成功！\n已前往【{tar_node['name']}】\n跨越 {steps} 个节点，消耗体力：{cost}")
        return


# =========================================
# 社交
# =========================================
@nearby_users_cmd.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command(
    "附近道友",
    known_rejections=("map_nearby_position_read_failed", "map_nearby_display_read_failed"),
    subjects=lambda exc: {"map_status": "本人地图位置", "nearby_candidates": "附近道友列表"},
)
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    bot, _ = await assign_bot(bot=bot, event=event)
    is_user, user_info, m = check_user(event)
    if not is_user:
        await handle_send(bot, event, m, md_type="我要修仙")
        return

    uid = str(user_info["user_id"])

    map_data = _load_map_data()
    combined_query = getattr(map_application, "nearby_display_for_user", None)
    combined = None
    if callable(combined_query):
        combined = await combined_query(
            user_id=uid,
            exclude_user_id=uid,
            status_validator=lambda status: _is_canonical_map_status(status, map_data),
            random_source=runtime_random,
            raise_on_error=True,
        )
    if combined is None:
        st = _get_player_map_status(uid, map_data)
        users = await map_application.nearby_display(
            realm=st["realm"], heaven=st["heaven"], node_id=st["node_id"],
            exclude_user_id=uid, random_source=runtime_random, raise_on_error=True,
        )
    else:
        st, users = combined
    if not users:
        await handle_send(bot, event, "附近暂无其他道友。")
        return

    lines = ["【附近道友】"] + [f"- {u['user_name']}（{u['level']}）" for u in users]
    await handle_send(bot, event, "\n".join(lines))


async def _send_dao_battle_outcome(bot, event, outcome):
    message = outcome.message
    if not outcome.ok and (outcome.data or {}).get("reason") != "position_changed":
        message = result_failure(
            "论道切磋", outcome, subjects={"challenger": "你的战绩", "target": "对方", "receipt": "论道记录"},
        )
    await handle_send(bot, event, message)


@dao_qc.handle(parameterless=[Cooldown(cd_time=20, stamina_cost=1, stamina_operation_prefix="map-dao-stamina")])
@guard_command("论道切磋")
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    bot, _ = await assign_bot(bot=bot, event=event)
    is_user, user_info, m = check_user(event)
    if not is_user:
        await handle_send(bot, event, m, md_type="我要修仙")
        return

    uid = str(user_info["user_id"])
    target_name = args.extract_plain_text().strip()
    operation_id = _map_operation_id(event, "dao", uid)
    previous = dao_battle_application.replay_dao_battle(
        operation_id=operation_id, challenger_id=uid, requested_target=target_name,
    )
    if previous is not None:
        await _send_dao_battle_outcome(bot, event, previous)
        return

    map_data = _load_map_data()
    st = _get_player_map_status(uid, map_data)
    if target_name:
        selection = map_application.nearby_target(
            realm=st["realm"], heaven=st["heaven"], node_id=st["node_id"],
            user_name=target_name, exclude_user_id=uid,
        )
        if not selection.has_candidates:
            await handle_send(bot, event, "附近无可切磋道友。")
            return
        target = selection.target
    else:
        target = await map_application.random_nearby_target(
            realm=st["realm"], heaven=st["heaven"], node_id=st["node_id"],
            exclude_user_id=uid, random_source=runtime_random,
        )
        if target is None:
            await handle_send(bot, event, "附近无可切磋道友。")
            return

    if not target:
        await handle_send(bot, event, f"附近未找到道友【{target_name}】")
        return

    my_power = int(user_info.get("power", 0))
    ta_power = int(target.get("power", 0))
    my_win_rate = 0.5 if (my_power + ta_power) == 0 else my_power / (my_power + ta_power)
    my_win = runtime_random.random() < my_win_rate

    winner = user_info["user_name"] if my_win else target["user_name"]
    outcome = dao_battle_application.settle_dao_battle(
        operation_id=operation_id,
        challenger_id=uid,
        target_id=target["user_id"],
        expected_position=st,
        challenger_won=my_win,
        requested_target=target_name,
        success_message=f"你与【{target['user_name']}】论道切磋一番，胜者：{winner}",
    )
    await _send_dao_battle_outcome(bot, event, outcome)


@dao_view.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command(
    "论道查看",
    known_rejections=("map_nearby_target_read_failed", "map_dao_record_read_failed"),
    subjects=lambda exc: {"nearby_target": "附近道友资料", "dao_record": "论道战绩"},
)
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    bot, _ = await assign_bot(bot=bot, event=event)
    is_user, user_info, m = check_user(event)
    if not is_user:
        await handle_send(bot, event, m, md_type="我要修仙")
        return

    uid = str(user_info["user_id"])
    target_name = args.extract_plain_text().strip()

    target_id = uid
    show_name = user_info["user_name"]

    if target_name:
        map_data = _load_map_data()
        st = _get_player_map_status(uid, map_data)
        target = map_application.nearby_target(
            realm=st["realm"], heaven=st["heaven"], node_id=st["node_id"],
            user_name=target_name, exclude_user_id=None, raise_on_error=True,
        ).target
        if not target:
            await handle_send(bot, event, f"附近未找到道友【{target_name}】")
            return
        target_id = str(target["user_id"])
        show_name = target["user_name"]

    record = dao_battle_application.get_dao_record(target_id)
    total = record["total"]
    win_n = record["win"]
    lose_n = record["lose"]
    rate = (win_n / total * 100) if total else 0.0
    await handle_send(bot, event, f"【论道战绩】{show_name}\n总场次：{total}\n胜场：{win_n}\n负场：{lose_n}\n胜率：{rate:.1f}%")


# =========================================
# 种子商店
# =========================================
@seed_shop.handle(parameterless=[Cooldown(cd_time=0)])
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    bot, _ = await assign_bot(bot=bot, event=event)
    is_user, user_info, m = check_user(event)
    if not is_user:
        await handle_send(bot, event, m, md_type="我要修仙")
        return

    uid = str(user_info["user_id"])
    map_data = _load_map_data()
    st = _get_player_map_status(uid, map_data)
    node = _find_node_by_id(map_data, st["realm"], st["heaven"], st["node_id"])
    if not node:
        await handle_send(bot, event, "当前位置异常。")
        return

    if not _is_seed_shop_node(node["type"]):
        await handle_send(bot, event, f"当前节点【{node['name']}】无种子商店。")
        return

    lines = [f"【种子商店 - {node['name']}】", "可购买："]
    for sid, conf in SEED_CONFIG.items():
        lines.append(f"- {conf['name']}：{number_to(conf['price'])}灵石")
    lines.append("购买格式：购买种子 种子名 数量")
    await handle_send(bot, event, "\n".join(lines))


@buy_seed.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("购买种子")
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    bot, _ = await assign_bot(bot=bot, event=event)
    is_user, user_info, m = check_user(event)
    if not is_user:
        await handle_send(bot, event, m, md_type="我要修仙")
        return

    uid = str(user_info["user_id"])
    text = args.extract_plain_text().strip()
    parts = text.split()
    if len(parts) != 2:
        await handle_send(bot, event, "购买格式：购买种子 种子名 数量")
        return

    seed_name = parts[0]
    maximum = XiuConfig().max_goods_num
    num = parse_quantity(parts[1], maximum)
    if num is None:
        await handle_send(bot, event, f"数量必须是整数，数量需大于0且不超过{maximum}。")
        return

    map_data = _load_map_data()
    st = _get_player_map_status(uid, map_data)
    node = _find_node_by_id(map_data, st["realm"], st["heaven"], st["node_id"])
    if not node:
        await handle_send(bot, event, "当前位置异常。")
        return
    if not _is_seed_shop_node(node["type"]):
        await handle_send(bot, event, f"当前节点【{node['name']}】无种子商店。")
        return

    seed_id = None
    for sid, conf in SEED_CONFIG.items():
        if conf["name"] == seed_name:
            seed_id = sid
            break
    if seed_id is None:
        await handle_send(bot, event, f"未找到种子【{seed_name}】")
        return

    seed = SEED_CONFIG[seed_id]
    event_message_id = str(getattr(event, "message_id", "") or getattr(event, "id", "") or "").strip()
    operation_id = f"map-seed-purchase:{uid}:{event_message_id or runtime_ids.new_id()}"
    outcome = map_application.purchase_seed(
        operation_id=operation_id, user_id=uid, item_id=seed_id,
        item_name=seed["name"], quantity=num, unit_cost=seed["price"],
        expected_stone=int(user_info.get("stone", 0)), max_goods_num=maximum,
        clock=runtime_clock,
    )
    data = result_data(outcome.data)
    result = SeedPurchaseResult(str(data.get("status") or outcome.code), int(data.get("quantity", 0) or 0), int(data.get("cost", 0) or 0), int(data.get("stone", 0) or 0), int(data.get("inventory", 0) or 0))
    if result.status == "stone_insufficient":
        await handle_send(bot, event, f"灵石不足，需{number_to(num * seed['price'])}。")
        return
    if result.status == "inventory_full":
        await handle_send(bot, event, "背包物品已达上限，购买未完成。")
        return
    if result.status in {"state_changed", "user_missing"}:
        if data.get("reason"):
            await handle_send(bot, event, result_failure(
                "购买种子",
                data,
                subjects={
                    "stone_wallet": "灵石",
                    "receipt": "购买记录",
                    f"item:{seed_id}": f"背包物品（ID {seed_id}）",
                },
            ))
            return
        if result.status == "user_missing":
            await handle_send(bot, event, "角色资料不存在，请重新加入修仙后再购买种子。")
            return
        await handle_send(bot, event, "操作未完成：灵石数额已更新，请重新发起。")
        return
    if result.status not in {"applied", "duplicate"}:
        await handle_send(
            bot,
            event,
            result_failure(
                "购买种子",
                {"status": result.status, "reason": data.get("reason", ""),
                 "subject": data.get("subject", "")},
                subjects={
                    "stone_wallet": "灵石",
                    "receipt": "购买记录",
                    f"item:{seed_id}": f"背包物品（ID {seed_id}）",
                },
            ),
        )
        return
    await handle_send(bot, event, f"购买成功：{seed['name']} x{result.quantity}，花费{number_to(result.cost)}灵石。")

# =========================================
# 采集逻辑（已加每日次数+持久化CD）
# =========================================
def _interactive_start_message(result, action_type: str) -> str:
    action = result.action or {}
    if result.status in {"applied", "duplicate"}:
        config = INTERACTIVE_ACTION_CONFIG[action_type]
        wait_sec = int(action.get("wait_sec", 0) or 0)
        return f"{config['start_msg']}\n预计等待 {wait_sec}s..."
    if result.status == "limit_reached":
        cap = DAILY_LIMIT_CONFIG["gather"]
        return f"今日采集次数已达上限（{cap}次），请明日再来。"
    if result.status == "cooldown":
        cooldown = _parse_dt(action.get("cooldown_until"))
        seconds = max(1, int((cooldown - runtime_clock.now().replace(tzinfo=None)).total_seconds())) if cooldown else 1
        return f"你刚忙完，先歇会儿吧（冷却剩余 {seconds}s）"
    if result.status == "already_running":
        return "你已有进行中的采集动作，请先完成。"
    if result.status == "stamina_insufficient":
        return f"体力不足！当前仅剩 {result.stamina}。"
    if result.status == "operation_conflict":
        return "该事件已用于其他资源行动。"
    return result_failure(
        action_type,
        result,
        messages={
            "state_changed": "资源行动状态已变化，请重新发起行动。",
            "stamina_insufficient": f"体力不足！当前仅剩 {result.stamina}。",
            "user_missing": "未找到本次操作所需的角色资料，请确认角色已创建。",
        },
    )


@guard_command("资源行动")
async def _interactive_ready_notice(bot, event, uid: str, action: dict):
    action_id = str(action["action_id"])
    action_type = str(action["action"])
    config = INTERACTIVE_ACTION_CONFIG[action_type]
    ready_at = _parse_dt(action.get("ready_ts"))
    expires_at = _parse_dt(action.get("expire_ts"))
    if ready_at is None or expires_at is None:
        return
    await asyncio.sleep(max(0, (ready_at - runtime_clock.now().replace(tzinfo=None)).total_seconds()))
    current = map_application.get_active(uid)
    if current is None or str(current.get("action_id")) != action_id:
        return
    if runtime_clock.now().replace(tzinfo=None) <= expires_at:
        await handle_send(
            bot,
            event,
            f"{config['trigger_msg']}（地点：{action['node_name']}）",
        )

    remaining = (expires_at - runtime_clock.now().replace(tzinfo=None)).total_seconds()
    await asyncio.sleep(max(0, remaining) + 0.001)
    current = map_application.get_active(uid)
    if current is None or str(current.get("action_id")) != action_id:
        return
    cooldown_until = (
        runtime_clock.now().replace(tzinfo=None) + timedelta(seconds=int(action["cooldown_sec"]))
    ).strftime("%Y-%m-%d %H:%M:%S")
    expired = _finish_interactive_failure(
        f"map-interactive-timeout:{action_id}",
        uid,
        action_id,
        "expired",
        cooldown_until,
    )
    if expired.succeeded:
        await handle_send(
            bot,
            event,
            f"❌ 时机已过，{action_type}失败（{action['node_name']}）",
        )
    else:
        await handle_send(bot, event, result_failure("资源行动", expired))


@guard_command("资源行动")
async def _process_node_action(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, action_type: str):
    ok, user_info, m = check_user(event)
    if not ok:
        await handle_send(bot, event, m, md_type="我要修仙")
        return

    uid = str(user_info["user_id"])
    now = runtime_clock.now().replace(tzinfo=None)
    operation_id = _map_operation_id(event, "interactive-start", uid)
    replay_data = map_application.interactive_replay(operation_id, uid, action_type)
    replayed = None if replay_data is None else MapInteractiveActionResult(
        str(replay_data.get("status", "state_changed")),
        int(replay_data.get("stamina", 0) or 0),
        replay_data.get("action") or {},
        reason=str(replay_data.get("reason", "")),
        subject=str(replay_data.get("subject", "actor")),
    )
    if replayed is not None:
        await handle_send(bot, event, _interactive_start_message(replayed, action_type))
        return

    position = get_player_current_position(uid)
    if not position:
        await handle_send(bot, event, "当前位置节点数据异常。")
        return
    node = {
        "id": position["node_id"],
        "name": position["node_name"],
        "type": position["node_type"],
    }
    config = NODE_ACTION_CONFIG.get(node["type"])
    if not config or config["cmd"] != action_type:
        await handle_send(bot, event, f"当前节点【{node['name']}】(类型:{node['type']}) 无法进行【{action_type}】。")
        return

    ia = INTERACTIVE_ACTION_CONFIG[action_type]
    stamina = int(user_info.get("user_stamina", 0))
    wait_sec = runtime_random.randint(ia["wait_min"], ia["wait_max"])
    action = decide_interactive_action(
        operation_id=operation_id,
        action_type=action_type,
        node=node,
        pool_key=config["pool_key"],
        started_at=now,
        wait_seconds=wait_sec,
        resolve_timeout=ia["resolve_timeout"],
        cooldown_seconds=ia["cooldown_sec"],
        cost=config["cost"],
        success=runtime_random.random() <= ia["success_rate"],
    ).action
    daily = _get_daily_limit(uid)
    gather_cd = _get_cd(uid, "gather_cd_until")
    outcome = map_application.interactive_start(
        operation_id=operation_id,
        user_id=uid,
        action_type=action_type,
        expected_stamina=stamina,
        stamina_cost=config["cost"],
        expected_position={key: position[key] for key in ("realm", "heaven", "node_id")},
        expected_daily=daily,
        daily_limit=DAILY_LIMIT_CONFIG["gather"],
        expected_cooldown="" if gather_cd is None else gather_cd.strftime("%Y-%m-%d %H:%M:%S"),
        action=action,
    )
    result = MapInteractiveActionResult(
        str(outcome.data.get("status") or outcome.code),
        int(outcome.data.get("stamina", stamina) or 0),
        outcome.data.get("action", action),
        reason=str(outcome.data.get("reason") or ""),
        subject=str(outcome.data.get("subject", "actor")),
    )
    await handle_send(bot, event, _interactive_start_message(result, action_type))
    if outcome.ok:
        asyncio.create_task(
            _interactive_ready_notice(bot, event, uid, result.action or action)
        )


@guard_command("资源行动")
async def _resolve_interactive_action(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, resolve_cmd: str):
    ok, user_info, m = check_user(event)
    if not ok:
        await handle_send(bot, event, m, md_type="我要修仙")
        return

    uid = str(user_info["user_id"])
    now = runtime_clock.now().replace(tzinfo=None)
    st = map_application.get_active(uid)
    if not st:
        await handle_send(bot, event, "你当前没有进行中的采集行为。")
        return

    action = st.get("action")
    ia = INTERACTIVE_ACTION_CONFIG.get(action)
    if not ia:
        cooldown_until = (now + timedelta(seconds=25)).strftime(
            "%Y-%m-%d %H:%M:%S"
        )
        reset = _finish_interactive_failure(
            f"map-interactive-invalid:{st['action_id']}",
            uid,
            st["action_id"],
            "invalid",
            cooldown_until,
        )
        if not reset.succeeded:
            await handle_send(bot, event, result_failure("资源行动", reset))
            return
        await handle_send(bot, event, "状态异常，已重置。")
        return
    if ia["resolve_cmd"] != resolve_cmd:
        await handle_send(bot, event, f"当前应使用【{ia['resolve_cmd']}】而不是【{resolve_cmd}】")
        return
    ready_ts = _parse_dt(st.get("ready_ts"))
    expire_ts = _parse_dt(st.get("expire_ts"))
    if ready_ts is None or expire_ts is None or "success" not in st:
        cooldown_until = (
            now + timedelta(seconds=int(st.get("cooldown_sec", 25) or 25))
        ).strftime("%Y-%m-%d %H:%M:%S")
        reset = _finish_interactive_failure(
            f"map-interactive-invalid:{st['action_id']}",
            uid,
            st["action_id"],
            "invalid",
            cooldown_until,
        )
        if not reset.succeeded:
            await handle_send(bot, event, result_failure("资源行动", reset))
            return
        await handle_send(bot, event, "资源行动状态异常，已重置。")
        return
    if now < ready_ts:
        sec = max(1, int((ready_ts - now).total_seconds()))
        await handle_send(bot, event, f"还没到时机，再等等（约 {sec}s）")
        return
    if now > expire_ts:
        cooldown_until = (now + timedelta(seconds=ia["cooldown_sec"])).strftime(
            "%Y-%m-%d %H:%M:%S"
        )
        expired = _finish_interactive_failure(
            f"map-interactive-timeout:{st['action_id']}",
            uid,
            st["action_id"],
            "expired",
            cooldown_until,
        )
        if not expired.succeeded:
            await handle_send(bot, event, result_failure("资源行动", expired))
            return
        await handle_send(bot, event, f"❌ 时机已过，{action}失败。")
        return

    if not st["success"]:
        cooldown_until = (now + timedelta(seconds=ia["cooldown_sec"])).strftime(
            "%Y-%m-%d %H:%M:%S"
        )
        failed = _finish_interactive_failure(
            f"map-interactive-failed:{st['action_id']}",
            uid,
            st["action_id"],
            "failed",
            cooldown_until,
        )
        if not failed.succeeded:
            await handle_send(bot, event, result_failure("资源行动", failed))
            return
        await handle_send(bot, event, f"💨 你动作慢了半拍，{action}失败（目标跑了）")
        return

    settlement = st.get("settlement")
    if settlement is None:
        daily = _get_daily_limit(uid)
        decay = _get_reward_decay(uid, daily=daily)
        reward_decision = decide_interactive_reward(runtime_random.random(), st["pool_key"])
        rewards, stone, reward_items = map_reward_resolver.roll_rewards(
            reward_decision.plan, decay, random_source=runtime_random
        )
        extra_msg = reward_decision.message
        material_rewards, material_stone, material_items = map_reward_resolver.roll_dongfu_material(
            st.get("node_type", ""), random_source=runtime_random
        )
        settlement = {
            "daily": daily,
            "decay": decay,
            "rewards": rewards + material_rewards,
            "stone": stone + material_stone,
            "items": reward_items + material_items,
            "extra_msg": extra_msg,
        }
        extra_text, extra_item = map_reward_resolver.roll_skill_equip_drop(
            user_info, MAP_EXTRA_DROP_RATE["gather"], random_source=runtime_random
        )
        if extra_item:
            settlement["rewards"].append(extra_text)
            settlement["items"].append(extra_item)
        settlement_outcome = map_application.interactive_settlement(
            operation_id=f"map-interactive-settlement:{st['action_id']}",
            user_id=uid, action_id=st["action_id"], settlement=settlement
        )
        settlement_data = result_data(settlement_outcome.data)
        planned = MapInteractiveActionResult(
            str(settlement_data.get("status", settlement_outcome.code)),
            action=settlement_data.get("action", {}),
            reason=str(settlement_data.get("reason", "")),
            subject=str(settlement_data.get("subject", "actor")),
        )
        if not settlement_outcome.ok or planned.action is None:
            await handle_send(bot, event, result_failure("资源行动", planned))
            return
        st = planned.action
        settlement = st["settlement"]

    operation_id = f"map-resource:{st['action_id']}"
    cooldown_until = (now + timedelta(seconds=ia["cooldown_sec"])).strftime(
        "%Y-%m-%d %H:%M:%S"
    )
    reward_outcome = map_application.resource_reward(
        operation_id=operation_id,
        user_id=uid,
        expected_daily=settlement["daily"],
        daily_limit=DAILY_LIMIT_CONFIG["gather"],
        stone=settlement["stone"],
        items=settlement["items"],
        max_goods_num=XiuConfig().max_goods_num,
        action_id=st["action_id"],
        action_settlement=settlement,
        cooldown_until=cooldown_until,
        clock=runtime_clock,
    )
    reward_data = result_data(reward_outcome.data)
    reward_status = str(reward_data.get("status", reward_outcome.code))
    if reward_status == "inventory_full":
        await handle_send(bot, event, result_failure("资源结算", reward_outcome, messages={"inventory_full": "背包物品已达上限，资源奖励尚未领取。"}))
        return
    if reward_status in {"limit_reached", "state_changed", "user_missing"}:
        await handle_send(bot, event, result_failure("资源结算", reward_outcome, messages={"limit_reached": "今日采集次数已达上限，请明日再来。"}))
        return

    decay_tip = f"\n当前收益系数：{int(settlement['decay'] * 100)}%" if settlement["decay"] < 1 else ""
    if settlement["rewards"]:
        tip = f"\n{settlement['extra_msg']}" if settlement["extra_msg"] else ""
        await handle_send(bot, event, f"✅ {action}成功！\n地点：{st['node_name']}\n获得：{_merge_reward_text(settlement['rewards'])}{tip}{decay_tip}")
    else:
        await handle_send(bot, event, f"✅ {action}完成，但这次没有收获。{decay_tip}")

# =========================================
# 战斗节点：真实战斗（已加每日次数+持久化CD）
# =========================================
def _build_map_enemy(user_info: dict, node_type: str, node_name: str, *, random_source=None):
    random_source = random_source or runtime_random
    user_exp = int(user_info.get("exp", 1000))
    user_power = int(user_info.get("power", 1000))

    if node_type == "试炼":
        factor = random_source.uniform(0.75, 1.00)
        names = ["守关石傀", "幻影剑修", "试炼战灵", "铜甲傀儡"]
    else:
        factor = random_source.uniform(0.95, 1.20)
        names = ["瘴骨妖", "赤瞳凶魇", "裂甲魔猿", "险地邪修"]

    exp_base = max(500, int(user_exp * factor * 100))
    atk = max(200, int(exp_base / 10))
    hp = max(1000, int(exp_base / 2))
    mp = max(500, int(exp_base))
    user_level = user_info.get("level", "江湖好手")
    if len(user_level) == 5:
        level = user_level[:3]
    elif len(user_level) == 4:
        level = "感气境"
    elif len(user_level) == 2:
        level = "永恒境"
    else:
        level = "感气境"

    return {
        "name": f"{random_source.choice(names)}·{node_name}",
        "jj": level,
        "气血": hp,
        "总血量": hp,
        "真元": mp,
        "攻击": atk,
        "stone": max(10000, int(user_power * 0.01)),
    }


def _forfeit_hint(uid, snapshot):
    code = combat_confirmation(uid, snapshot)
    return f"\n如需退出，发送「节点战斗 放弃 {code}」。放弃后本局奖励作废，已扣体力不退。"


def _combat_final_status(battle_out, uid, bot_id):
    if not isinstance(battle_out, (tuple, list)) or len(battle_out) < 4:
        return None
    statuses = battle_out[3]
    if not isinstance(statuses, (tuple, list)):
        return None
    # The shared resolver supplies defaults for absent HP/MP. Map awards require
    # both actual numbers from this actor, never a boss or another user.
    actors = [attrs for entry in statuses if isinstance(entry, dict)
              for attrs in entry.values() if isinstance(attrs, dict) and str(attrs.get("user_id")) == uid]
    if len(actors) != 1 or not {"hp", "mp"}.issubset(actors[0]):
        return None
    try:
        return resolve_final_user_statuses([{"actor": actors[0]}], bot_id).get(uid)
    except (TypeError, ValueError, OverflowError, ZeroDivisionError):
        return None


def _same_combat_task(receipt, task):
    recorded = (receipt.task or {}).get('task_id')
    return bool(recorded and receipt.status in {'duplicate', 'recovered', 'already_running'}
                and recorded == (task or {}).get('task_id'))


def _combat_report_policy():
    from ....adapters.nonebot.battle_report_delivery import current_battle_report_application

    reports = current_battle_report_application()
    if reports is None:
        return None
    try:
        return reports._now(), reports.retention.max_nodes, reports.retention.keep_hours
    except (MatcherException, ProcessException):
        raise
    except Exception:
        logger.exception('[map] 战报保留设置读取失败，跳过暂存与回放')
        return None


def _take_settled_report(uid, snapshot, *, pending=False):
    task_id = snapshot.get('task_id')
    if not task_id:
        return []
    try:
        return map_application.take_combat_report(
            operation_id=f'map-combat-compute:{task_id}', user_id=uid, task_id=task_id,
            report_policy=_combat_report_policy(), pending=pending,
        )
    except (MatcherException, ProcessException):
        raise
    except Exception:
        logger.exception('[map] 节点战斗暂存战报读取或清理失败')
        return []


async def _process_node_combat(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, argument=""):
    ok, user_info, m = check_user(event)
    if not ok:
        await handle_send(bot, event, m, md_type="我要修仙")
        return

    uid = str(user_info["user_id"])
    pending = _combat_lifecycle_result(map_application.combat_pending(uid))
    snapshot = None if pending is None else pending.task
    raw_snapshot = "" if pending is None else pending.snapshot
    if pending is not None and not snapshot:
        await handle_send(bot, event, "节点战斗结算数据异常，请联系管理员处理。")
        return

    operation_id = _map_operation_id(event, "combat-start", uid)
    if snapshot is not None and _map_event_id(event) and not argument:
        try:
            own = _combat_lifecycle_result(map_application.combat_replay(operation_id, uid))
            recorded = own is not None or map_application.combat_recover_note(operation_id, uid, raw_snapshot)
            if not isinstance(recorded, bool):
                raise RuntimeError('map combat recovery registration was not confirmed')
        except (MatcherException, ProcessException):
            raise
        except Exception as exc:
            await handle_send(bot, event, report_exception('节点战斗续结登记', exc, event=event))
            return
        if not recorded:
            await handle_send(bot, event, result_failure('节点战斗', {
                'status': 'state_changed', 'reason': 'map_combat_recover_note_write_rejected', 'subject': 'receipt',
            }, subjects={'receipt': '续结记录'}))
            return
        if own is not None and not _same_combat_task(own, snapshot):
            await handle_send(bot, event, "该节点战斗事件已经处理。如需再战，请重新发送「节点战斗」。")
            return

    if argument:
        parts = argument.split()
        if len(parts) != 2 or parts[0] != "放弃":
            await handle_send(bot, event, "请发送「节点战斗」继续，或按待结算提示输入本局放弃确认码。")
            return
        if not snapshot or not snapshot.get("task_id"):
            await handle_send(bot, event, "没有可放弃的节点战斗。")
            return
        abandoned = map_application.combat_forfeit(
            operation_id=f"map-combat-forfeit:{snapshot['task_id']}", user_id=uid,
            snapshot=raw_snapshot, confirmation=parts[1],
        )
        if abandoned.ok:
            _take_settled_report(uid, snapshot)
            await handle_send(bot, event, "已放弃本局节点战斗，奖励作废，已扣体力不退，当前气血和真元不变。")
        elif abandoned.code == "operation_conflict":
            await handle_send(bot, event, abandoned.message)
        else:
            await handle_send(bot, event, result_failure("放弃节点战斗", abandoned.data))
        return

    if snapshot is None:
        replayed = _combat_lifecycle_result(map_application.combat_replay(operation_id, uid))
        if replayed is not None:
            if replayed.status in {"duplicate", "recovered", "already_running"}:
                current = _combat_lifecycle_result(map_application.combat_pending(uid))
                if current is None or not _same_combat_task(replayed, current.task):
                    await handle_send(bot, event, "该节点战斗事件已经处理。")
                    return
                snapshot, raw_snapshot = current.task, current.snapshot
            elif replayed.status == "limit_reached":
                cap = DAILY_LIMIT_CONFIG["combat"]
                await handle_send(bot, event, f"今日节点战斗次数已达上限（{cap}次），请明日再来。")
                return
            elif replayed.status == "cooldown":
                cd = _parse_dt((replayed.task or {}).get("cooldown_until"))
                sec = max(1, int((cd - runtime_clock.now().replace(tzinfo=None)).total_seconds())) if cd else 1
                await handle_send(bot, event, f"你刚经历一战，尚需冷却 {sec}s")
                return
            elif replayed.status == "stamina_insufficient":
                await handle_send(bot, event, f"体力不足！当前 {replayed.stamina}")
                return
            else:
                await handle_send(bot, event, result_failure("节点战斗", replayed))
                return
        else:
            position = get_player_current_position(uid)
            if not position:
                await handle_send(bot, event, "当前位置异常，请先前往有效节点。")
                return
            ntype = position["node_type"]
            if ntype not in COMBAT_NODE_TYPES:
                await handle_send(bot, event, f"当前节点【{position['node_name']}】不是对战节点。")
                return
            now = runtime_clock.now().replace(tzinfo=None)
            conf = COMBAT_CONFIG[ntype]
            daily = _get_daily_limit(uid)
            cd = _get_cd(uid, "combat_cd_until")
            cooldown_until = (
                now + timedelta(seconds=conf["cooldown_sec"])
            ).strftime("%Y-%m-%d %H:%M:%S")
            task = {
                "task_id": operation_id,
                "status": "running",
                "started_at": now.strftime("%Y-%m-%d %H:%M:%S"),
                "cooldown_until": cooldown_until,
                "daily": daily,
                "decay": _get_reward_decay(uid),
                "enemy": _build_map_enemy(user_info, ntype, position["node_name"], random_source=runtime_random),
                "node_name": position["node_name"],
                "node_type": ntype,
            }
            outcome = map_application.combat_start(
                operation_id=operation_id,
                user_id=uid,
                expected_stamina=int(user_info.get("user_stamina", 0)),
                stamina_cost=conf["stamina_cost"],
                expected_position={key: position[key] for key in ("realm", "heaven", "node_id")},
                expected_daily=daily,
                daily_limit=DAILY_LIMIT_CONFIG["combat"],
                expected_cooldown="" if cd is None else cd.strftime("%Y-%m-%d %H:%M:%S"),
                task=task,
            )
            data = result_data(outcome.data)
            started = MapCombatLifecycleResult(
                str(data.get("status") or outcome.code),
                int(data.get("stamina", 0) or 0),
                data.get("task") or {},
                str(data.get("snapshot", "")),
                reason=str(data.get("reason") or ""),
                subject=str(data.get("subject", "actor")),
            )
            if started.reason and started.status != "stamina_insufficient":
                await handle_send(bot, event, result_failure("节点战斗", started, subjects={"stamina": "战斗体力", "receipt": "战斗记录"}))
                return
            if started.status == "limit_reached":
                cap = DAILY_LIMIT_CONFIG["combat"]
                await handle_send(bot, event, f"今日节点战斗次数已达上限（{cap}次），请明日再来。")
                return
            if started.status == "cooldown":
                stored_cd = _parse_dt((started.task or {}).get("cooldown_until"))
                sec = max(1, int((stored_cd - now).total_seconds())) if stored_cd else 1
                await handle_send(bot, event, f"你刚经历一战，尚需冷却 {sec}s")
                return
            if started.status == "stamina_insufficient":
                await handle_send(bot, event, f"体力不足！需要 {conf['stamina_cost']}，当前 {started.stamina}")
                return
            if started.status == "already_running":
                current = _combat_lifecycle_result(map_application.combat_pending(uid))
                if current is None or not _same_combat_task(started, current.task):
                    await handle_send(bot, event, "该节点战斗事件已经处理。如需再战，请重新发送「节点战斗」。")
                    return
                snapshot, raw_snapshot = current.task, current.snapshot
            elif not started.succeeded or started.task is None:
                await handle_send(bot, event, result_failure("节点战斗", started))
                return
            else:
                snapshot, raw_snapshot = started.task, started.snapshot

    battle_report_nodes = None
    plan = None
    if pending is not None:
        _take_settled_report(uid, snapshot, pending=True)
    if snapshot.get("status") == "running":
        compute_id = f"map-combat-compute:{snapshot['task_id']}"
        reservation = dict(operation_id=compute_id, user_id=uid, snapshot=raw_snapshot)
        plan = map_application.combat_reserve(**reservation)
        if isinstance(plan, OperationOutcome):
            await handle_send(bot, event, plan.message + _forfeit_hint(uid, raw_snapshot))
            return
        if plan == {}:
            await handle_send(bot, event, "本局正在计算或上次计算中断，请稍后发送「节点战斗」重试。若仍未完成，请联系管理员核对。" + _forfeit_hint(uid, raw_snapshot))
            return

    if snapshot.get("status") == "running" and plan is None:
        ntype = str(snapshot["node_type"])
        conf = COMBAT_CONFIG[ntype]
        from ....adapters.nonebot.player_checks import get_user_profile
        raw_user = get_user_profile(uid) or user_info
        expected_hp, expected_mp = int(raw_user["hp"]), int(raw_user["mp"])
        try:
            battle_out = await map_application.combat_battle(
                user_id=uid,
                enemy=dict(snapshot["enemy"]),
                bot_id=bot.self_id,
                return_status=True,
            )
        except DomainError as exc:
            reason = exc.details.get('reason')
            if (exc.code != 'battle_busy' or exc.details.get('subject') != 'battle'
                    or reason not in {'battle_queue_full', 'battle_actor_busy', 'battle_wait_timeout', 'battle_compute_timeout'}):
                raise
            message = map_application.combat_interrupted(**reservation, reason=reason, message=exc.message)
            await handle_send(bot, event, message + _forfeit_hint(uid, raw_snapshot))
            return
        except asyncio.CancelledError as exc:
            try:
                reason = 'battle_queue_cancelled' if getattr(exc, 'battle_not_submitted', False) else 'battle_cancelled'
                map_application.combat_interrupted(**reservation, reason=reason)
            except Exception:
                logger.exception('[map] 节点战斗取消记录失败，保留计算占位待核对')
            raise
        final_status = _combat_final_status(battle_out, uid, bot.self_id)
        if final_status is None:
            await handle_send(bot, event, result_failure("节点战斗", {
                "status": "state_changed", "reason": "combat_status_invalid", "subject": "actor",
            }) + _forfeit_hint(uid, raw_snapshot))
            return
        battle_report_nodes, victor, bossinfo_new = battle_out[:3]
        final_vitals = {uid: {**final_status, "expected_hp": expected_hp, "expected_mp": expected_mp}}
        rewards, reward_items, stone = [], [], 0
        decay = float(snapshot["decay"])
        title = conf["fail_msg"]
        won = victor == "群友赢了"
        if won:
            remain_hp = None
            try:
                remain_hp = bossinfo_new.get("群友", {}).get("剩余气血")
            except Exception:
                pass
            try:
                big_win = int(remain_hp) > int(user_info.get("hp", 1)) * 0.5 if remain_hp is not None else runtime_random.random() < 0.25
            except Exception:
                big_win = False
            plan = conf["reward_plan_big_win"] if big_win else conf["reward_plan_win"]
            rewards, stone, reward_items = map_reward_resolver.roll_rewards(plan, decay, random_source=runtime_random)
            drop_rate = MAP_EXTRA_DROP_RATE["combat_trial"] if ntype == "试炼" else MAP_EXTRA_DROP_RATE["combat_risk"]
            extra_text, extra_item = map_reward_resolver.roll_skill_equip_drop(user_info, drop_rate, random_source=runtime_random)
            if extra_item:
                rewards.append(extra_text)
                reward_items.append(extra_item)
            material_rewards, material_stone, material_items = map_reward_resolver.roll_dongfu_material(ntype, 1.35 if big_win else 1.0, random_source=runtime_random)
            rewards.extend(material_rewards)
            stone += material_stone
            reward_items.extend(material_items)
            title = "大胜而归" if big_win else "战而胜之"
        plan = dict(snapshot)
        plan.update({
            "status": "planned",
            "items": reward_items,
            "rewards": rewards,
            "stone": stone,
            "title": title,
            "won": won,
            "vitals_required": True,
            "final_vitals": final_vitals,
        })
        map_application.combat_freeze(
            operation_id=compute_id, user_id=uid, snapshot=raw_snapshot, plan=plan,
            report_nodes=battle_report_nodes, report_policy=_combat_report_policy(),
        )

    if plan is not None:
        plan_outcome = map_application.combat_save_plan(
            operation_id=f"map-combat-plan:{snapshot['task_id']}",
            user_id=uid,
            task_id=snapshot["task_id"],
            plan=plan,
        )
        plan_data = result_data(plan_outcome.data)
        planned = MapCombatLifecycleResult(
            str(plan_data.get("status") or plan_outcome.code),
            0,
            plan_data.get("task") or {},
            str(plan_data.get("snapshot", "")),
            reason=str(plan_data.get("reason", "")),
            subject=str(plan_data.get("subject", "actor")),
        )
        if not planned.succeeded or planned.task is None:
            message = planned.reason or "节点战斗结果已变化，请重新发起节点战斗。"
            await handle_send(bot, event, result_failure("节点战斗", planned, messages={"state_changed": message}))
            return
        snapshot, raw_snapshot = planned.task, planned.snapshot

    if snapshot.get("status") == "planned":
        settlement_operation_id = f"map-combat-settle:{snapshot['task_id']}"
    else:
        settlement_operation_id = snapshot.get("operation_id", "")

    pending_vitals = snapshot.get("final_vitals")
    settle_kwargs = {}
    if pending_vitals is not None:
        settle_kwargs["final_vitals"] = pending_vitals
    outcome = combat_settlement_application.settle(
        operation_id=settlement_operation_id,
        user_id=uid,
        expected_daily=snapshot["daily"],
        snapshot=raw_snapshot,
        daily_limit=DAILY_LIMIT_CONFIG["combat"],
        stone=snapshot["stone"],
        items=snapshot["items"],
        max_goods_num=XiuConfig().max_goods_num,
        **settle_kwargs,
    )
    result = outcome.data or {}
    result_status = str(result.get("status") or outcome.status)
    if result_status == "inventory_full":
        await handle_send(bot, event, "背包物品已达上限，节点战斗结算尚未领取。请腾出空间后发送「节点战斗」，重试不重抽奖励、不重复扣体力。" + _forfeit_hint(uid, raw_snapshot))
        return
    if not outcome.ok or result_status not in {"applied", "duplicate", "replayed"}:
        if result.get("reason") in {"hp_changed", "mp_changed", "combat_status_invalid"}:
            await handle_send(bot, event, outcome.message + _forfeit_hint(uid, raw_snapshot))
            return
        await handle_send(bot, event, result_failure(
            "节点战斗结算",
            result if result else {"status": result_status, "reason": outcome.code},
            messages={"limit_reached": "今日节点战斗次数已达上限，请明日再来。", "not_ready": "战斗任务尚未到结算阶段，请先完成战斗。"},
            subjects={"daily_limit": "节点战斗次数", "stone": "灵石", "snapshot": "战斗快照",
                      "inventory": "背包物品", "receipt": "战斗结算记录"},
        ) + _forfeit_hint(uid, raw_snapshot))
        return

    from ....adapters.nonebot.battle_report_delivery import persist_only, safe_bounded_send

    frozen_nodes = _take_settled_report(uid, snapshot)
    nodes = battle_report_nodes or frozen_nodes
    report_id = persist_only(
        nodes, operation_id=settlement_operation_id, owner_id=uid, gameplay="map",
        title=f"节点战斗·{snapshot['node_name']}", outcome_label="胜利" if snapshot['won'] else "败北",
    )
    decay_tip = f"\n当前收益系数：{int(snapshot['decay'] * 100)}%" if snapshot["decay"] < 1 else ""
    if snapshot["won"]:
        msg = f"⚔️ 你在【{snapshot['node_name']}】{snapshot['title']}！\n战利品：{_merge_reward_text(snapshot['rewards'])}{decay_tip}"
    else:
        msg = f"⚔️ {snapshot['title']}\n地点：{snapshot['node_name']}"
    if report_id:
        msg += f"\n战报编号：{report_id}（发送「战报 回放 {report_id}」查看）"
    await handle_send(bot, event, msg)
    await safe_bounded_send(send_msg_handler, bot, event, nodes, max_messages=2)


# =========================================
# 探索状态
# =========================================
def _get_explore_status(uid: str):
    d = map_application.explore_status(str(uid))
    if not d:
        d = {
            "running": 0,
            "node_type": "",
            "node_name": "",
            "start_time": "",
            "duration_min": 0,
            "settlement": "",
            "max_duration_min": 0,
            "interval_min": 0,
        }
        return map_application.save_explore_status(str(uid), d)
    else:
        from ..explore_schema import _blank_snapshot

        # 优先 settlement；reward_plan 仅作遗留兼容。
        # 但 reward_plan 是奖励表 list，不能当结算快照 dict 用。
        snapshot = _blank_snapshot(d.get("settlement"))
        if not snapshot:
            legacy = _blank_snapshot(d.get("reward_plan"))
            # 仅接受看起来像 JSON object 的遗留数据
            if legacy.startswith("{") and legacy.endswith("}"):
                snapshot = legacy
        d["settlement"] = snapshot
        d.pop("reward_plan", None)
        return map_application.save_explore_status(str(uid), d)


def _save_explore_status(uid: str, d: dict):
    from ..explore_schema import _blank_snapshot

    state = {key: value for key, value in d.items() if key != "reward_plan"}
    if "settlement" in state:
        state["settlement"] = _blank_snapshot(state["settlement"])
    return map_application.save_explore_status(str(uid), state)


# =========================================
# 探索事件流
# =========================================
def _pick_explore_event(ntype: str, *, random_source=None):
    random_source = random_source or runtime_random
    conf = EXPLORE_CONFIG[ntype]
    event_weights = conf["event_weights"]
    return random_source.choices(list(event_weights), weights=list(event_weights.values()), k=1)[0]


def _roll_explore_event(user_info: dict, node_type: str, node_name: str, decay: float, *, random_source=None):
    random_source = random_source or runtime_random
    event_type = _pick_explore_event(node_type, random_source=random_source)
    if event_type == "empty":
        text_pool = [
            f"你在【{node_name}】搜索许久，却只看到风过残痕。",
            f"你循迹探查【{node_name}】，最终一无所获。",
            f"这一次在【{node_name}】的探索，未能找到有价值的线索。",
        ]
        return random_source.choice(text_pool), [], 0, []

    plans = {
        "normal": [("stone_low", 1, 2, 1.0), ("herb_low", 1, 1, 0.55), ("wash_stone_low", 1, 1, 0.12)],
        "good": [("stone_mid", 1, 2, 1.0), ("herb_mid", 1, 2, 0.65), ("token_common", 1, 1, 0.10), ("wash_stone_low", 1, 1, 0.25), ("tianti_god", 1, 1, 0.02)],
        "rare": [("stone_high", 1, 1, 1.0), ("token_rare", 1, 1, 0.15), ("acc_pack_low", 1, 1, 0.05), ("god_frag", 1, 1, 0.02), ("tianti_god", 1, 1, 0.05)],
        "battle": [("stone_mid", 1, 2, 1.0), ("wash_stone_low", 1, 2, 0.30), ("token_common", 1, 1, 0.15)],
    }
    event_type = event_type if event_type in plans else "battle"
    rewards, stone, reward_items = map_reward_resolver.roll_rewards(plans[event_type], decay, random_source=random_source)
    drop_rate = MAP_EXTRA_DROP_RATE["explore_rare"] if event_type == "rare" else MAP_EXTRA_DROP_RATE["explore_normal"]
    extra_text, extra_item = map_reward_resolver.roll_skill_equip_drop(user_info, drop_rate, random_source=random_source)
    if extra_item:
        rewards.append(extra_text)
        reward_items.append(extra_item)
    multiplier = {"normal": 1.2, "good": 1.5, "rare": 2.5, "battle": 1.3}[event_type]
    material_rewards, material_stone, material_items = map_reward_resolver.roll_dongfu_material(node_type, multiplier, random_source=random_source)
    rewards.extend(material_rewards)
    stone += material_stone
    reward_items.extend(material_items)
    if event_type == "rare" and random_source.random() < 0.12:
        deed_rewards, deed_stone, deed_items = map_reward_resolver.roll_rewards([("dongfu_deed", 1, 1, 1.0)], decay, random_source=random_source)
        rewards.extend(deed_rewards)
        stone += deed_stone
        reward_items.extend(deed_items)
    text = {
        "normal": f"你在【{node_name}】有所收获。",
        "good": f"你在【{node_name}】发现了一处隐秘资源点。",
        "rare": f"你在【{node_name}】触发了一场罕见机缘！",
        "battle": f"你在【{node_name}】遭遇阻击，鏖战后夺得战利品。",
    }[event_type]
    return text, rewards, stone, reward_items


@guard_command(
    "发起探索",
    known_rejections=(
        "map_explore_start_stamina_write_rejected",
        "map_explore_start_status_write_rejected",
        "map_explore_start_cooldown_write_rejected",
        "map_explore_start_receipt_write_rejected",
        "map_explore_start_receipt_invalid",
    ),
    subjects=lambda _exc: {
        "stamina": "探索体力",
        "map_status": "地图位置",
        "map_daily_limit": "探索次数",
        "map_explore_status": "探索状态",
        "map_cooldown": "探索冷却",
        "receipt": "探索记录",
    },
)
async def _start_explore(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, duration_arg: int | None):
    ok, user_info, m = check_user(event)
    if not ok:
        await handle_send(bot, event, m, md_type="我要修仙")
        return

    uid = str(user_info["user_id"])

    can_use, cur_cnt, cap = _check_daily_cap(uid, "explore_count", DAILY_LIMIT_CONFIG["explore"])
    if not can_use:
        await handle_send(bot, event, f"今日探索发起次数已达上限（{cap}次），请明日再来。")
        return

    now = runtime_clock.now().replace(tzinfo=None)
    cd = _get_cd(uid, "explore_start_cd_until")
    if cd and now < cd:
        sec = int((cd - now).total_seconds())
        await handle_send(bot, event, f"你刚开始过一次探索，请稍候（{sec}s）")
        return

    node = get_player_current_node(uid)
    if not node:
        await handle_send(bot, event, "当前位置异常，请先前往有效节点。")
        return

    ntype = node["type"]
    if ntype not in EXPLORE_NODE_TYPES:
        await handle_send(bot, event, f"当前节点【{node['name']}】不支持长时间探索。")
        return

    st = _get_explore_status(uid)
    if int(st.get("running", 0)) == 1:
        await _send_map_command(bot, event, "你已有进行中的探索，请先【", "探索结算", "】。")
        return

    conf = EXPLORE_CONFIG[ntype]
    need_stamina = conf["stamina_cost"]
    stamina = int(user_info.get("user_stamina", 0))
    if stamina < need_stamina:
        await handle_send(bot, event, f"体力不足！发起探索需 {need_stamina}，当前 {stamina}")
        return
    if duration_arg is None:
        duration_min = conf["duration_min"]
    else:
        duration_min = min(max(5, duration_arg), conf["max_duration_min"])

    start_at = runtime_clock.now().replace(tzinfo=None)
    new_st = {
        "running": 1,
        "node_type": ntype,
        "node_name": node["name"],
        "start_time": start_at.strftime("%Y-%m-%d %H:%M:%S"),
        "duration_min": duration_min,
        "settlement": "",
        "max_duration_min": conf["max_duration_min"],
        "interval_min": conf["base_interval_min"],
    }
    position = get_player_current_position(uid)
    if not position:
        await handle_send(bot, event, "当前位置异常，请先前往有效节点。")
        return
    expected_status = {
        key: st.get(key, default)
        for key, default in {
            "running": 0,
            "node_type": "",
            "node_name": "",
            "start_time": "",
            "duration_min": 0,
            "settlement": "",
            "max_duration_min": 0,
            "interval_min": 0,
        }.items()
    }
    expected_daily = _get_daily_limit(uid)
    expected_cooldown = map_application.cooldown_until(uid, "explore_start_cd_until")
    cooldown_until = (start_at + timedelta(seconds=EXPLORE_START_COOLDOWN_SEC)).strftime("%Y-%m-%d %H:%M:%S")
    event_message_id = str(getattr(event, "message_id", "") or getattr(event, "id", "") or "").strip()
    outcome = map_application.explore_start(
        operation_id=f"map-explore-start:{uid}:{event_message_id or runtime_ids.new_id()}",
        user_id=uid,
        expected_stamina=stamina,
        stamina_cost=need_stamina,
        expected_position={key: position[key] for key in ("realm", "heaven", "node_id")},
        expected_status=expected_status,
        expected_daily=expected_daily,
        daily_limit=DAILY_LIMIT_CONFIG["explore"],
        expected_cooldown=expected_cooldown,
        cooldown_until=cooldown_until,
        new_status=new_st,
    )
    data = result_data(outcome.data)
    result = MapExploreStartResult(
        str(data.get("status") or outcome.code),
        int(data.get("stamina", stamina) or 0),
        reason=str(data.get("reason", "")),
        subject=str(data.get("subject", "actor")),
    )
    if result.status == "already_running":
        await _send_map_command(bot, event, "你已有进行中的探索，请先【", "探索结算", "】。")
        return
    if result.status == "stamina_insufficient":
        await handle_send(bot, event, f"体力不足！发起探索需 {need_stamina}，当前 {result.stamina}")
        return
    if result.status == "limit_reached":
        await handle_send(bot, event, f"今日探索发起次数已达上限（{DAILY_LIMIT_CONFIG['explore']}次），请明日再来。")
        return
    if not result.succeeded:
        await handle_send(bot, event, result_failure(
            "发起探索", result,
            subjects={"stamina": "探索体力", "map_status": "地图位置",
                      "map_daily_limit": "探索次数", "map_explore_status": "探索状态",
                      "map_cooldown": "探索冷却", "receipt": "探索记录"},
        ))
        return

    await _send_map_command(
        bot, event,
        f"🧭 已开始【{node['name']}】探索\n"
        f"计划时长：{duration_min}分钟（节点上限{conf['max_duration_min']}分钟）\n"
        "探索期间将以事件流形式结算，稍后发送【", "探索结算", "】领取收益。"
    )


@guard_command(
    "探索结算",
    known_rejections=(
        "map_explore_settlement_daily_write_rejected",
        "map_explore_settlement_status_write_rejected",
        "map_explore_settlement_stone_write_rejected",
        "map_explore_settlement_inventory_write_rejected",
        "map_explore_settlement_receipt_write_rejected",
        "map_explore_settlement_receipt_invalid",
        "map_explore_settlement_snapshot_write_rejected",
    ),
    subjects=lambda _exc: {
        "map_daily_limit": "探索次数",
        "map_explore_status": "探索状态",
        "stone_wallet": "灵石钱包",
        "receipt": "探索结算记录",
    },
)
async def _settle_explore(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    ok, user_info, m = check_user(event)
    if not ok:
        await handle_send(bot, event, m, md_type="我要修仙")
        return

    uid = str(user_info["user_id"])
    st = map_application.explore_status(uid)
    if not st or int(st.get("running", 0)) != 1:
        await _send_map_command(bot, event, "当前没有进行中的探索。\n【", "开始探索", "】")
        return
    try:
        start_time = str(st["start_time"])
        start_at = datetime.strptime(start_time, "%Y-%m-%d %H:%M:%S")
    except Exception:
        await handle_send(bot, event, "探索状态异常，请联系管理员处理。")
        return

    snapshot = None
    raw_snapshot = st.get("settlement", "")
    if raw_snapshot:
        from ..explore_schema import _blank_snapshot

        cleaned = _blank_snapshot(raw_snapshot)
        if not cleaned:
            raw_snapshot = ""
            st["settlement"] = ""
        else:
            try:
                parsed = json.loads(cleaned)
            except (TypeError, ValueError):
                parsed = None
            # 合法快照必须是 dict 且含 daily/items 等字段。
            # 遗留 reward_plan 是 list（[[pool,min,max,chance],...]），会被误当 settlement 写入。
            required = {"daily", "decay", "event_lines", "items", "node_name", "rewards", "rounds", "settle_min", "stone"}
            if isinstance(parsed, dict) and required.issubset(parsed.keys()):
                snapshot = parsed
            else:
                logger.warning(
                    "探索结算快照格式无效，已清空重算 user_id={} type={} raw={!r}",
                    uid,
                    type(parsed).__name__ if parsed is not None else "invalid",
                    str(raw_snapshot)[:120],
                )
                snapshot = None
                st["settlement"] = ""
                raw_snapshot = ""
    daily = _get_daily_limit(uid)

    async def freeze_snapshot(value):
        frozen = json.dumps(value, ensure_ascii=False, sort_keys=True)
        snapshot_operation_id = "map-explore-snapshot:" + hashlib.sha256(
            (uid + start_time + frozen).encode("utf-8")
        ).hexdigest()[:32]
        prepared = map_application.prepare_explore_settlement_snapshot(
            operation_id=snapshot_operation_id,
            user_id=uid,
            expected_state={
                "running": 1,
                "node_type": st.get("node_type", ""),
                "node_name": st.get("node_name", ""),
                "start_time": st.get("start_time", ""),
                "duration_min": st.get("duration_min", 0),
                "settlement": st.get("settlement", ""),
                "max_duration_min": st.get("max_duration_min", 0),
                "interval_min": st.get("interval_min", 0),
            },
            settlement=frozen,
        )
        if not prepared.ok:
            await handle_send(bot, event, result_failure(
                "探索结算",
                prepared,
                messages={
                    "explore_changed": "探索状态已变化，奖励结果未保存，本次未结算。",
                },
                subjects={"map_explore_status": "探索状态"},
            ))
            return False
        st["settlement"] = frozen
        return True

    if snapshot is None:
        if int(daily.get("explore_count", 0)) >= DAILY_LIMIT_CONFIG["explore"]:
            await handle_send(bot, event, f"今日探索次数已达上限（{DAILY_LIMIT_CONFIG['explore']}次），探索奖励未结算，请明日再来。")
            return
        elapsed_min = max(0, int((runtime_clock.now().replace(tzinfo=None) - start_at).total_seconds() // 60))
        duration_min = int(st.get("duration_min", 0))
        max_duration = int(st.get("max_duration_min", 0))
        interval = max(1, int(st.get("interval_min", 20)))
        settle_min = min(elapsed_min, duration_min or elapsed_min, max_duration or elapsed_min)
        if settle_min <= 0:
            await handle_send(bot, event, "探索时间太短，暂时无可结算收益。")
            return
        rounds = max(1, settle_min // interval)
        node_type = str(st.get("node_type", ""))
        node_name = str(st.get("node_name", "未知地点"))
        decay = _get_reward_decay(uid)
        event_lines, rewards, reward_items, stone = [], [], [], 0
        for index in range(rounds):
            line, event_rewards, event_stone, event_items = _roll_explore_event(user_info, node_type, node_name, decay, random_source=runtime_random)
            event_lines.append(f"{index + 1}. {line}")
            rewards.extend(event_rewards)
            reward_items.extend(event_items)
            stone += event_stone
        snapshot = {
            "daily": daily,
            "decay": decay,
            "event_lines": event_lines,
            "items": reward_items,
            "node_name": node_name,
            "rewards": rewards,
            "rounds": rounds,
            "settle_min": settle_min,
            "stone": stone,
        }
        if not await freeze_snapshot(snapshot):
            return
    elif snapshot.get("daily") != daily:
        snapshot["daily"] = daily
        if not await freeze_snapshot(snapshot):
            return

    expected_state = {
        "running": 1,
        "node_type": st.get("node_type", ""),
        "node_name": st.get("node_name", ""),
        "start_time": st.get("start_time", ""),
        "duration_min": st.get("duration_min", 0),
        "max_duration_min": st.get("max_duration_min", 0),
        "interval_min": st.get("interval_min", 0),
        "settlement": st.get("settlement", ""),
    }
    operation_id = f"map-explore:{uid}:{start_time}"
    outcome = map_application.explore_settle(
        operation_id=operation_id,
        user_id=uid,
        expected_state=expected_state,
        expected_daily=snapshot["daily"],
        daily_limit=DAILY_LIMIT_CONFIG["explore"],
        stone=snapshot["stone"],
        items=snapshot["items"],
        max_goods_num=XiuConfig().max_goods_num,
        clock=runtime_clock,
    )
    data = result_data(outcome.data)
    result = MapExploreSettlementResult(
        str(data.get("status") or outcome.code),
        int(data.get("stone", 0) or 0),
        tuple(data.get("rewards", ())),
        reason=str(data.get("reason", "")),
        subject=str(data.get("subject", "actor")),
    )
    if not result.succeeded:
        await handle_send(bot, event, result_failure(
            "探索结算",
            result,
            messages={
                "limit_reached": "今日探索次数已达上限，探索奖励未结算。",
                "inventory_full": "背包物品已达上限，探索奖励尚未领取。",
                "user_missing": "角色资料不存在，探索奖励未结算。",
                "explore_changed": "探索状态已变化，本次奖励未结算。",
                "daily_changed": "探索次数已变化，本次奖励未结算。",
                "map_explore_settlement_daily_invalid": "探索次数记录无效，本次奖励未结算。",
                "map_explore_settlement_inventory_invalid": "背包记录无效，本次奖励未结算。",
                "map_explore_settlement_stone_invalid": "灵石余额无效，本次奖励未结算。",
            },
            subjects={
                "map_daily_limit": "探索次数",
                "map_explore_status": "探索状态",
                "stone_wallet": "灵石钱包",
                "receipt": "探索结算记录",
            },
        ))
        return

    decay_tip = f"\n当前收益系数：{int(snapshot['decay'] * 100)}%" if snapshot["decay"] < 1 else ""
    msg = (
        f"🧭 探索结算完成\n"
        f"地点：{snapshot['node_name']}\n"
        f"有效探索：{snapshot['settle_min']}分钟（共{snapshot['rounds']}轮）\n"
        f"—— 事件记录 ——\n" + "\n".join(snapshot["event_lines"][:20]) +
        f"\n—— 总收益 ——\n{_merge_reward_text(snapshot['rewards'])}{decay_tip}"
    )
    await handle_send(bot, event, msg)
# =========================================
@fishing_cmd.handle(parameterless=[Cooldown(cd_time=2.0)])
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    await _process_node_action(bot, event, "钓鱼")


@mining_cmd.handle(parameterless=[Cooldown(cd_time=2.0)])
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    await _process_node_action(bot, event, "挖矿")


@gathering_cmd.handle(parameterless=[Cooldown(cd_time=2.0)])
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    await _process_node_action(bot, event, "采集")


@fish_pull_cmd.handle(parameterless=[Cooldown(cd_time=0.6)])
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    await _resolve_interactive_action(bot, event, "收杆")


@mine_hit_cmd.handle(parameterless=[Cooldown(cd_time=0.6)])
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    await _resolve_interactive_action(bot, event, "落镐")


@gather_pick_cmd.handle(parameterless=[Cooldown(cd_time=0.6)])
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    await _resolve_interactive_action(bot, event, "采收")


@node_combat_cmd.handle(parameterless=[Cooldown(cd_time=1.2)])
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    try:
        bot, _ = await assign_bot(bot=bot, event=event)
        await _process_node_combat(bot, event, args.extract_plain_text().strip())
    except (MatcherException, ProcessException):
        raise
    except Exception as exc:
        await handle_send(bot, event, report_exception('节点战斗', exc, event=event))
        raise


@start_explore_cmd.handle(parameterless=[Cooldown(cd_time=1.2)])
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    bot, _ = await assign_bot(bot=bot, event=event)
    txt = args.extract_plain_text().strip()
    duration_arg = None
    if txt:
        if txt.isascii() and txt.isdigit():
            normalized = txt.lstrip("0") or "0"
            input_cap = max(
                config["max_duration_min"] for config in EXPLORE_CONFIG.values()
            )
            cap_text = str(input_cap)
            if len(normalized) > len(cap_text) or (
                len(normalized) == len(cap_text) and normalized > cap_text
            ):
                duration_arg = input_cap
            else:
                duration_arg = int(normalized)
        else:
            try:
                duration_arg = int(txt)
            except ValueError:
                duration_arg = None
    await _start_explore(bot, event, duration_arg)


@settle_explore_cmd.handle(parameterless=[Cooldown(cd_time=1.2)])
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    bot, _ = await assign_bot(bot=bot, event=event)
    await _settle_explore(bot, event)

@map_mission_cmd.handle(parameterless=[Cooldown(cd_time=1.2)])
@guard_command(
    "地图委托",
    known_rejections=_MAP_MISSION_COMMAND_REJECTIONS,
    subjects=lambda exc: _map_subject_labels(exc),
)
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    bot, _ = await assign_bot(bot=bot, event=event)
    ok, user_info, m = check_user(event)
    if map_mission_eligibility(user_info if ok else None, True)[0] != "true":
        await handle_send(bot, event, m, md_type="我要修仙")
        return

    uid = str(user_info["user_id"])
    mission = _get_map_mission(uid)

    if not mission.get("mission_type"):
        await _send_map_command(bot, event, "今日尚未接取地图委托。\n发送【", "接取委托", "】获取今日任务。")
        return

    desc = _get_mission_desc(mission)
    progress = _get_map_mission_progress(uid, mission)
    target = int(mission.get("target", 0))
    claimed = int(mission.get("claimed", 0))

    status = "已领取" if claimed else ("可完成" if progress >= target else "进行中")

    msg = (
        f"【地图委托】\n"
        f"任务：{desc}\n"
        f"进度：{progress}/{target}\n"
        f"状态：{status}\n"
        f"奖励：高额灵石 + 额外随机宝物"
    )
    if not claimed and progress >= target:
        await _send_map_command(bot, event, msg + "\n【", "委托完成", "】")
        return
    await handle_send(bot, event, msg)

@map_mission_accept_cmd.handle(parameterless=[Cooldown(cd_time=1.2)])
@guard_command(
    "接取委托",
    known_rejections=_MAP_MISSION_COMMAND_REJECTIONS,
    subjects=lambda exc: _map_subject_labels(exc),
)
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    bot, _ = await assign_bot(bot=bot, event=event)
    ok, user_info, m = check_user(event)
    if map_mission_eligibility(user_info if ok else None, True)[0] != "true":
        await handle_send(bot, event, m, md_type="我要修仙")
        return

    uid = str(user_info["user_id"])
    mission = _get_map_mission(uid)

    if not mission.get("mission_type"):
        mission = _roll_new_map_mission(uid, random_source=runtime_random, clock=runtime_clock)

    desc = _get_mission_desc(mission)
    progress = _get_map_mission_progress(uid, mission)
    target = int(mission.get("target", 0))

    msg = (
        f"已接取今日地图委托！\n"
        f"任务：{desc}\n"
        f"当前进度：{progress}/{target}\n"
    )
    await _send_map_command(bot, event, msg + "完成后发送【", "委托完成", "】领取奖励。")
@map_mission_claim_cmd.handle(parameterless=[Cooldown(cd_time=1.2)])
@guard_command(
    "领取地图委托",
    known_rejections=_MAP_MISSION_COMMAND_REJECTIONS,
    subjects=lambda exc: _map_subject_labels(exc, include_item_id=True),
)
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    bot, _ = await assign_bot(bot=bot, event=event)
    ok, user_info, m = check_user(event)
    if map_mission_eligibility(user_info if ok else None, True)[0] != "true":
        await handle_send(bot, event, m, md_type="我要修仙")
        return

    uid = str(user_info["user_id"])
    mission = _get_map_mission(uid)
    if not mission.get("mission_type"):
        await _send_map_command(bot, event, "你今日尚未接取地图委托，请先发送【", "接取委托", "】。")
        return
    if int(mission.get("claimed", 0)) == 1:
        await handle_send(bot, event, "今日地图委托奖励已领取。")
        return

    mission_type = str(mission["mission_type"])
    progress_key = MAP_MISSION_CONFIG[mission_type]["count_key"]
    daily = _get_daily_limit(uid)
    progress = int(daily.get(progress_key, 0))
    target = int(mission.get("target", 0))
    if progress < target:
        await handle_send(bot, event, f"委托尚未完成。\n当前进度：{progress}/{target}")
        return

    snapshot = None
    raw_snapshot = mission.get("settlement", "")
    if raw_snapshot:
        try:
            snapshot = json.loads(raw_snapshot)
        except (TypeError, ValueError):
            await handle_send(bot, event, "委托结算数据异常，请联系管理员处理。")
            return
    if snapshot is None:
        rewards, reward_meta = map_reward_resolver.roll_mission_reward(
            random_source=runtime_random
        )
        snapshot = {"rewards": rewards, "reward_meta": reward_meta}
        mission["settlement"] = json.dumps(snapshot, ensure_ascii=False, sort_keys=True)
        _save_map_mission(uid, mission)
    else:
        rewards = snapshot["rewards"]
        reward_meta = snapshot["reward_meta"]
    expected_mission = {
        "date": mission["date"],
        "mission_type": mission["mission_type"],
        "target": mission["target"],
        "claimed": 0,
        "settlement": mission["settlement"],
    }
    expected_daily = {"date": daily["date"], progress_key: daily.get(progress_key, 0)}
    event_message_id = str(getattr(event, "message_id", "") or getattr(event, "id", "") or "").strip()
    operation_id = f"map-mission:{uid}:{mission['date']}:{mission_type}:{event_message_id or mission['settlement']}"
    outcome = map_application.mission_claim(
        operation_id=operation_id,
        user_id=uid,
        expected_mission=expected_mission,
        expected_daily=expected_daily,
        progress_key=progress_key,
        stone=reward_meta["stone_delta"],
        items=reward_meta["item_delta"],
        max_goods_num=XiuConfig().max_goods_num,
        clock=runtime_clock,
        event_meta=reward_meta,
    )
    data = result_data(outcome.data)
    result = MapMissionClaimResult(str(data.get("status") or outcome.code), int(data.get("stone", 0) or 0), tuple(data.get("rewards", ())), reason=str(data.get("reason") or ""), subject=str(data.get("subject", "actor")))
    if result.status not in {"applied", "duplicate"}:
        await handle_send(
            bot,
            event,
            result_failure(
                "领取地图委托",
                result,
                subjects=_map_subject_labels(result.subject, include_item_id=True),
                messages={
                    "not_completed": "委托目标尚未完成，请完成目标后领取。",
                    "already_claimed": "该委托奖励已经领取，请查看背包。",
                    "inventory_full": "背包物品已达上限，委托奖励尚未领取。",
                },
            ),
        )
        return

    completion_message = f"✅ 地图委托完成！\n任务：{_get_mission_desc(mission)}\n获得奖励：{_merge_reward_text(rewards)}"
    if outcome.message:
        completion_message += f"\n{outcome.message}"
    await handle_send(bot, event, completion_message)
