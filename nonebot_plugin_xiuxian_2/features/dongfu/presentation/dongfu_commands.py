try:
    import ujson as json
except ImportError:
    import json

import random
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from ....paths import get_paths
from ..application import DongfuApplication
from ..harvest_history import (
    DongfuHarvestHistoryApplication,
    format_dongfu_harvest_history,
)
from ..plant_slots import empty_plant_slot, legacy_plant_fields, normalize_plant_slots
from ...info.profile_application import PlayerProfileApplication
from ...map.static_data import MapStaticDataProvider
from ....infrastructure.json_document import JsonDocumentReader
from ....infrastructure.ids import UUIDGenerator
from ....infrastructure.random_source import SystemRandom
from ....infrastructure.clock import SystemClock
from ....adapters.nonebot.matchers import on_command
from ....adapters.nonebot.command_guard import guard_command, result_failure
from ....compatibility.framework import CommandArg

from ....adapters.nonebot.event_bridge import Bot, Message, GroupMessageEvent, PrivateMessageEvent
from ....adapters.nonebot.cooldown import assign_bot, Cooldown
from ....adapters.nonebot.player_checks import check_user
from ....adapters.nonebot.message_helpers import handle_send
from ....core.number_format import number_to
from ....adapters.nonebot.message_helpers import send_help_message
from ....infrastructure.config.item_catalog import Items
from ....infrastructure.config.main import XiuConfig
items = Items()
dongfu_application = DongfuApplication(get_paths().game_db, get_paths().player_db)
dongfu_harvest_history_application = DongfuHarvestHistoryApplication(
    get_paths().game_db, clock=SystemClock()
)
player_profile_application = PlayerProfileApplication(get_paths().game_db)
runtime_ids = UUIDGenerator()
runtime_random = SystemRandom()
runtime_clock = SystemClock()


def configure_dongfu_application(application: DongfuApplication) -> None:
    global dongfu_application
    dongfu_application = application


MAP_TABLE = "map_status"
DONGFU_TABLE = "dongfu_status"
MAP_FILE = get_paths().data / "地图.json"
map_data_provider = MapStaticDataProvider(JsonDocumentReader(), MAP_FILE)

SEED_CONFIG = {
    21001: {"name": "青灵草种", "price": 500000, "pool": "herb_low", "minutes": 60},
    21002: {"name": "玄木灵种", "price": 3000000, "pool": "herb_mid", "minutes": 180},
    21003: {"name": "星砂神种", "price": 15000000, "pool": "god_low", "minutes": 360},
    21004: {"name": "混元神种", "price": 80000000, "pool": "god_low", "minutes": 720},
}

HERB_LOW = list(range(3001, 3037))
HERB_MID = list(range(3037, 3109))
GOD_LOW = [15000, 15001, 15002, 15003, 15004]
GOD_HIGH = [15010, 15011]

ARRAY_LEVEL_MAX = 10
VISIT_STAMINA = 5
INFILTRATE_STAMINA = 8
INFILTRATE_DAILY_LIMIT = 3
INFILTRATE_ACTIVE_DAILY_LIMIT = 3
INFILTRATE_RANDOM_DAILY_LIMIT = 3
DONGFU_PLOT_COUNT = 3
DONGFU_PLOT_MAX = 6
DONGFU_ITEM_ACCELERATE = 21005
DONGFU_ITEM_FERTILIZER = 21006
DONGFU_ITEM_ARRAY_STONE = 21007
DONGFU_ITEM_DEED = 21008
DONGFU_ACCELERATE_MINUTES = 60
DONGFU_FERTILIZER_MAX = 3
DONGFU_PATROL_STAMINA = 8
DONGFU_PATROL_DAILY_LIMIT = 3


def _dongfu_expansion_operation_id(event, user_id: str) -> str:
    event_id = str(
        getattr(event, "message_id", "") or getattr(event, "id", "") or ""
    ).strip()
    if event_id:
        return f"dongfu:{event_id}:expand:{user_id}"
    return f"dongfu:expand:{user_id}:{runtime_ids.new_id()}"

DONGFU_GEOMANCY = {
    "水域": {
        "name": "水润灵脉",
        "grow_speed": 0.08,
        "accelerate_bonus": 20,
        "desc": "灵田成熟时间小幅缩短，灵息露催熟效果增强。",
    },
    "灵林": {
        "name": "草木灵脉",
        "grow_speed": 0.05,
        "harvest_bonus": 0.25,
        "desc": "药材类灵田收获时有概率额外产出。",
    },
    "仙山": {
        "name": "仙山灵脉",
        "grow_speed": 0.04,
        "god_bonus": 0.18,
        "desc": "神种收获时有概率额外产出，普通灵田也略微加速。",
    },
    "矿脉": {
        "name": "玄矿地脉",
        "array_discount": 0.10,
        "array_stone_reduce": 1,
        "desc": "洞府布阵灵石消耗降低，高阶布阵少量节省玄铁阵石。",
    },
    "险地": {
        "name": "险煞灵脉",
        "harvest_bonus": 0.35,
        "intrude_success_bonus": 0.08,
        "desc": "灵田收获更易额外产出，但洞府更容易被潜入得手。",
    },
}

my_dongfu = on_command("我的洞府", priority=8, block=True)
dongfu_plant = on_command("洞府种植", priority=8, block=True)
dongfu_harvest = on_command("洞府收获", aliases={"收获洞府"}, priority=8, block=True)
dongfu_harvest_history = on_command(
    "我的洞府收获记录", aliases={"洞府收获记录", "灵田收获记录"}, priority=8, block=True
)
dongfu_accelerate = on_command("洞府催熟", priority=8, block=True)
dongfu_fertilize = on_command("洞府施肥", priority=8, block=True)
dongfu_expand = on_command("洞府扩建", priority=8, block=True)
dongfu_geomancy = on_command("洞府地脉", aliases={"地脉查看"}, priority=8, block=True)
dongfu_patrol = on_command("洞府巡山", aliases={"巡山护府"}, priority=8, block=True)
visit_friend = on_command("拜访道友", priority=8, block=True)
dongfu_array = on_command("洞府布阵", priority=8, block=True)
dongfu_help = on_command("洞府帮助", priority=8, block=True)
infiltrate_dongfu = on_command("潜入洞府", aliases={"随机潜入洞府", "随机潜入"}, priority=8, block=True)


def _now():
    return runtime_clock.now()


def _fmt_dt(dt: datetime):
    return dt.strftime("%Y-%m-%d %H:%M:%S")


def _harvest_snapshot_from_receipt(user_id: str, operation_id: str, receipt: dict):
    try:
        payload = json.loads(str(receipt.get("payload") or ""))
        rewards = json.loads(str(receipt.get("rewards") or "[]"))
    except (TypeError, ValueError):
        return None
    if not isinstance(payload, list) or not payload or str(payload[0]) != str(user_id):
        return None
    if len(payload) == 2 and isinstance(payload[1], list):
        expected_slots, slot_numbers, reward_rows, failed_slots = [], payload[1], [], []
    elif len(payload) in {4, 5}:
        _, expected_slots, slot_numbers, reward_rows, *failed = payload
        failed_slots = failed[0] if failed else []
    else:
        return None
    if not all(isinstance(value, list) for value in (expected_slots, slot_numbers, reward_rows)):
        return None
    if not isinstance(failed_slots, list) or not isinstance(rewards, list):
        return None
    names = {}
    reward_items = []
    try:
        slot_numbers = [int(number) for number in slot_numbers]
        for row in reward_rows:
            if not isinstance(row, list) or len(row) != 4:
                return None
            names[int(row[0])] = (str(row[1]), str(row[2]))
        for row in rewards:
            if not isinstance(row, list) or len(row) != 2:
                return None
            item_id, amount = int(row[0]), int(row[1])
            definition = items.get_data_by_item_id(item_id) if item_id not in names else {}
            name, item_type = names.get(item_id, (
                (definition or {}).get("name", f"物品{item_id}"),
                (definition or {}).get("type", "物品"),
            ))
            reward_items.append({"id": item_id, "name": name, "type": item_type, "amount": amount})
    except (TypeError, ValueError, OverflowError):
        return None
    return {
        "expected_slots": expected_slots,
        "slot_numbers": slot_numbers,
        "items": reward_items,
        "failed_slots": failed_slots,
        "operation_id": operation_id,
    }


def _harvest_failure_subjects(exc):
    subject = str(exc.details.get("subject", ""))
    label = {"plant_slots": "灵田状态", "harvest_snapshot": "收获方案",
             "receipt": "收获回执", "outbox": "收获补偿事件"}.get(subject, "")
    if subject.startswith("item:"):
        item_id = subject.removeprefix("item:")
        definition = items.get_data_by_item_id(item_id) or {}
        label = definition.get("name", f"物品{item_id}")
    return {subject: label}


def _fertilize_failure_subjects(exc):
    subject = str(exc.details.get("subject", ""))
    if subject.startswith("plot:"):
        label = subject.removeprefix("plot:") + "号灵田"
    else:
        label = {"item:21006": "五色灵壤", "receipt": "施肥回执"}.get(subject, "")
    return {subject: label}


def _accelerate_failure_subjects(exc):
    subject = str(exc.details.get("subject", ""))
    if subject.startswith("plot:"):
        label = subject.removeprefix("plot:") + "号灵田"
    else:
        label = {"item:21005": "灵息露", "receipt": "催熟回执"}.get(subject, "")
    return {subject: label}


def _plant_failure_subjects(exc):
    subject = str(exc.details.get("subject", ""))
    label = ""
    if subject.startswith("plot:"):
        label = subject.removeprefix("plot:") + "号灵田"
    elif subject.startswith("item:"):
        config = SEED_CONFIG.get(_to_int(subject.removeprefix("item:")), {})
        label = config.get("name", "种子")
    elif subject == "receipt":
        label = "种植回执"
    return {subject: label}


def _patrol_failure_subjects(exc):
    subject = str(exc.details.get("subject", ""))
    label = {"actor": "玩家体力与灵石", "patrol": "巡山记录", "receipt": "巡山回执"}.get(subject, "")
    if subject.startswith("item:"):
        definition = items.get_data_by_item_id(subject.removeprefix("item:")) or {}
        label = definition.get("name", "巡山材料")
    return {subject: label}


def _visit_failure_subjects(exc):
    subject = str(exc.details.get("subject", ""))
    label = {"visitor": "来访方", "target": "目标方", "stone_wallet": "灵石钱包",
             "receipt": "拜访奖励回执"}.get(subject, "")
    return {subject: label}


def _patrol_receipt_day(receipt, user_id):
    try:
        payload = json.loads(str(receipt.get("payload") or ""))
        if not isinstance(payload, list) or len(payload) != 2 or payload[0] != user_id:
            return None
        day = str(payload[1])
        if datetime.strptime(day, "%Y-%m-%d").strftime("%Y-%m-%d") != day:
            return None
        if not 1 <= int(receipt["patrol_count"]) <= DONGFU_PATROL_DAILY_LIMIT or not 1 <= int(receipt["patrol_guard"]) <= 3:
            return None
        return day
    except (KeyError, TypeError, ValueError, OverflowError):
        return None


def _parse_dt(s: str):
    if not s:
        return None
    for fmt in ("%Y-%m-%d %H:%M:%S.%f", "%Y-%m-%d %H:%M:%S"):
        try:
            return datetime.strptime(str(s), fmt)
        except Exception:
            pass
    return None


def _today_str():
    return _now().strftime("%Y-%m-%d")


def _load_map_data():
    try:
        return map_data_provider.load()
    except Exception:
        return None


def _find_map_node(realm: str, heaven: str, node_id: str):
    map_data = _load_map_data()
    if not map_data or realm not in map_data:
        return None
    heavens = map_data.get(realm, {}).get("heavens", {})
    for node in heavens.get(heaven, []):
        if str(node.get("id")) == str(node_id):
            return node
    return None


def _get_dongfu_node_type(d: dict):
    node_type = str(d.get("node_type") or "")
    if node_type:
        return node_type
    node = _find_map_node(d.get("realm", ""), d.get("heaven", ""), d.get("node_id", ""))
    if node:
        node_type = str(node.get("type") or "")
        d["node_type"] = node_type
    return node_type


def _get_geomancy(d: dict):
    return DONGFU_GEOMANCY.get(_get_dongfu_node_type(d), {})


def _format_geomancy(d: dict):
    node_type = _get_dongfu_node_type(d) or "未知"
    geomancy = _get_geomancy(d)
    if not geomancy:
        return f"地脉：普通地势（节点类型：{node_type}）\n效果：无额外加成"
    lines = [
        f"地脉：{geomancy['name']}（节点类型：{node_type}）",
        f"效果：{geomancy['desc']}",
    ]
    details = []
    if geomancy.get("grow_speed"):
        details.append(f"成熟时间-{int(geomancy['grow_speed'] * 100)}%")
    if geomancy.get("harvest_bonus"):
        details.append(f"额外产出概率+{int(geomancy['harvest_bonus'] * 100)}%")
    if geomancy.get("god_bonus"):
        details.append(f"神种额外产出概率+{int(geomancy['god_bonus'] * 100)}%")
    if geomancy.get("array_discount"):
        details.append(f"布阵灵石-{int(geomancy['array_discount'] * 100)}%")
    if geomancy.get("array_stone_reduce"):
        details.append(f"高阶布阵阵石-{geomancy['array_stone_reduce']}")
    if geomancy.get("accelerate_bonus"):
        details.append(f"催熟额外+{geomancy['accelerate_bonus']}分钟")
    if geomancy.get("intrude_success_bonus"):
        details.append(f"被潜入成功率+{int(geomancy['intrude_success_bonus'] * 100)}%")
    if details:
        lines.append("数值：" + "、".join(details))
    return "\n".join(lines)


def _empty_plant_slot(slot_no: int):
    return empty_plant_slot(slot_no)


def _default_plant_slots():
    return [_empty_plant_slot(i) for i in range(1, DONGFU_PLOT_COUNT + 1)]


def _default_dongfu():
    return {
        "built": 0,
        "realm": "",
        "heaven": "",
        "node_id": "",
        "node_name": "",
        "node_type": "",
        "array_level": 0,
        "planting": 0,
        "plant_seed_id": 0,
        "plant_start": "",
        "harvest_settlement": "",
        "plant_finish": "",
        "plant_slots": _default_plant_slots(),
        "plot_count": DONGFU_PLOT_COUNT,
        "intrude_date": "",
        "intrude_count": 0,
        "infiltrate_date": "",
        "infiltrate_active_count": 0,
        "infiltrate_random_count": 0,
        "patrol_date": "",
        "patrol_count": 0,
        "patrol_guard": 0,
    }


def _to_int(value, default=0):
    if value is None:
        return default
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def _normalize_plant_slots(d: dict):
    return normalize_plant_slots(
        d,
        base_plot_count=DONGFU_PLOT_COUNT,
        max_plot_count=DONGFU_PLOT_MAX,
        fertilizer_max=DONGFU_FERTILIZER_MAX,
        seed_names={seed_id: conf["name"] for seed_id, conf in SEED_CONFIG.items()},
    )


def _active_plant_slots(d: dict):
    return [slot for slot in _normalize_plant_slots(d) if _to_int(slot.get("seed_id")) in SEED_CONFIG]


def _sync_plant_fields(d: dict):
    d["planting"], d["plant_seed_id"], d["plant_start"], d["plant_finish"] = legacy_plant_fields(
        _active_plant_slots(d), valid_seed_ids=set(SEED_CONFIG)
    )
    return d


def _reset_patrol_count_if_needed(d: dict):
    today = _today_str()
    if d.get("patrol_date") != today:
        d["patrol_date"] = today
        d["patrol_count"] = 0
        d["patrol_guard"] = 0
    return d


def _format_minutes_left(finish: datetime, now: datetime):
    return max(1, int((finish - now).total_seconds() + 59) // 60)


def _plant_wall_time(now: datetime):
    if now.tzinfo is not None:
        # Stored plant timestamps are naive UTC.
        return now.astimezone(timezone.utc).replace(tzinfo=None)
    return now


def _format_plant_slot(slot: dict, now: datetime | None = None):
    now = _plant_wall_time(now if now is not None else _now())
    seed_id = _to_int(slot.get("seed_id"))
    if seed_id not in SEED_CONFIG:
        return f"{slot.get('slot')}号灵田：空闲"

    seed_name = slot.get("seed_name") or SEED_CONFIG[seed_id]["name"]
    fertilizer = _to_int(slot.get("fertilizer"))
    fertilizer_msg = f"，肥力+{fertilizer}" if fertilizer > 0 else ""
    finish = _parse_dt(slot.get("plant_finish", ""))
    if not finish:
        return f"{slot.get('slot')}号灵田：{seed_name}（状态异常{fertilizer_msg}）"
    if now >= finish:
        return f"{slot.get('slot')}号灵田：{seed_name}（可收获{fertilizer_msg}）"
    return f"{slot.get('slot')}号灵田：{seed_name}（剩余{_format_minutes_left(finish, now)}分钟{fertilizer_msg}）"


def _format_plant_slots(d: dict, now: datetime | None = None):
    now = now if now is not None else _now()
    lines = ["【洞府灵田状态】"]
    lines.extend(_format_plant_slot(slot, now) for slot in _normalize_plant_slots(d))
    return "\n".join(lines)


def _find_seed_id(seed_name: str):
    for sid, conf in SEED_CONFIG.items():
        if conf["name"] == seed_name:
            return sid
    return None


def _parse_plant_args(text: str):
    text = text.strip()
    if not text:
        return None, ""
    parts = text.split(maxsplit=1)
    if parts[0].isdigit():
        return _to_int(parts[0]), parts[1].strip() if len(parts) > 1 else ""
    return None, text


def _parse_slot_no(text: str):
    text = text.strip()
    if not text:
        return None
    return _to_int(text, None)


def _get_slot_by_no(d: dict, slot_no: int):
    plot_count = min(DONGFU_PLOT_MAX, max(DONGFU_PLOT_COUNT, _to_int(d.get("plot_count"), DONGFU_PLOT_COUNT)))
    if slot_no < 1 or slot_no > plot_count:
        return None
    return _normalize_plant_slots(d)[slot_no - 1]


def _get_dongfu(uid: str):
    d = dongfu_application.status(str(uid)) or {}
    default = _default_dongfu()

    if not d:
        d = default.copy()
    else:
        for k, v in default.items():
            if k not in d or d.get(k) is None:
                d[k] = v

    _get_dongfu_node_type(d)
    _sync_plant_fields(d)
    return d


def _has_dongfu(uid: str):
    d = _get_dongfu(uid)
    return _to_int(d.get("built")) == 1, d


def _pick_pool(pool_name: str):
    if pool_name == "herb_low":
        return HERB_LOW
    if pool_name == "herb_mid":
        return HERB_MID
    if pool_name == "god_low":
        return GOD_LOW
    if pool_name == "god_high":
        return GOD_HIGH
    return HERB_LOW


def _roll_harvest(seed_id: int, array_lv: int):
    conf = SEED_CONFIG.get(seed_id)
    if not conf:
        return []

    pool = _pick_pool(conf["pool"])

    # 降收益：普通 1~2，高阵法最多加1
    base_num = runtime_random.randint(1, 2)
    bonus = 1 if (array_lv >= 3 and runtime_random.random() < min(0.45, array_lv * 0.04)) else 0
    total_num = base_num + bonus

    result = []
    for _ in range(total_num):
        gid = runtime_random.choice(pool)
        item = items.get_data_by_item_id(gid)
        if item:
            result.append((gid, item["name"], item.get("type", "药材"), 1))
    return result


def _reset_intrude_count_if_needed(d: dict):
    today = _today_str()
    if d.get("intrude_date") != today:
        d["intrude_date"] = today
        d["intrude_count"] = 0
    return d


def _reset_infiltrate_count_if_needed(d: dict):
    today = _today_str()
    if d.get("infiltrate_date") != today:
        d["infiltrate_date"] = today
        d["infiltrate_active_count"] = 0
        d["infiltrate_random_count"] = 0
    return d


def _get_infiltrate_limit(is_random: bool):
    return INFILTRATE_RANDOM_DAILY_LIMIT if is_random else INFILTRATE_ACTIVE_DAILY_LIMIT


def _get_infiltrate_count_field(is_random: bool):
    return "infiltrate_random_count" if is_random else "infiltrate_active_count"


def _get_infiltrate_mode_name(is_random: bool):
    return "随机潜入" if is_random else "主动潜入"


def _get_infiltrate_left(d: dict, is_random: bool):
    field = _get_infiltrate_count_field(is_random)
    return max(0, _get_infiltrate_limit(is_random) - _to_int(d.get(field)))


def _can_infiltrate(uid: str, is_random: bool):
    d = _get_dongfu(uid)
    d = _reset_infiltrate_count_if_needed(d)
    return _get_infiltrate_left(d, is_random) > 0, d


def _can_intrude(target_uid: str):
    d = _get_dongfu(target_uid)
    d = _reset_intrude_count_if_needed(d)
    return _to_int(d.get("intrude_count")) < INFILTRATE_DAILY_LIMIT, d


async def _get_random_dongfu_target(my_uid: str):
    return await dongfu_application.random_target(
        user_id=str(my_uid),
        day=_today_str(),
        target_limit=INFILTRATE_DAILY_LIMIT,
        base_plot_count=DONGFU_PLOT_COUNT,
        max_plot_count=DONGFU_PLOT_MAX,
        fertilizer_max=DONGFU_FERTILIZER_MAX,
        seed_names={seed_id: conf["name"] for seed_id, conf in SEED_CONFIG.items()},
        random_source=runtime_random,
    )


@dongfu_help.handle(parameterless=[Cooldown(cd_time=0)])
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    bot, _ = await assign_bot(bot=bot, event=event)
    msg = (
        "**洞府帮助**\n"
        "---\n"
        "**指令**\n"
        "- 我的洞府\n"
        "> 查看洞府信息\n"
        "- 洞府种植 种子名 / 洞府种植 [灵田编号] 种子名\n"
        "> 在灵田种植；省略编号时选择首块空田\n"
        "- 洞府收获 [灵田编号]（别名：收获洞府）\n"
        "> 收获成熟作物\n"
        "- 我的洞府收获记录（别名：洞府收获记录、灵田收获记录）\n"
        "> 查看近7天收获物品\n"
        "- 洞府施肥 灵田编号 / 洞府催熟 灵田编号\n"
        "> 施肥或催熟\n"
        "- 洞府地脉（别名：地脉查看）/ 洞府巡山（别名：巡山护府）\n"
        "> 查看地脉、巡山\n"
        "- 洞府扩建 [数量] / 洞府布阵\n"
        "> 扩建灵田、布置护阵\n"
        "- 拜访道友 道号\n"
        "> 拜访其他道友洞府\n"
        "- 潜入洞府 [道号]（别名：随机潜入、随机潜入洞府；省略道号时随机）\n"
        "> 潜入其他洞府（有风险）\n"
        "\n"
        "**规则**\n"
        f"> 初始{DONGFU_PLOT_COUNT}块灵田，最多扩建至{DONGFU_PLOT_MAX}块。\n"
        "> 地图钓鱼/采集/挖矿/探索可获得洞府材料。\n"
        f"> 洞府巡山每日最多{DONGFU_PATROL_DAILY_LIMIT}次，可降低被潜入风险。\n"
        "> 只能对附近已建设洞府的道友潜入。\n"
        f"> 主动潜入每日最多{INFILTRATE_ACTIVE_DAILY_LIMIT}次，随机潜入每日最多{INFILTRATE_RANDOM_DAILY_LIMIT}次；\n"
        f"> 每个洞府每日最多被潜入{INFILTRATE_DAILY_LIMIT}次。"
    )
    await send_help_message(
        bot, event, msg,
        k1="洞府", v1="我的洞府",
        k2="种植", v2="洞府种植",
        k3="收获", v3="洞府收获"
    )


@dongfu_harvest_history.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("我的洞府收获记录")
async def dongfu_harvest_history_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    """我的洞府收获记录：近7天收获物品（只读）"""
    bot, _ = await assign_bot(bot=bot, event=event)
    ok, user_info, m = check_user(event)
    if not ok:
        await handle_send(bot, event, m, md_type="我要修仙")
        return

    summary = dongfu_harvest_history_application.summary(str(user_info["user_id"]))
    await handle_send(bot, event, format_dongfu_harvest_history(summary), md_type="洞府")


@my_dongfu.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("我的洞府")
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    bot, _ = await assign_bot(bot=bot, event=event)
    ok, user_info, m = check_user(event)
    if not ok:
        await handle_send(bot, event, m, md_type="我要修仙")
        return

    uid = str(user_info["user_id"])
    has, d = _has_dongfu(uid)
    if not has:
        await handle_send(bot, event, "你尚未建设洞府。")
        return

    d = _reset_intrude_count_if_needed(d)
    d = _reset_infiltrate_count_if_needed(d)
    d = _reset_patrol_count_if_needed(d)
    intrude_left = INFILTRATE_DAILY_LIMIT - _to_int(d.get("intrude_count"))
    active_left = _get_infiltrate_left(d, is_random=False)
    random_left = _get_infiltrate_left(d, is_random=True)
    active_slots = _active_plant_slots(d)
    active_count = len(active_slots)
    ready_count = 0
    now = _plant_wall_time(_now())
    for slot in active_slots:
        finish = _parse_dt(slot.get("plant_finish", ""))
        if finish and now >= finish:
            ready_count += 1

    msg = (
        f"【我的洞府】\n"
        f"位置：{d.get('realm')}·{d.get('heaven')}·{d.get('node_name')}\n"
        f"阵法等级：{d.get('array_level', 0)}\n"
        f"{_format_geomancy(d)}\n"
        f"灵田：{active_count}/{_to_int(d.get('plot_count'), DONGFU_PLOT_COUNT)} 已播种，{ready_count}块可收获\n"
        f"巡山护府：{_to_int(d.get('patrol_guard'))}层，今日巡山{_to_int(d.get('patrol_count'))}/{DONGFU_PATROL_DAILY_LIMIT}\n"
        f"今日可发起潜入：主动{active_left}/{INFILTRATE_ACTIVE_DAILY_LIMIT}，随机{random_left}/{INFILTRATE_RANDOM_DAILY_LIMIT}\n"
        f"今日剩余可被潜入次数：{intrude_left}\n"
        f"{_format_plant_slots(d, now)}"
    )
    await handle_send(bot, event, msg)


@dongfu_plant.handle(parameterless=[Cooldown(cd_time=0, stamina_cost=2, stamina_operation_prefix="dongfu:plant")])
@guard_command("洞府种植", known_rejections=(
    "dongfu_plant_inventory_write_rejected", "dongfu_plant_inventory_projection_mismatch",
    "dongfu_plant_state_write_rejected", "dongfu_plant_state_projection_mismatch",
    "dongfu_plant_receipt_write_rejected", "dongfu_plant_receipt_projection_mismatch",
), subjects=_plant_failure_subjects)
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    bot, _ = await assign_bot(bot=bot, event=event)
    ok, user_info, m = check_user(event)
    if not ok:
        await handle_send(bot, event, m, md_type="我要修仙")
        return

    uid = str(user_info["user_id"])
    event_message_id = str(getattr(event, "message_id", "") or getattr(event, "id", "") or "").strip()
    operation_id = f"dongfu-plant:{uid}:{event_message_id or runtime_ids.new_id()}"
    receipt = dongfu_application.operation_receipt("plant", operation_id) if event_message_id else None
    if receipt is not None:
        slot_no, seed_name = _parse_plant_args(args.extract_plain_text())
        if not seed_name:
            await handle_send(bot, event, "请指定种子名，例如：洞府种植 青灵草种；也可指定灵田：洞府种植 2 青灵草种")
            return
        seed_id = _find_seed_id(seed_name)
        if seed_id is None:
            await handle_send(bot, event, f"未识别种子【{seed_name}】。")
            return
        parts = str(receipt.get("payload") or "").split("|")
        recorded_slot = _to_int(parts[1], 0) if len(parts) == 3 else 0
        if len(parts) != 3 or parts[0] != uid or recorded_slot < 1:
            await handle_send(bot, event, result_failure("洞府种植", {
                "reason": "dongfu_plant_receipt_invalid", "subject": "receipt",
            }, subjects={"receipt": "种植回执"}))
            return
        result = dongfu_application.plant(
            operation_id=operation_id, user_id=uid, expected_slots="[]",
            slot_no=recorded_slot if slot_no is None else slot_no, seed_id=seed_id,
            seed_name=seed_name, plant_start="", plant_finish="",
        )
        if result.status == "duplicate":
            await handle_send(bot, event, f"该种植请求已经处理，无需重复提交。\n{_format_plant_slots(_get_dongfu(uid))}")
        else:
            await handle_send(bot, event, result_failure("洞府种植", result))
        return
    has, d = _has_dongfu(uid)
    if not has:
        await handle_send(bot, event, "你尚未建设洞府。")
        return

    now = _now()
    if now.tzinfo is not None:
        now = now.astimezone(timezone.utc).replace(tzinfo=None)
    slot_no, seed_name = _parse_plant_args(args.extract_plain_text())
    if not seed_name:
        await handle_send(bot, event, "请指定种子名，例如：洞府种植 青灵草种；也可指定灵田：洞府种植 2 青灵草种")
        return

    seed_id = _find_seed_id(seed_name)
    if seed_id is None:
        await handle_send(bot, event, f"未识别种子【{seed_name}】。")
        return

    slots = _normalize_plant_slots(d)
    if slot_no is None:
        slot = next((s for s in slots if _to_int(s.get("seed_id")) not in SEED_CONFIG), None)
        if slot is None:
            await handle_send(bot, event, f"洞府灵田已全部播种，请先使用洞府收获。\n{_format_plant_slots(d)}")
            return
    else:
        slot = _get_slot_by_no(d, slot_no)
        if slot is None:
            await handle_send(bot, event, f"灵田编号只能是1到{_to_int(d.get('plot_count'), DONGFU_PLOT_COUNT)}。")
            return
        if _to_int(slot.get("seed_id")) in SEED_CONFIG:
            await handle_send(bot, event, f"{slot_no}号灵田已有种植，请先收获后再播种。\n{_format_plant_slots(d)}")
            return
    expected_slots = json.dumps(slots, ensure_ascii=False)
    array_lv = _to_int(d.get("array_level"))
    base_minutes = int(SEED_CONFIG[seed_id]["minutes"])
    geomancy = _get_geomancy(d)
    speed = 1 + array_lv * 0.04 + float(geomancy.get("grow_speed", 0))
    real_minutes = max(10, int(base_minutes / speed))
    plant_start = _fmt_dt(now)
    plant_finish = _fmt_dt(now + timedelta(minutes=real_minutes))
    result = dongfu_application.plant(
        operation_id=operation_id,
        user_id=str(uid),
        expected_slots=expected_slots,
        slot_no=_to_int(slot.get("slot")),
        seed_id=seed_id,
        seed_name=seed_name,
        plant_start=plant_start,
        plant_finish=plant_finish,
    )

    if result.status == "duplicate":
        d = _get_dongfu(uid)
        await handle_send(bot, event, f"该种植请求已经处理，无需重复提交。\n{_format_plant_slots(d)}")
        return
    if result.status == "seed_insufficient":
        await handle_send(bot, event, f"你没有【{seed_name}】，请先去种子商店购买。")
        return
    if not result.succeeded:
        await handle_send(bot, event, result_failure("灵田操作", result))
        return
    d = _get_dongfu(uid)

    await handle_send(
        bot,
        event,
        f"已在{slot.get('slot')}号灵田播种【{seed_name}】，预计{real_minutes}分钟后可收获。\n{_format_plant_slots(d)}"
    )


@dongfu_harvest.handle(parameterless=[Cooldown(cd_time=0, stamina_cost=2, stamina_operation_prefix="dongfu:harvest")])
@guard_command("洞府收获", known_rejections=(
    "harvest_snapshot_write_rejected", "harvest_snapshot_projection_mismatch",
    "dongfu_harvest_state_write_rejected", "dongfu_harvest_state_projection_mismatch",
    "dongfu_harvest_inventory_write_rejected", "dongfu_harvest_inventory_projection_mismatch",
    "dongfu_harvest_receipt_write_rejected", "dongfu_harvest_receipt_projection_mismatch",
    "dongfu_harvest_outbox_write_rejected", "dongfu_harvest_outbox_projection_mismatch",
), subjects=_harvest_failure_subjects)
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    bot, _ = await assign_bot(bot=bot, event=event)
    ok, user_info, m = check_user(event)
    if not ok:
        await handle_send(bot, event, m, md_type="我要修仙")
        return

    uid = str(user_info["user_id"])
    event_message_id = str(
        getattr(event, "message_id", "") or getattr(event, "id", "") or ""
    ).strip()
    operation_id = f"dongfu-harvest:{uid}:{event_message_id or runtime_ids.new_id()}"
    if event_message_id:
        receipt = dongfu_application.operation_receipt("harvest", operation_id)
        if receipt is not None:
            snapshot = _harvest_snapshot_from_receipt(uid, operation_id, receipt)
            if snapshot is None:
                await handle_send(bot, event, "洞府收获回执数据异常，请联系管理员核查收获记录。")
                return
            result = dongfu_application.harvest(
                operation_id=operation_id,
                user_id=uid,
                expected_slots=snapshot["expected_slots"],
                slot_numbers=snapshot["slot_numbers"],
                rewards=snapshot["items"],
                max_goods_num=XiuConfig().max_goods_num,
                settled_at=_fmt_dt(_now()),
                failed_slots=snapshot["failed_slots"],
            )
            if result.status == "duplicate":
                lines = [f"洞府收获完成，共收获{len(snapshot['slot_numbers'])}块灵田："]
                lines.extend(
                    f"- {item['name']} x{item['amount']}" for item in snapshot["items"]
                )
                lines.append("该收获请求已经处理，无需重复提交。")
                if result.effects_pending:
                    lines.append("统计与任务进度正在补偿。")
                await handle_send(bot, event, "\n".join(lines))
            elif not result.succeeded:
                await handle_send(bot, event, result_failure("灵田收获", result))
            return

    has, d = _has_dongfu(uid)
    if not has:
        await handle_send(bot, event, "你尚未建设洞府。")
        return

    text = args.extract_plain_text().strip()
    slot_no = _to_int(text, None) if text else None
    if text and slot_no is None:
        await handle_send(bot, event, f"请使用：洞府收获 或 洞府收获 1-{_to_int(d.get('plot_count'), DONGFU_PLOT_COUNT)}")
        return

    now = _now()
    slots = _normalize_plant_slots(d)
    target_slots = slots
    if slot_no is not None:
        slot = _get_slot_by_no(d, slot_no)
        if slot is None:
            await handle_send(bot, event, f"灵田编号只能是1到{_to_int(d.get('plot_count'), DONGFU_PLOT_COUNT)}。")
            return
        target_slots = [slot]

    harvest_slots = []
    wait_lines = []
    for slot in target_slots:
        seed_id = _to_int(slot.get("seed_id"))
        if seed_id not in SEED_CONFIG:
            if slot_no is not None:
                wait_lines.append(f"{slot_no}号灵田当前空闲。")
            continue
        finish = _parse_dt(slot.get("plant_finish", ""))
        if finish and now >= finish:
            harvest_slots.append(slot)
        elif finish:
            wait_lines.append(f"{slot.get('slot')}号灵田还需{_format_minutes_left(finish, now)}分钟。")
        else:
            wait_lines.append(f"{slot.get('slot')}号灵田状态异常，无法收获。")

    snapshot = None
    raw_snapshot = d.get("harvest_settlement", "")
    if raw_snapshot:
        try:
            snapshot = json.loads(raw_snapshot)
        except (TypeError, ValueError):
            await handle_send(bot, event, "洞府收获结算数据异常，请联系管理员处理。")
            return
    if snapshot is not None and json.dumps(snapshot.get("expected_slots"), ensure_ascii=False, sort_keys=True) != json.dumps(slots, ensure_ascii=False, sort_keys=True):
        snapshot = None
    if snapshot is None:
        if not harvest_slots:
            detail = "\n".join(wait_lines) if wait_lines else "暂无成熟灵田。"
            await handle_send(bot, event, f"{detail}\n{_format_plant_slots(d)}")
            return
        array_lv = _to_int(d.get("array_level"))
        geomancy = _get_geomancy(d)
        reward_map = {}
        failed_slots = []
        for slot in harvest_slots:
            seed_id = _to_int(slot.get("seed_id"))
            drops = _roll_harvest(seed_id, array_lv)
            for _ in range(_to_int(slot.get("fertilizer"))):
                extra_drops = _roll_harvest(seed_id, array_lv)
                if extra_drops:
                    drops.append(runtime_random.choice(extra_drops))
            extra_rate = float(geomancy.get("harvest_bonus", 0))
            if SEED_CONFIG.get(seed_id, {}).get("pool", "").startswith("god"):
                extra_rate += float(geomancy.get("god_bonus", 0))
            if extra_rate > 0 and runtime_random.random() < extra_rate:
                extra_drops = _roll_harvest(seed_id, array_lv)
                if extra_drops:
                    drops.append(runtime_random.choice(extra_drops))
            if not drops:
                failed_slots.append(str(slot.get("slot")))
            for gid, name, item_type, amount in drops:
                reward = reward_map.setdefault(gid, {"name": name, "type": item_type, "num": 0})
                reward["num"] += amount
        snapshot = {
            "expected_slots": slots,
            "failed_slots": failed_slots,
            "items": [
                {"id": gid, "name": reward["name"], "type": reward["type"], "amount": reward["num"]}
                for gid, reward in reward_map.items()
            ],
            "slot_numbers": [int(slot["slot"]) for slot in harvest_slots],
            "operation_id": operation_id,
        }
        prepared = dongfu_application.prepare_harvest_snapshot(
            operation_id=operation_id,
            user_id=uid,
            expected_slots=slots,
            snapshot=snapshot,
            base_plot_count=DONGFU_PLOT_COUNT,
            max_plot_count=DONGFU_PLOT_MAX,
            fertilizer_max=DONGFU_FERTILIZER_MAX,
            seed_names={seed_id: conf["name"] for seed_id, conf in SEED_CONFIG.items()},
        )
        if not prepared.succeeded:
            if prepared.status == "snapshot_invalid":
                await handle_send(bot, event, "洞府收获结算数据异常，请联系管理员处理。")
            else:
                await handle_send(bot, event, result_failure("准备灵田收获", prepared))
            return
        snapshot = prepared.snapshot
        operation_id = str(snapshot.get("operation_id") or operation_id)
        failed_slots = snapshot["failed_slots"]
    else:
        operation_id = str(snapshot.get("operation_id") or operation_id)
        failed_slots = snapshot["failed_slots"]

    result = dongfu_application.harvest(
        operation_id=operation_id,
        user_id=str(uid),
        expected_slots=snapshot["expected_slots"],
        slot_numbers=snapshot["slot_numbers"],
        rewards=snapshot["items"],
        max_goods_num=XiuConfig().max_goods_num,
        settled_at=_fmt_dt(now),
        failed_slots=failed_slots,
    )

    if result.status == "duplicate":
        lines = [f"洞府收获完成，共收获{len(snapshot['slot_numbers'])}块灵田："]
        if snapshot["items"]:
            lines.extend(f"- {item['name']} x{item['amount']}" for item in snapshot["items"])
        lines.append("该收获请求已经处理，无需重复提交。")
        if result.effects_pending:
            lines.append("统计与任务进度正在补偿。")
        await handle_send(bot, event, "\n".join(lines))
        return
    if result.status == "inventory_full":
        await handle_send(bot, event, "背包物品已达上限，洞府收获尚未领取。")
        return
    if not result.succeeded:
        await handle_send(bot, event, result_failure("灵田收获", result))
        return

    reward_map = {
        int(item["id"]): {"name": item["name"], "type": item["type"], "num": int(item["amount"])}
        for item in snapshot["items"]
    }
    for number in snapshot["slot_numbers"]:
        slots[number - 1] = _empty_plant_slot(number)
    d["plant_slots"] = slots
    d["harvest_settlement"] = ""
    _sync_plant_fields(d)
    lines = [f"洞府收获完成，共收获{len(snapshot['slot_numbers'])}块灵田："]
    if reward_map:
        lines.extend(f"- {reward['name']} x{reward['num']}" for reward in reward_map.values())
    if failed_slots:
        lines.append(f"{'、'.join(failed_slots)}号灵田无产出。")
    if result.effects_pending:
        lines.append("统计与任务进度正在补偿。")
    lines.append(_format_plant_slots(d))
    await handle_send(bot, event, "\n".join(lines))


@dongfu_geomancy.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("洞府地脉")
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    bot, _ = await assign_bot(bot=bot, event=event)
    ok, user_info, m = check_user(event)
    if not ok:
        await handle_send(bot, event, m, md_type="我要修仙")
        return

    uid = str(user_info["user_id"])
    has, d = _has_dongfu(uid)
    if not has:
        await handle_send(bot, event, "你尚未建设洞府。")
        return

    msg = (
        f"【洞府地脉】\n"
        f"位置：{d.get('realm')}·{d.get('heaven')}·{d.get('node_name')}\n"
        f"{_format_geomancy(d)}"
    )
    await handle_send(bot, event, msg)


@dongfu_patrol.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("洞府巡山", known_rejections=(
    "dongfu_patrol_player_write_rejected", "dongfu_patrol_player_projection_mismatch",
    "dongfu_patrol_state_write_rejected", "dongfu_patrol_state_projection_mismatch",
    "dongfu_patrol_inventory_write_rejected", "dongfu_patrol_inventory_projection_mismatch",
    "dongfu_patrol_receipt_write_rejected", "dongfu_patrol_receipt_projection_mismatch",
), subjects=_patrol_failure_subjects)
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    bot, _ = await assign_bot(bot=bot, event=event)
    ok, user_info, m = check_user(event)
    if not ok:
        await handle_send(bot, event, m, md_type="我要修仙")
        return

    uid = str(user_info["user_id"])
    event_message_id = str(getattr(event, "message_id", "") or getattr(event, "id", "") or "").strip()
    operation_id = f"dongfu-patrol:{uid}:{event_message_id or runtime_ids.new_id()}"
    receipt = dongfu_application.operation_receipt("patrol", operation_id) if event_message_id else None
    if receipt is not None:
        day = _patrol_receipt_day(receipt, uid)
        if day is None:
            await handle_send(bot, event, result_failure("洞府巡山", {
                "reason": "dongfu_patrol_receipt_invalid", "subject": "receipt",
            }, subjects={"receipt": "巡山回执"}))
            return
        result = dongfu_application.patrol(
            operation_id=operation_id, user_id=uid, day=day,
            stamina_cost=DONGFU_PATROL_STAMINA, daily_limit=DONGFU_PATROL_DAILY_LIMIT, stone_gain=0,
        )
        if result.status == "duplicate":
            day_label = "今日巡山" if day == _today_str() else f"{day}巡山"
            await handle_send(bot, event, f"洞府巡山完成。\n巡山护府：{result.patrol_guard}层\n"
                              f"{day_label}：{result.patrol_count}/{DONGFU_PATROL_DAILY_LIMIT}\n"
                              "该巡山请求已经处理，无需重复提交。")
        else:
            await handle_send(bot, event, result_failure("洞府巡山", result))
        return
    has, d = _has_dongfu(uid)
    if not has:
        await handle_send(bot, event, "你尚未建设洞府。")
        return

    geomancy = _get_geomancy(d)
    node_type = _get_dongfu_node_type(d)
    material_plan = {
        "水域": (DONGFU_ITEM_ACCELERATE, "灵息露", 0.35),
        "灵林": (DONGFU_ITEM_FERTILIZER, "五色灵壤", 0.35),
        "仙山": (DONGFU_ITEM_FERTILIZER, "五色灵壤", 0.45),
        "矿脉": (DONGFU_ITEM_ARRAY_STONE, "玄铁阵石", 0.35),
        "险地": (DONGFU_ITEM_DEED, "洞府地契", 0.10),
    }
    reward = None
    if node_type in material_plan:
        item_id, item_name, chance = material_plan[node_type]
        if runtime_random.random() < chance:
            reward = (item_id, item_name, 1)
    stone_gain = runtime_random.randint(50000, 150000)
    if geomancy.get("name"):
        stone_gain = int(stone_gain * 1.2)
    result = dongfu_application.patrol(
        operation_id=operation_id,
        user_id=str(uid),
        day=_today_str(),
        stamina_cost=DONGFU_PATROL_STAMINA,
        daily_limit=DONGFU_PATROL_DAILY_LIMIT,
        stone_gain=stone_gain,
        reward=reward,
        max_goods_num=XiuConfig().max_goods_num,
    )

    if result.status == "duplicate":
        await handle_send(
            bot,
            event,
            f"洞府巡山完成。\n"
            f"巡山护府：{result.patrol_guard}层\n"
            f"今日巡山：{result.patrol_count}/{DONGFU_PATROL_DAILY_LIMIT}\n"
            f"该巡山请求已经处理，无需重复提交。",
        )
        return
    if result.status == "stamina_insufficient":
        await handle_send(bot, event, f"体力不足，洞府巡山需要{DONGFU_PATROL_STAMINA}点体力。")
        return
    if result.status == "daily_limit":
        await handle_send(bot, event, f"今日洞府巡山次数已达上限（{DONGFU_PATROL_DAILY_LIMIT}次）。")
        return
    if result.status == "inventory_full":
        await handle_send(bot, event, "背包空间不足，无法领取巡山奖励。")
        return
    if not result.succeeded:
        await handle_send(bot, event, result_failure("洞府巡山", result))
        return
    d = _get_dongfu(uid)
    rewards = [f"灵石x{number_to(stone_gain)}"]
    if reward:
        rewards.insert(0, f"{reward[1]}x{reward[2]}")

    await handle_send(
        bot,
        event,
        f"洞府巡山完成。\n"
        f"地脉：{geomancy.get('name', '普通地势')}\n"
        f"获得：{'、'.join(rewards)}\n"
        f"巡山护府：{_to_int(d.get('patrol_guard'))}层\n"
        f"今日巡山：{_to_int(d.get('patrol_count'))}/{DONGFU_PATROL_DAILY_LIMIT}"
    )


@dongfu_fertilize.handle(parameterless=[Cooldown(cd_time=0, stamina_cost=1, stamina_operation_prefix="dongfu:fertilize")])
@guard_command("洞府施肥", known_rejections=(
    "dongfu_fertilize_inventory_write_rejected", "dongfu_fertilize_inventory_projection_mismatch",
    "dongfu_fertilize_state_write_rejected", "dongfu_fertilize_state_projection_mismatch",
    "dongfu_fertilize_receipt_write_rejected", "dongfu_fertilize_receipt_projection_mismatch",
), subjects=_fertilize_failure_subjects)
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    bot, _ = await assign_bot(bot=bot, event=event)
    ok, user_info, m = check_user(event)
    if not ok:
        await handle_send(bot, event, m, md_type="我要修仙")
        return

    uid = str(user_info["user_id"])
    event_message_id = str(getattr(event, "message_id", "") or getattr(event, "id", "") or "").strip()
    operation_id = f"dongfu-fertilize:{uid}:{event_message_id or runtime_ids.new_id()}"
    if event_message_id and dongfu_application.operation_receipt("fertilize", operation_id) is not None:
        slot_no = _parse_slot_no(args.extract_plain_text())
        if slot_no is None:
            await handle_send(bot, event, "请指定灵田编号，例如：洞府施肥 1")
            return
        result = dongfu_application.fertilize(
            operation_id=operation_id, user_id=uid, expected_slots="[]", slot_no=slot_no,
            item_id=DONGFU_ITEM_FERTILIZER, fertilizer_max=DONGFU_FERTILIZER_MAX,
        )
        if result.status == "duplicate":
            await handle_send(bot, event, f"该施肥请求已经处理，无需重复提交。\n{_format_plant_slots(_get_dongfu(uid))}")
        else:
            await handle_send(bot, event, result_failure("洞府施肥", result))
        return
    has, d = _has_dongfu(uid)
    if not has:
        await handle_send(bot, event, "你尚未建设洞府。")
        return

    slot_no = _parse_slot_no(args.extract_plain_text())
    if slot_no is None:
        await handle_send(bot, event, "请指定灵田编号，例如：洞府施肥 1")
        return

    slot = _get_slot_by_no(d, slot_no)
    if slot is None:
        await handle_send(bot, event, f"灵田编号只能是1到{_to_int(d.get('plot_count'), DONGFU_PLOT_COUNT)}。")
        return

    seed_id = _to_int(slot.get("seed_id"))
    if seed_id not in SEED_CONFIG:
        await handle_send(bot, event, f"{slot_no}号灵田当前空闲，无法施肥。")
        return

    fertilizer = _to_int(slot.get("fertilizer"))
    if fertilizer >= DONGFU_FERTILIZER_MAX:
        await handle_send(bot, event, f"{slot_no}号灵田肥力已满。")
        return
    expected_slots = json.dumps(_normalize_plant_slots(d), ensure_ascii=False)
    result = dongfu_application.fertilize(
        operation_id=operation_id,
        user_id=str(uid),
        expected_slots=expected_slots,
        slot_no=slot_no,
        item_id=DONGFU_ITEM_FERTILIZER,
        fertilizer_max=DONGFU_FERTILIZER_MAX,
    )

    if result.status == "duplicate":
        d = _get_dongfu(uid)
        await handle_send(bot, event, f"该施肥请求已经处理，无需重复提交。\n{_format_plant_slots(d)}")
        return
    if result.status == "item_insufficient":
        await handle_send(bot, event, "你没有【五色灵壤】。可通过地图采集/探索获得。")
        return
    if not result.succeeded:
        await handle_send(bot, event, result_failure("灵田操作", result))
        return
    d = _get_dongfu(uid)
    await handle_send(bot, event, f"已对{slot_no}号灵田施肥，当前肥力+{fertilizer + 1}。\n{_format_plant_slots(d)}")


@dongfu_accelerate.handle(parameterless=[Cooldown(cd_time=0, stamina_cost=1, stamina_operation_prefix="dongfu:accelerate")])
@guard_command("洞府催熟", known_rejections=(
    "dongfu_accelerate_inventory_write_rejected", "dongfu_accelerate_inventory_projection_mismatch",
    "dongfu_accelerate_state_write_rejected", "dongfu_accelerate_state_projection_mismatch",
    "dongfu_accelerate_receipt_write_rejected", "dongfu_accelerate_receipt_projection_mismatch",
), subjects=_accelerate_failure_subjects)
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    bot, _ = await assign_bot(bot=bot, event=event)
    ok, user_info, m = check_user(event)
    if not ok:
        await handle_send(bot, event, m, md_type="我要修仙")
        return

    uid = str(user_info["user_id"])
    event_message_id = str(getattr(event, "message_id", "") or getattr(event, "id", "") or "").strip()
    operation_id = f"dongfu-accelerate:{uid}:{event_message_id or runtime_ids.new_id()}"
    if event_message_id and dongfu_application.operation_receipt("accelerate", operation_id) is not None:
        slot_no = _parse_slot_no(args.extract_plain_text())
        if slot_no is None:
            await handle_send(bot, event, "请指定灵田编号，例如：洞府催熟 1")
            return
        result = dongfu_application.accelerate(
            operation_id=operation_id, user_id=uid, expected_slots="[]", slot_no=slot_no,
            item_id=DONGFU_ITEM_ACCELERATE, now="", new_finish="",
        )
        if result.status == "duplicate":
            await handle_send(bot, event, f"该催熟请求已经处理，无需重复提交。\n{_format_plant_slots(_get_dongfu(uid))}")
        else:
            await handle_send(bot, event, result_failure("洞府催熟", result))
        return
    has, d = _has_dongfu(uid)
    if not has:
        await handle_send(bot, event, "你尚未建设洞府。")
        return

    slot_no = _parse_slot_no(args.extract_plain_text())
    if slot_no is None:
        await handle_send(bot, event, "请指定灵田编号，例如：洞府催熟 1")
        return

    slot = _get_slot_by_no(d, slot_no)
    if slot is None:
        await handle_send(bot, event, f"灵田编号只能是1到{_to_int(d.get('plot_count'), DONGFU_PLOT_COUNT)}。")
        return

    seed_id = _to_int(slot.get("seed_id"))
    if seed_id not in SEED_CONFIG:
        await handle_send(bot, event, f"{slot_no}号灵田当前空闲，无法催熟。")
        return

    finish = _parse_dt(slot.get("plant_finish", ""))
    now = _now()
    if now.tzinfo is not None:
        now = now.astimezone(timezone.utc).replace(tzinfo=None)
    if not finish:
        await handle_send(bot, event, f"{slot_no}号灵田状态异常，无法催熟。")
        return
    if now >= finish:
        await handle_send(bot, event, f"{slot_no}号灵田已成熟，请使用洞府收获。")
        return

    geomancy = _get_geomancy(d)
    accelerate_minutes = DONGFU_ACCELERATE_MINUTES + _to_int(geomancy.get("accelerate_bonus"))
    new_finish = max(now, finish - timedelta(minutes=accelerate_minutes))
    expected_slots = json.dumps(_normalize_plant_slots(d), ensure_ascii=False)
    result = dongfu_application.accelerate(
        operation_id=operation_id,
        user_id=str(uid),
        expected_slots=expected_slots,
        slot_no=slot_no,
        item_id=DONGFU_ITEM_ACCELERATE,
        now=now.isoformat(sep=" "),
        new_finish=new_finish.isoformat(sep=" "),
    )

    if result.status == "duplicate":
        d = _get_dongfu(uid)
        await handle_send(bot, event, f"该催熟请求已经处理，无需重复提交。\n{_format_plant_slots(d)}")
        return
    if result.status == "item_insufficient":
        await handle_send(bot, event, "你没有【灵息露】。可通过地图钓鱼/探索获得。")
        return
    if not result.succeeded:
        await handle_send(bot, event, result_failure("灵田操作", result))
        return
    d = _get_dongfu(uid)
    await handle_send(bot, event, f"已使用【灵息露】催熟{slot_no}号灵田，成熟时间缩短{accelerate_minutes}分钟。\n{_format_plant_slots(d)}")


@dongfu_expand.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("洞府扩建")
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    bot, _ = await assign_bot(bot=bot, event=event)
    ok, user_info, m = check_user(event)
    if not ok:
        await handle_send(bot, event, m, md_type="我要修仙")
        return

    uid = str(user_info["user_id"])
    raw_levels = args.extract_plain_text().strip()
    levels = 1
    if raw_levels:
        if not raw_levels.isascii() or not raw_levels.isdigit():
            await handle_send(bot, event, "请使用：洞府扩建 [数量]（数量须为正整数）。")
            return
        try:
            levels = int(raw_levels)
        except ValueError:
            await handle_send(bot, event, "请使用：洞府扩建 [数量]（数量须为正整数）。")
            return
        if levels < 1:
            await handle_send(bot, event, "请使用：洞府扩建 [数量]（数量须为正整数）。")
            return

    has, d = _has_dongfu(uid)
    if not has:
        await handle_send(bot, event, "你尚未建设洞府。")
        return

    operation_id = _dongfu_expansion_operation_id(event, uid)
    result = dongfu_application.expand(
        operation_id=operation_id,
        user_id=uid,
        deed_id=DONGFU_ITEM_DEED,
        base_plot_count=DONGFU_PLOT_COUNT,
        max_plot_count=DONGFU_PLOT_MAX,
        stone_cost_per_level=20000000,
        seed_names={seed_id: conf["name"] for seed_id, conf in SEED_CONFIG.items()},
        levels=levels,
    )
    if result.status == "deed_insufficient":
        await handle_send(bot, event, f"扩建至{result.current_count}块灵田需要【洞府地契】x{result.deed_cost}。可通过地图探索获得。")
        return
    if result.status == "stone_insufficient":
        await handle_send(bot, event, f"扩建至{result.current_count}块灵田需要{number_to(result.stone_cost)}灵石。")
        return
    if result.status == "max_plots":
        await handle_send(bot, event, f"洞府灵田已扩建至上限：{DONGFU_PLOT_MAX}块。")
        return
    if result.status == "duplicate":
        d = _get_dongfu(uid)
        await handle_send(bot, event, f"该扩建请求已经处理，当前灵田数量为{result.current_count}块。\n{_format_plant_slots(d)}")
        return
    if not result.succeeded:
        await handle_send(bot, event, result_failure(
            "洞府扩建", result,
            subjects={
                "stone_wallet": "灵石钱包",
                "dongfu_status": "洞府状态",
                "receipt": "扩建回执",
                f"item:{DONGFU_ITEM_DEED}": "洞府地契",
            },
        ))
        return
    d = _get_dongfu(uid)
    await handle_send(bot, event, f"洞府扩建成功，灵田数量从{result.previous_count}块提升至{result.current_count}块。\n{_format_plant_slots(d)}")


@visit_friend.handle(parameterless=[Cooldown(cd_time=0, stamina_cost=VISIT_STAMINA, stamina_operation_prefix="dongfu:visit")])
@guard_command("拜访洞府", known_rejections=(
    "dongfu_visit_stone_write_rejected", "dongfu_visit_stone_projection_mismatch",
    "dongfu_visit_receipt_write_rejected", "dongfu_visit_receipt_projection_mismatch",
), subjects=_visit_failure_subjects)
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    bot, _ = await assign_bot(bot=bot, event=event)
    ok, user_info, m = check_user(event)
    if not ok:
        await handle_send(bot, event, m, md_type="我要修仙")
        return

    uid = str(user_info["user_id"])
    tname = args.extract_plain_text().strip()
    if not tname:
        await handle_send(bot, event, "请使用：拜访道友 道号")
        return

    target = player_profile_application.get_user_profile_by_name(tname)
    if not target:
        await handle_send(bot, event, f"未找到道友【{tname}】")
        return

    tid = str(target["user_id"])
    if tid == uid:
        await handle_send(bot, event, "你不能拜访自己。")
        return

    td = _get_dongfu(tid)
    if _to_int(td.get("built")) != 1:
        await handle_send(bot, event, f"{tname}尚未建设洞府。")
        return
    requested_gain = runtime_random.randint(10000, 50000)
    event_message_id = str(getattr(event, "message_id", "") or getattr(event, "id", "") or "").strip()
    operation_id = f"dongfu-visit:{uid}:{event_message_id or runtime_ids.new_id()}"
    result = dongfu_application.visit_reward(
        operation_id=operation_id,
        user_id=uid,
        visitor_id=uid,
        target_id=tid,
        gain=requested_gain,
    )
    if not result.succeeded:
        await handle_send(bot, event, result_failure(
            "拜访洞府", result, subjects={"receipt": "拜访奖励回执"}
        ))
        return
    replay = "（该请求已处理）" if result.status == "duplicate" else ""
    await handle_send(bot, event, f"你拜访了【{tname}】的洞府（{td.get('node_name')}），获得灵石{number_to(result.gain)}。{replay}")


@dongfu_array.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command("洞府阵法升级")
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    bot, _ = await assign_bot(bot=bot, event=event)
    ok, user_info, m = check_user(event)
    if not ok:
        await handle_send(bot, event, m, md_type="我要修仙")
        return

    uid = str(user_info["user_id"])
    event_message_id = str(getattr(event, "message_id", "") or getattr(event, "id", "") or "").strip()
    operation_id = f"dongfu-array:{uid}:{event_message_id or runtime_ids.new_id()}"
    receipt = dongfu_application.operation_receipt("array", operation_id) if event_message_id else None
    if receipt is not None:
        parts = str(receipt.get("payload") or "").split("|")
        try:
            receipt_level = int(receipt["level"])
            valid_receipt = (
                len(parts) == 6
                and parts[0] == uid
                and int(parts[2]) == receipt_level
                and int(parts[4]) == DONGFU_ITEM_ARRAY_STONE
            )
        except (KeyError, TypeError, ValueError):
            valid_receipt, receipt_level = False, 0
        if not valid_receipt:
            await handle_send(bot, event, result_failure("洞府布阵", {
                "reason": "dongfu_array_receipt_invalid", "subject": "receipt",
            }))
            return
        await handle_send(bot, event, f"该阵法升级请求已经处理，当前阵法等级：{receipt_level}。")
        return

    has, d = _has_dongfu(uid)
    if not has:
        await handle_send(bot, event, "你尚未建设洞府。")
        return

    lv = _to_int(d.get("array_level"))
    if lv >= ARRAY_LEVEL_MAX:
        await handle_send(bot, event, "阵法已达满级。")
        return

    next_lv = lv + 1
    geomancy = _get_geomancy(d)
    cost = int(3000000 * (lv + 1) * (1 - float(geomancy.get("array_discount", 0))))
    array_stone_need = max(0, next_lv - 3 - _to_int(geomancy.get("array_stone_reduce")))
    result = dongfu_application.array_upgrade(
        operation_id=operation_id,
        user_id=uid,
        expected_level=lv,
        next_level=next_lv,
        stone_cost=cost,
        item_id=DONGFU_ITEM_ARRAY_STONE,
        item_cost=array_stone_need,
    )
    if result.status == "stone_insufficient":
        await handle_send(bot, event, f"升级阵法需要{number_to(cost)}灵石。")
        return
    if result.status == "item_insufficient":
        await handle_send(bot, event, f"升级至{next_lv}级阵法需要【玄铁阵石】x{array_stone_need}。可通过地图挖矿/战斗获得。")
        return
    if not result.succeeded:
        await handle_send(bot, event, result_failure("洞府布阵", result))
        return
    item_msg = f"，玄铁阵石x{array_stone_need}" if array_stone_need > 0 else ""
    await handle_send(bot, event, f"消耗{number_to(cost)}灵石{item_msg}，洞府布阵成功，当前阵法等级：{next_lv}")


async def _settle_infiltration_plan(bot, event, plan):
    operation_id = str(plan["operation_id"])
    if plan["settlement"] == "failure":
        result = dongfu_application.infiltrate_failure(
            operation_id=operation_id,
            visitor_id=plan["visitor_id"],
            target_id=plan["target_id"],
            day=plan["day"],
            mode_field=plan["mode_field"],
            mode_limit=plan["mode_limit"],
            target_limit=plan["target_limit"],
            loss=plan["loss_stone"],
            consume_guard=plan["guarded"],
        )
        if not result.succeeded:
            await handle_send(bot, event, result_failure("潜入洞府", result))
            return
        guard_msg = "\n目标洞府巡山护府尚有余威。" if plan["guarded"] else ""
        replay_msg = "\n该潜入请求已经处理。" if result.status == "duplicate" else ""
        await handle_send(
            bot,
            event,
            f"❌ **潜入失败**\n---\n你潜入【{plan['target_name']}】洞府时触发阵法警示，被当场逼退！\n"
            f"对方阵法等级\n> {plan['array_level']}\n损失灵石\n> {number_to(plan['loss_stone'])}\n"
            f"今日剩余{plan['mode_name']}次数\n> {result.infiltrate_left}\n"
            f"该洞府今日剩余可被潜入次数\n> {result.intrude_left}{guard_msg}{replay_msg}",
        )
        return

    result = dongfu_application.infiltrate_success(
        operation_id=operation_id,
        visitor_id=plan["visitor_id"],
        target_id=plan["target_id"],
        day=plan["day"],
        mode_field=plan["mode_field"],
        mode_limit=plan["mode_limit"],
        target_limit=plan["target_limit"],
        expected_slots=json.dumps(plan["expected_slots"], ensure_ascii=False),
        slot_no=plan["slot_no"],
        new_finish=plan["new_finish"],
        rewards=tuple(tuple(item) for item in plan["rewards"]),
        stone=plan["stone_gain"],
        consume_guard=plan["guarded"],
        max_goods_num=plan["max_goods_num"],
    )
    if result.status == "inventory_full":
        await handle_send(bot, event, "背包空间不足，潜入所得无法结算。")
        return
    if not result.succeeded:
        await handle_send(bot, event, result_failure("潜入洞府", result))
        return

    infiltrate_left, left = result.infiltrate_left, result.intrude_left
    rewards = plan["reward_messages"]
    if not rewards:
        if plan["detected"]:
            message = (
                f"⚠️ 你虽摸进了【{plan['target_name']}】的洞府，却在阵法波动中仓促撤离，一无所获。\n"
                f"今日剩余{plan['mode_name']}次数：{infiltrate_left}\n"
                f"该洞府今日剩余可被潜入次数：{left}"
            )
        else:
            message = (
                f"你潜入了【{plan['target_name']}】的洞府，但这次并没有找到可带走的灵材。\n"
                f"今日剩余{plan['mode_name']}次数：{infiltrate_left}\n"
                f"该洞府今日剩余可被潜入次数：{left}"
            )
        if result.status == "duplicate":
            message += "\n该潜入请求已经处理。"
        await handle_send(bot, event, message)
        return

    delay_msg = (
        f"\n对方灵田受扰，生长时间额外增加 {plan['added_minutes']} 分钟。"
        if plan["added_minutes"] > 0
        else ""
    )
    guard_msg = "\n目标洞府巡山护府尚有余威，你行动明显受阻。" if plan["guarded"] else ""
    slot_msg = f"{plan['slot_no']}号灵田"
    replay_msg = "\n该潜入请求已经处理。" if result.status == "duplicate" else ""
    if plan["detected"]:
        message = (
            f"⚠️ 你潜入【{plan['target_name']}】洞府的{slot_msg}时触动阵纹，但仍抢先带走部分灵材！\n"
            f"获得：{'、'.join(rewards)}{delay_msg}{guard_msg}\n"
            f"今日剩余{plan['mode_name']}次数：{infiltrate_left}\n"
            f"该洞府今日剩余可被潜入次数：{left}{replay_msg}"
        )
    else:
        message = (
            f"🕶️ 你悄然潜入【{plan['target_name']}】洞府的{slot_msg}，顺走了一批灵材。\n"
            f"获得：{'、'.join(rewards)}{delay_msg}{guard_msg}\n"
            f"今日剩余{plan['mode_name']}次数：{infiltrate_left}\n"
            f"该洞府今日剩余可被潜入次数：{left}{replay_msg}"
        )
    await handle_send(bot, event, message)


@infiltrate_dongfu.handle(parameterless=[Cooldown(cd_time=1.8, stamina_cost=INFILTRATE_STAMINA, stamina_operation_prefix="dongfu:infiltrate")])
@guard_command("潜入洞府")
async def _(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent, args: Message = CommandArg()):
    bot, _ = await assign_bot(bot=bot, event=event)
    ok, user_info, m = check_user(event)
    if not ok:
        await handle_send(bot, event, m, md_type="我要修仙")
        return

    my_uid = str(user_info["user_id"])
    tname = args.extract_plain_text().strip()
    is_random_mode = not tname
    mode_name = _get_infiltrate_mode_name(is_random_mode)
    event_message_id = str(getattr(event, "message_id", "") or getattr(event, "id", "") or "").strip()
    operation_id = f"dongfu-infiltrate:{my_uid}:{event_message_id or runtime_ids.new_id()}"
    request_identity = {"random": is_random_mode, "target_name": tname}

    plan_result = dongfu_application.infiltration_plan(
        operation_id, my_uid, request_identity
    )
    if plan_result.status == "existing":
        await _settle_infiltration_plan(bot, event, {**plan_result.plan, "operation_id": operation_id})
        return
    if plan_result.status != "missing":
        await handle_send(bot, event, result_failure("读取潜入计划", plan_result))
        return

    if event_message_id:
        for legacy_action, legacy_operation_id in (
            ("infiltrate_failure", f"dongfu-infiltrate-failure:{my_uid}:{event_message_id}"),
            ("infiltrate_success", f"dongfu-infiltrate-success:{my_uid}:{event_message_id}"),
        ):
            receipt = dongfu_application.operation_receipt(legacy_action, legacy_operation_id)
            if receipt is not None:
                await handle_send(
                    bot,
                    event,
                    f"该潜入请求已经处理。今日剩余{mode_name}次数：{receipt['infiltrate_left']}，"
                    f"该洞府今日剩余可被潜入次数：{receipt['intrude_left']}。",
                )
                return

    can_use, _ = _can_infiltrate(my_uid, is_random_mode)
    if not can_use:
        await handle_send(bot, event, f"今日{mode_name}次数已达上限（{_get_infiltrate_limit(is_random_mode)}次）。")
        return

    if not tname:
        target = await _get_random_dongfu_target(my_uid)
        if not target:
            await handle_send(bot, event, "暂未找到可随机潜入的洞府。")
            return
        tname = target["user_name"]
    else:
        target = dongfu_application.nearby_target(my_uid, tname)
        if not target:
            await handle_send(bot, event, f"附近未找到道友【{tname}】。指定潜入只能针对同一地点附近的洞府。")
            return

    target_uid = str(target["user_id"])
    if target_uid == my_uid:
        await handle_send(bot, event, "你不能潜入自己的洞府。")
        return

    has, td = _has_dongfu(target_uid)
    if not has:
        await handle_send(bot, event, f"{tname}尚未建设洞府。")
        return

    active_slots = _active_plant_slots(td)
    if not active_slots:
        await handle_send(bot, event, f"{tname}的洞府当前没有可图谋的灵田。")
        return
    target_slot = runtime_random.choice(active_slots)

    can_intrude, td = _can_intrude(target_uid)
    if not can_intrude:
        await handle_send(bot, event, f"{tname}的洞府今日已被盯上太多次，暂时无法再潜入。")
        return
    target_slot = _get_slot_by_no(td, _to_int(target_slot.get("slot")))
    if target_slot is None:
        await handle_send(bot, event, f"{tname}的灵田状态异常，潜入失败。")
        return

    finish = _parse_dt(target_slot.get("plant_finish", ""))
    if not finish:
        await handle_send(bot, event, f"{tname}的灵田状态异常，潜入失败。")
        return

    seed_id = _to_int(target_slot.get("seed_id"))
    if seed_id not in SEED_CONFIG:
        await handle_send(bot, event, "目标洞府种植数据异常。")
        return


    now = _now()
    if now.tzinfo is not None:
        now = now.astimezone(timezone.utc).replace(tzinfo=None)
    array_lv = _to_int(td.get("array_level"))
    geomancy = _get_geomancy(td)
    guarded = _to_int(td.get("patrol_guard")) > 0

    detect_rate = min(0.80, 0.20 + array_lv * 0.06)
    matured = now >= finish
    success_rate = max(0.20, 0.72 - array_lv * 0.04) if matured else max(0.12, 0.45 - array_lv * 0.03)
    success_rate += float(geomancy.get("intrude_success_bonus", 0))
    if guarded:
        detect_rate = min(0.90, detect_rate + 0.12)
        success_rate = max(0.05, success_rate - 0.18)
    success_rate = min(0.90, success_rate)

    detected = runtime_random.random() < detect_rate
    success = runtime_random.random() < success_rate
    failure = detected and not success
    loss_stone = runtime_random.randint(50000, 200000) * max(1, array_lv) if failure else 0
    stealth_penalty = 0.6 if detected else 1.0
    reward_rows = []
    reward_messages = []
    stone_gain = 0
    if not failure and matured:
        all_drops = _roll_harvest(seed_id, array_lv)
        if all_drops:
            take_n = max(1, min(len(all_drops), int(len(all_drops) * 0.5)))
            runtime_random.shuffle(all_drops)
            steal_drops = all_drops[:take_n]
            if stealth_penalty < 1.0 and len(steal_drops) > 1:
                steal_drops = steal_drops[:max(1, len(steal_drops) // 2)]
            for gid, name, item_type, amount in steal_drops:
                reward_rows.append((gid, name, item_type, amount))
                reward_messages.append(f"{name} x{amount}")
    elif not failure:
        pool_name = SEED_CONFIG.get(seed_id, {}).get("pool", "herb_low")
        pool = HERB_MID[:8] if pool_name in {"herb_mid", "god_low"} else HERB_LOW[:8]
        steal_count = 1 if detected or runtime_random.random() < 0.75 else 2
        for _ in range(steal_count):
            gid = runtime_random.choice(pool)
            item = items.get_data_by_item_id(gid)
            if item:
                reward_rows.append((gid, item["name"], item.get("type", "药材"), 1))
                reward_messages.append(f"{item['name']} x1")
        stone_gain = int(runtime_random.randint(30000, 80000) * stealth_penalty)
        if stone_gain:
            reward_messages.append(f"灵石 x{number_to(stone_gain)}")

    added_minutes = 0
    new_finish = ""
    if reward_rows or stone_gain:
        base_delay = runtime_random.randint(20, 45) if matured else runtime_random.randint(8, 20)
        added_minutes = min(180, base_delay + array_lv * 2)
        new_finish = _fmt_dt(finish + timedelta(minutes=added_minutes))
    plan = {
        "visitor_id": my_uid,
        "target_id": target_uid,
        "target_name": tname,
        "mode_name": mode_name,
        "day": _today_str(),
        "mode_field": _get_infiltrate_count_field(is_random_mode),
        "mode_limit": _get_infiltrate_limit(is_random_mode),
        "target_limit": INFILTRATE_DAILY_LIMIT,
        "expected_slots": _normalize_plant_slots(td),
        "slot_no": _to_int(target_slot.get("slot")),
        "new_finish": new_finish,
        "rewards": reward_rows,
        "reward_messages": reward_messages,
        "stone_gain": stone_gain,
        "loss_stone": loss_stone,
        "consume_guard": guarded,
        "guarded": guarded,
        "detected": detected,
        "settlement": "failure" if failure else "success",
        "array_level": array_lv,
        "added_minutes": added_minutes,
        "max_goods_num": XiuConfig().max_goods_num,
    }
    prepared = dongfu_application.prepare_infiltration_plan(
        operation_id, my_uid, request_identity, plan
    )
    if not prepared.succeeded:
        await handle_send(bot, event, result_failure("保存潜入计划", prepared))
        return
    await _settle_infiltration_plan(
        bot, event, {**prepared.plan, "operation_id": operation_id}
    )
