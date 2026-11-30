import json
import random
import sqlite3
from ....infrastructure.database import DatabaseUnitOfWork
from ...base.economy_application import PlayerEconomyApplication
from ....paths import get_paths
from ..riftconfig import get_rift_config
from ....adapters.nonebot.player_checks import get_player_attributes
from ....core.number_format import number_to
from ..jsondata import read_f
from ....infrastructure.database.game_storage import OtherSet
from ...combat_settlement.engine import (
    Boss_fight,
    generate_boss_buff,
    generate_boss_skill,
    get_boss_attributes,
    get_players_attributes,
    get_user_pet_for_battle,
)
from ....infrastructure.config.item_catalog import Items
from ....infrastructure.config.main import XiuConfig, convert_rank, base_rank
from ....infrastructure.config.game_catalog import jsondata
from ....infrastructure.database.number_binding import percent_exp_reward
from ..domain import (
    RiftBossBattleResolver,
    RiftDamageEventResolver,
    RiftTreasureResolver,
)

_economy_application_instance = None
_items_instance = None


def _items():
    global _items_instance
    if _items_instance is None:
        _items_instance = Items()
    return _items_instance


class _LazyItemsProxy:
    def __getattr__(self, name):
        return getattr(_items(), name)


items = _LazyItemsProxy()
# Keep the provider name used by the Rift compatibility tests and adapters while
# sourcing the calculation through the shared dynamic-attribute boundary.
get_final_attributes = get_player_attributes
skill_data = read_f()

_RIFT_BATTLE_ITEM_SOURCES = (
    ("功法/主功法.json", "功法"),
    ("功法/辅修功法.json", "辅修功法"),
    ("功法/神通.json", "神通"),
    ("功法/身法.json", "身法"),
    ("功法/瞳术.json", "瞳术"),
    ("装备/法器.json", "法器"),
    ("装备/防具.json", "防具"),
)


def _economy_application() -> PlayerEconomyApplication:
    global _economy_application_instance
    database = get_paths().game_db
    if (
        _economy_application_instance is None
        or str(_economy_application_instance.repository.database) != str(database)
    ):
        _economy_application_instance = PlayerEconomyApplication(database)
    return _economy_application_instance


def get_rift_battle_item_data(item_id):
    """Read one battle item on demand without constructing the global Items cache."""
    if item_id is None:
        return None
    target_id = str(item_id)
    data_root = get_paths().data
    for relative_path, item_type in _RIFT_BATTLE_ITEM_SOURCES:
        item_path = data_root / relative_path
        if not item_path.exists():
            continue
        try:
            with item_path.open("r", encoding="utf-8") as handle:
                source_data = json.load(handle)
        except (OSError, TypeError, ValueError):
            continue
        if not isinstance(source_data, dict) or target_id not in source_data:
            continue
        item_data = source_data[target_id]
        if not isinstance(item_data, dict):
            return None
        result = dict(item_data)
        if item_type in {"功法", "辅修功法", "神通", "身法", "瞳术"}:
            result["type"] = "技能"
            result["rank"], result["level"] = result.get("level"), result.get("rank")
        result["item_type"] = item_type
        return result
    return None


def get_rift_treasure_item_data(item_id):
    """Keep the legacy treasure lookup lazy until a treasure is actually rolled."""
    return _items().get_data_by_item_id(item_id)


def get_rift_battle_boss_skill_data():
    """Read Boss skills for Rift battles without using the legacy module cache."""
    skill_path = get_paths().data / "功法" / "boss神通.json"
    if not skill_path.exists():
        return {}
    try:
        with skill_path.open("r", encoding="utf-8") as handle:
            data = json.load(handle)
    except (OSError, TypeError, ValueError):
        return {}
    return data if isinstance(data, dict) else {}


def get_rift_battle_boss_skill_provider(enemy, skills):
    """Attach only the skills present in the current read-only asset snapshot."""
    return generate_boss_skill(
        enemy,
        skills,
        skill_data_provider=get_rift_battle_boss_skill_data,
    )


def ignore_rift_battle_boss_status_update(_boss, _status_list):
    """Keep Rift battle snapshots immutable; settlement consumes status_list."""
    return None

NONEMSG = [
    "道友在秘境中晕头转向，等到清醒时已被秘境踢出，毫无所获！",
    "道友进入秘境发现此地烟雾缭绕，无法前行，只能空手而归！",
    "秘境中突然出现空间裂缝，道友被迫提前离开，一无所获！",
    "道友在秘境中遭遇时间乱流，转眼间已被传送出来，两手空空！",
    "秘境守护兽突然苏醒，道友不得不仓皇逃命，未能取得任何宝物！",
    "道友在秘境中迷路三天三夜，等找到出口时秘境已经关闭！",
    "秘境突然坍塌，道友险些丧命，最终狼狈逃出！",
    "道友被秘境中的幻阵所困，等破阵而出时秘境已经关闭！",
]

TREASUREMSG = [
    "道友进入秘境后误入一处兵冢，仔细查探后找到了{}",
    "在秘境最深处与神秘势力大战，底牌尽出后抢到了{}",
    "道友破解了秘境中的古老机关，获得了{}",
    "道友在秘境废墟中搜寻多时，终于在一处暗格中发现了{}",
    "秘境守护兽的巢穴中闪烁着奇异光芒，道友冒险潜入后得到了{}",
    "道友击败了守护宝物的傀儡，成功夺取了{}",
    "秘境中的神秘商人看你有缘，以低价出售给你{}",
    "道友在秘境祭坛上完成献祭仪式，获得了{}",
]

TREASUREMSG_1 = [
    "道友进入秘境后闯过了重重试炼，最终获得了{}",
    "道友在秘境中历经九死一生，终于得到了{}",
    "道友解开了秘境中的上古谜题，获得了{}",
    "秘境中的古老传承选择了你，赐予了{}",
    "道友在秘境核心区域发现了{}",
    "道友用智慧通过了秘境智者的考验，被赠予了{}",
    "秘境中的时间流速异常，道友苦修百日，最终得到了{}",
    "道友在秘境灵泉中沐浴时，意外获得了{}",
]

TREASUREMSG_2 = [
    "道友进入秘境后偶遇一位修为深不可测的大能，获赠{}",
    "秘境中的藏书阁突然门户大开，道友趁机取得了{}",
    "一位垂死的前辈将毕生所学的{}传授于你后坐化",
    "道友在秘境古籍中发现藏宝图，按图索骥找到了{}",
    "秘境中的石碑突然发光，将{}的内容印入你的脑海",
    "道友救助了秘境中的灵兽，灵兽衔来{}作为报答",
    "秘境中的幻象不断演示着{}的修炼法门，道友默默记下",
    "道友在秘境参悟时突然顿悟，自创出了{}",
]

TREASUREMSG_3 = [
    "道友在秘境中寻宝许久无果，却在石缝里发现了一本{}",
    "道友失望准备离开时，踢到一块石头，下面压着{}",
    "秘境关闭的震动使岩壁剥落，露出了藏在其中的{}",
    "道友在最后一刻发现秘境中的暗门，匆忙带出了{}",
    "离开秘境时空间扭曲，一本{}突然掉入你怀中",
    "道友在秘境出口处被神秘力量指引，获得{}后离开",
    "秘境中的幻象消散后，原地留下了{}",
    "道友的储物袋突然震动，不知何时多了一本{}",
]

TREASUREMSG_4 = [
    "道友在秘境中仔细搜寻，找到了{}",
    "道友发现一位前辈坐化于此，得到了{}",
    "秘境中的灵田已经荒废，但仍有一些{}幸存",
    "道友破解了秘境药园的禁制，采集到了{}",
    "秘境丹房中的丹炉尚有余温，里面藏着{}",
    "道友在秘境灵脉节点修炼时，意外获得了{}",
    "秘境中的灵兽园早已破败，但仍寻得{}",
    "道友在秘境厨房发现了上古食谱和{}",
]

TREASUREMSG_5 = [
    "道友在秘境探索时天旋地转，被踢出秘境时手中多了一本{}",
    "秘境中的时空乱流将你卷入，稳定下来时手中握着{}",
    "道友被秘境强制传送出来时，储物袋中多了一本{}",
    "秘境关闭的最后一刻，一道灵光飞入你怀中，正是{}",
    "道友在秘境昏迷期间，似乎有人将{}塞入了你的衣襟",
    "离开秘境后整理收获时，才发现得到了{}",
    "秘境中的记忆逐渐模糊，唯有{}的内容清晰异常",
    "道友的识海中突然多了一段关于{}的完整记忆",
]


STORY = {
    "宝物": {
        "type_rate": 70,
        "功法": {
            "type_rate": 50,
        },
        "辅修功法": {
            "type_rate": 10,
        },
        "神通": {
            "type_rate": 50,
        },
        "法器": {
            "type_rate": 15,
        },
        "防具": {
            "type_rate": 20,
        },
        "灵石": {
            "type_rate": 55,
            "stone": 3000000
        }
    },
    "战斗": {
        "type_rate": 10,
        "Boss战斗": {
            "type_rate": 50,
            "Boss数据": {
                "name": ["墨蛟", "婴鲤兽", "千目妖", "鸡冠蛟", "妖冠蛇", "铁火蚁", "天晶蚁", "银光鼠", "紫云鹰", "狗青"],
                "hp": [1.2, 1.4, 1.6, 1.8, 2, 3, 5, 10],
                "mp": 10,
                "atk": [0.1, 0.12, 0.14, 0.16, 0.18, 0.5, 1, 2],
            },
            "success": {
                "desc": [
                    "道友大战三百回合，终于将{}斩于剑下！",
                    "道友智计百出，设下陷阱成功击杀{}！",
                    "经过惨烈战斗，道友以重伤代价击毙了{}！",
                    "道友与{}斗法三日三夜，最终险胜一筹！",
                    "道友临阵突破，实力暴涨后击败了{}！",
                    "道友召唤天雷地火，将{}轰成齑粉！",
                    "道友的绝招正中{}要害，取得了胜利！",
                    "{}不敌道友的猛烈攻势，最终败亡！",
                ],
                "give": {
                    "exp": [0.01, 0.02, 0.03, 0.04, 0.05, 0.07, 0.09],
                    "stone": 500000
                }
            },
            "fail": {
                "desc": [
                    "道友不敌{}凶威，重伤逃遁！",
                    "{}突然狂暴，道友见势不妙立即撤退！",
                    "道友的法宝被{}击碎，不得不败走！",
                    "{}召唤援军，道友双拳难敌四手！",
                    "道友中了{}的诡计，险些丧命！",
                    "{}施展秘法，道友难以抵挡！",
                    "道友被{}的毒雾所困，勉强突围！",
                    "{}设下阵法，道友陷入苦战后撤退！",
                ]
            }
        },
        "掉血事件": {
            "type_rate": 50,
            "desc": [
                "秘境内竟然散布着浓烈的毒气，道友贸然闯入！{}!",
                "秘境内竟然藏着一群未知势力，道友被打劫了！{}!",
                "道友触发秘境机关，遭到暗器袭击！{}!",
                "秘境中的幻阵使道友自残！{}!",
                "道友误入空间裂缝，遭受空间之力撕扯！{}!",
                "秘境突然地震，道友被落石砸中！{}!",
                "道友被秘境中的凶兽追杀！{}!",
                "秘境中的怨灵缠上了道友！{}!",
                "道友贪心触动禁制，遭到反噬！{}!",
                "秘境中的时间乱流加速了道友的衰老！{}!",
            ],
            "cost": {
                "exp": {
                    "type_rate": 10,
                    "value": [0.003, 0.004, 0.005]
                },
                "hp": {
                    "type_rate": 70,
                    "value": [0.3, 0.5, 0.7]
                },
                "stone": {
                    "type_rate": 20,
                    "value": [3000000, 5000000, 1000000]
                },
            }
        },
    },
    "无事": {
        "type_rate": 20,
    }
}


def _boss_battle_resolver() -> RiftBossBattleResolver:
    return RiftBossBattleResolver(
        boss_config=STORY['战斗']['Boss战斗'],
        battle_runner=Boss_fight,
        player_asset_provider=get_rift_battle_player_assets,
        boss_attribute_provider=get_boss_attributes,
        boss_buff_provider=generate_boss_buff,
        boss_skill_provider=get_rift_battle_boss_skill_provider,
        boss_status_updater=ignore_rift_battle_boss_status_update,
        rank_score=lambda level: convert_rank(level)[0],
        level_power=lambda level: jsondata.level_data()[level]["power"],
        max_exp_factor=XiuConfig().closing_exp_upper_limit * 0.1,
        exp_reward=percent_exp_reward,
        format_number=number_to,
    )


def get_rift_battle_player_assets(user_id):
    """Explicit compatibility provider for the Rift Boss player snapshot."""
    buff_info = get_rift_battle_buff_info(user_id) or {}

    def battle_attributes(current_user_id, *, ratio, include_current):
        return get_rift_battle_final_attributes(
            current_user_id,
            ratio=ratio,
            include_current=include_current,
            buff_info_provider=lambda _user_id: buff_info,
        )

    return get_players_attributes(
        user_id,
        item_provider=get_rift_battle_item_data,
        pet_provider=get_user_pet_for_battle,
        attribute_provider=battle_attributes,
        natal_provider=get_rift_battle_natal_data,
        buff_info_provider=lambda _user_id: buff_info,
    )


def get_rift_battle_natal_data(user_id):
    """Read an existing natal treasure row without creating schema or defaults."""
    database = get_paths().player_db
    if not database.exists():
        return None
    try:
        with DatabaseUnitOfWork(database, read_only=True) as uow:
            table = uow.query_one(
                "SELECT 1 AS present FROM sqlite_master WHERE type='table' AND name='natal_treasure'"
            )
            if table is None:
                return None
            columns = {
                str(row["name"])
                for row in uow.query_all("PRAGMA table_info(natal_treasure)")
            }
            if not {"user_id", "form"}.issubset(columns):
                return None
            row = uow.query_one(
                "SELECT * FROM natal_treasure WHERE user_id=?", (str(user_id),)
            )
    except (OSError, ValueError, sqlite3.Error):
        return None
    if row is None or int(row.get("form", 0) or 0) == 0:
        return None
    result = dict(row)
    for key, value in list(result.items()):
        if isinstance(value, str):
            try:
                result[key] = json.loads(value)
            except (TypeError, ValueError):
                pass
    return result


def get_rift_battle_impart_data(user_id):
    """Read an existing impart row without creating users or repairing schema."""
    database = get_paths().impart_db
    if not database.exists():
        return None
    try:
        with DatabaseUnitOfWork(database, read_only=True) as uow:
            table = uow.query_one(
                "SELECT 1 AS present FROM sqlite_master WHERE type='table' AND name='xiuxian_impart'"
            )
            if table is None:
                return None
            columns = {
                str(row["name"])
                for row in uow.query_all("PRAGMA table_info(xiuxian_impart)")
            }
            if "user_id" not in columns:
                return None
            row = uow.query_one(
                "SELECT * FROM xiuxian_impart WHERE user_id=?", (str(user_id),)
            )
    except (OSError, ValueError, sqlite3.Error):
        return None
    return dict(row) if row is not None else None


def get_rift_battle_final_attributes(
    user_id, *, ratio, include_current, buff_info_provider=None,
):
    """Calculate battle attributes with an explicit read-only impart provider."""
    return get_final_attributes(
        user_id,
        ratio=ratio,
        include_current=include_current,
        impart_provider=get_rift_battle_impart_data,
        buff_info_provider=buff_info_provider or get_rift_battle_buff_info,
        item_provider=get_rift_battle_item_data,
        accessory_provider=get_rift_battle_accessory_data,
        tianti_provider=get_rift_battle_tianti_data,
        base_provider=get_rift_battle_base_attributes,
    )


def get_rift_battle_buff_info(user_id):
    """Read an existing BuffInfo row without creating schema or defaults."""
    database = get_paths().game_db
    if not database.exists():
        return None
    try:
        with DatabaseUnitOfWork(database, read_only=True) as uow:
            table = uow.query_one(
                "SELECT 1 AS present FROM sqlite_master WHERE type='table' AND name='BuffInfo'"
            )
            if table is None:
                return None
            columns = {
                str(row["name"])
                for row in uow.query_all("PRAGMA table_info(BuffInfo)")
            }
            if "user_id" not in columns:
                return None
            row = uow.query_one(
                "SELECT * FROM BuffInfo WHERE user_id=?", (str(user_id),)
            )
    except (OSError, ValueError, sqlite3.Error):
        return None
    return dict(row) if row is not None else None


def get_rift_battle_accessory_data(user_id):
    """Read an existing accessory projection without creating schema or defaults."""
    database = get_paths().player_db
    if not database.exists():
        return None
    try:
        with DatabaseUnitOfWork(database, read_only=True) as uow:
            table = uow.query_one(
                "SELECT 1 AS present FROM sqlite_master WHERE type='table' AND name='player_accessory'"
            )
            if table is None:
                return None
            columns = {
                str(row["name"])
                for row in uow.query_all("PRAGMA table_info(player_accessory)")
            }
            if not {"user_id", "equipped", "bag"}.issubset(columns):
                return None
            row = uow.query_one(
                "SELECT equipped, bag FROM player_accessory WHERE user_id=?",
                (str(user_id),),
            )
    except (OSError, ValueError, sqlite3.Error):
        return None
    if row is None:
        return None
    result = {}
    for key in ("equipped", "bag"):
        value = row.get(key)
        if isinstance(value, str):
            try:
                value = json.loads(value)
            except (TypeError, ValueError):
                value = None
        result[key] = value
    if not isinstance(result.get("equipped"), dict):
        result["equipped"] = {}
    if not isinstance(result.get("bag"), list):
        result["bag"] = []
    return result


def get_rift_battle_tianti_data(user_id):
    """Read the existing tianti profile without creating a default row."""
    database = get_paths().player_db
    if not database.exists():
        return None
    try:
        with DatabaseUnitOfWork(database, read_only=True) as uow:
            table = uow.query_one(
                "SELECT 1 AS present FROM sqlite_master WHERE type='table' AND name='tianti_info'"
            )
            if table is None:
                return None
            columns = {
                str(row["name"])
                for row in uow.query_all("PRAGMA table_info(tianti_info)")
            }
            if not {"user_id", "tianti_hp"}.issubset(columns):
                return None
            row = uow.query_one(
                "SELECT tianti_hp FROM tianti_info WHERE user_id=?", (str(user_id),)
            )
    except (OSError, ValueError, sqlite3.Error):
        return None
    return dict(row) if row is not None else None


def get_rift_battle_base_attributes(user_id):
    """Read the battle base profile without constructing the legacy SQL manager."""
    database = get_paths().game_db
    if not database.exists():
        return None
    required = {
        "user_id", "user_name", "level", "exp", "stone", "hp", "mp", "atk",
        "atkpractice", "hppractice", "mppractice",
    }
    try:
        with DatabaseUnitOfWork(database, read_only=True) as uow:
            table = uow.query_one(
                "SELECT 1 AS present FROM sqlite_master WHERE type='table' AND name='user_xiuxian'"
            )
            if table is None:
                return None
            columns = {
                str(row["name"])
                for row in uow.query_all("PRAGMA table_info(user_xiuxian)")
            }
            if not required.issubset(columns):
                return None
            row = uow.query_one(
                "SELECT user_id,user_name,level,exp,stone,hp,mp,atk,atkpractice,hppractice,mppractice "
                "FROM user_xiuxian WHERE user_id=?",
                (str(user_id),),
            )
    except (OSError, ValueError, sqlite3.Error):
        return None
    if row is None:
        return None

    def _as_int(value):
        try:
            return int(float(value or 0))
        except (TypeError, ValueError):
            return 0

    return {
        "user_id": str(row["user_id"]),
        "nickname": row["user_name"],
        "level": row["level"],
        "exp": _as_int(row["exp"]),
        "stone": _as_int(row["stone"]),
        "base_hp": _as_int(row["hp"]),
        "base_mp": _as_int(row["mp"]),
        "base_atk": _as_int(row["atk"]),
        "atkpractice": _as_int(row["atkpractice"]),
        "hppractice": _as_int(row["hppractice"]),
        "mppractice": _as_int(row["mppractice"]),
    }


async def get_boss_battle_info(user_info, rift_rank, bot_id, persist=True):
    """Compatibility adapter for the feature-owned Boss battle resolver."""
    event = await _boss_battle_resolver().roll(
        user_info,
        rift_rank,
        bot_id,
        random_source=random,
        battle_mode=2 if persist else 0,
    )
    if persist and event.victory:
        delta = event.outcome["delta"]
        user_id = str(user_info["user_id"])
        current_exp = int(user_info.get("exp", 0) or 0)
        exp_delta = max(0, int(delta.get("exp", 0) or 0))
        stone_delta = max(0, int(delta.get("stone", 0) or 0))
        if exp_delta or stone_delta:
            economy = _economy_application()
            if exp_delta:
                economy.grant_experience(
                    user_id,
                    exp_delta,
                    max_exp=current_exp + exp_delta,
                    expected_exp=current_exp,
                )
            if stone_delta:
                economy.grant_stone(user_id, stone_delta)
    if persist:
        return event.battle_result, event.message
    return event.battle_result, event.message, event.outcome


def get_dxsj_info(rift_type, user_info):
    """Compatibility adapter for the feature-owned damage event resolver."""
    event = RiftDamageEventResolver(
        battle_config=STORY['战斗'],
        exp_reward=percent_exp_reward,
        format_number=number_to,
    ).roll(rift_type, user_info, random_source=random)
    return event.message, event.as_outcome()


def _treasure_resolver() -> RiftTreasureResolver:
    return RiftTreasureResolver(
        treasure_config=STORY["宝物"],
        messages={
            "法器": TREASUREMSG,
            "防具": TREASUREMSG_1,
            "功法": TREASUREMSG_2,
            "神通": TREASUREMSG_3,
            "灵石": TREASUREMSG_4,
            "辅修功法": TREASUREMSG_5,
        },
        weapon_provider=get_weapon,
        armor_provider=get_armor,
        main_provider=get_main_info,
        secondary_provider=get_sec_info,
        sub_provider=get_sub_info,
        item_lookup=get_rift_treasure_item_data,
        format_number=number_to,
    )


def get_treasure_info(user_info, rift_rank):
    """Compatibility adapter for the feature-owned treasure resolver."""
    event = _treasure_resolver().roll(user_info, rift_rank, random_source=random)
    return event.item_name, event.message, event.outcome



def get_dict_type_rate(data_dict):
    """根据字典内概率,返回字典key"""
    temp_dict = {}
    for i, v in data_dict.items():
        try:
            temp_dict[i] = v["type_rate"]
        except Exception:
            continue
    key = OtherSet().calculated(temp_dict)
    return key


def get_rift_type():
    """根据概率返回秘境等级"""
    data_dict = get_rift_config()['rift']
    return get_dict_type_rate(data_dict)


def get_story_type():
    """根据概率返回事件类型"""
    data_dict = STORY
    return get_dict_type_rate(data_dict)


def get_battle_type():
    """根据概率返回战斗事件的类型"""
    data_dict = STORY['战斗']
    return get_dict_type_rate(data_dict)


def get_goods_type():
    data_dict = STORY['宝物']
    return get_dict_type_rate(data_dict)


def get_id_by_rank(dict_data, user_level, rift_rank=0, random_source=None):
    """根据字典的rank、用户等级、秘境等级随机获取key"""
    random_source = random_source or random
    l_temp = []
    zx_rank = base_rank(user_level, 5, up=rift_rank + 10)
    for k, v in dict_data.items():
        if zx_rank <= v['rank']:
            l_temp.append(k)

    return random_source.choice(l_temp)


def get_weapon(user_info, rift_rank=0, random_source=None):
    """
    随机获取一个法器
    :param user_info:用户信息类
    :param rift_rank:秘境等级
    :return 法器ID, 法器信息json
    """
    weapon_data = items.get_data_by_item_type(['法器'])
    weapon_id = get_id_by_rank(
        weapon_data, user_info['level'], rift_rank, random_source=random_source
    )
    weapon_info = items.get_data_by_item_id(weapon_id)
    return weapon_id, weapon_info


def get_armor(user_info, rift_rank=0, random_source=None):
    """
    随机获取一个防具
    :param user_info:用户信息类
    :param rift_rank:秘境等级
    :return 防具ID, 防具信息json
    """
    armor_data = items.get_data_by_item_type(['防具'])
    armor_id = get_id_by_rank(
        armor_data, user_info['level'], rift_rank, random_source=random_source
    )
    armor_info = items.get_data_by_item_id(armor_id)
    return armor_id, armor_info


def get_main_info(user_level, rift_rank, random_source=None):
    """获取功法的信息"""
    random_source = random_source or random
    main_buff_type = get_skill_by_rank(
        user_level, rift_rank, random_source=random_source
    )  # 天地玄黄
    main_buff_id_list = skill_data[main_buff_type]['gf_list']
    init_rate = 70  # 初始概率为70
    finall_rate = init_rate + rift_rank * 5
    finall_rate = finall_rate if finall_rate <= 100 else 100
    is_success = False
    main_buff_id = 0
    if random_source.randint(0, 100) <= finall_rate:  # 成功
        is_success = True
        main_buff_id = random_source.choice(main_buff_id_list)
        return is_success, main_buff_id
    return is_success, main_buff_id


def get_sec_info(user_level, rift_rank, random_source=None):
    """获取神通的信息"""
    random_source = random_source or random
    sec_buff_type = get_skill_by_rank(
        user_level, rift_rank, random_source=random_source
    )  # 天地玄黄
    sec_buff_id_list = skill_data[sec_buff_type]['st_list']
    init_rate = 70  # 初始概率为70
    finall_rate = init_rate + rift_rank * 5
    finall_rate = finall_rate if finall_rate <= 100 else 100
    is_success = False
    sec_buff_id = 0
    if random_source.randint(0, 100) <= finall_rate:  # 成功
        is_success = True
        sec_buff_id = random_source.choice(sec_buff_id_list)
        return is_success, sec_buff_id
    return is_success, sec_buff_id


def get_sub_info(user_level, rift_rank, random_source=None):
    """获取辅修功法的信息"""
    random_source = random_source or random
    sub_buff_type = get_skill_by_rank(
        user_level, rift_rank, random_source=random_source
    )  # 天地玄黄
    sub_buff_id_list = skill_data[sub_buff_type]['fx_list']
    init_rate = 70  # 初始概率为70
    finall_rate = init_rate + rift_rank * 5
    finall_rate = finall_rate if finall_rate <= 100 else 100
    is_success = False
    sub_buff_id = 0
    if random_source.randint(0, 100) <= finall_rate:  # 成功
        is_success = True
        sub_buff_id = random_source.choice(sub_buff_id_list)
        return is_success, sub_buff_id
    return is_success, sub_buff_id


def get_skill_by_rank(user_level, rift_rank, random_source=None):
    """根据用户等级、秘境等级随机获取一个技能"""
    random_source = random_source or random
    zx_rank = base_rank(user_level, 5, up=rift_rank + 10)
    temp_dict = []
    for k, v in skill_data.items():
        if zx_rank <= v['rank']:
            temp_dict.append(k)
    return random_source.choice(temp_dict)


class Rift:
    def __init__(self) -> None:
        self.name = ''
        self.rank = 0
        self.l_user_id = []
        self.time = 0
        self.target_realm = ''
        self.target_heaven = ''
        self.target_node_id = ''
        self.target_node_name = ''
        self.target_nodes = []
