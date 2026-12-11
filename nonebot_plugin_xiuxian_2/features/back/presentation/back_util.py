try:
    import ujson as json
except ImportError:
    import json
import sqlite3
from ....core.errors import DomainError
from ....infrastructure.config.item_catalog import Items
from ..backpack_search import matches_keyword as _matches_backpack_keyword
from ....infrastructure.config.game_catalog import jsondata
from ....core.number_format import number_to
from ....infrastructure.database.game_storage import (
    XiuxianDateManage, UserBuffDate, 
    get_weapon_info_msg, get_armor_info_msg,
    get_player_info,
    get_sec_msg, get_main_info_msg, get_sub_info_msg, get_effect_info_msg
)
from datetime import datetime
import os
from pathlib import Path
from ....infrastructure.config.main import XiuConfig, convert_rank, added_ranks as get_added_ranks
from ....paths import get_paths
from ....compatibility.legacy_back_cultivation_item import CultivationItemService
from ....compatibility.legacy_back_breakthrough_rate_item import BreakthroughRateItemService
from ....compatibility.legacy_back_recovery_item import RecoveryItemService
from ....compatibility.legacy_back_permanent_atk_item import PermanentAtkItemService
from ....compatibility.legacy_back_blessed_flag_replace import BlessedFlagReplaceService
from ....compatibility.framework import logger
items = Items()
_sql_message_instance = None
_cultivation_item_service_instance = None
_cultivation_item_application_instance = None
_breakthrough_rate_item_application_instance = None
_breakthrough_rate_item_service_instance = None
_recovery_item_application_instance = None
_recovery_item_service_instance = None
_permanent_atk_item_application_instance = None
_permanent_atk_item_service_instance = None
_blessed_flag_replace_service_instance = None
_blessed_flag_replace_application_instance = None
ADDED_RANKS = get_added_ranks()
_UNREAD = object()
_GLOBAL_HOLDING_TYPES = frozenset({"神物", "神通", "身法", "瞳术", "功法", "辅修功法", "防具", "法器"})


def _sql_message():
    global _sql_message_instance
    if _sql_message_instance is None:
        _sql_message_instance = XiuxianDateManage()
    return _sql_message_instance

def _cultivation_item_service():
    global _cultivation_item_service_instance
    if _cultivation_item_service_instance is None:
        _cultivation_item_service_instance = CultivationItemService(get_paths().game_db)
    return _cultivation_item_service_instance


def _cultivation_item_application():
    global _cultivation_item_application_instance
    if _cultivation_item_application_instance is None:
        from ..cultivation_item_application import CultivationItemApplication

        _cultivation_item_application_instance = CultivationItemApplication(get_paths().game_db)
    return _cultivation_item_application_instance


def configure_cultivation_item_application(application) -> None:
    global _cultivation_item_application_instance
    _cultivation_item_application_instance = application


def _breakthrough_rate_item_application():
    global _breakthrough_rate_item_application_instance
    if _breakthrough_rate_item_application_instance is None:
        from ..breakthrough_rate_item_application import BreakthroughRateItemApplication

        _breakthrough_rate_item_application_instance = BreakthroughRateItemApplication(get_paths().game_db)
    return _breakthrough_rate_item_application_instance


def configure_breakthrough_rate_item_application(application) -> None:
    global _breakthrough_rate_item_application_instance
    _breakthrough_rate_item_application_instance = application


def _recovery_item_application():
    global _recovery_item_application_instance
    if _recovery_item_application_instance is None:
        from ..recovery_item_application import RecoveryItemApplication

        _recovery_item_application_instance = RecoveryItemApplication(get_paths().game_db)
    return _recovery_item_application_instance


def configure_recovery_item_application(application) -> None:
    global _recovery_item_application_instance
    _recovery_item_application_instance = application


def _permanent_atk_item_application():
    global _permanent_atk_item_application_instance
    if _permanent_atk_item_application_instance is None:
        from ..permanent_atk_item_application import PermanentAtkItemApplication

        _permanent_atk_item_application_instance = PermanentAtkItemApplication(get_paths().game_db)
    return _permanent_atk_item_application_instance


def configure_permanent_atk_item_application(application) -> None:
    global _permanent_atk_item_application_instance
    _permanent_atk_item_application_instance = application

def _blessed_flag_replace_service():
    global _blessed_flag_replace_service_instance
    if _blessed_flag_replace_service_instance is None:
        _blessed_flag_replace_service_instance = BlessedFlagReplaceService(
            get_paths().game_db, get_paths().player_db
        )
    return _blessed_flag_replace_service_instance


def _blessed_flag_replace_application():
    global _blessed_flag_replace_application_instance
    if _blessed_flag_replace_application_instance is None:
        from ..blessed_flag_replace_application import BlessedFlagReplaceApplication

        _blessed_flag_replace_application_instance = BlessedFlagReplaceApplication(
            get_paths().game_db, get_paths().player_db
        )
    return _blessed_flag_replace_application_instance


def configure_blessed_flag_replace_application(application) -> None:
    global _blessed_flag_replace_application_instance
    _blessed_flag_replace_application_instance = application

def _breakthrough_rate_item_service():
    global _breakthrough_rate_item_service_instance
    if _breakthrough_rate_item_service_instance is None:
        _breakthrough_rate_item_service_instance = BreakthroughRateItemService(
            get_paths().game_db
        )
    return _breakthrough_rate_item_service_instance

def _recovery_item_service():
    global _recovery_item_service_instance
    if _recovery_item_service_instance is None:
        _recovery_item_service_instance = RecoveryItemService(get_paths().game_db)
    return _recovery_item_service_instance

def _permanent_atk_item_service():
    global _permanent_atk_item_service_instance
    if _permanent_atk_item_service_instance is None:
        _permanent_atk_item_service_instance = PermanentAtkItemService(get_paths().game_db)
    return _permanent_atk_item_service_instance

sign = lambda x: (x > 0) - (x < 0)
YAOCAIINFOMSG = {
    "-1": "性寒",
    "0": "性平",
    "1": "性热",
    "2": "生息",
    "3": "养气",
    "4": "炼气",
    "5": "聚元",
    "6": "凝神",
}

EQUIPMENT_RANK_ORDER = [
    "无上", "极品仙器", "上品仙器", "下品仙器",
    "上品通天法器", "下品通天法器",
    "上品纯阳法器", "下品纯阳法器",
    "上品法器", "下品法器",
    "上品玄器", "下品玄器",
    "上品符器", "下品符器",
    # 防具兼容
    "上品通天", "下品通天",
    "上品纯阳", "下品纯阳",
]

SKILL_RANK_ORDER = [
    "无上", "仙阶极品", "仙阶上品", "仙阶下品",
    "天阶上品", "天阶下品",
    "地阶上品", "地阶下品",
    "玄阶上品", "玄阶下品",
    "黄阶上品", "黄阶下品",
    "人阶上品", "人阶下品",
]

YAOCAI_RANK_ORDER = [
    "一品药材", "二品药材", "三品药材", "四品药材", "五品药材",
    "六品药材", "七品药材", "八品药材", "九品药材",
]



def _item_use_fail_msg(result, *, kind: str = "丹药") -> str:
    """将背包/丹药使用失败 status 转成可读原因。"""
    status = getattr(result, "status", None) or "unknown"
    mapping = {
        "item_insufficient": f"{kind}数量不足，请刷新背包后重试。",
        "user_missing": "未找到修仙数据，本次未结算。",
        "duplicate": f"该{kind}使用请求已处理，无需重复提交。",
    }
    from ....adapters.nonebot.command_guard import result_failure
    return result_failure(f"使用{kind}", result, messages=mapping)


def get_required_rank_name(item_info: dict, user_info: dict = None):
    """
    统一计算物品需求境界（可选考虑轮回减境界）
    返回: (required_rank_name, goods_rank_calculated)
    """
    rank_name_list = convert_rank("江湖好手")[1]

    rank_raw = int(item_info.get("rank", 1))
    if rank_raw == -5:
        goods_rank = 23
    else:
        goods_rank = rank_raw 
        
    goods_rank = goods_rank + ADDED_RANKS

    # 轮回减境界
    if user_info and user_info.get("root_type") in ["轮回道果", "真·轮回道果", "永恒道果", "命运道果"]:
        goods_rank = max(1, goods_rank + 3)

    idx = len(rank_name_list) - goods_rank
    idx = max(0, min(idx, len(rank_name_list) - 1))
    return rank_name_list[idx], goods_rank

def check_equipment_can_use(user_id, goods_id):
    """
    装备数据库字段：
        good_type -> '装备'
        state -> 0-未使用， 1-已使用
        goods_num -> '目前数量'
        all_num -> '总数量'
        update_time ->使用的时候更新
        action_time ->使用的时候更新
    判断:
        state = 0, goods_num = 1, all_num =1  可使用
        state = 1, goods_num = 1, all_num =1  已使用
        state = 1, goods_num = 2, all_num =2  已装备，多余的，不可重复使用
    顶用：
    """
    flag = False
    back_equipment = _sql_message().get_item_by_good_id_and_user_id(user_id, goods_id)
    if back_equipment and int(back_equipment.get('state', 0) or 0) == 0:
        flag = True
    return flag


def get_use_equipment_sql(user_id, goods_id):
    """
    使用装备
    返回: [(sql, params), ...], item_type
    """
    sql_list = []
    item_info = items.get_data_by_item_id(goods_id)
    user_buff_info = UserBuffDate(user_id).BuffInfo
    now_time = datetime.now()
    item_type = ''

    user_id = str(user_id)
    goods_id = int(goods_id)

    if item_info['item_type'] == "法器":
        item_type = "法器"
        in_use_id = int(user_buff_info['faqi_buff'])

        # 装备当前法器
        sql_list.append((
            "UPDATE back SET update_time=%s, action_time=%s, state=1 WHERE user_id=%s AND goods_id=%s",
            (now_time, now_time, user_id, goods_id)
        ))

        # 卸下原法器
        if in_use_id != 0:
            sql_list.append((
                "UPDATE back SET update_time=%s, action_time=%s, state=0 WHERE user_id=%s AND goods_id=%s",
                (now_time, now_time, user_id, in_use_id)
            ))

    if item_info['item_type'] == "防具":
        item_type = "防具"
        in_use_id = int(user_buff_info['armor_buff'])

        # 装备当前防具
        sql_list.append((
            "UPDATE back SET update_time=%s, action_time=%s, state=1 WHERE user_id=%s AND goods_id=%s",
            (now_time, now_time, user_id, goods_id)
        ))

        # 卸下原防具
        if in_use_id != 0:
            sql_list.append((
                "UPDATE back SET update_time=%s, action_time=%s, state=0 WHERE user_id=%s AND goods_id=%s",
                (now_time, now_time, user_id, in_use_id)
            ))

    return sql_list, item_type


def get_no_use_equipment_sql(user_id, goods_id):
    """
    卸载装备
    返回: [(sql, params), ...], item_type
    """
    item_info = items.get_data_by_item_id(goods_id)
    user_buff_info = UserBuffDate(user_id).BuffInfo
    now_time = datetime.now()
    sql_list = []
    item_type = ""

    user_id = str(user_id)
    goods_id = int(goods_id)

    # 检查装备类型，并确定要卸载的是哪种buff
    if item_info['item_type'] == "法器":
        item_type = "法器"
        in_use_id = int(user_buff_info['faqi_buff'])
    elif item_info['item_type'] == "防具":
        item_type = "防具"
        in_use_id = int(user_buff_info['armor_buff'])
    else:
        return sql_list, item_type

    # 如果当前装备正被使用，或者存在需要卸载的其他装备
    if goods_id == in_use_id or in_use_id != 0:
        # 卸载当前装备
        sql_list.append((
            "UPDATE back SET update_time=%s, action_time=%s, state=0 WHERE user_id=%s AND goods_id=%s",
            (now_time, now_time, user_id, goods_id)
        ))

        # 如果还有其他装备需要卸载
        if in_use_id != 0 and goods_id != in_use_id:
            sql_list.append((
                "UPDATE back SET update_time=%s, action_time=%s, state=0 WHERE user_id=%s AND goods_id=%s",
                (now_time, now_time, user_id, in_use_id)
            ))

    return sql_list, item_type


def check_equipment_use_msg(user_id, goods_id, *, back_item=None):
    """
    检测装备是否已用
    """
    user_back = (
        back_item
        if back_item is not None
        else _sql_message().get_item_by_good_id_and_user_id(user_id, goods_id)
    )
    if not user_back:
        return False
    state = int(user_back.get('state', 0) or 0)
    is_use = False
    if state == 0:
        is_use = False
    if state == 1:
        is_use = True
    return is_use

def _backpack_items(rows, keyword):
    for row in rows:
        info = items.get_data_by_item_id(row['goods_id'])
        if not info or not keyword or _matches_backpack_keyword({
            "name": info.get("name", row.get("goods_name", "")),
            "goods_type": row.get("goods_type", ""),
            "item_type": info.get("item_type", ""),
        }, keyword):
            yield row, info


def read_backpack_rows(user_id, *, manager=None, **options):
    try:
        return (manager if manager is not None else _sql_message()).get_back_msg(user_id, **options)
    except sqlite3.Error as exc:
        raise DomainError("inventory_read_failed", "backpack could not be read",
                          {"reason": "inventory_read_failed", "subject": "backpack"}) from exc


def get_user_main_back_msg(user_id, *, keyword=""):
    """
    获取背包内的所有物品信息（已装备的装备会显示在前面）
    """
    l_msg = []
    user_backs = read_backpack_rows(user_id, compact=True)
    if not user_backs:
        return l_msg
    
    equipment_types = {
        "法器": {"已装备": [], "未装备": {rank: [] for rank in EQUIPMENT_RANK_ORDER}},
        "防具": {"已装备": [], "未装备": {rank: [] for rank in EQUIPMENT_RANK_ORDER}},
    }

    skill_types = {
        "功法": [],
        "神通": [],
        "辅修功法": [],
        "身法": [],
        "瞳术": []
    }
    
    l_shenwu_msg = []
    l_xiulianitem_msg = []
    l_special_msg = []
    l_ldl_msg = []
    l_libao_msg = []
    
    for user_back, item_info in _backpack_items(user_backs, keyword):
        
        if user_back['goods_type'] == "装备":
            is_equipped = check_equipment_use_msg(
                user_id, user_back['goods_id'], back_item=user_back
            )
            equip_data = {
                'id': user_back['goods_id'],
                'name': item_info['name'],
                'level': item_info['level'],
                'num': user_back['goods_num'],
                'bind_num': user_back['bind_num'],
                'is_use': is_equipped
            }
            
            if item_info['item_type'] in ["法器", "防具"]:
                equip_type = item_info['item_type']
                if is_equipped:
                    equipment_types[equip_type]["已装备"].append(equip_data)
                else:
                    level = item_info['level']
                    for rank in EQUIPMENT_RANK_ORDER:
                        if rank in level:
                            equipment_types[equip_type]["未装备"][rank].append(equip_data)
                            break
        
        elif user_back['goods_type'] == "技能":
            skill_type = item_info['item_type']
            if skill_type in skill_types:
                level = item_info['level']
                skill_rank_index = len(SKILL_RANK_ORDER)
                for i, rank in enumerate(SKILL_RANK_ORDER):
                    if rank in level:
                        skill_rank_index = i
                        break
                
                skill_types[skill_type].append({
                    'id': user_back['goods_id'],
                    'name': item_info['name'],
                    'type': skill_type,
                    'level': level,
                    'num': user_back['goods_num'],
                    'bind_num': user_back['bind_num'],
                    'rank_index': skill_rank_index
                })
        
        elif user_back['goods_type'] == "神物":
            l_shenwu_msg = get_shenwu_msg(l_shenwu_msg, user_back['goods_id'], user_back['goods_num'], user_back['bind_num'])
        elif user_back['goods_type'] == "聚灵旗":
            l_xiulianitem_msg = get_jlq_msg(l_xiulianitem_msg, user_back['goods_id'], user_back['goods_num'], user_back['bind_num'])
        elif user_back['goods_type'] == "特殊道具":
            l_special_msg = get_special_msg(l_special_msg, user_back['goods_id'], user_back['goods_num'], user_back['bind_num'])
        elif user_back['goods_type'] == "炼丹炉":
            l_ldl_msg = get_ldl_msg(l_ldl_msg, user_back['goods_id'], user_back['goods_num'], user_back['bind_num'])
        elif user_back['goods_type'] == "礼包":
            l_libao_msg = get_libao_msg(l_libao_msg, user_back['goods_id'], user_back['goods_num'], user_back['bind_num'])
    
    has_equipment = any(
        equipment_types[e]["已装备"] or any(equipment_types[e]["未装备"].values())
        for e in ["法器", "防具"]
    )
    
    if has_equipment:
        for equip_type in ["法器", "防具"]:
            has_this_type = equipment_types[equip_type]["已装备"] or any(equipment_types[equip_type]["未装备"].values())
            if not has_this_type:
                continue
                
            l_msg.append(f"☆------{equip_type}------☆")
            
            for equip in equipment_types[equip_type]["已装备"]:
                msg = f"{equip['level']}-{equip['name']}\n"
                msg += f"拥有数量：{equip['num']}，绑定数量：{equip['bind_num']}\n※已装备※"
                l_msg.append(msg)
            
            for rank in EQUIPMENT_RANK_ORDER:
                for equip in equipment_types[equip_type]["未装备"].get(rank, []):
                    msg = f"{equip['level']}-{equip['name']}\n"
                    msg += f"拥有数量：{equip['num']}，绑定数量：{equip['bind_num']}"
                    l_msg.append(msg)
    
    has_skills = any(skill_types.values())
    if has_skills:
        for skill_type in ["功法", "神通", "辅修功法", "身法", "瞳术"]:
            skills = skill_types[skill_type]
            if skills:
                skills.sort(key=lambda x: x['rank_index'])
                l_msg.append(f"☆------{skill_type}------☆")
                for skill in skills:
                    msg = f"{skill['level']}-{skill['name']}\n"
                    msg += f"拥有数量：{skill['num']}，绑定数量：{skill['bind_num']}"
                    l_msg.append(msg)
    
    if l_shenwu_msg:
        l_msg.append("☆------神物------☆")
        l_msg.extend(l_shenwu_msg)
    if l_xiulianitem_msg:
        l_msg.append("☆------聚灵旗------☆")
        l_msg.extend(l_xiulianitem_msg)
    if l_special_msg:
        l_msg.append("☆------特殊道具------☆")
        l_msg.extend(l_special_msg)
    if l_ldl_msg:
        l_msg.append("☆------炼丹炉------☆")
        l_msg.extend(l_ldl_msg)
    if l_libao_msg:
        l_msg.append("☆------礼包------☆")
        l_msg.extend(l_libao_msg)
    
    return l_msg

def get_user_equipment_msg(user_id, *, keyword=""):
    """
    获取背包内的所有装备及其详细信息
    """
    l_msg = []
    user_backs = read_backpack_rows(user_id, goods_types=("装备",))
    if not user_backs:
        return l_msg
    
    equipped_weapons = []
    unequipped_weapons = {rank: [] for rank in EQUIPMENT_RANK_ORDER}
    equipped_armors = []
    unequipped_armors = {rank: [] for rank in EQUIPMENT_RANK_ORDER}
    
    for user_back, item_info in _backpack_items(user_backs, keyword):
        if user_back['goods_type'] == "装备":
            is_equipped = check_equipment_use_msg(
                user_id, user_back['goods_id'], back_item=user_back
            )
            equip_data = {
                'id': user_back['goods_id'],
                'info': item_info,
                'num': user_back['goods_num'],
                'bind_num': user_back['bind_num'],
                'is_use': is_equipped
            }
            
            if item_info['item_type'] == "法器":
                if is_equipped:
                    equipped_weapons.append(equip_data)
                else:
                    level = item_info['level']
                    for rank in EQUIPMENT_RANK_ORDER:
                        if rank in level:
                            unequipped_weapons[rank].append(equip_data)
                            break
            elif item_info['item_type'] == "防具":
                if is_equipped:
                    equipped_armors.append(equip_data)
                else:
                    level = item_info['level']
                    for rank in EQUIPMENT_RANK_ORDER:
                        if rank in level:
                            unequipped_armors[rank].append(equip_data)
                            break
    
    if equipped_weapons or any(unequipped_weapons.values()):
        l_msg.append("☆------法器------☆")
        for weapon in equipped_weapons:
            msg = get_weapon_info_msg(weapon['id'], weapon['info'])
            msg += f"\n拥有数量: {weapon['num']} (绑定: {weapon['bind_num']})\n※已装备※"
            l_msg.append(msg)
        for rank in EQUIPMENT_RANK_ORDER:
            for weapon in unequipped_weapons[rank]:
                msg = get_weapon_info_msg(weapon['id'], weapon['info'])
                msg += f"\n拥有数量: {weapon['num']} (绑定: {weapon['bind_num']})"
                l_msg.append(msg)
    
    if equipped_armors or any(unequipped_armors.values()):
        l_msg.append("☆------防具------☆")
        for armor in equipped_armors:
            msg = get_armor_info_msg(armor['id'], armor['info'])
            msg += f"\n拥有数量: {armor['num']} (绑定: {armor['bind_num']})\n※已装备※"
            l_msg.append(msg)
        for rank in EQUIPMENT_RANK_ORDER:
            for armor in unequipped_armors[rank]:
                msg = get_armor_info_msg(armor['id'], armor['info'])
                msg += f"\n拥有数量: {armor['num']} (绑定: {armor['bind_num']})"
                l_msg.append(msg)
    
    return l_msg


def get_user_danyao_back_msg(user_id, *, keyword=""):
    """
    获取丹药背包信息
    按丹药类型分类展示：
    - 气血回复丹药
    - 全状态回复丹药
    - 突破丹药
    - 大境界突破丹药
    - 永久攻击丹药
    - 经验增加丹药
    - 其他丹药
    """
    l_msg = []
    user_backs = read_backpack_rows(user_id, goods_types=("丹药",))
    if not user_backs:
        return l_msg

    danyao_type_map = {
        "hp": "气血回复丹药",
        "stamina": "体力回复丹药",
        "all": "全状态回复丹药",
        "level_up_rate": "突破丹药",
        "level_up_big": "大境界突破丹药",
        "atk_buff": "永久攻击丹药",
        "exp_up": "经验增加丹药",
        "level_up": "突破辅助丹药",
    }

    sorted_danyao = {
        "气血回复丹药": [],
        "体力回复丹药": [],
        "全状态回复丹药": [],
        "突破丹药": [],
        "大境界突破丹药": [],
        "永久攻击丹药": [],
        "经验增加丹药": [],
        "突破辅助丹药": [],
        "其他丹药": []
    }

    for user_back, item_info in _backpack_items(user_backs, keyword):
        if user_back['goods_type'] == "丹药":
            if not item_info:
                continue

            buff_type = item_info.get("buff_type", "")
            category = danyao_type_map.get(buff_type, "其他丹药")

            sorted_danyao[category].append({
                'id': user_back['goods_id'],
                'name': item_info['name'],
                'level': item_info.get('level', ''),
                'num': user_back['goods_num'],
                'bind_num': user_back['bind_num'],
                'desc': item_info.get('desc', '')
            })

    for category, danyao_list in sorted_danyao.items():
        if danyao_list:
            l_msg.append(f"☆------{category}------☆")
            for danyao in danyao_list:
                msg = f"名字：{danyao['name']}\n"
                if danyao['level']:
                    msg += f"品级：{danyao['level']}\n"
                msg += f"ID：{danyao['id']}\n"
                msg += f"拥有数量：{danyao['num']}，绑定数量：{danyao['bind_num']}"
                l_msg.append(msg)

    return l_msg


def get_user_yaocai_back_msg(user_id, *, keyword=""):
    """
    获取药材背包信息
    """
    l_msg = []
    user_backs = read_backpack_rows(user_id, goods_types=("药材",))
    if not user_backs:
        return l_msg
    
    sorted_yaocai = {k: [] for k in YAOCAI_RANK_ORDER}
    
    for user_back, item_info in _backpack_items(user_backs, keyword):
        if user_back['goods_type'] == "药材":
            level = item_info['level']
            if level in sorted_yaocai:
                sorted_yaocai[level].append({
                    'id': user_back['goods_id'],
                    'name': item_info['name'],
                    'num': user_back['goods_num'],
                    'bind_num': user_back['bind_num']
                })
    
    for level in YAOCAI_RANK_ORDER:
        yaocai_list = sorted_yaocai[level]
        if yaocai_list:
            l_msg.append(f"☆------{level}------☆")
            for yaocai in yaocai_list:
                msg = f"名字：{yaocai['name']}\n"
                msg += f"ID：{yaocai['id']}\n"
                msg += f"拥有数量：{yaocai['num']}，绑定数量：{yaocai['bind_num']}"
                l_msg.append(msg)
    
    return l_msg

def get_user_yaocai_detail_back_msg(user_id, *, keyword=""):
    """
    获取药材背包详细信息
    """
    l_msg = []
    user_backs = read_backpack_rows(user_id, goods_types=("药材",))
    if not user_backs:
        return l_msg
    
    sorted_yaocai = {k: [] for k in YAOCAI_RANK_ORDER}
    
    for user_back, item_info in _backpack_items(user_backs, keyword):
        if user_back['goods_type'] == "药材":
            level = item_info['level']
            if level in sorted_yaocai:
                yaocai_detail = {
                    'id': user_back['goods_id'],
                    'name': item_info['name'],
                    'num': user_back['goods_num'],
                    'bind_num': user_back['bind_num'],
                    'info': get_yaocai_info_msg(user_back['goods_id'], item_info)
                }
                sorted_yaocai[level].append(yaocai_detail)
    
    for level in YAOCAI_RANK_ORDER:
        yaocai_list = sorted_yaocai[level]
        if yaocai_list:
            l_msg.append(f"☆------{level}------☆")
            for yaocai in yaocai_list:
                msg = f"{yaocai['info']}\n"
                msg += f"拥有数量：{yaocai['num']}，绑定数量：{yaocai['bind_num']}"
                l_msg.append(msg)
    
    return l_msg

def get_libao_msg(l_msg, goods_id, goods_num, bind_num):
    """
    获取背包内的礼包信息
    """
    item_info = items.get_data_by_item_id(goods_id)
    msg = f"名字：{item_info['name']}\n"
    msg += f"拥有数量：{goods_num}，绑定数量：{bind_num}"
    l_msg.append(msg)
    return l_msg


def get_yaocai_msg(l_msg, goods_id, goods_num, bind_num):
    """
    获取背包内的药材信息
    """
    item_info = items.get_data_by_item_id(goods_id)
    msg = f"ID：{goods_id}\n"
    msg += f"名字：{item_info['name']}\n"
    msg += f"品级：{item_info['level']}"
    msg += f"\n拥有数量:{goods_num}，绑定数量:{bind_num}"
    l_msg.append(msg)
    return l_msg


def get_jlq_msg(l_msg, goods_id, goods_num, bind_num):
    """
    获取背包内的修炼物品信息，聚灵旗
    """
    item_info = items.get_data_by_item_id(goods_id)
    msg = f"名字：{item_info['name']}\n"
    msg += f"效果：{item_info['desc']}"
    msg += f"\n拥有数量:{goods_num}，绑定数量:{bind_num}"
    l_msg.append(msg)
    return l_msg


def get_ldl_msg(l_msg, goods_id, goods_num, bind_num):
    """
    获取背包内的炼丹炉信息
    """
    item_info = items.get_data_by_item_id(goods_id)
    msg = f"名字：{item_info['name']}\n"
    msg += f"效果：{item_info['desc']}"
    msg += f"\n拥有数量:{goods_num}，绑定数量:{bind_num}"
    l_msg.append(msg)
    return l_msg


def get_yaocai_info(yaocai_info):
    """
    获取药材信息
    """
    msg =  f"主药 {YAOCAIINFOMSG[str(yaocai_info['主药']['type'])]}"
    msg += f"{yaocai_info['主药']['power']}"
    msg += f" {YAOCAIINFOMSG[str(sign(yaocai_info['主药']['h_a_c']))]}"
    msg += f"{abs(yaocai_info['主药']['h_a_c']) or ''}\n"
    msg += f"药引 {YAOCAIINFOMSG[str(yaocai_info['药引']['type'])]}"
    msg += f"{yaocai_info['药引']['power']}"
    msg += f" {YAOCAIINFOMSG[str(sign(yaocai_info['药引']['h_a_c']))]}"
    msg += f"{abs(yaocai_info['药引']['h_a_c']) or ''}\n"
    msg += f"辅药 {YAOCAIINFOMSG[str(yaocai_info['辅药']['type'])]}"
    msg += f"{yaocai_info['辅药']['power']}"

    return msg

def get_skill_msg(l_msg, goods_id, goods_num, bind_num):
    """
    获取背包内的技能信息
    """
    item_info = items.get_data_by_item_id(goods_id)
    msg = ""
    if item_info['item_type'] == '神通':
        msg = f"{item_info['level']}神通-{item_info['name']}:"
    elif item_info['item_type'] == '功法':
        msg = f"{item_info['level']}功法-"
        msg += f"{item_info['name']}"
    elif item_info['item_type'] == '辅修功法':#辅修功法12
        msg = f"{item_info['level']}辅修功法-"
        msg += f"{item_info['name']}"
    elif item_info['item_type'] == '身法':
        msg = f"{item_info['level']}身法-"
        msg += f"{item_info['name']}"
    elif item_info['item_type'] == '瞳术':
        msg = f"{item_info['level']}瞳术-"
        msg += f"{item_info['name']}"
    msg += f"\n拥有数量:{goods_num}，绑定数量:{bind_num}"
    l_msg.append(msg)
    return l_msg


def get_elixir_msg(l_msg, goods_id, goods_num, bind_num):
    """
    获取背包内的丹药信息
    """
    item_info = items.get_data_by_item_id(goods_id)
    msg = f"名字：{item_info['name']}"
    msg += f"\n拥有数量：{goods_num}，绑定数量：{bind_num}"
    l_msg.append(msg)
    return l_msg

def get_shenwu_msg(l_msg, goods_id, goods_num, bind_num):
    """
    获取背包内的神物信息
    """
    item_info = items.get_data_by_item_id(goods_id)
    try:
        desc = item_info['desc']
    except KeyError:
        desc = "十分神秘的东西，谁也不知道它的作用"
    
    msg = f"名字：{item_info['name']}\n"
    msg += f"拥有数量：{goods_num}，绑定数量：{bind_num}"
    l_msg.append(msg)
    return l_msg

def get_special_msg(l_msg, goods_id, goods_num, bind_num):
    """
    获取背包内的特殊道具
    """
    item_info = items.get_data_by_item_id(goods_id)
    try:
        desc = item_info['desc']
    except KeyError:
        desc = "十分神秘的东西，谁也不知道它的作用"
    
    msg = f"名字：{item_info['name']}\n"
    msg += f"拥有数量：{goods_num}，绑定数量：{bind_num}"
    l_msg.append(msg)
    return l_msg


def get_accessory_info_msg(accessory_info):
    """获取静态饰品模板的效果说明。"""
    return (
        f"name：{accessory_info.get('name', '未知饰品')}\n"
        f"desc：{accessory_info.get('desc', '暂无介绍')}\n"
        f"set_type：{accessory_info.get('set_type', '未知套装')}\n"
        f"part：{accessory_info.get('part', '未知部位')}"
    )

def get_item_msg(goods_id, user_id=None, *, user_info=_UNREAD, goods_total=_UNREAD):
    """
    获取单个物品的消息
    """
    item_info = items.get_data_by_item_id(goods_id)
    if item_info['item_type'] == '饰品':
        return get_accessory_info_msg(item_info)

    if user_info is _UNREAD:
        user_info = _sql_message().get_user_info_with_id(user_id) if user_id else None
    required_rank_name, _ = get_required_rank_name(item_info, user_info)
    goods_max_num = 0
    if item_info['type'] != '丹药' and item_info['item_type'] in _GLOBAL_HOLDING_TYPES:
        goods_max_num = _sql_message().goods_max_num(goods_id) if goods_total is _UNREAD else goods_total
    msg = ''
    if item_info['type'] == '丹药':
        msg = f"名字：{item_info['name']}\n"
        msg += f"效果：{item_info['desc']}"
        if item_info['buff_type'] == 'level_up_big':
            back = _sql_message().get_item_by_good_id_and_user_id(user_id, goods_id)
            goods_all_num = back['all_num'] if back is not None else 0
            rank = item_info.get('境界', '')
            msg += f"\n境界：{rank}\n耐药性：{goods_all_num}/{item_info['all_num']}"
    elif item_info['item_type'] == '神物':
        msg = f"名字：{item_info['name']}\n"
        msg += f"境界：{item_info['境界']}\n全服持有：{number_to(goods_max_num)} 个\n效果：{item_info['desc']}"
        if item_info.get("buff_type") == "tianti_hp_time":
            msg += f"\n炼体结算时间：{int(item_info.get('tianti_settle_minutes', 0) or 0)}分钟"
        else:
            msg += f"\n增加{number_to(item_info['buff'])}修为"
    elif item_info['item_type'] == '神通':
        msg += f"神通名字：{item_info['name']}\n"
        msg += f"品阶：{item_info['level']}\n"
        msg += f"境界：{required_rank_name}\n全服持有：{number_to(goods_max_num)} 个\n效果：{get_sec_msg(item_info)}\n{item_info['desc']}"
    elif item_info['item_type'] == '身法':
        msg += f"身法名字：{item_info['name']}\n"
        msg += f"品阶：{item_info['level']}\n"
        msg += f"境界：{required_rank_name}\n全服持有：{number_to(goods_max_num)} 个\n效果：{get_effect_info_msg(goods_id)[1]}\n{item_info['desc']}"
    elif item_info['item_type'] == '瞳术':
        msg += f"瞳术名字：{item_info['name']}\n"
        msg += f"品阶：{item_info['level']}\n"
        msg += f"境界：{required_rank_name}\n全服持有：{number_to(goods_max_num)} 个\n效果：{get_effect_info_msg(goods_id)[1]}\n{item_info['desc']}"
    elif item_info['item_type'] == '功法':
        msg += f"功法名字：{item_info['name']}\n"
        msg += f"品阶：{item_info['level']}\n"
        if str(item_info['desc']) != "":
            item_info['desc'] = f"\n{item_info['desc']}"
        msg += f"境界：{required_rank_name}\n全服持有：{number_to(goods_max_num)} 个\n效果：{get_main_info_msg(goods_id)[1]}\n{item_info['desc']}"
    elif item_info['item_type'] == '辅修功法':  # 辅修功法
        msg += f"辅修名字：{item_info['name']}\n"
        msg += f"品阶：{item_info['level']}\n"
        if str(item_info['desc']) != "":
            item_info['desc'] = f"\n{item_info['desc']}"
        msg += f"境界：{required_rank_name}\n全服持有：{number_to(goods_max_num)} 个\n效果：{get_sub_info_msg(goods_id)[1]}\n{item_info['desc']}"
    elif item_info['item_type'] == '防具':
        msg = get_armor_info_msg(goods_id, item_info)
        msg += f"\n境界：{required_rank_name}\n全服持有：{number_to(goods_max_num)} 个"
    elif item_info['item_type'] == '法器':
        msg = get_weapon_info_msg(goods_id, item_info)
        msg += f"\n境界：{required_rank_name}\n全服持有：{number_to(goods_max_num)} 个"
    elif item_info['item_type'] == "药材":
        msg = get_yaocai_info_msg(goods_id, item_info)
    elif item_info['item_type'] == "聚灵旗":
        msg = f"名字：{item_info['name']}\n"
        msg += f"效果：{item_info['desc']}\n修炼速度：{item_info['修炼速度'] * 100}%\n药材速度：{item_info['药材速度'] * 100}%"
    elif item_info['type'] == '特殊道具':
        msg = f"名字：{item_info['name']}\n"
        msg += f"描述：{item_info['desc']}"
    elif item_info['item_type'] == "炼丹炉":
        msg = f"名字：{item_info['name']}\n"
        msg += f"效果：{item_info['desc']}"
    elif item_info['item_type'] == "礼包":
        msg = f"名字：{item_info['name']}\n"
        msg += f"包含：{item_info['desc']}"
    else:
        msg = '不支持的物品'

    return msg


def get_item_msg_rank(goods_id):
    """
    获取单个物品的rank
    """
    item_info = items.get_data_by_item_id(goods_id)
    if item_info['type'] == '丹药':
        msg = item_info['rank']
    elif item_info['item_type'] == '神通':
        msg = item_info['rank']
    elif item_info['item_type'] == '功法':
        msg = item_info['rank']
    elif item_info['item_type'] == '辅修功法':
        msg = item_info['rank']
    elif item_info['item_type'] == '防具':
        msg = item_info['rank']
    elif item_info['item_type'] == '法器':
        msg = item_info['rank']
    elif item_info['item_type'] == "药材":
        msg = item_info['rank']
    elif item_info['item_type'] == "聚灵旗":
        msg = item_info['rank']
    elif item_info['item_type'] == "炼丹炉":
        msg = item_info['rank']      
    elif item_info['item_type'] == "礼包":
        msg = "54"
    elif item_info['item_type'] == "特殊道具":
        msg = "54"
    else:
        msg = 520
    return int(msg)


def get_yaocai_info_msg(goods_id, item_info):
    msg = f"名字：{item_info['name']}\n"
    msg += f"品级：{item_info['level']}\n"
    msg += get_yaocai_info(item_info)
    return msg


def check_use_elixir(user_id, goods_id, num, operation_id=None, *, user_info=_UNREAD):
    if user_info is _UNREAD:
        user_info = _sql_message().get_user_info_with_id(user_id)
    user_rank = convert_rank(user_info['level'])[0]
    goods_info = items.get_data_by_item_id(goods_id)
    goods_rank = goods_info['rank'] + ADDED_RANKS - 2
    goods_name = goods_info['name']
    back = _sql_message().get_item_by_good_id_and_user_id(user_id, goods_id)
    if not back or int(back.get('goods_num', 0) or 0) <= 0:
        return f"背包中没有足够的 {goods_name} ！"
    goods_all_num = int(back.get('all_num', 0) or 0) # 数据库里的使用数量
    remaining_limit = goods_info['all_num'] - goods_all_num  # 剩余可用数量

    if goods_info['buff_type'] == "level_up_rate":  # 增加突破概率的丹药
        level_up_rate = False
        if goods_id in [15151, 15152, 15153]:  # 太清玉液丹等
            if num > remaining_limit:
                num = remaining_limit
                msg = f"道友使用的数量超过了耐药性上限呢，仅使用了{num}颗！"
            level_up_rate = True
        elif goods_rank < user_rank:  # 最低使用限制
            msg = f"丹药：{goods_name}的最低使用境界为{goods_info['境界']}，道友不满足使用条件"
        elif goods_rank - user_rank > 10:  # 最高使用限制
            msg = f"道友当前境界为：{user_info['level']}，丹药：{goods_name}已不能满足道友，请寻找适合道友的丹药吧！"
        else:  # 检查完毕
            level_up_rate = True
        if level_up_rate:
            result = _breakthrough_rate_item_application().apply(
                operation_id or f"elixir-rate:{user_id}:{goods_id}:{datetime.now().timestamp()}",
                user_id,
                goods_id,
                num,
                goods_info['buff'] * num,
            )
            msg = (
                f"道友成功使用丹药：{goods_name}{result.quantity}颗，"
                f"下一次突破的成功概率提高{result.rate_gain}%!"
                if result.succeeded
                else _item_use_fail_msg(result, kind="丹药")
            )

    elif goods_info['buff_type'] == "level_up_big":  # 增加大境界突破概率的丹药
        if goods_rank != user_rank:  # 使用限制
            msg = f"丹药：{goods_name}的使用境界为{goods_info['境界']}，道友不满足使用条件！"
        else:
            if goods_all_num >= goods_info['all_num']:
                msg = f"道友使用的丹药：{goods_name}已经达到丹药的耐药性上限！已经无法使用该丹药了！"    
            else:
                if num > remaining_limit:
                    num = remaining_limit
                    msg = f"道友使用的数量超过了耐药性上限呢，仅使用了{num}颗！"
                else:
                    msg = f"道友成功使用丹药：{goods_name}{num}颗, 下一次突破的成功概率提高{goods_info['buff'] * num}%!"

                result = _breakthrough_rate_item_application().apply(
                    operation_id or f"elixir-rate:{user_id}:{goods_id}:{datetime.now().timestamp()}",
                    user_id,
                    goods_id,
                    num,
                    goods_info['buff'] * num,
                )
                if not result.succeeded:
                    msg = _item_use_fail_msg(result, kind="丹药")

    elif goods_info['buff_type'] == "hp":  # 回复状态的丹药
        if user_info['root'] == "凡人":
            user_max_hp = int(user_info['exp'] / 2)
            user_max_mp = int(user_info['exp'])
            if user_info['hp'] == user_max_hp and user_info['mp'] == user_max_mp:
                msg = f"道友的状态是满的，用不了哦！"
            else:
                buff = goods_info['buff']
                buff = round((0.016 * user_rank + 0.104) * buff , 2)
                recover_hp = int(buff * user_max_hp * num)
                recover_mp = int(buff * user_max_mp * num)
                if user_info['hp'] + recover_hp > user_max_hp:
                    new_hp = user_max_hp  # 超过最大
                else:
                    new_hp = user_info['hp'] + recover_hp
                if user_info['mp'] + recover_mp > user_max_mp:
                    new_mp = user_max_mp
                else:
                    new_mp = user_info['mp'] + recover_mp
                result = _recovery_item_application().apply(
                    operation_id or f"elixir-recovery:{user_id}:{goods_id}:{datetime.now().timestamp()}",
                    user_id,
                    goods_id,
                    num,
                    mode="hp_mp",
                    hp_gain=recover_hp,
                    mp_gain=recover_mp,
                )
                msg = (
                    f"道友成功使用丹药：{goods_name}{result.quantity}颗，经过境界转化状态恢复了{int(buff * 100 * result.quantity)}%!"
                    if result.succeeded
                else _item_use_fail_msg(result, kind="丹药")
                )
        else:
            if goods_rank < user_rank:  # 使用限制
                msg = f"丹药：{goods_name}的使用境界为{goods_info['境界']}以上，道友不满足使用条件！"
            else:
                user_max_hp = int(user_info['exp'] / 2)
                user_max_mp = int(user_info['exp'])
                if user_info['hp'] == user_max_hp and user_info['mp'] == user_max_mp:
                    msg = f"道友的状态是满的，用不了哦！"
                else:
                    buff = goods_info['buff']
                    buff = round((0.016 * user_rank + 0.104) * buff , 2)
                    recover_hp = int(buff * user_max_hp * num)
                    recover_mp = int(buff * user_max_mp * num)
                    if user_info['hp'] + recover_hp > user_max_hp:
                        new_hp = user_max_hp  # 超过最大
                    else:
                        new_hp = user_info['hp'] + recover_hp
                    if user_info['mp'] + recover_mp > user_max_mp:
                        new_mp = user_max_mp
                    else:
                        new_mp = user_info['mp'] + recover_mp
                    result = _recovery_item_application().apply(
                        operation_id or f"elixir-recovery:{user_id}:{goods_id}:{datetime.now().timestamp()}",
                        user_id,
                        goods_id,
                        num,
                        mode="hp_mp",
                        hp_gain=recover_hp,
                        mp_gain=recover_mp,
                    )
                    msg = (
                        f"道友成功使用丹药：{goods_name}{result.quantity}颗，经过境界转化状态恢复了{int(buff * 100 * result.quantity)}%!"
                        if result.succeeded
                else _item_use_fail_msg(result, kind="丹药")
                    )

    elif goods_info['buff_type'] == "stamina":  # 回复体力的丹药
        user_info = _sql_message().get_user_info_with_id(user_id) or user_info
        user_rank = convert_rank(user_info['level'])[0]
        max_stamina = int(XiuConfig().max_stamina)
        current_stamina = int(user_info.get('user_stamina') or 0)
        if current_stamina >= max_stamina:
            msg = f"道友的体力是满的，用不了哦！"
        elif user_info['root'] != "凡人" and goods_rank < user_rank:
            msg = f"丹药：{goods_name}的使用境界为{goods_info['境界']}以上，道友不满足使用条件！"
        else:
            recover_stamina = max(1, int(max_stamina * goods_info['buff'] * num))
            real_recover = min(recover_stamina, max_stamina - current_stamina)
            result = _recovery_item_application().apply(
                operation_id or f"elixir-recovery:{user_id}:{goods_id}:{datetime.now().timestamp()}",
                user_id,
                goods_id,
                num,
                mode="stamina",
                stamina_gain=recover_stamina,
                max_stamina=max_stamina,
            )
            msg = (
                f"道友成功使用丹药：{goods_name}{result.quantity}颗，"
                f"体力恢复{result.stamina_after - result.stamina_before}点，当前体力{result.stamina_after}/{max_stamina}！"
                if result.succeeded
                else _item_use_fail_msg(result, kind="丹药")
            )

    elif goods_info['buff_type'] == "all":  # 回满状态的丹药
        if user_info['root'] == "凡人":
            user_max_hp = int(user_info['exp'] / 2)
            user_max_mp = int(user_info['exp'])
            if user_info['hp'] == user_max_hp and user_info['mp'] == user_max_mp:
                msg = f"道友的状态是满的，用不了哦！"
            else:
                result = _recovery_item_application().apply(
                    operation_id or f"elixir-recovery:{user_id}:{goods_id}:{datetime.now().timestamp()}",
                    user_id,
                    goods_id,
                    1,
                    mode="full",
                )
                msg = (
                    f"道友成功使用丹药：{goods_name}{result.quantity}颗,状态已全部恢复!"
                    if result.succeeded
                else _item_use_fail_msg(result, kind="丹药")
                )
        else:
            if goods_rank < user_rank:  # 使用限制
                msg = f"丹药：{goods_name}的使用境界为{goods_info['境界']}以上，道友不满足使用条件！"
            else:
                user_max_hp = int(user_info['exp'] / 2)
                user_max_mp = int(user_info['exp'])
                if user_info['hp'] == user_max_hp and user_info['mp'] == user_max_mp:
                    msg = f"道友的状态是满的，用不了哦！"
                else:
                    result = _recovery_item_application().apply(
                        operation_id or f"elixir-recovery:{user_id}:{goods_id}:{datetime.now().timestamp()}",
                        user_id,
                        goods_id,
                        1,
                        mode="full",
                    )
                    msg = (
                        f"道友成功使用丹药：{goods_name}{result.quantity}颗,状态已全部恢复!"
                        if result.succeeded
                else _item_use_fail_msg(result, kind="丹药")
                    )

    elif goods_info['buff_type'] == "atk_buff":  # 永久加攻击buff的丹药
        if user_info['root'] == "凡人":
            buff = goods_info['buff'] * num
            result = _permanent_atk_item_application().apply(
                operation_id or f"elixir-atk:{user_id}:{goods_id}:{datetime.now().timestamp()}",
                user_id, goods_id, num, buff,
            )
            msg = (
                f"道友成功使用丹药：{goods_name}{result.quantity}颗，攻击力永久增加{result.atk_gain}点！"
                if result.succeeded
                else _item_use_fail_msg(result, kind="丹药")
            )
        else:
            if goods_rank < user_rank:  # 使用限制
                msg = f"丹药：{goods_name}的使用境界为{goods_info['境界']}以上，道友不满足使用条件！"
            else:
                buff = goods_info['buff'] * num
                result = _permanent_atk_item_application().apply(
                    operation_id or f"elixir-atk:{user_id}:{goods_id}:{datetime.now().timestamp()}",
                    user_id, goods_id, num, buff,
                )
                msg = (
                    f"道友成功使用丹药：{goods_name}{result.quantity}颗，攻击力永久增加{result.atk_gain}点！"
                    if result.succeeded
                else _item_use_fail_msg(result, kind="丹药")
                )

    elif goods_info['buff_type'] == "exp_up":  # 加固定经验值的丹药
        if goods_rank < user_rank:  # 使用限制
            msg = f"丹药：{goods_name}的使用境界为{goods_info['境界']}以上，道友不满足使用条件！"
        else:
            exp = goods_info['buff'] * num
            root_rate = _sql_message().get_root_rate(
                user_info['root_type'], user_id, root_level=user_info.get('root_level', 0)
            )
            level_spend = jsondata.level_data()[user_info['level']]["spend"]
            result = _cultivation_item_application().apply(
                operation_id or f"elixir-exp:{user_id}:{goods_id}:{datetime.now().timestamp()}",
                user_id,
                goods_id,
                num,
                exp,
                hp_gain=int(exp / 2),
                mp_gain=exp,
                atk_gain=int(exp / 10),
                power_multiplier=float(root_rate) * float(level_spend),
                track_usage=True,
            )
            msg = (
                f"道友成功使用丹药：{goods_name}{result.quantity}颗,修为增加{result.exp_gain}点！"
                if result.succeeded
                else _item_use_fail_msg(result, kind="丹药")
            )
    else:
        msg = f"该类型的丹药目前暂时不支持使用！"
    return msg


def get_use_jlq_msg(user_id, goods_id, operation_id=None, *, user_info=_UNREAD):
    """Use a blessed-spot flag through the feature-owned application."""
    if user_info is _UNREAD:
        user_info = _sql_message().get_user_info_with_id(user_id)
    if user_info['blessed_spot_flag'] == 0:
        return "道友还未拥有洞天福地，无法使用该物品"
    item_info = items.get_data_by_item_id(goods_id)
    user_buff_data = UserBuffDate(user_id).BuffInfo
    mix_elixir_info = get_player_info(user_id, "mix_elixir_info") or {}
    result = _blessed_flag_replace_application().replace(
        operation_id or f"blessed-flag:{user_id}:{goods_id}:{datetime.now().timestamp()}",
        user_id,
        goods_id,
        item_info['level'],
        item_info['药材速度'],
        expected_level=int(user_buff_data['blessed_spot']),
        expected_herb_speed=int(mix_elixir_info.get('药材速度', 0) or 0),
        expected_quantity=_sql_message().goods_num(user_id, goods_id),
    )
    if result.succeeded:
        return f"道友洞天福地的聚灵旗已经替换为：{item_info['name']}"
    if result.status == "downgrade":
        return "当前福地聚灵旗等级较高，无需降级"
    if result.status == "same_level":
        return "聚灵旗和福地聚灵旗等级相同，无需使用"
    if result.status == "blessed_spot_missing":
        return "道友还未拥有洞天福地，无法使用该物品"
    return _item_use_fail_msg(result, kind="聚灵旗")

PATH = Path(__file__).parent
FILEPATH = PATH / 'shop.json'
