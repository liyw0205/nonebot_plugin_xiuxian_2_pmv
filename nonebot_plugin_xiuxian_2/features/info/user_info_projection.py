from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Awaitable, Callable

from ...core.number_format import number_to
from ...infrastructure.database.number_binding import as_int_like


@dataclass(frozen=True)
class UserInfoReaders:
    profile: Callable[[str], dict | None]
    rank: Callable[[str], Awaitable[Any]]
    buff: Callable[[str], Any]
    attributes: Callable[..., dict]
    storage: Callable[[], Any]
    catalog: Any
    levels: Callable[[], list[str]]
    sect_name: Callable[[Any], str | None]
    partner: Callable[[str], dict]
    mentor: Callable[[str], dict]
    apprentices: Callable[[str, dict], list[str]]
    natal: Callable[[str], dict | None]
    title_display: Callable[..., str]
    record_view: Callable[[str], int]


_TITLE_ID_UNSET = object()


def _base_attributes_from_profile(user_info):
    """Build the attribute input from the profile already checked by the handler."""
    return {
        "user_id": user_info["user_id"],
        "nickname": user_info["user_name"],
        "level": user_info["level"],
        "exp": as_int_like(user_info.get("exp")),
        "stone": as_int_like(user_info.get("stone")),
        "base_hp": as_int_like(user_info.get("hp")),
        "base_mp": as_int_like(user_info.get("mp")),
        "base_atk": as_int_like(user_info.get("atk")),
        "atkpractice": as_int_like(user_info.get("atkpractice")),
        "hppractice": as_int_like(user_info.get("hppractice")),
        "mppractice": as_int_like(user_info.get("mppractice")),
    }


async def get_user_xiuxian_info(
    user_id,
    *,
    readers: UserInfoReaders,
    user_info=None,
    equipped_title_id=_TITLE_ID_UNSET,
    impart_provider=None,
):
    """获取用户修仙信息的公共函数。

    Command callers already load and validate the effective profile.
    Reuse that snapshot when it belongs to the same user;
    standalone callers keep the historical read-through behavior.
    """
    if user_info is None or str(user_info.get("user_id")) != str(user_id):
        user_info = readers.profile(user_id)
    user_name = user_info['user_name']

    user_num = user_info['id']
    rank = await readers.rank(user_id)
    user_rank = int(rank[0])
    user_stone = int(rank[1])

    if not user_name:
        user_name = f"无名氏(发送修仙改名+道号更新)"

    user_buff_data = readers.buff(user_id)

    # 统一属性口径；动态属性和信息展示共享本次命令的只读 Buff 快照。
    attribute_providers = {
        "buff_data_provider": user_buff_data,
        "base_provider": lambda _user_id: _base_attributes_from_profile(user_info),
    }
    if impart_provider is not None:
        attribute_providers["impart_provider"] = impart_provider
    final_attr = readers.attributes(user_id, **attribute_providers)
    final_atk = final_attr["final_atk"] if final_attr else user_info['atk']

    level_rate = readers.storage().get_root_rate(
        user_info['root_type'], user_id, root_level=user_info.get('root_level', 0)
    )
    realm_rate = readers.catalog.level_data()[user_info['level']]["spend"]
    level_rate_data = readers.catalog.level_rate_data()
    sect_id = user_info['sect_id']
    if sect_id:
        sectmsg = readers.sect_name(sect_id)
        sectmsg = sectmsg if sectmsg is not None else "宗门记录不存在"
        positions = readers.catalog.sect_config_data()
        position = user_info.get("sect_position")
        position_data = positions.get(str(position)) if position is not None else None
        sectzw = position_data.get("title") if isinstance(position_data, dict) else None
        sectzw = sectzw if sectzw is not None else "宗门职位未登记"
    else:
        sectmsg = f"无宗门"
        sectzw = f"无"

    list_all = len(readers.levels()) - 1
    now_index = readers.levels().index(user_info['level'])
    if list_all == now_index:
        exp_meg = f"位面至高"
    else:
        is_updata_level = readers.levels()[now_index + 1]
        need_exp = readers.storage().get_level_power(is_updata_level)
        get_exp = need_exp - user_info['exp']
        if get_exp > 0:
            exp_meg = f"还需{number_to(get_exp)}修为可突破！"
        else:
            exp_meg = f"可突破！"

    partner_data = readers.partner(user_id)
    mentor_data = readers.mentor(user_id)
    mentor_id = mentor_data.get("mentor_id")
    apprentice_ids = readers.apprentices(user_id, mentor_data)
    partner_user_id = partner_data.get("partner_id")
    relation_ids = [user for user in (partner_user_id, mentor_id) if user is not None]
    names = readers.storage().get_user_names_by_ids(relation_ids + apprentice_ids) if relation_ids or apprentice_ids else {}
    if not partner_data or partner_data.get('partner_id') is None:
        partner_info = "无"
    else:
        partner_user_id = partner_data["partner_id"]
        affection = partner_data["affection"]
        if affection >= 10000:
            affection_level = "💖 深情厚谊"
        elif affection >= 5000:
            affection_level = "💕 心有灵犀"
        elif affection >= 1000:
            affection_level = "💗 初识情愫"
        else:
            affection_level = "💓 缘分伊始"
        partner_info = f"{names[partner_user_id]} ({affection_level})" if partner_user_id in names else "无"

    if mentor_id:
        mentor_info = names[mentor_id] if mentor_id in names else "数据异常"
    else:
        mentor_info = "无"

    apprentice_names = []
    for apprentice_id in apprentice_ids:
        if apprentice_id in names:
            apprentice_names.append(names[apprentice_id])
    apprentice_info = "、".join(apprentice_names[:3]) if apprentice_names else "无"
    if len(apprentice_names) > 3:
        apprentice_info += f"等{len(apprentice_names)}人"
    relationship_info = f"道侣：{partner_info}；师父：{mentor_info}；徒弟：{apprentice_info}"

    user_main_buff_date = user_buff_data.get_user_main_buff_data()
    user_sub_buff_date = user_buff_data.get_user_sub_buff_data()
    user_sec_buff_date = user_buff_data.get_user_sec_buff_data()
    user_effect1_buff_date = user_buff_data.get_user_effect1_buff_data()
    user_effect2_buff_date = user_buff_data.get_user_effect2_buff_data()
    user_weapon_data = user_buff_data.get_user_weapon_data()
    user_armor_data = user_buff_data.get_user_armor_buff_data()

    main_buff_name = f"无"
    sub_buff_name = f"无"
    sec_buff_name = f"无"
    effect1_buff_buff_name = f"无"
    effect2_buff_buff_name = f"无"
    weapon_name = f"无"
    armor_name = f"无"

    if user_main_buff_date is not None:
        main_buff_name = f"{user_main_buff_date['name']}({user_main_buff_date['level']})"
    if user_sub_buff_date is not None:
        sub_buff_name = f"{user_sub_buff_date['name']}({user_sub_buff_date['level']})"
    if user_sec_buff_date is not None:
        sec_buff_name = f"{user_sec_buff_date['name']}({user_sec_buff_date['level']})"
    if user_effect1_buff_date is not None:
        effect1_buff_buff_name = f"{user_effect1_buff_date['name']}({user_effect1_buff_date['level']})"
    if user_effect2_buff_date is not None:
        effect2_buff_buff_name = f"{user_effect2_buff_date['name']}({user_effect2_buff_date['level']})"
    if user_weapon_data is not None:
        weapon_name = f"{user_weapon_data['name']}({user_weapon_data['level']})"
    if user_armor_data is not None:
        armor_name = f"{user_armor_data['name']}({user_armor_data['level']})"

    main_rate_buff = user_main_buff_date
    leveluprate = int(user_info['level_up_rate'])
    number = main_rate_buff["number"] if main_rate_buff is not None else 0

    natal_name_level = "无"
    natal_data = readers.natal(user_id)
    if natal_data is not None:
        natal_name_level = f"{natal_data.get('name', '未知法宝')} (Lv.{natal_data.get('level', 0)})"

    # ===== 获取称号信息 =====
    if equipped_title_id is _TITLE_ID_UNSET:
        title_name = readers.title_display(user_id)
    else:
        title_name = readers.title_display(user_id, title_id=equipped_title_id)

    DETAIL_MAP = {
        "ID": f"{user_id}",
        "道号": f"{user_name}",
        "称号": f"{title_name}" if title_name else "无",
        "境界": f"{user_info['level']}",
        "修为": f"{number_to(user_info['exp'])}",
        "灵石": f"{number_to(user_info['stone'])}",
        "战力": f"{number_to(int(user_info['exp'] * level_rate * realm_rate))}",
        "灵根": f"{user_info['root']}({user_info['root_type']}+{int(level_rate * 100)}%)",
        "突破状态": f"{exp_meg}概率：{level_rate_data[user_info['level']] + leveluprate + number}%",
        "修炼等级": f"攻修{user_info['atkpractice']}级，元血{user_info['hppractice']}级，灵海{user_info['mppractice']}级",
        "攻击力": f"{number_to(final_atk)}",
        "所在宗门": sectmsg,
        "宗门职位": sectzw,
        "主修功法": main_buff_name,
        "辅修功法": sub_buff_name,
        "副修神通": sec_buff_name,
        "身法": effect1_buff_buff_name,
        "瞳术": effect2_buff_buff_name,
        "法器": weapon_name,
        "防具": armor_name,
        "道侣": partner_info,
        "师父": mentor_info,
        "徒弟": apprentice_info,
        "关系": relationship_info,
        "本命法宝": natal_name_level,
        "注册位数": f"第{int(user_num)}人",
        "修为排行": f"第{int(user_rank)}位",
        "灵石排行": f"第{int(user_stone)}位",
    }

    title_line = f"\n称号: {title_name}" if title_name else ""

    text_msg = f"""
道号: {user_name}{title_line}
境界: {user_info['level']}
修为: {number_to(user_info['exp'])}
灵石: {number_to(user_info['stone'])}
战力: {number_to(int(user_info['exp'] * level_rate * realm_rate))}
灵根: {user_info['root']}({user_info['root_type']}+{int(level_rate * 100)}%)
突破状态: {exp_meg}概率：{level_rate_data[user_info['level']] + leveluprate + number}%
攻击力: {number_to(final_atk)}
攻修等级: {user_info['atkpractice']}级
元血等级: {user_info['hppractice']}级
灵海等级: {user_info['mppractice']}级
所在宗门: {sectmsg}
宗门职位: {sectzw}
主修功法: {main_buff_name}
辅修功法: {sub_buff_name}
副修神通: {sec_buff_name}
身法: {effect1_buff_buff_name}
瞳术: {effect2_buff_buff_name}
法器: {weapon_name}
防具: {armor_name}
关系：{relationship_info}
本命法宝: {natal_name_level}
注册位数: 第{int(user_num)}人
修为排行: 第{int(user_rank)}位
灵石排行: 第{int(user_stone)}位"""

    readers.record_view(user_id)
    return DETAIL_MAP, text_msg


__all__ = ["UserInfoReaders", "get_user_xiuxian_info"]
