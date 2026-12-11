from ....adapters.nonebot.matchers import on_command
from ....adapters.nonebot.event_bridge import (
    Bot,
    GROUP,
    Message,
    GroupMessageEvent,
    PrivateMessageEvent,
    is_channel_event,
    is_group_event,
)
from ....adapters.nonebot.player_checks import check_user
from ....adapters.nonebot.player_checks import get_user_profile
from ....adapters.nonebot.player_checks import get_player_attributes
from ....infrastructure.messaging.text_image import get_msg_pic
from ....adapters.nonebot.message_helpers import handle_send
from ....core.number_format import number_to
from ....adapters.nonebot.message_helpers import handle_pic_send
from ....adapters.nonebot.message_helpers import handle_pic_msg_send
from ....adapters.nonebot.player_checks import update_last_check_info_time
from ....infrastructure.database.number_binding import as_int_like
from ....adapters.nonebot.cooldown import assign_bot, Cooldown
from ....adapters.nonebot.command_guard import guard_command
from ....infrastructure.database.game_storage import XiuxianDateManage, OtherSet, UserBuffDate
from ....infrastructure.database.exact_rank_reader import run_exact_rank_read
from ....core.errors import DomainError
from ...impart.application import ImpartApplication
from ...sect.sect_info_repository import SectInfoSqlRepository
from ....paths import get_paths
from ....infrastructure.config.game_catalog import jsondata
from ..draw_user_info import draw_user_info_img, draw_user_info_img_with_default_bg
from ....infrastructure.config.main import XiuConfig
from ...buff.presentation.buff_commands import load_mentor, load_partner
from ...buff.partner_storage import get_display_apprentice_ids
from ....compatibility.framework import logger
from urllib.parse import quote

# 导入本命法宝数据管理类
from ...natal_treasure.natal_data import NatalTreasure # 新增：导入 NatalTreasure
# 称号
from ...title.title_data import (
    get_equipped_title_display, check_and_unlock_titles,
    get_user_equipped_title, get_title_by_id
)

xiuxian_message = on_command("我的修仙信息", aliases={"我的存档", "存档", "修仙信息"}, priority=23, block=True)
xiuxian_message_img = on_command("我的修仙信息图片版", aliases={"我的存档图片版", "存档图片版", "修仙信息图片版"}, priority=23, block=True)

_sql_message_instance = None
_TITLE_ID_UNSET = object()


def _sql_message():
    global _sql_message_instance
    if _sql_message_instance is None:
        _sql_message_instance = XiuxianDateManage()
    return _sql_message_instance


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


def _profile_impart_data(user_id):
    paths = get_paths()
    application = ImpartApplication(
        paths.game_db,
        impart_database=paths.impart_db,
        player_database=paths.player_db,
    )
    try:
        return application.state(str(user_id), ensure=False)
    except Exception as exc:
        logger.opt(exception=exc).error(
            "传承属性读取失败 subject=player_impart user_id={}", user_id
        )
        raise DomainError(
            "profile_impart_read_failed",
            "player impart attributes could not be read",
            {"reason": "profile_impart_read_failed", "subject": "player_impart"},
        ) from exc

async def get_user_xiuxian_info(
    user_id,
    *,
    user_info=None,
    equipped_title_id=_TITLE_ID_UNSET,
    impart_provider=None,
):
    """获取用户修仙信息的公共函数。

    Command handlers already load and validate the effective profile in
    ``check_user``. Reuse that snapshot when it belongs to the same user;
    standalone callers keep the historical read-through behavior.
    """
    if user_info is None or str(user_info.get("user_id")) != str(user_id):
        user_info = get_user_profile(user_id)
    user_name = user_info['user_name']

    user_num = user_info['id']
    rank = await run_exact_rank_read(_sql_message(), user_id)
    user_rank = int(rank[0])
    user_stone = int(rank[1])

    if not user_name:
        user_name = f"无名氏(发送修仙改名+道号更新)"

    user_buff_data = UserBuffDate(user_id, initialize_missing=False)

    # 统一属性口径；动态属性和信息展示共享本次命令的只读 Buff 快照。
    attribute_providers = {
        "buff_data_provider": user_buff_data,
        "base_provider": lambda _user_id: _base_attributes_from_profile(user_info),
    }
    if impart_provider is not None:
        attribute_providers["impart_provider"] = impart_provider
    final_attr = get_player_attributes(user_id, **attribute_providers)
    final_atk = final_attr["final_atk"] if final_attr else user_info['atk']

    level_rate = _sql_message().get_root_rate(
        user_info['root_type'], user_id, root_level=user_info.get('root_level', 0)
    )
    realm_rate = jsondata.level_data()[user_info['level']]["spend"]
    level_rate_data = jsondata.level_rate_data()
    sect_id = user_info['sect_id']
    if sect_id:
        sectmsg = SectInfoSqlRepository(get_paths().game_db).get_name_by_id(sect_id)
        sectmsg = sectmsg if sectmsg is not None else "宗门记录不存在"
        positions = jsondata.sect_config_data()
        position = user_info.get("sect_position")
        position_data = positions.get(str(position)) if position is not None else None
        sectzw = position_data.get("title") if isinstance(position_data, dict) else None
        sectzw = sectzw if sectzw is not None else "宗门职位未登记"
    else:
        sectmsg = f"无宗门"
        sectzw = f"无"

    list_all = len(OtherSet().level) - 1
    now_index = OtherSet().level.index(user_info['level'])
    if list_all == now_index:
        exp_meg = f"位面至高"
    else:
        is_updata_level = OtherSet().level[now_index + 1]
        need_exp = _sql_message().get_level_power(is_updata_level)
        get_exp = need_exp - user_info['exp']
        if get_exp > 0:
            exp_meg = f"还需{number_to(get_exp)}修为可突破！"
        else:
            exp_meg = f"可突破！"

    partner_data = load_partner(user_id)
    mentor_data = load_mentor(user_id)
    mentor_id = mentor_data.get("mentor_id")
    apprentice_ids = get_display_apprentice_ids(user_id, mentor_data)
    partner_user_id = partner_data.get("partner_id")
    relation_ids = [user for user in (partner_user_id, mentor_id) if user is not None]
    names = _sql_message().get_user_names_by_ids(relation_ids + apprentice_ids) if relation_ids or apprentice_ids else {}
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
    natal_data = NatalTreasure.read_existing_data(user_id)
    if natal_data is not None:
        natal_name_level = f"{natal_data.get('name', '未知法宝')} (Lv.{natal_data.get('level', 0)})"

    # ===== 获取称号信息 =====
    if equipped_title_id is _TITLE_ID_UNSET:
        title_name = get_equipped_title_display(user_id)
    else:
        title_name = get_equipped_title_display(user_id, title_id=equipped_title_id)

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

    update_last_check_info_time(user_id)
    return DETAIL_MAP, text_msg

@xiuxian_message.handle(parameterless=[Cooldown(cd_time=0)])
@guard_command(
    "我的修仙信息",
    known_rejections=(
        "profile_read_failed",
        "profile_impart_read_failed",
        "natal_treasure_read_failed",
    ),
)
async def xiuxian_message_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    """普通文本版修仙信息"""
    from urllib.parse import quote

    bot, send_group_id = await assign_bot(bot=bot, event=event)

    isUser, user_info, msg = check_user(event, raise_profile_errors=True)
    if not isUser:
        await handle_send(bot, event, msg, md_type="我要修仙")
        await xiuxian_message.finish()

    title_id = get_user_equipped_title(user_info["user_id"])
    detail_map, text_msg = await get_user_xiuxian_info(
        user_info["user_id"],
        user_info=user_info,
        equipped_title_id=title_id,
        impart_provider=_profile_impart_data,
    )

    if XiuConfig().user_info_image:
        await _send_user_info_image(bot, event, user_info["user_id"], detail_map)
        await xiuxian_message.finish()

    config = XiuConfig()
    is_channel = is_channel_event(event)

    def _md_cmd_link(text: str, command: str) -> str:
        """
        生成 QQ 原生 Markdown 蓝色点击命令。
        """
        text = str(text) if text is not None else " "
        command = str(command) if command is not None else " "

        # 防止显示文本破坏 Markdown 结构
        text = text.replace("[", "").replace("]", "")
        text = text.replace("\r", " ").replace("\n", " ")

        # 中文、空格等需要编码
        command = quote(command, safe="")

        return f"[{text}](mqqapi://aio/inlinecmd?command={command}&enter=false&reply=false)"

    def _get_effect_name(value: str) -> str:
        """
        从装备/功法显示名中提取用于“查看效果”的名称。
        """
        value = str(value) if value is not None else "无"

        if not value or value == "无":
            return ""

        # 去掉括号内等级
        effect_name = value.split("(")[0].strip()
        return effect_name

    def _effect_link(value: str, command: str = "查看效果 {name}") -> str:
        value = str(value) if value is not None else "无"
    
        if not value or value == "无":
            return "无"
    
        effect_name = _get_effect_name(value)
        if not effect_name:
            return value
    
        click_command = command.format(name=effect_name)
    
        return _md_cmd_link(value, click_command)

    def _build_native_md_info() -> str:
        """
        构造“我的修仙信息”原生 Markdown。
        """
        user_name = detail_map.get("道号", "无名氏")
        title_name = detail_map.get("称号", "无")

        md_lines = []

        md_lines.extend([
            f"道号: {_md_cmd_link(user_name, '修仙改名')}",
        ])

        if title_name and title_name != "无":
            md_lines.append(f"称号: {title_name}")

        md_lines.extend([
            f"境界: {detail_map.get('境界', '无')}",
            f"修为: {_effect_link(detail_map.get('修为', '0'), '我的修为')}",
            f"灵石: {detail_map.get('灵石', '0')}",
            f"战力: {detail_map.get('战力', '0')}",
            f"灵根: {detail_map.get('灵根', '无')}",
            f"突破状态: {_effect_link(detail_map.get('突破状态', '无'), '突破')}",
            f"攻击力: {detail_map.get('攻击力', '0')}",
            f"修炼等级: {detail_map.get('修炼等级', '无')}",
            f"所在宗门: {_effect_link(detail_map.get('所在宗门', '无宗门'), '我的宗门')}",
            f"宗门职位: {detail_map.get('宗门职位', '无')}",
            f"主修功法: {_effect_link(detail_map.get('主修功法', '无'))}",
            f"辅修功法: {_effect_link(detail_map.get('辅修功法', '无'))}",
            f"副修神通: {_effect_link(detail_map.get('副修神通', '无'))}",
            f"身法: {_effect_link(detail_map.get('身法', '无'))}",
            f"瞳术: {_effect_link(detail_map.get('瞳术', '无'))}",
            f"法器: {_effect_link(detail_map.get('法器', '无'))}",
            f"防具: {_effect_link(detail_map.get('防具', '无'))}",
            f"关系: {_effect_link(detail_map.get('关系', '无'), '关系帮助')}",
            f"本命法宝: {_effect_link(detail_map.get('本命法宝', '无'), '我的本命法宝')}",
            f"注册位数: {detail_map.get('注册位数', '无')}",
            f"修为排行: {detail_map.get('修为排行', '无')}",
            f"灵石排行: {detail_map.get('灵石排行', '无')}",
            "",
            "---",
            f"{_md_cmd_link('图片版', '我的修仙信息图片版')} | "
            f"{_md_cmd_link('我的修为', '我的修为')} | "
            f"{_md_cmd_link('我的状态', '我的状态')}"
        ])

        return "\r".join(md_lines)

    # 获取称号信息
    title_url = ""
    title_name = ""

    if title_id:
        title_data = get_title_by_id(title_id)
        if title_data:
            title_url = title_data.get("url", "")
            title_name = title_data.get("name", "")

    # ==================================================
    # 有称号图片
    # ==================================================
    if title_url and not config.markdown_status:
        sent_title_pic = False
        try:
            pic_text = f"称号：{title_name}\n{text_msg}"
            await handle_pic_msg_send(bot, event, title_url, pic_text)
            sent_title_pic = True
        except Exception as e:
            logger.warning(f"存档称号图文发送失败，降级普通文本: {e}")
        if sent_title_pic:
            await xiuxian_message.finish()

    if config.markdown_status and not config.markdown_id and not config.markdown_id2 and not is_channel:
        try:
            md_msg = _build_native_md_info()
            await handle_send(
                bot,
                event,
                md_msg,
                native_markdown=True,
                fallback_msg=text_msg,
                at_msg=False,
            )
        except Exception as e:
            logger.warning(f"我的修仙信息原生MD蓝字发送失败，降级普通文本: {e}")
        await xiuxian_message.finish()

    await handle_send(
        bot,
        event,
        text_msg,
        md_type="修仙信息",
        k1="图片版",
        v1="我的修仙信息图片版",
        k2="修为",
        v2="我的修为",
        k3="状态",
        v3="我的状态"
    )

    await xiuxian_message.finish()

@xiuxian_message_img.handle(parameterless=[Cooldown(cd_time=30)])
@guard_command(
    "我的修仙信息图片版",
    known_rejections=(
        "profile_read_failed",
        "profile_impart_read_failed",
        "natal_treasure_read_failed",
    ),
)
async def xiuxian_message_img_(bot: Bot, event: GroupMessageEvent | PrivateMessageEvent):
    """图片版修仙信息"""
    bot, send_group_id = await assign_bot(bot=bot, event=event)
    isUser, user_info, msg = check_user(event, raise_profile_errors=True)
    if not isUser:
        await handle_send(bot, event, msg, md_type="我要修仙")
        await xiuxian_message_img.finish()

    title_id = get_user_equipped_title(user_info["user_id"])
    detail_map, _ = await get_user_xiuxian_info(
        user_info['user_id'], user_info=user_info, equipped_title_id=title_id,
        impart_provider=_profile_impart_data,
    )
    await _send_user_info_image(bot, event, user_info["user_id"], detail_map)
    await xiuxian_message_img.finish()


async def _send_user_info_image(bot, event, user_id, detail_map):
    """Render the live projection already obtained by the calling handler."""
    equipped_title_name = detail_map.get("称号", "")
    if equipped_title_name == "无":
        equipped_title_name = ""
    
    if XiuConfig().xiuxian_info_img:
        img_res = await draw_user_info_img(user_id, detail_map)
    else:
        img_res = await draw_user_info_img_with_default_bg(user_id, detail_map)
    
    if equipped_title_name:
        sent_info_pic = False
        try:
            await handle_pic_msg_send(bot, event, img_res, f"称号：{equipped_title_name}")
            sent_info_pic = True
        except Exception as e:
            logger.warning(f"修仙信息图片版图文发送失败，降级纯图片: {e}")
        if sent_info_pic:
            return

    await handle_pic_send(bot, event, img_res)
