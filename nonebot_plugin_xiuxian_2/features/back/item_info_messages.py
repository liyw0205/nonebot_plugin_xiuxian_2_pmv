try:
    import ujson as json
except ImportError:
    import json

from ...infrastructure.config.item_catalog import Items

items = Items()


def get_weapon_info_msg(weapon_id, weapon_info=None):
    """
    获取一个法器(武器)信息msg
    :param weapon_id:法器(武器)ID
    :param weapon_info:法器(武器)信息json,可不传
    :return 法器(武器)信息msg
    """
    msg = ''
    if weapon_info is None:
        weapon_info = items.get_data_by_item_id(weapon_id)
    parts = []
    if weapon_info.get('desc'):
        parts.append(str(weapon_info['desc']).strip('，,。！ '))
    if weapon_info['atk_buff'] != 0:
        parts.append(f"提升{int(weapon_info['atk_buff'] * 100)}%攻击力")
    if weapon_info['crit_buff'] != 0:
        parts.append(f"提升{int(weapon_info['crit_buff'] * 100)}%会心率")
    if weapon_info['critatk'] != 0:
        parts.append(f"提升{int(weapon_info['critatk'] * 100)}%会心伤害")
    if weapon_info['def_buff'] != 0:
        parts.append(f"{'提升' if weapon_info['def_buff'] > 0 else '降低'}{int(abs(weapon_info['def_buff']) * 100)}%减伤率")
    if weapon_info.get('speed', 0) != 0:
        parts.append(f"提升{int(weapon_info.get('speed', 0))}点速度")
    if weapon_info.get('speed_buff', 0) != 0:
        parts.append(f"提升{int(weapon_info.get('speed_buff', 0) * 100)}%速度")
    if weapon_info['mp_buff'] != 0:
        parts.append(f"降低真元消耗{int(weapon_info['mp_buff'] * 100)}%")
    if weapon_info.get('crit_damage_reduction', 0) != 0:
        parts.append(f"降低敌方会心伤害{int(weapon_info.get('crit_damage_reduction', 0) * 100)}%")
    if weapon_info['zw'] != 0:
        parts.append("装备专属武器时提升伤害")
    msg += f"名字：{weapon_info['name']}\n"
    msg += f"品阶：{weapon_info['level']}\n"
    msg += "效果：" + ("、".join(parts) if parts else "无特殊加成")
    return msg


def get_armor_info_msg(armor_id, armor_info=None):
    """
    获取一个法宝(防具)信息msg
    :param armor_id:法宝(防具)ID
    :param armor_info;法宝(防具)信息json,可不传
    :return 法宝(防具)信息msg
    """
    msg = ''
    if armor_info is None:
        armor_info = items.get_data_by_item_id(armor_id)
    parts = []
    if armor_info.get('desc'):
        parts.append(str(armor_info['desc']).strip('，,。！ '))
    if armor_info['def_buff'] != 0:
        parts.append(f"提升{int(armor_info['def_buff'] * 100)}%减伤率")
    if armor_info['atk_buff'] != 0:
        parts.append(f"提升{int(armor_info['atk_buff'] * 100)}%攻击力")
    if armor_info['crit_buff'] != 0:
        parts.append(f"提升{int(armor_info['crit_buff'] * 100)}%会心率")
    if armor_info.get('speed', 0) != 0:
        parts.append(f"提升{int(armor_info.get('speed', 0))}点速度")
    if armor_info.get('speed_buff', 0) != 0:
        parts.append(f"提升{int(armor_info.get('speed_buff', 0) * 100)}%速度")
    msg += f"名字：{armor_info['name']}\n"
    msg += f"品阶：{armor_info['level']}\n"
    msg += "效果：" + ("、".join(parts) if parts else "无特殊加成")
    return msg


def get_main_info_msg(id):
    """获取一个主功法信息msg（顿号/逗号分隔的非空属性列表，无前导标点）"""
    mainbuff = items.get_data_by_item_id(id)
    raw_parts = [
        f"提升{round(mainbuff['hpbuff'] * 100, 0)}%气血" if mainbuff['hpbuff'] != 0 else '',
        f"提升{round(mainbuff['mpbuff'] * 100, 0)}%真元" if mainbuff['mpbuff'] != 0 else '',
        f"提升{round(mainbuff['atkbuff'] * 100, 0)}%攻击力" if mainbuff['atkbuff'] != 0 else '',
        f"提升{round(mainbuff['ratebuff'] * 100, 0)}%修炼速度" if mainbuff['ratebuff'] != 0 else '',
        f"提升{round(mainbuff.get('speed', 0))}点战斗速度" if mainbuff.get('speed', 0) != 0 else '',
        f"提升{round(mainbuff.get('speed_buff', 0) * 100, 0)}%战斗速度" if mainbuff.get('speed_buff', 0) != 0 else '',
        f"提升{round(mainbuff['crit_buff'] * 100, 0)}%会心率" if mainbuff['crit_buff'] != 0 else '',
        f"{'提升' if mainbuff['def_buff'] > 0 else '降低'}{round(abs(mainbuff['def_buff']) * 100, 0)}%减伤率" if mainbuff['def_buff'] != 0 else '',
        f"增加炼丹产出{round(mainbuff['dan_buff'])}枚" if mainbuff['dan_buff'] != 0 else '',
        f"每枚丹药额外增加{round(mainbuff['dan_exp'])}炼丹经验" if mainbuff['dan_exp'] != 0 else '',
        f"提升药材收取数量{round(mainbuff['reap_buff'])}个" if mainbuff['reap_buff'] != 0 else '',
        f"突破失败{round(mainbuff['exp_buff'] * 100, 0)}%经验保护" if mainbuff['exp_buff'] != 0 else '',
        f"提升{round(mainbuff['critatk'] * 100, 0)}%会心伤害" if mainbuff['critatk'] != 0 else '',
        f"增加{round(mainbuff['two_buff'])}次双修次数" if mainbuff['two_buff'] != 0 else '',
        f"提升{round(mainbuff['number'])}%突破概率" if mainbuff['number'] != 0 else '',
        f"提升{round(mainbuff['clo_exp'] * 100, 0)}%闭关经验" if mainbuff['clo_exp'] != 0 else '',
        f"提升{round(mainbuff['clo_rs'] * 100, 0)}%闭关生命回复" if mainbuff['clo_rs'] != 0 else '',
        "战斗时随机获得一个战斗属性" if mainbuff['random_buff'] != 0 else '',
    ]
    parts = [p for p in raw_parts if p]
    if mainbuff['ew'] != 0:
        ew_name = items.get_data_by_item_id(mainbuff['ew'])
        parts.append(f"使用{ew_name['name']}时伤害增加50%")
    msg = "，".join(parts) if parts else "无"
    return mainbuff, msg


def get_sub_info_msg(id): #辅修功法8
    """获取辅修信息msg"""
    subbuff = items.get_data_by_item_id(id)
    parts = []
    bt = subbuff['buff_type']
    if bt in ('1', '2', '3', '4', '5', '6', '7', '15', '16'):
        label = {'1': '%攻击力', '2': '%暴击率', '3': '%暴击伤害', '4': '%每回合气血回复',
                 '5': '%每回合真元回复', '6': '%气血吸取', '7': '%真元吸取', '15': '%战斗速度'}.get(bt, '%战斗速度')
        if bt == '16':
            parts.append(f"降低对手{subbuff['buff']}%战斗速度")
        else:
            parts.append(f"提升{subbuff['buff']}{label}")
    elif bt == '8':
        parts.append(f"给对手造成{subbuff['buff']}%中毒")
    elif bt == '9':
        parts.append(f"提升{subbuff['buff']}%气血吸取")
        parts.append(f"提升{subbuff['buff2']}%真元吸取")
    if subbuff['stone'] != 0:
        parts.append(f"提升{round(subbuff['stone'] * 100, 0)}%boss战灵石获取")
    if subbuff['integral'] != 0:
        parts.append(f"提升{round(subbuff['integral'])}点boss战积分获取")
    if subbuff['jin'] != 0:
        parts.append("禁止对手吸取")
    if subbuff['drop'] != 0:
        parts.append("提升boss掉落率")
    if subbuff['fan'] != 0:
        parts.append("使对手发出的debuff失效")
    if subbuff['break'] != 0:
        parts.append(f"获得{round(subbuff['break'] * 100, 0)}%穿甲")
    if subbuff['exp'] != 0:
        parts.append("增加战斗获得的修为")
    msg = "，".join(parts) if parts else "无"
    return subbuff, msg


def readf(FILEPATH):
    with open(FILEPATH, "r", encoding="UTF-8") as f:
        data = f.read()
    return json.loads(data)


def get_sec_msg(secbuffdata):
    msg = None
    if secbuffdata is None:
        msg = "无"
        return msg
    hpmsg = f"，消耗当前血量{int(secbuffdata['hpcost'] * 100)}%" if secbuffdata['hpcost'] != 0 else ''
    mpmsg = f"，消耗真元{int(secbuffdata['mpcost'] * 100)}%" if secbuffdata['mpcost'] != 0 else ''

    if secbuffdata['skill_type'] == 1:
        shmsg = ''
        for value in secbuffdata['atkvalue']:
            shmsg += f"{value}倍、"
        if secbuffdata['turncost'] == 0:
            msg = f"攻击{len(secbuffdata['atkvalue'])}次，造成{shmsg[:-1]}伤害{hpmsg}{mpmsg}，释放概率：{secbuffdata['rate']}%"
        else:
            msg = f"连续攻击{len(secbuffdata['atkvalue'])}次，造成{shmsg[:-1]}伤害{hpmsg}{mpmsg}，休息{secbuffdata['turncost']}回合，释放概率：{secbuffdata['rate']}%"
    elif secbuffdata['skill_type'] == 2:
        msg = f"持续伤害，造成{secbuffdata['atkvalue']}倍攻击力伤害{hpmsg}{mpmsg}，持续{secbuffdata['turncost']}回合，释放概率：{secbuffdata['rate']}%"
    elif secbuffdata['skill_type'] == 3:
        if secbuffdata['bufftype'] == 1:
            msg = f"增强自身，提高{secbuffdata['buffvalue']}倍攻击力{hpmsg}{mpmsg}，持续{secbuffdata['turncost']}回合，释放概率：{secbuffdata['rate']}%"
        elif secbuffdata['bufftype'] == 2:
            msg = f"增强自身，提高{secbuffdata['buffvalue'] * 100}%减伤率{hpmsg}{mpmsg}，持续{secbuffdata['turncost']}回合，释放概率：{secbuffdata['rate']}%"
    elif secbuffdata['skill_type'] == 4:
        msg = f"封印对手{hpmsg}{mpmsg}，持续{secbuffdata['turncost']}回合，释放概率：{secbuffdata['rate']}%，命中成功率{secbuffdata['success']}%"
    elif secbuffdata['skill_type'] == 5:
        if secbuffdata['turncost'] == 0:
            msg = f"随机伤害，造成{secbuffdata['atkvalue']}倍～{secbuffdata['atkvalue2']}倍攻击力伤害{hpmsg}{mpmsg}，释放概率：{secbuffdata['rate']}%"
        else:
            msg = f"随机伤害，造成{secbuffdata['atkvalue']}倍～{secbuffdata['atkvalue2']}倍攻击力伤害{hpmsg}{mpmsg}，休息{secbuffdata['turncost']}回合，释放概率：{secbuffdata['rate']}%"

    elif secbuffdata['skill_type'] == 6:
        msg = f"叠加伤害，每回合叠加{secbuffdata['buffvalue']}倍攻击力{hpmsg}{mpmsg}，持续{secbuffdata['turncost']}回合，释放概率：{secbuffdata['rate']}%"

    elif secbuffdata['skill_type'] == 7:
        msg = "变化神通，战斗时随机获得一个神通"

    return msg


def get_effect_info_msg(id): #身法、瞳术
    """获取秘术信息msg"""
    effectbuff = items.get_data_by_item_id(id)
    effectmsg = ""
    if effectbuff['buff_type'] == '1':
        effectmsg = f"提升{effectbuff['buff2']}%～{effectbuff['buff']}%闪避率"
    if effectbuff['buff_type'] == '2':
        effectmsg = f"提升{effectbuff['buff2']}%～{effectbuff['buff']}%命中率"
    if effectbuff['buff_type'] == '3':
        effectmsg = f"提升{effectbuff['buff2']}%～{effectbuff['buff']}%战斗速度"
    speed_low = effectbuff.get("speed_buff")
    speed_high = effectbuff.get("speed_buff2")
    if speed_low is not None or speed_high is not None:
        speed_low = float(speed_low or speed_high or 0)
        speed_high = float(speed_high or speed_low)
        if speed_low > speed_high:
            speed_low, speed_high = speed_high, speed_low
        sep = "，" if effectmsg else ""
        effectmsg += f"{sep}提升{round(speed_low * 100, 0)}%～{round(speed_high * 100, 0)}%战斗速度"

    msg = f"{effectmsg}"
    return effectbuff, msg


__all__ = [
    "get_weapon_info_msg",
    "get_armor_info_msg",
    "get_main_info_msg",
    "get_sub_info_msg",
    "get_sec_msg",
    "get_effect_info_msg",
    "readf",
]
