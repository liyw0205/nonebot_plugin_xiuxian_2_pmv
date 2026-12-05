"""Descriptions are derived from the same stage parameters used in combat."""

STAT_NAMES = {"attack": "攻击", "defense": "防御", "max_hp": "生命上限", "speed": "速度", "crit_bp": "暴击率", "max_energy": "能量上限"}
PARAM_NAMES = {
    "coefficient": "攻击倍率", "poison": "施加毒层", "fire": "施加火层", "slow": "降低速度", "slow_turns": "迟缓回合",
    "poison_ticks": "毒结算次数", "pierce": "穿甲", "poison_pierce_threshold": "条件穿甲所需毒层", "conditional_pierce": "条件穿甲",
    "burning_bonus": "燃烧目标增伤", "slow_shield": "迟缓成功获得盾", "mirage": "施加迷", "miss_weakness": "落空后虚弱",
    "shield": "护盾", "defense": "防御增量", "turns": "持续回合", "start_shield": "蓄力起手盾", "execute_hp_bp": "斩杀生命阈值",
    "execute_coefficient": "斩杀额外攻击倍率", "defense_down": "降低目标防御", "segments": "攻击段数", "both_hit_slow": "双段命中降低速度",
    "control": "施加控制", "immune_shield": "控制被阻挡获得盾", "stone_defense": "石化目标防御增量", "ice_break_damage": "破冰追伤",
    "consume": "最多消耗层数", "per_layer": "每层伤害", "consume_shield": "消耗达标获得盾", "shield_threshold": "护盾所需消耗层数",
    "poison_shield": "加毒获得盾", "weakness": "降低攻击", "consume_heal": "消耗达标恢复生命", "heal_threshold": "治疗所需消耗层数",
    "attack_bp": "攻击增幅", "speed": "速度增量", "extra_shield": "额外护盾", "clean_slow": "清除迟缓", "clean_weakness": "清除虚弱",
    "clean_count": "最多净化种数", "success_shield": "净化成功获得盾", "heal": "恢复生命", "clean_dot_count": "最多净化毒火种数",
    "reaction_shield": "该技能反应后获得盾", "remove_shield": "移除目标护盾", "dispel": "驱散目标增益种数", "dispel_shield": "驱散成功获得盾",
    "crit_bp": "暴击增幅", "siphon_bp": "按实际直伤治疗比例", "siphon_cap": "单次汲生上限", "interrupt": "打断蓄力",
    "interrupt_shield": "打断成功获得盾", "energy": "恢复能量", "discount": "技能能量减免", "break_defense": "盾破后防御增量",
    "reflect_bp": "实际受伤反伤比例", "reflect_cap": "单次反伤上限",
}
PERCENT_PARAMS = {"coefficient", "pierce", "conditional_pierce", "burning_bonus", "miss_weakness", "execute_hp_bp", "execute_coefficient", "weakness", "attack_bp", "crit_bp", "siphon_bp", "reflect_bp"}
OP_NAMES = {"attack": "命中后施加效果", "shield": "获得护盾", "charge": "本回合蓄力，下回合释放或取消",
            "poison": "直接施加毒", "ignite": "引爆火层", "venom_burst": "引爆毒层", "buff": "获得增益",
            "clarity": "下一回合开始时净化，成功才获得攻击增益", "heal": "恢复生命", "riposte": "开启反击姿态",
            "eagle_eye": "强化下一次攻击", "energy_flow": "恢复能量并降低后续技能消耗", "mirror_shield": "获得镜盾，盾破后迷惑攻击者",
            "reflect": "开启反伤姿态；每回合一次，致命受击仍可返伤"}
MECHANICS = {
    "none": "无额外触发效果", "attack_poison": "攻击命中额外施加1毒", "attack_fire": "命中已燃烧目标额外施加1火",
    "second_hit_damage": "双击第二段扣血时追伤3", "charge_pierce": "蓄力释放穿甲增加20%", "slow_damage": "攻击迟缓目标增伤10%",
    "poison_shield": "加毒成功获得3盾", "ignite_shield": "消耗火层获得4盾", "riposte": "受敌主动命中时以自身50%攻击反击，与反戈取高一次；荆甲反伤比例增加5个百分点",
    "charge_shield": "蓄力起手获得8盾，每战最多2次", "slow_shield": "施加迟缓获得4盾", "start_shield": "每战开场获得2盾",
    "poison_damage": "目标至少4毒时毒结算额外伤害2", "ignite_damage": "引爆火层每层额外伤害1，最多4",
    "both_hit_energy": "双段命中恢复1能量", "clarity_shield": "清明净化成功获得6盾", "interrupt_energy": "本人每战首次受有效蓄力打断恢复1能量；主动取消不触发",
    "clarity_energy": "清明净化成功恢复1能量", "heal_extra": "技能有效治疗额外恢复3生命", "ember_shield": "火层消耗或反伤触发获得2盾",
    "crit_damage": "暴击扣血时追伤3", "miss_shield": "敌攻击落空获得3盾", "release_energy": "蓄力释放命中恢复1能量",
    "mixed_dot_energy": "真实消耗火层且敌仍带毒，或消耗毒层且敌仍带火，双方存活时回能1；共用每回合自动回能1上限",
    "slow_double_chase": "攻击前敌已迟缓，双段均命中且第二段扣血时追伤3；本次新迟缓不算前置，共用追伤6上限",
    "charge_riposte": "蓄力起手获得至下一回合末的一次50%攻击反击；与反戈、回锋甲取高一次，共用反应伤害20上限；不返蓄力费",
}
PASSIVES = {"first_poison": "每战首次加毒额外1层", "first_ignite": "每战首次引燃少消耗1层，伤害按原层数",
            "first_speed": "每战首回合速度+2", "first_miss": "每战首次使敌攻击落空恢复1能量",
            "first_shield": "每战首次获得盾额外5盾", "first_release": "每战首次蓄力释放攻击倍率额外10%"}


def skill_description(stage):
    values = [OP_NAMES[stage.op]]
    for key, value in stage.params.items():
        shown = f"{value / 100:g}%" if key in PERCENT_PARAMS else {"stun": "晕", "petrify": "石化", "ice": "冰"}.get(value, str(value))
        values.append(PARAM_NAMES[key] + " " + shown)
    return "；".join(values)


def equipment_description(equipment):
    stats = "、".join(STAT_NAMES[k] + f"+{v / 100:g}%" if k == "crit_bp" else STAT_NAMES[k] + f"+{v}" for k, v in equipment.stats.items())
    return stats + "；" + MECHANICS[equipment.mechanic] + "。同回合的连锁效果有触发次数上限。"


def skill_summary(stage):
    parts = []
    for key in ("coefficient", "poison", "fire", "shield", "heal", "control", "consume", "per_layer", "energy", "discount", "attack_bp", "weakness", "mirage", "slow"):
        if key in stage.params:
            value = stage.params[key]
            shown = f"{value / 100:g}%" if key in PERCENT_PARAMS else {"stun": "眩晕", "petrify": "石化", "ice": "冰冻"}.get(value, str(value))
            parts.append(PARAM_NAMES[key] + shown)
    if stage.op == "charge":
        parts.insert(0, "本回合蓄力，下回合释放")
    return "，".join(parts[:3]) or OP_NAMES[stage.op]


def reward_summary(reward):
    from .content import EQUIPMENT, ITEMS, SKILLS
    if reward["kind"] == "book":
        return skill_summary(SKILLS[reward["definition"]].at(1))
    if reward["kind"] == "equipment":
        return equipment_description(EQUIPMENT[reward["instance"]["definition"]])
    if reward["kind"] == "item":
        return item_description(ITEMS[reward["definition"]])
    return "直接计入本局余额"


def event_summary(option):
    costs = dict(option.params)
    prefix = ""
    if costs.get("hp_cost_bp"):
        prefix += f"开候选时损失最大生命{costs['hp_cost_bp'] / 100:g}%（至少留1），"
    if costs.get("energy_cost_bp"):
        prefix += f"开候选时损失最大能量{costs['energy_cost_bp'] / 100:g}%（不足扣至0），"
    return prefix + _event_summary(option)


def _event_summary(option):
    from .content import ENEMIES, ITEMS
    p, op = dict(option.params), option.op
    if op == "coin":
        return f"获得{p['amount']}幻境币"
    if op in ("lose_hp", "lose_coin"):
        return f"失去{'最大生命' if op == 'lose_hp' else '当前幻境币'}的{p['bp'] / 100:g}%" + ("，至少留1生命" if op == "lose_hp" else "")
    if op == "pending_weakness":
        return f"下一战攻击降低{p['bp'] / 100:g}%，持续{p['turns']}回合"
    if op == "lose_item_or_energy":
        return f"交出{ITEMS[p['definition']].name}一件；没有则损失最大能量{p['energy_bp'] / 100:g}%"
    if op == "lose_equipment_or_coin":
        return f"选择交出一件背包装备；没有则损失当前幻境币{p['coin_bp'] / 100:g}%"
    if op == "energy_for_coin":
        return f"损失最大能量{p['bp'] / 100:g}%，获得{p['amount']}幻境币"
    if op == "item":
        return (f"{option.probability_bp / 100:g}%获得" if option.probability_bp < 10000 else "获得") + ITEMS[p["definition"]].name + "一件" + ("，否则无事" if option.probability_bp < 10000 else "")
    if op == "battle":
        return "迎战" + ENEMIES[p["enemy"]].name + "；战败结束本局，撤退跳过"
    return {"nothing": "无奖励或战斗，继续前行", "equipment_offer": "三件装备中选一件，最低灵器",
            "clean_pending": "清除待下战生效的事故负面", "stage_potion": "选一瓶本轮生命或能量补给",
            "theme_books": "主题技能书中选一本", "supply": "生命药与功能道具中选一件",
            "grade_up": "选择一件装备升品，不超过本轮上限"}[op]


def item_description(item):
    p = item.params
    if item.op == "recover":
        return f"恢复最大{'生命' if p['target'] == 'hp' else '能量'}的{p['bp'] // 100}%，向下取整且至少1。"
    if item.op == "permanent":
        return f"本局{STAT_NAMES[p['stat']]}+{p['amount']}，叠加上限{p['cap']}；增加上限不补当前值。"
    if item.op == "shield":
        return f"获得{p['shield']}盾；非战斗使用则排队至下一战。"
    if item.op == "buff":
        return "、".join(PARAM_NAMES[k] + (f"+{v / 100:g}%" if k in PERCENT_PARAMS else f"+{v}") for k, v in p.items() if k != "turns") + f"，持续{p['turns']}回合。"
    if item.op == "cleanse":
        return f"净化最多{p['clean_count']}种负面。"
    if item.op == "antidote":
        return "清除毒和火。"
    if item.op == "clear_eye":
        return f"清除迷并免疫迷{p['turns']}回合。"
    return f"后续技能能量消耗减少{p['discount']}，持续{p['turns']}回合，使用技能后消耗此效果。"
