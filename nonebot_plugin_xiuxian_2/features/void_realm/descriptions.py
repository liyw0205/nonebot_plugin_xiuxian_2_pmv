"""Descriptions are derived from the same stage parameters used in combat."""

STAT_NAMES = {"attack": "攻击", "defense": "防御", "max_hp": "生命上限", "speed": "速度", "crit_bp": "暴击率", "max_energy": "能量上限"}
PARAM_NAMES = {
    "coefficient": "攻击倍率", "poison": "施加毒层", "fire": "施加火层", "slow": "降低速度", "slow_turns": "迟缓回合",
    "poison_ticks": "毒造成伤害的次数", "pierce": "忽略敌人防御的比例", "poison_pierce_threshold": "额外穿甲所需毒层", "conditional_pierce": "毒层足够时额外穿甲",
    "burning_bonus": "燃烧目标增伤", "slow_shield": "迟缓成功获得盾", "mirage": "施加迷", "miss_weakness": "落空后虚弱",
    "shield": "护盾", "defense": "增加防御", "turns": "持续回合", "start_shield": "开始蓄力时获得护盾", "execute_hp_bp": "敌人生命不高于此比例时触发斩杀加成",
    "execute_coefficient": "斩杀额外攻击倍率", "defense_down": "降低目标防御", "segments": "攻击段数", "both_hit_slow": "双段命中降低速度",
    "control": "施加控制", "immune_shield": "控制被阻挡获得盾", "stone_defense": "石化目标防御增量", "ice_break_damage": "破冰追伤",
    "consume": "最多消耗层数", "per_layer": "每层伤害", "consume_shield": "消耗达标获得盾", "shield_threshold": "护盾所需消耗层数",
    "poison_shield": "加毒获得盾", "weakness": "降低攻击", "consume_heal": "消耗达标恢复生命", "heal_threshold": "治疗所需消耗层数",
    "attack_bp": "攻击增幅", "speed": "速度增量", "extra_shield": "额外护盾", "clean_slow": "清除迟缓", "clean_weakness": "清除虚弱",
    "clean_count": "最多净化种数", "success_shield": "净化成功获得盾", "heal": "恢复生命", "clean_dot_count": "最多净化毒火种数",
    "reaction_shield": "该技能反击或反伤后获得盾", "remove_shield": "移除目标护盾", "dispel": "移除敌人增益的种数", "dispel_shield": "移除增益成功获得盾",
    "crit_bp": "暴击增幅", "siphon_bp": "按本次攻击实际扣血恢复生命的比例", "siphon_cap": "单次汲生上限", "interrupt": "打断蓄力",
    "interrupt_shield": "打断成功获得盾", "energy": "恢复能量", "discount": "技能能量减免", "break_defense": "盾破后防御增量",
    "reflect_bp": "实际受伤反伤比例", "reflect_cap": "单次反伤上限",
    "mixed_shield": "敌同时带毒火时获得盾", "convert_fire_cap": "按真实耗毒层数转火上限",
    "consume_weakness": "真实消耗层数后降低攻击", "consume_slow": "真实消耗层数后降低速度",
    "consume_control": "消耗层数后积累控制", "slow_control": "攻击前已迟缓时积累控制",
    "mirage_convert_weakness": "将本人已施加的迷转为攻击降低", "mirage_convert_energy": "成功转迷自动回能",
    "control_chase": "控制未成功时追伤", "both_hit_energy": "双段均命中自动回能",
    "shield_spend": "攻击前最多消耗自身盾", "shield_coefficient": "每点耗盾增加攻击倍率",
    "spend_defense": "真实耗盾后获得2回合防御", "eye_hit_shield": "强化攻击命中获得盾",
    "release_energy": "蓄力释放命中自动回能", "interrupt_energy": "主动打断成功自动回能",
    "interrupt_control": "主动打断成功积累控制", "reduction": "所受直接攻击伤害减免",
    "reaction_slow": "反击后降低敌速度2回合", "reaction_fire": "反伤后施加火层",
    "heal_per_clean": "每净化一种负面恢复生命", "success_energy": "净化成功自动回能",
    "clean_on_hit": "攻击命中净化自身种数", "dispel_energy": "实际驱散成功自动回能",
    "heal_energy": "实际技能治疗后自动回能", "mark": "命中留下本人标记",
    "mark_turns": "标记最长回合", "mark_chase": "后续本人攻击扣血消印追伤",
    "mark_energy": "消印自动回能", "mark_requires_dot": "消印要求攻击前目标带毒或火",
    "mark_slow": "消印降低速度2回合", "mark_shield": "消印获得盾",
}
PERCENT_PARAMS = {"coefficient", "pierce", "conditional_pierce", "burning_bonus", "miss_weakness", "execute_hp_bp", "execute_coefficient", "weakness", "attack_bp", "crit_bp", "siphon_bp", "reflect_bp", "consume_weakness", "mirage_convert_weakness", "shield_coefficient", "reduction"}
OP_NAMES = {"attack": "命中后施加效果", "shield": "获得护盾", "charge": "本回合蓄力，下回合释放或取消",
            "poison": "直接施加毒", "ignite": "引爆火层", "venom_burst": "引爆毒层", "buff": "获得增益",
            "clarity": "下一回合开始时净化，成功才获得攻击增益", "heal": "恢复生命", "riposte": "开启反击姿态",
            "eagle_eye": "强化下一次攻击", "energy_flow": "恢复能量并降低后续技能消耗", "mirror_shield": "获得镜盾，盾破后迷惑攻击者",
            "reflect": "开启反伤姿态；每回合一次，致命受击仍可返伤",
            "cleanse": "立即净化；无可净化负面时拒绝施放"}
MECHANICS = {
    "none": "无额外触发效果", "attack_poison": "攻击命中额外施加1毒", "attack_fire": "命中已燃烧目标额外施加1火",
    "second_hit_damage": "双击第二段扣血时追伤3", "charge_pierce": "蓄力释放穿甲增加20%", "slow_damage": "攻击迟缓目标增伤10%",
    "poison_shield": "加毒成功获得3盾", "ignite_shield": "消耗火层获得4盾", "riposte": "受敌主动命中时以自身50%攻击反击，与反戈取高一次；荆甲反伤比例增加5个百分点",
    "charge_shield": "蓄力起手获得8盾，每战最多2次", "slow_shield": "施加迟缓获得4盾", "start_shield": "每战开场获得2盾",
    "poison_damage": "敌人至少带4层毒时，每次毒伤害额外增加2", "ignite_damage": "引爆火层每层额外伤害1，最多4",
    "both_hit_energy": "双段命中恢复1能量", "clarity_shield": "清明净化成功获得6盾", "interrupt_energy": "本人每战首次受有效蓄力打断恢复1能量；主动取消不触发",
    "clarity_energy": "清明净化成功恢复1能量", "heal_extra": "技能有效治疗额外恢复3生命", "ember_shield": "火层消耗或反伤触发获得2盾",
    "crit_damage": "暴击扣血时追伤3", "miss_shield": "敌攻击落空获得3盾", "release_energy": "蓄力释放命中恢复1能量",
    "mixed_dot_energy": "真实消耗火层且敌仍带毒，或消耗毒层且敌仍带火，双方存活时回能1；共用每回合自动回能1上限",
    "slow_double_chase": "出手前敌人已迟缓，两段均命中且第二段扣血时追加3伤害；本次刚施加的迟缓不算，各种追伤合计最多6",
    "charge_riposte": "开始蓄力时获得一次反击机会，持续至下一回合末，反击按自身攻击的50%计算；与反戈、回锋甲取较强的一次，反击与反伤合计最多20伤害；不返还蓄力消耗的能量",
    "poison_consume_chase": "真实耗毒后追伤3", "fire_consume_chase": "真实耗火后追伤3",
    "slow_control_chase": "出手前敌人已迟缓，本次成功积累控制或控住敌人后追加3伤害；被免疫或定神挡住不触发",
    "interrupt_chase": "主动打断敌蓄力成功后追伤3；主动取消不触发",
    "dispel_chase": "主动攻击实际驱散敌增益后追伤3",
    "shield_hit_chase": "攻击前自身有盾，主动攻击扣血后追伤3；耗盾攻击也可触发",
    "miss_mark_poison": "攻击前敌已带迷且主动攻击命中，额外施加1毒；本次新迷不算前置",
    "marked_double_chase": "攻击前敌带本人标记，双段均命中且第二段扣血后追伤3；不要求成功消印",
    "dot_cleanse_shield": "战内技能、道具或延迟清明实际净化毒火后获得4盾；战外或醒梦衣的自动净化不触发",
    "shield_break_guard": "受敌主动攻击耗尽原有盾后获得10%直接减伤，持续至下一回合末；不追溯已受伤害",
    "control_block_shield": "敌方控制被免疫、定神或已有控制阻挡时获得4盾；控制未攒满不触发",
    "charge_release_shield": "蓄力释放命中后获得4盾；取消或被打断不触发",
    "miss_cleanse": "敌主动攻击落空后自动净化自身一种负面；不触发其他净化装备",
    "low_hp_guard": "每战首次被主动攻击扣血后，生命不高于35%时，所受直接攻击伤害减少15%，持续至下一回合末；本次攻击致命则不触发",
    "cleanse_energy": "战内技能、道具或延迟清明净化成功回能1；战外或醒梦衣的自动净化不触发",
    "cleanse_chase": "战内技能、道具或延迟清明净化成功追伤3；战外或醒梦衣的自动净化不触发",
    "heal_shield": "技能有效治疗后获得3盾；药品和纯溢出治疗不触发",
    "heal_overflow_energy": "技能有效治疗且有溢出时回能1；满血无实际治疗不触发",
    "mark_energy": "主动攻击留下本人标记后回能1；标记消耗不触发",
    "mark_consume_shield": "后续本人主动攻击扣血成功消印后获得4盾",
    "control_energy": "控制攒满并实际控住敌人后回能1；免疫、定神和控制未满时不触发",
    "interrupt_fire": "主动打断敌蓄力成功后施加1火；被打断者及主动取消不触发",
    "mixed_hit_chase": "攻击前敌同时带毒火，主动攻击扣血后追伤3；本次新毒火不算前置",
    "item_recover_shield": "战内生命或能量药实际恢复后获得4盾；战外用药不触发",
    "shield_consume_energy": "主动技能实际消耗自身盾后回能1；被敌打破、自然到期和拆敌盾不触发，共用自动回能1上限",
}
PASSIVES = {"first_poison": "每战首次加毒额外1层", "first_ignite": "每战首次引燃少消耗1层，伤害按原层数",
            "first_speed": "每战首回合速度+2", "first_miss": "每战首次使敌攻击落空恢复1能量",
            "first_shield": "每战首次获得盾额外5盾", "first_release": "每战首次释放蓄力技能，攻击倍率额外增加10个百分点"}


def skill_description(stage):
    values = [OP_NAMES[stage.op]]
    for key, value in stage.params.items():
        shown = f"{value / 100:g}%" if key in PERCENT_PARAMS else {"stun": "晕", "petrify": "石化", "ice": "冰"}.get(value, str(value))
        values.append(PARAM_NAMES[key] + " " + shown)
    if stage.op in ("eagle_eye", "riposte", "reflect"):
        values.append("同类姿态后施放替换前者")
    if stage.params.get("mark"):
        values.append("标记不叠加；本次伤害不消新印；可净化，追伤不触发标记或反应")
    if any(key in stage.params for key in ("success_energy", "heal_energy", "release_energy", "both_hit_energy", "mark_energy", "dispel_energy", "interrupt_energy", "mirage_convert_energy")):
        values.append("共用每回合自动回能1上限")
    return "；".join(values)


def equipment_description(equipment):
    stats = "、".join(STAT_NAMES[k] + f"+{v / 100:g}%" if k == "crit_bp" else STAT_NAMES[k] + f"+{v}" for k, v in equipment.stats.items())
    return stats + "；" + MECHANICS[equipment.mechanic] + "。同一种装备效果每回合最多触发一次；所有效果每回合合计最多自动获得12护盾、恢复1能量、追加6伤害，反击与反伤合计最多20伤害；这些额外效果不会再触发新一轮反击或反伤。对首领也有效，但仍受其抗性和控制积累要求限制。"


def skill_summary(stage):
    parts = []
    if stage.params.get("mark"):
        parts.append("命中留印，后续本人攻击扣血消印" + ("（须已有毒火之一）" if stage.params.get("mark_requires_dot") else ""))
    if stage.params.get("shield_spend"):
        parts.append(f"最多耗自身{stage.params['shield_spend']}盾增伤")
    if stage.params.get("slow_control"):
        parts.append("敌人已迟缓时才积累冰冻控制")
    if stage.params.get("mirage_convert_weakness"):
        parts.append("本人旧迷转虚弱，否则施加迷")
    for key in ("coefficient", "poison", "fire", "shield", "heal", "control", "consume", "per_layer", "energy", "discount", "attack_bp", "weakness", "mirage", "slow", "clean_count", "mark", "reflect_bp", "crit_bp"):
        if key in stage.params and not (key == "mark" and parts):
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
    if item.op == "interrupt":
        return "战斗中占一次行动；只有敌人正在蓄力时能用，本身不造成伤害、不需要命中，成功后能触发打断类装备。先出手可阻止释放；敌人先释放就失效且不消耗道具。战斗外和首领整理时不能提前用。"
    if item.op == "shield_sunder":
        return f"战内占一次主动行动；最多拆除敌{p['remove_shield']}盾，不扣生命，不算攻击或镜盾受击，不触发反伤/反击/消印。无盾拒绝；非战斗及首领整理不可预置。"
    return f"后续技能能量消耗减少{p['discount']}，持续{p['turns']}回合，使用技能后消耗此效果。"
