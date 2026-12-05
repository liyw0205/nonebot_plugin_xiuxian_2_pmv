"""Versioned, fully expanded content. All proportions use integer basis points."""

from dataclasses import dataclass
from types import MappingProxyType
from typing import Mapping

CONTENT_VERSION = "vr_2"
SUPPORTED_CONTENT_VERSIONS = ("vr_1", CONTENT_VERSION)
RULES_VERSION = "vr_1"
GRADES = ("fan", "ling", "fa", "bao", "xian")
GRADE_NAMES = ("凡器", "灵器", "法器", "宝器", "仙器")
GRADE_BP = (8000, 10000, 12000, 14000, 16000)
AFFIX_COUNTS = (0, 1, 1, 2, 2)
EQUIPMENT_BUY = (24, 40, 64, 96, 140)
EQUIPMENT_SELL = (8, 14, 22, 34, 50)
UPGRADE_COST = (0, 8, 14, 24, 36)
CAPACITIES = {"equipment": 12, "items": 12, "books": 6}
EQUIPMENT_CAPS = {"attack": 10, "defense": 12, "max_hp": 40, "speed": 6}
AFFIX_RANGES = {"attack": (1, 2), "defense": (1, 2), "max_hp": (4, 8),
                "speed": (1, 2), "crit_bp": (300, 500)}


@dataclass(frozen=True)
class SkillStage:
    name: str
    op: str
    energy: int
    cooldown: int
    params: Mapping[str, int | str]


@dataclass(frozen=True)
class Skill:
    id: str
    code: str
    tags: tuple[str, ...]
    stages: tuple[SkillStage, ...]

    def at(self, level: int) -> SkillStage:
        if not isinstance(level, int) or isinstance(level, bool) or not 1 <= level <= 5:
            raise ValueError("skill_level_invalid")
        return self.stages[level - 1]


def _skill(code, suffix, names, energy, cooldown, op, base, deltas, tags):
    params = dict(base)
    stages = []
    for name, delta in zip(names.split("/"), ({}, *deltas), strict=True):
        params.update(delta)
        stages.append(SkillStage(name, op, energy, cooldown, MappingProxyType(dict(params))))
    return Skill("vr_sk_" + suffix, code, tuple(tags.split("/")), tuple(stages))


_SKILLS = (
    _skill("S01", "thorn", "棘毒刺/淬毒刺/叠棘刺/蚀骨毒刺/万棘蚀星", 1, 0, "attack",
           {"coefficient": 7000, "poison": 2},
           ({"coefficient": 9000}, {"poison": 3}, {"coefficient": 11000},
            {"poison_pierce_threshold": 4, "conditional_pierce": 2000}), "攻击/毒"),
    _skill("S02", "ember", "燎火弹/炽火弹/叠焰弹/炎涌弹/焚星火种", 1, 0, "attack",
           {"coefficient": 10000, "fire": 2},
           ({"coefficient": 12000}, {"fire": 3}, {"coefficient": 14000},
            {"burning_bonus": 1500}), "攻击/火"),
    _skill("S03", "frost_pin", "霜钉/寒霜钉/凝霜钉/冰棱钉/霜甲寒钉", 1, 1, "attack",
           {"coefficient": 8000, "slow": 3, "slow_turns": 2},
           ({"coefficient": 10000}, {"slow": 4}, {"coefficient": 12000},
            {"slow_shield": 4}), "攻击/迟缓"),
    _skill("S04", "mirage", "迷光刺/幻光刺/惑心刺/镜影刺/乱神镜刺", 2, 2, "attack",
           {"coefficient": 9000, "mirage": 1},
           ({"coefficient": 11000}, {"miss_weakness": 1000}, {"coefficient": 13000},
            {"miss_weakness": 2000}), "攻击/迷"),
    _skill("S05", "bastion", "叠垒/厚垒/守垒/坚城垒/不动天垒", 2, 2, "shield",
           {"shield": 18}, ({"shield": 22}, {"defense": 2, "turns": 2},
                            {"shield": 26}, {"defense": 4}), "护盾"),
    _skill("S06", "star_charge", "崩星蓄/裂星蓄/贯星蓄/碎穹蓄/断界星陨", 3, 3, "charge",
           {"coefficient": 30000, "pierce": 5000},
           ({"coefficient": 34000}, {"pierce": 6000}, {"coefficient": 38000},
            {"start_shield": 6}), "蓄力/穿甲"),
    _skill("S07", "void_slash", "断空斩/裂空斩/贯空斩/碎空斩/绝空终斩", 2, 1, "attack",
           {"coefficient": 16000}, ({"coefficient": 19000}, {"pierce": 2000},
           {"coefficient": 22000}, {"execute_hp_bp": 3000, "execute_coefficient": 4000}), "攻击/直伤"),
    _skill("S08", "piercing", "穿甲矢/破甲矢/贯甲矢/裂甲矢/蚀甲天矢", 2, 1, "attack",
           {"coefficient": 12500, "pierce": 5000},
           ({"coefficient": 15000}, {"pierce": 6000}, {"coefficient": 17500},
            {"defense_down": 4}), "攻击/穿甲"),
    _skill("S09", "swallow", "双燕击/双隼击/追风双击/凌风双击/缚影双燕", 2, 1, "attack",
           {"coefficient": 7000, "segments": 2},
           ({"coefficient": 8000}, {"both_hit_slow": 2}, {"coefficient": 9000},
            {"both_hit_slow": 3}), "攻击/双击"),
    _skill("S10", "stun_bell", "震钟/撼钟/护心震钟/裂岳钟/镇渊洪钟", 3, 3, "attack",
           {"coefficient": 8000, "control": "stun"},
           ({"coefficient": 11000}, {"immune_shield": 4}, {"coefficient": 14000},
            {"immune_shield": 6}), "攻击/晕"),
    _skill("S11", "petrify", "岩封/石锁/减垒岩封/玄岩封/无垒天封", 2, 3, "attack",
           {"coefficient": 6000, "control": "petrify", "stone_defense": 4},
           ({"coefficient": 9000}, {"stone_defense": 2}, {"coefficient": 12000},
            {"stone_defense": 0}), "攻击/石化"),
    _skill("S12", "ice_ring", "冰环/寒环/碎冰环/凛冰环/崩寒天环", 2, 3, "attack",
           {"coefficient": 6000, "control": "ice"},
           ({"coefficient": 9000}, {"ice_break_damage": 3}, {"coefficient": 12000},
            {"ice_break_damage": 5}), "攻击/冰"),
    _skill("S13", "poison_pool", "毒沼/深毒沼/叠毒沼/长蚀毒沼/护棘幽沼", 2, 1, "poison",
           {"poison": 3, "poison_ticks": 3},
           ({"poison_ticks": 4}, {"poison": 4}, {"poison_ticks": 5},
            {"poison_shield": 4}), "毒/施加"),
    _skill("S14", "ignite", "引燃/炽燃/连焰引燃/烈焰引燃/护焰焚尽", 2, 2, "ignite",
           {"consume": 4, "per_layer": 4},
           ({"per_layer": 5}, {"consume": 5}, {"per_layer": 6},
            {"consume_shield": 4, "shield_threshold": 3}), "火/引爆"),
    _skill("S15", "fire_gale", "焚风/炽风/叠焰风/烈焰风/衰魂焚风", 2, 1, "attack",
           {"coefficient": 10000, "fire": 3},
           ({"coefficient": 13000}, {"fire": 4}, {"coefficient": 16000},
            {"weakness": 1000}), "攻击/火"),
    _skill("S16", "venom_burst", "毒爆/蚀毒爆/汲毒爆/腐骨毒爆/回生蚀爆", 2, 2, "venom_burst",
           {"consume": 3, "per_layer": 5},
           ({"per_layer": 6}, {"consume_heal": 4, "heal_threshold": 2},
            {"per_layer": 7}, {"consume_heal": 6}), "毒/引爆"),
    _skill("S17", "war_cry", "战吼/勇战吼/疾战吼/雄威吼/破界战歌", 2, 3, "buff",
           {"attack_bp": 2500, "turns": 3},
           ({"attack_bp": 3000}, {"speed": 2}, {"attack_bp": 3500}, {"speed": 3}), "增益/攻击"),
    _skill("S18", "iron_skin", "铁衣/钢衣/护盾铁衣/玄钢衣/镇岳神衣", 2, 3, "buff",
           {"defense": 6, "turns": 2},
           ({"defense": 8}, {"extra_shield": 4}, {"defense": 10}, {"extra_shield": 6}), "增益/防御"),
    _skill("S19", "light_screen", "光幕/辉幕/清步光幕/凝辉幕/净弱天幕", 3, 3, "shield",
           {"shield": 25}, ({"shield": 30}, {"clean_slow": 1},
                             {"shield": 34}, {"clean_weakness": 1}), "护盾"),
    _skill("S20", "clarity", "清明诀/澄心诀/三清诀/朗心诀/四净守明", 1, 3, "clarity",
           {"clean_count": 2, "attack_bp": 2000},
           ({"attack_bp": 2500}, {"clean_count": 3}, {"attack_bp": 3000},
            {"clean_count": 4, "success_shield": 4}), "延迟/净化/增益"),
    _skill("S21", "regrowth", "回春/复春/清毒回春/生息春/双净长春", 2, 3, "heal",
           {"heal": 20}, ({"heal": 25}, {"clean_dot_count": 1},
                          {"heal": 30}, {"clean_dot_count": 2}), "治疗"),
    _skill("S22", "riposte", "反戈/回戈/护势反戈/裂锋反戈/镇锋回天", 2, 2, "riposte",
           {"coefficient": 8000, "turns": 3},
           ({"coefficient": 10000}, {"reaction_shield": 4}, {"coefficient": 12000},
            {"reaction_shield": 6}), "反击"),
    _skill("S23", "shield_break", "破障/裂障/贯障/碎障/无垠破壁", 2, 2, "attack",
           {"coefficient": 10000, "remove_shield": 15},
           ({"remove_shield": 20}, {"pierce": 2000}, {"coefficient": 13000},
            {"remove_shield": 24}), "攻击/破盾"),
    _skill("S24", "dispel_blade", "净刃/清刃/双净刃/澄锋刃/净锋护身", 2, 2, "attack",
           {"coefficient": 10000, "dispel": 1},
           ({"coefficient": 13000}, {"dispel": 2}, {"coefficient": 16000},
            {"dispel_shield": 4}), "攻击/驱散"),
    _skill("S25", "eagle_eye", "鹰眼/隼眼/贯甲鹰眼/天隼眼/洞甲天瞳", 1, 2, "eagle_eye",
           {"crit_bp": 3000, "turns": 2},
           ({"crit_bp": 4000}, {"pierce": 1000}, {"crit_bp": 4500}, {"pierce": 2000}), "暴击/增益"),
    _skill("S26", "siphon", "汲生/吸生/丰盈汲生/夺生/回澜噬生", 2, 2, "attack",
           {"coefficient": 10000, "siphon_bp": 5000, "siphon_cap": 12},
           ({"coefficient": 12000}, {"siphon_cap": 15}, {"coefficient": 14000},
            {"siphon_bp": 6000, "siphon_cap": 18}), "攻击/治疗"),
    _skill("S27", "snare", "缚足/锁足/深缚/重缚/衰魂缚影", 1, 2, "attack",
           {"coefficient": 8000, "slow": 4, "slow_turns": 2},
           ({"coefficient": 11000}, {"slow": 5}, {"coefficient": 13000},
            {"weakness": 1000}), "攻击/迟缓"),
    _skill("S28", "thunder_interrupt", "雷刺/霆刺/护势雷刺/裂霆刺/镇断天雷", 2, 2, "attack",
           {"coefficient": 11000, "interrupt": 1},
           ({"coefficient": 14000}, {"interrupt_shield": 4}, {"coefficient": 17000},
            {"interrupt_shield": 6}), "攻击/打断"),
    _skill("S29", "mirror_shield", "镜盾/光镜盾/护甲镜盾/明镜盾/坚甲幻镜", 2, 3, "mirror_shield",
           {"shield": 12}, ({"shield": 16}, {"break_defense": 2},
                            {"shield": 20}, {"break_defense": 4}), "护盾/迷"),
    _skill("S30", "energy_flow", "灵流/灵涌/护灵流/省灵潮/守灵天河", 0, 4, "energy_flow",
           {"energy": 4, "discount": 1, "turns": 2},
           ({"energy": 5}, {"extra_shield": 6}, {"discount": 2}, {"extra_shield": 8}), "能量/增益"),
    _skill("S31", "thorn_mail", "荆甲/刺甲/护棘甲/返荆甲/万棘归身", 2, 3, "reflect",
           {"reflect_bp": 2000, "reflect_cap": 10, "turns": 3},
           ({"reflect_bp": 2500}, {"reaction_shield": 3}, {"reflect_bp": 3500},
            {"reflect_cap": 12, "reaction_shield": 5}), "反伤/防御"),
)
SKILLS = MappingProxyType({s.id: s for s in _SKILLS})
SKILL_CODES = MappingProxyType({s.code: s.id for s in _SKILLS})
SKILL_NAMES = MappingProxyType({stage.name: s.id for s in _SKILLS for stage in s.stages})


@dataclass(frozen=True)
class Identity:
    id: str
    name: str
    hp: int
    attack: int
    defense: int
    speed: int
    special: str
    passive: str


IDENTITIES = MappingProxyType({row[0]: Identity(*row) for row in (
    ("vr_id_thorn", "棘药客", 90, 12, 4, 10, "vr_sk_thorn", "first_poison"),
    ("vr_id_ember", "灰烬客", 95, 13, 3, 10, "vr_sk_ember", "first_ignite"),
    ("vr_id_frost", "霜行者", 90, 11, 4, 13, "vr_sk_frost_pin", "first_speed"),
    ("vr_id_mirror", "镜客", 90, 12, 3, 14, "vr_sk_mirage", "first_miss"),
    ("vr_id_bulwark", "磐卫", 115, 10, 6, 8, "vr_sk_bastion", "first_shield"),
    ("vr_id_star", "断星客", 100, 14, 3, 9, "vr_sk_star_charge", "first_release"),
)})


@dataclass(frozen=True)
class Equipment:
    id: str
    name: str
    slot: str
    stats: Mapping[str, int]
    mechanic: str


EQUIPMENT = MappingProxyType({"vr_eq_" + suffix: Equipment(
    "vr_eq_" + suffix, name, slot, MappingProxyType(stats), mechanic)
    for suffix, name, slot, stats, mechanic in (
    ("plain_sword", "朴素剑", "weapon", {"attack": 2}, "none"),
    ("corrosion_needle", "腐蚀针", "weapon", {"attack": 2}, "attack_poison"),
    ("ember_staff", "烬纹杖", "weapon", {"attack": 3}, "attack_fire"),
    ("echo_blade", "回响刃", "weapon", {"attack": 3}, "second_hit_damage"),
    ("star_spear", "断星枪", "weapon", {"attack": 4}, "charge_pierce"),
    ("frost_bow", "霜弦弓", "weapon", {"attack": 2, "speed": 1}, "slow_damage"),
    ("plain_robe", "布衣", "armor", {"defense": 2}, "none"),
    ("spore_coat", "孢衣", "armor", {"defense": 3}, "poison_shield"),
    ("ash_coat", "灰烬衣", "armor", {"defense": 3}, "ignite_shield"),
    ("riposte_armor", "回锋甲", "armor", {"defense": 4}, "riposte"),
    ("charge_robe", "蓄势袍", "armor", {"defense": 2, "max_hp": 5}, "charge_shield"),
    ("frost_robe", "霜纹袍", "armor", {"defense": 3}, "slow_shield"),
    ("plain_cord", "绳结", "accessory", {"max_hp": 5}, "start_shield"),
    ("venom_pendant", "蚀骨坠", "accessory", {"max_hp": 6}, "poison_damage"),
    ("fire_seed", "火种坠", "accessory", {"max_hp": 6}, "ignite_damage"),
    ("twin_ring", "连珠环", "accessory", {"crit_bp": 500}, "both_hit_energy"),
    ("guard_charm", "守心佩", "accessory", {"max_hp": 8}, "clarity_shield"),
    ("star_ring", "定星环", "accessory", {"attack": 1, "max_hp": 4}, "interrupt_energy"),
    ("clarity_mirror", "断惑镜", "accessory", {"max_hp": 6}, "clarity_energy"),
    ("healer_ring", "青囊环", "accessory", {"max_hp": 6}, "heal_extra"),
    ("ember_ring", "余烬环", "accessory", {"defense": 1, "max_hp": 4}, "ember_shield"),
    ("feather_pendant", "锐羽坠", "accessory", {"crit_bp": 500}, "crit_damage"),
    ("mirage_glass", "折光镜", "accessory", {"speed": 1, "max_hp": 4}, "miss_shield"),
    ("charge_stone", "蓄光石", "accessory", {"max_hp": 6}, "release_energy"),
    ("cinder_spore", "腐烬珠", "accessory", {"max_hp": 6}, "mixed_dot_energy"),
    ("frost_echo", "霜回铃", "accessory", {"speed": 1}, "slow_double_chase"),
    ("return_star", "回星扣", "accessory", {"max_hp": 4}, "charge_riposte"),
)})
NEW_EQUIPMENT = frozenset({"vr_eq_cinder_spore", "vr_eq_frost_echo", "vr_eq_return_star"})


def equipment_ids(content_version=CONTENT_VERSION):
    return tuple(key for key in EQUIPMENT if content_version != "vr_1" or key not in NEW_EQUIPMENT)


INITIAL_EQUIPMENT = ("vr_eq_plain_sword", "vr_eq_plain_robe", "vr_eq_plain_cord")


@dataclass(frozen=True)
class Item:
    id: str
    name: str
    op: str
    params: Mapping[str, int | str]
    price: int


ITEMS = MappingProxyType({"vr_it_" + suffix: Item(
    "vr_it_" + suffix, name, op, MappingProxyType(params), price)
    for suffix, name, op, params, price in (
    ("hp_25", "小还生露", "recover", {"target": "hp", "bp": 2500}, 8),
    ("hp_35", "中还生露", "recover", {"target": "hp", "bp": 3500}, 12),
    ("hp_50", "大还生露", "recover", {"target": "hp", "bp": 5000}, 18),
    ("energy_25", "小凝神露", "recover", {"target": "energy", "bp": 2500}, 6),
    ("energy_35", "中凝神露", "recover", {"target": "energy", "bp": 3500}, 9),
    ("energy_50", "大凝神露", "recover", {"target": "energy", "bp": 5000}, 14),
    ("vital_seed", "生息种", "permanent", {"stat": "max_hp", "amount": 8, "cap": 24}, 18),
    ("attack_crystal", "锋芒晶", "permanent", {"stat": "attack", "amount": 1, "cap": 2}, 18),
    ("defense_crystal", "守元晶", "permanent", {"stat": "defense", "amount": 1, "cap": 2}, 18),
    ("spirit_seed", "灵池种", "permanent", {"stat": "max_energy", "amount": 1, "cap": 1}, 20),
    ("ward", "符盾", "shield", {"shield": 12}, 12),
    ("fury", "奋威香", "buff", {"attack_bp": 1500, "turns": 3}, 12),
    ("iron", "铁骨散", "buff", {"defense": 4, "turns": 3}, 12),
    ("swift", "轻羽丸", "buff", {"speed": 2, "turns": 3}, 10),
    ("cleanse", "澄心盐", "cleanse", {"clean_count": 2}, 12),
    ("clear_eye", "明目露", "clear_eye", {"turns": 2}, 10),
    ("antidote", "解厄丹", "antidote", {"clean_dot_count": 2}, 10),
    ("focus", "蓄灵符", "discount", {"discount": 1, "turns": 3}, 10),
)})
INITIAL_ITEMS = {"vr_it_hp_25": 2, "vr_it_energy_25": 1}


@dataclass(frozen=True)
class Intent:
    name: str
    op: str = "attack"
    energy: int = 0
    params: tuple[tuple[str, int | str], ...] = (("coefficient", 10000),)


def _intent(name, op="attack", energy=0, **params):
    return Intent(name, op, energy, tuple(params.items()) or (("coefficient", 10000),))


@dataclass(frozen=True)
class Enemy:
    id: str
    name: str
    kind: str
    hp: int
    attack: int
    defense: int
    speed: int
    intents: tuple[Intent, ...]
    poison_resist: int = 0
    fire_resist: int = 0
    immune: tuple[str, ...] = ()
    notes: str = ""


HIT = _intent("普攻")
ENEMIES = MappingProxyType({"vr_" + suffix: Enemy("vr_" + suffix, *row)
    for suffix, *row in (
    ("m_rat", "裂隙鼠", "normal", 28, 8, 2, 11, (HIT, HIT, _intent("扑击", coefficient=13000))),
    ("m_bat", "裂隙蝠", "normal", 26, 7, 1, 14, (HIT, _intent("迷翼", energy=2, coefficient=6000, mirage=1), HIT)),
    ("m_spore", "孢囊", "normal", 32, 7, 3, 7, (_intent("孢毒", energy=2, coefficient=6000, poison=1), HIT)),
    ("m_spark", "灰火灵", "normal", 30, 8, 2, 9, (HIT, _intent("灰焰", energy=2, coefficient=8000, fire=1)), 0, 2500),
    ("m_stone", "石壳偶", "normal", 38, 7, 5, 6, (HIT, _intent("石盾", "shield", 2, shield=8), HIT), 0, 0, ("petrify",)),
    ("m_frost", "霜羽", "normal", 28, 8, 2, 12, (HIT, _intent("霜风", energy=2, coefficient=7000, slow=2, slow_turns=2))),
    ("m_blade", "游刃影", "normal", 30, 8, 2, 12, (HIT, _intent("游刃", energy=2, coefficient=5500, segments=2), HIT)),
    ("m_acolyte", "星徒", "normal", 34, 8, 2, 8, (_intent("蓄星", "charge", 3, coefficient=20000), _intent("星落", "release"), HIT)),
    ("e_venom", "毒棘卫", "elite", 54, 10, 3, 9, (_intent("毒刺", energy=2, coefficient=8000, poison=2), HIT, _intent("重刺", coefficient=13000)), 2500),
    ("e_mirror", "镜刃卫", "elite", 50, 11, 3, 12, (_intent("迷刃", energy=2, coefficient=8000, mirage=1), _intent("镜双刃", energy=2, coefficient=6500, segments=2), HIT)),
    ("e_armor", "岩甲卫", "elite", 60, 10, 5, 7, (_intent("岩盾", "shield", 2, shield=12), _intent("重锤", coefficient=14000), _intent("岩封锤", energy=2, coefficient=7000, control="petrify", stone_defense=4), HIT)),
    ("e_star", "断星卫", "elite", 54, 11, 3, 10, (HIT, _intent("断星蓄", "charge", 3, coefficient=23000), _intent("断星落", "release"), HIT)),
    ("e_reaver", "断潮猎手", "elite", 52, 10, 3, 12, (HIT,
        _intent("雷裁", energy=2, coefficient=8000, interrupt=1),
        _intent("净息", "heal", 2, heal=6, clean_dot_count=2),
        _intent("护步", "shield", 2, shield=6, clean_slow=1)), 0, 0, (),
     "普攻→雷裁命中打断蓄力→净息治疗并清毒火→护步加盾清迟缓；无免疫，留意速度与供层时机。"),
    ("b_gate", "镜门守卫", "boss", 120, 12, 5, 10, (_intent("镜门盾", "shield", 2, shield=12), _intent("镜门蓄", "charge", 3, coefficient=25000), _intent("镜门落", "release"), _intent("镜门迷", energy=2, coefficient=8000, mirage=1))),
    ("b_ash", "灰烬巨像", "boss", 130, 12, 5, 7, (HIT, _intent("灰烬涌", energy=2, coefficient=8000, fire=2), _intent("烬盾", "shield", 2, shield=8), _intent("烬星蓄", "charge", 3, coefficient=24000), _intent("烬星落", "release")), 0, 5000, ("petrify",)),
)})
STAGE_BOSSES = ("vr_b_gate", "vr_b_ash", "vr_b_gate")
STAGE_HP_BP = (10000, 14500, 19500)
STAGE_ATTACK_BP = (10000, 13000, 16000)
COIN_RANGES = {
    "normal": ((14, 20), (20, 28), (28, 38)),
    "elite": ((26, 34), (36, 46), (48, 60)),
    "risk_elite": ((34, 44), (48, 60), (64, 80)),
    "route_boss": ((60, 74), (84, 102), (116, 140)),
    "stage_boss": ((44, 54), (64, 76), (90, 110)),
    "accident": ((8, 12), (12, 18), (16, 24)),
}
GRADE_WEIGHTS = {
    "normal": ((75, 25, 0, 0, 0), (0, 60, 35, 5, 0), (0, 0, 50, 35, 15)),
    "elite": ((0, 90, 10, 0, 0), (0, 0, 70, 30, 0), (0, 0, 0, 70, 30)),
    "risk_elite": ((0, 70, 30, 0, 0), (0, 0, 40, 60, 0), (0, 0, 0, 30, 70)),
    "route_boss": ((0, 50, 50, 0, 0), (0, 0, 0, 100, 0), (0, 0, 0, 40, 60)),
}
REWARD_COINS = {"normal": 16, "elite": 16, "risk_elite": 24, "route_boss": 32}
THEMES = {
    "thorn": ("荆棘", ("S01", "S13", "S16", "S20"), ("corrosion_needle", "spore_coat", "venom_pendant", "guard_charm", "clarity_mirror")),
    "ember": ("余烬", ("S02", "S14", "S15", "S21", "S31"), ("ember_staff", "ash_coat", "fire_seed", "healer_ring", "ember_ring")),
    "mirror": ("镜潮", ("S03", "S04", "S09", "S25", "S26"), ("echo_blade", "frost_robe", "twin_ring", "feather_pendant", "mirage_glass")),
    "star": ("断星", ("S05", "S06", "S17", "S20", "S22"), ("star_spear", "charge_robe", "star_ring", "charge_stone", "guard_charm")),
}
LEGACY_THEMES = dict(THEMES)
for _theme, _addition in (("thorn", "cinder_spore"), ("ember", "cinder_spore"),
                          ("mirror", "frost_echo"), ("star", "return_star")):
    _name, _skills, _equipment = THEMES[_theme]
    THEMES[_theme] = (_name, _skills, (*_equipment, _addition))


def themes_for(content_version=CONTENT_VERSION):
    return LEGACY_THEMES if content_version == "vr_1" else THEMES


@dataclass(frozen=True)
class EventOption:
    label: str
    op: str
    params: tuple[tuple[str, int | str], ...] = ()
    probability_bp: int = 10000


def _option(label, op, probability_bp=10000, **params):
    return EventOption(label, op, tuple(params.items()), probability_bp)


@dataclass(frozen=True)
class Event:
    id: str
    name: str
    kind: str
    options: tuple[EventOption, ...]


EVENTS = MappingProxyType({"vr_ev_" + suffix: Event("vr_ev_" + suffix, name, kind, options)
    for suffix, name, kind, options in (
    ("spring", "澄息泉", "encounter", (_option("洗净事故负面", "clean_pending", count=99), _option("取一瓶补给", "stage_potion"), _option("择取主题书", "theme_books", count=2))),
    ("echo", "回声碑", "encounter", (_option("择取主题书", "theme_books", count=2), _option("取一件补给", "supply"))),
    ("camp", "漂流营地", "encounter", (_option("取幻币", "coin", amount=12), _option("清一种事故负面", "clean_pending", count=1), _option("取澄心盐", "item", definition="vr_it_cleanse"))),
    ("anvil", "静星砧", "encounter", (_option("装备升一品", "grade_up"), _option("取一瓶补给", "stage_potion"), _option("洗净事故负面", "clean_pending", count=99))),
    ("bridge", "碎桥", "accident", (_option("踏青纹", "coin", amount=8), _option("过红纹", "lose_hp", bp=1500))),
    ("vials", "雾瓶", "accident", (_option("取灰瓶", "item", definition="vr_it_hp_25"), _option("不取", "nothing"))),
    ("mirror_chest", "逆镜柜", "accident", (_option("开左柜", "equipment_offer", count=3, minimum_grade=1), _option("开右柜", "coin", amount=16))),
    ("tax_shadow", "税影", "accident", (_option("交幻币", "lose_coin", bp=2000), _option("绕路", "lose_hp", bp=1000))),
    ("wind_bell", "风铃", "accident", (_option("带走噪音", "pending_weakness", bp=2000, turns=2), _option("塞入小还生露", "lose_item_or_energy", definition="vr_it_hp_25", energy_bp=2500))),
    ("falling_star", "坠星残影", "accident", (_option("读旧碑", "nothing"), _option("直接离开", "nothing"))),
    ("sealed_gate", "封门", "accident", (_option("留下背包装备", "lose_equipment_or_coin", coin_bp=1000), _option("迎战石壳偶", "battle", enemy="vr_m_stone", tier="accident"))),
    ("echo_tide", "回潮", "accident", (_option("用能量换幻币", "energy_for_coin", bp=2500, amount=12), _option("探回声", "item", 5000, definition="vr_it_hp_35"))),
)})
LEGACY_EVENTS = EVENTS
EVENTS = MappingProxyType({**EVENTS,
    "vr_ev_mirror_chest": Event("vr_ev_mirror_chest", "逆镜柜", "accident", (
        _option("以血开左柜", "equipment_offer", count=3, minimum_grade=1, hp_cost_bp=1000),
        _option("开右柜取币", "coin", amount=16))),
    "vr_ev_echo_tide": Event("vr_ev_echo_tide", "回潮", "accident", (
        _option("以能量择主题书", "theme_books", count=2, energy_cost_bp=2500),
        _option("探回声", "item", 5000, definition="vr_it_hp_35"))),
})


def events_for(content_version=CONTENT_VERSION):
    return LEGACY_EVENTS if content_version == "vr_1" else EVENTS


@dataclass(frozen=True)
class Build:
    id: str
    name: str
    identity: str
    extras: tuple[str, ...]
    equipment: tuple[str, ...]
    themes: tuple[str, ...]
    grade_targets: tuple[tuple[str, ...], ...]


BUILDS = tuple(Build("vr_build_" + suffix, name, "vr_id_" + identity,
                    tuple(SKILL_CODES[c] for c in codes), tuple("vr_eq_" + e for e in equipment),
                    themes, (("fan", "ling"), ("fa", "bao"), ("bao", "xian")))
    for suffix, name, identity, codes, equipment, themes in (
    ("venom", "蚀毒清明", "thorn", ("S13", "S20", "S16"), ("corrosion_needle", "spore_coat", "venom_pendant", "guard_charm", "clarity_mirror"), ("thorn",)),
    ("ember", "爆燃续战", "ember", ("S15", "S14", "S21"), ("ember_staff", "ash_coat", "fire_seed", "ember_ring", "healer_ring"), ("ember",)),
    ("mirror", "双影汲生", "mirror", ("S09", "S25", "S26"), ("echo_blade", "frost_robe", "twin_ring", "feather_pendant", "mirage_glass"), ("mirror",)),
    ("charge", "磐星蓄势", "star", ("S17", "S22", "S20"), ("star_spear", "charge_robe", "star_ring", "charge_stone", "guard_charm"), ("star",)),
    ("reflect", "荆甲回锋", "bulwark", ("S31", "S22", "S21"), ("plain_sword", "riposte_armor", "plain_cord", "ember_ring", "healer_ring"), ("star", "ember")),
))
TITLES = {
    "vr_title_three_gates": ("三门行者", "clear"),
    "vr_title_hard_clear": ("逆渊客", "hard_clear"),
    "vr_title_venom": ("蚀星药师", "poison_clear"),
    "vr_title_charge": ("断界蓄锋", "charge_clear"),
    "vr_title_daily": ("每日破界者", "daily_hard_clear"),
}


def validate_content() -> None:
    if tuple(map(len, (IDENTITIES, SKILLS, EQUIPMENT, ITEMS, ENEMIES, EVENTS, BUILDS, TITLES))) != (6, 31, 27, 18, 15, 12, 5, 5):
        raise ValueError("content_count_invalid")
    if len(SKILL_NAMES) != 155:
        raise ValueError("skill_name_collision")
    for skill in SKILLS.values():
        if len(skill.stages) != 5 or any(not s.params or not s.name or not s.op for s in skill.stages):
            raise ValueError("skill_stage_incomplete")
    for identity in IDENTITIES.values():
        if identity.special not in SKILLS:
            raise ValueError("identity_skill_missing")
    for build in BUILDS:
        if build.identity not in IDENTITIES or len(build.extras) != 3 or len(build.equipment) != 5:
            raise ValueError("build_invalid")
        if any(s not in SKILLS for s in build.extras) or any(e not in EQUIPMENT for e in build.equipment):
            raise ValueError("build_reference_missing")
    for event in EVENTS.values():
        if event.kind == "accident" and len(event.options) != 2:
            raise ValueError("accident_choices_invalid")
        for option in event.options:
            p = dict(option.params)
            if p.get("definition") not in (None, *ITEMS) or p.get("enemy") not in (None, *ENEMIES):
                raise ValueError("event_reference_missing")
    if any(sum(row) != 100 for matrix in GRADE_WEIGHTS.values() for row in matrix):
        raise ValueError("grade_weights_invalid")


validate_content()
