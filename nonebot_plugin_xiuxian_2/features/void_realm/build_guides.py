"""Read-only build choices, kept separate from combat and automatic policies."""

from dataclasses import dataclass

from .content import CONTENT_VERSION, EQUIPMENT, GRADES, IDENTITIES, SKILLS, SKILL_CODES
from .descriptions import skill_description
from .screens import Screen, command
from .themes import theme_name

SECTIONS = ("联动", "成长", "取舍", "PVP")


@dataclass(frozen=True)
class BuildGuide:
    core_skills: tuple[str, ...]
    core_equipment: tuple[str, ...]
    chains: tuple[str, ...]
    alternatives: tuple[tuple[str, str, str], ...]
    counters: str
    pvp_order: tuple[str, ...]
    pvp_note: str


GUIDES = {
    "vr_build_venom": BuildGuide(
        ("S01", "S13"), ("corrosion_needle", "venom_pendant"),
        ("棘毒刺/毒沼加毒 → 首次身份多1层，腐蚀针命中多1层 → 至少4毒启动蚀骨坠；孢衣只在成功加层时给盾。",
         "毒爆消掉最早到期毒转即时伤害，L3起达标且敌存活可治疗；留长毒持续伤还是消层续命需取舍。",
         "清明下一回合真净化 → 攻击增益、守心佩盾、断惑镜回能；无负面没有收益，不是常驻输出。"),
        (("S21", "S20", "用回春换主动续命，失去延迟净化/守心/断惑链"),
         ("vr_eq_healer_ring", "vr_eq_guard_charm", "青囊强化毒爆有效技能治疗，不强化药；失去净化盾"),
         ("vr_eq_cinder_spore", "vr_eq_venom_pendant", "腐烬珠需另供火并真引爆，留槽学火；失去单系毒结算增伤")),
        "毒棘卫毒抗、净化、盾削毒HP伤；L5毒刺穿甲不绕毒抗。无针仍可用专属/毒沼供层。",
        ("S20", "S16", "S13", "S01"),
        "毒爆放前会有毒就爆，不自动等3层；毒沼放前则可能先补层。专属CD0放首项会挡住后续。"),
    "vr_build_ember": BuildGuide(
        ("S02", "S14"), ("fire_seed", "ash_coat"),
        ("燎火弹/焚风供火 → 有火后再次攻击才触发烬纹杖补火 → 引燃耗层，火种坠增引爆伤。",
         "真消火才触发灰烬衣/余烬环盾；身份首次少耗1，只有1火时首次引燃不真耗，不能虚发盾。",
         "回春有效治疗 → 青囊额外恢复；药不触发。供火、引爆、治疗均占行动，不是免费连招。"),
        (("S30", "S15", "灵流替焚风保能量，专属仍供火；失去焚风补层/虚弱"),
         ("S24", "S15", "净刃改为驱散反制，失去额外供火"),
         ("vr_eq_cinder_spore", "vr_eq_ember_ring", "另留槽取毒才可跨系引爆回能；失去消火/反伤盾")),
        "灰烬巨像50%火抗、净息清火、护盾；缺杖仍有专属供火，缺灰烬衣可用其他防具但不是同链。",
        ("S21", "S14", "S15", "S02"),
        "引燃前置有火就消，不会等满层；焚风优先则更常供火。专属首项可能永久压住引燃。"),
    "vr_build_mirror": BuildGuide(
        ("S09", "S25"), ("echo_blade", "twin_ring"),
        ("鹰眼强化下一攻击各段 → 双燕击两段各判迷/暴击/防御；第二段真扣HP才有回响追伤。",
         "双段命中回连珠1能；L3双燕附迟缓可给霜纹袍盾。暴击真扣HP才有锐羽追伤，共用追伤6。",
         "迷造成敌真落空 → 折光盾/身份首次回能；汲生按实际直伤治疗，盾全挡不吸血。"),
        (("S03", "S25", "霜钉主动迟缓换掉暴击准备，先手/霜回铃前置更稳定但仍须命中"),
         ("S27", "S26", "缚足换掉吸血，优先迟缓与霜弦弓/霜回铃；需另备续航"),
         ("vr_eq_frost_echo", "vr_eq_feather_pendant", "先迟缓再双命中且第二段扣血才追伤；本次L3新迟缓不算前置")),
        "高防逐段扣伤、盾挡追伤/汲生、迷让一段落空会失双命中；缺回响仍可连珠回能。",
        ("S25", "S26", "S09", "S04"),
        "鹰眼在前只在增益未挂时使用；汲生不检查缺血，会抢双击行动，可将S09提前。不是自动连招保证。"),
    "vr_build_charge": BuildGuide(
        ("S06", "S17"), ("star_spear", "charge_robe"),
        ("战吼 → 下一回合崩星蓄 → 再下一行动释放，战吼3回合覆盖；释放按当前攻击，驱散后变弱。",
         "L3穿甲60%+断星枪20%至80%上限；蓄势袍起手8盾每战两次，L5技能盾共用自动盾12。",
         "释放命中 → 蓄光回能；本人受有效打断 → 定星每战首次回能，主动取消不给。反戈/清明各另占行动。"),
        (("S05", "S22", "叠垒替反戈保起手，失去技能反击"),
         ("S18", "S20", "铁衣替延迟净化，失去净化攻击/守心盾"),
         ("vr_eq_return_star", "vr_eq_star_ring", "蓄力起手给一次反击，与反戈取高；失去受打断回能补偿")),
        "雷刺/雷裁有效命中打断、硬控、迷、先手驱散破坏两行动投资；缺枪仍有技能基础穿甲。",
        ("S20", "S17", "S22", "S06"),
        "反戈在前会先花一行动，不保证三步战吼连招；蓄力中强制释放，受打断失本回合行动。"),
    "vr_build_reflect": BuildGuide(
        ("S31", "S22"), ("riposte_armor", "healer_ring"),
        ("荆甲按整次直接攻击实际HP损失反伤 → 存活追加盾/余烬盾；盾全挡没有这条反伤链。",
         "反戈与回锋甲取最高系数反击一次；盾全挡仍可因命中反击，与反伤共用每回合反应伤害20。",
         "回春有效治疗配青囊；堆防/盾提高存活也降低实损反伤。致命返伤可能相灭，PVE仍失败。"),
        (("S18", "S22", "铁衣替反戈减伤，失去技能反击且降低反伤基数"),
         ("vr_eq_plain_cord", "vr_eq_healer_ring", "绳结仅开场盾，不代替治疗收益；同定义饰品不能重复"),
         ("vr_eq_return_star", "vr_eq_ember_ring", "仅新局留槽另学蓄力才提供反击姿态；失去消火/反伤盾")),
        "毒火/DOT/引爆不触发反应；有甲免额外反戈仍只0.5A反击，没甲仍可用荆甲与反戈。",
        ("S21", "S31", "S22", "S05"),
        "荆甲/反戈只在未挂时补；叠垒排最后减少先堆盾压反伤，但自动策略不以反伤为目标搜索。"),
}
GROWTH_CHOICES = {
    "vr_build_venom": (
        "L1：专属/毒沼供毒，毒爆抢即时伤，清明只在有负面时有价值。",
        "L2：优先延长毒沼到4跳，或提升毒爆每层伤；长留毒与提前消层互有代价。",
        "L3：专属3层/毒沼4层更快达蚀骨阈值；毒爆实际消至少2且敌存活治疗4，清明可清3种。",
        "L4：毒沼5跳更值得留层，毒爆每层7抢伤；不能同时保留已消费层继续跳毒。",
        "L5：毒刺4层条件穿甲只加直伤；毒沼盾4、毒爆治疗6、净化盾4均需真触发，择续航或清理。"),
    "vr_build_ember": (
        "L1：专属供火、引燃消费、回春续战；首爆少耗1并不等于永久免费盾。",
        "L2：供火直伤/引燃每层伤/回春治疗提升，币不足时先选当前缺伤还是缺生命。",
        "L3：专属3火/焚风4火与引燃最多5层联动；回春可清一种毒火，兼顾敌方DOT。",
        "L4：更强直伤/引燃每层6与治疗30，保火给杖还是清空抢伤仍需选择。",
        "L5：焚风附虚弱，专属对燃烧目标增伤；引燃真耗至少3才技能盾4，回春清两种。"),
    "vr_build_mirror": (
        "L1：鹰眼准备各段暴击，双击命中才连珠回能；迷与盾能切断第二段扣血追伤。",
        "L2：双段系数/鹰眼暴击/汲生直伤提升，但仍两次扣防。",
        "L3：双燕双命中迟缓2给霜纹盾，并为下一次霜回铃准备；鹰眼穿甲10%，汲生上限15。",
        "L4：更强直伤与迷后虚弱；有盾时加强汲生也不会免费回复。",
        "L5：双燕迟缓3、鹰眼穿甲20%及45%暴击增幅（总50%）、汲生60%上限18；占行动与命中条件不消失。"),
    "vr_build_charge": (
        "L1：战吼3回合覆盖蓄力释放；反戈预挂/清明净化会另占准备行动。",
        "L2：蓄力系数3.4、战吼攻击30%、反戈系数1.0，选爆发还是反应投入。",
        "L3：蓄力穿甲60%配枪至80%，战吼速度+2；反戈反击后盾4，清明可清3种。",
        "L4：释放系数3.8/战吼35%/反戈1.2；被打断仍失两行动投资，不因级高保证出手。",
        "L5：蓄力起手盾6与袍8共用自动盾12；战吼速度+3、反戈盾6、清明成功盾4，按敌意图选强化。"),
    "vr_build_reflect": (
        "L1：荆甲按实损20%反伤，上限10；反戈0.8与甲0.5取高，先盾会降低反伤基数。",
        "L2：荆甲25%、反戈1.0、回春25；资源有限时按持续实损与生命缺口选升。",
        "L3：存活反伤后盾3、反击后盾4、叠垒防御+2；回春清一类毒火，DOT不触发反应。",
        "L4：荆甲35%、反戈1.2、回春30，取伤换反伤不可误当无损循环。",
        "L5：荆甲反伤上限12/后盾5、反戈后盾6、叠垒防御+4、回春清两类；反应共用20，自动盾共用12。"),
}


def _skill_id(key):
    return SKILL_CODES.get(key, key)


def _name(key):
    key = _skill_id(key)
    return SKILLS[key].at(1).name if key in SKILLS else EQUIPMENT[key].name


def _possession(run, key):
    actor = run.actor
    if key in SKILLS:
        if key in actor.skills:
            return f"已学L{actor.skills[key]}"
        if any(b["definition"] == key for b in run.books):
            return "已持书，满槽只能卖" if len(actor.skills) == 4 else "已持书，非战斗可学习"
    else:
        worn = [e for e in actor.equipment if e and e["definition"] == key]
        bag = [e for e in run.equipment_bag if e["definition"] == key]
        if worn or bag:
            best = max(GRADES.index(e["grade"]) for e in (*worn, *bag))
            return ("已穿戴" if worn else "已持装备") + f"，最高{best + 1}品阶"
    state = run.nodes.get(run.node["id"], {}) if run.phase in ("reward", "shop") else {}
    offers = state.get("offer", []) if run.phase == "reward" else []
    offers = [*offers, *(r["reward"] for r in state.get("stock", []) if r["stock"])] if run.phase == "shop" else offers
    if any(o.get("definition", o.get("instance", {}).get("definition")) == key for o in offers):
        return "当前候选，尚未获得"
    return "本局缺件"


def build_screen(build, index, section, run, catalog):
    guide = GUIDES[build.id]
    special = IDENTITIES[build.identity].special
    skills = (special, *build.extras)
    lines = [build.name + " · " + section, "参考身份：" + IDENTITIES[build.identity].name,
             "固定专属+最多三额外；满后不能替换，只能卖新书。装备五槽，随机不保证凑齐。"]
    if section == "联动":
        lines += ["核心技能：" + "、".join(_name(s) for s in guide.core_skills),
                  "核心装备：" + "、".join(EQUIPMENT["vr_eq_" + e].name for e in guide.core_equipment),
                  "三额外：" + "、".join(_name(s) for s in build.extras),
                  "五槽参考：" + " / ".join(EQUIPMENT[e].name for e in build.equipment), *guide.chains,
                  "反制/缺件：" + guide.counters,
                  "主题机会：" + "、".join(theme_name(t, run.content_version if run else CONTENT_VERSION) for t in build.themes) + "；只是提高部分书/装备出现机会，不是套装保底。"]
    elif section == "成长":
        lines.append("三轮付币强化上限L3/L4/L5；升阶费8/14/24/36，低品阶同装备仍保留机制。")
        lines.extend(GROWTH_CHOICES[build.id])
        for skill in skills:
            lines.append(SKILLS[skill].code + " · " + _name(skill))
            lines.extend(f"L{level} {stage.name}：{skill_description(stage)}" for level, stage in enumerate(SKILLS[skill].stages, 1))
    elif section == "取舍":
        if run:
            actor = run.actor
            lines += [f"本局：{IDENTITIES[actor.identity].name}，额外{len(actor.skills) - 1}/3，{run.coin}币，生命{actor.hp}，能量{actor.energy}"]
            if actor.identity != build.identity:
                lines.append("身份不匹配；本局不能改身份，其他专属若作额外也占槽，参考完整模板仅供新局规划。")
            if len(actor.skills) == 4:
                lines.append("技能已满：缺失技能不能再学，候选书只能卖，不提供替换。")
            lines += [_name(s) + "：" + _possession(run, s) for s in skills]
            lines += [EQUIPMENT[e].name + "：" + _possession(run, e) for e in build.equipment]
        else:
            lines.append("当前无活动局；目录解锁只供独立PVP选配，新局仍随机获得。")
        for alternative, replaced, cost in guide.alternatives:
            alt = _skill_id(alternative)
            held = " · " + _possession(run, alt) if run else ""
            lines.append(_name(alt) + "替代" + _name(replaced) + held + "：" + cost + "。")
        lines.append("学习只在空槽与非战斗时规划；升技能/买件会挤占药与下一奇遇强化币。战后不自动回血。")
    else:
        ranks = {(r["kind"], r["definition"]): r["rank"] for r in catalog}
        lines += ["本人的局外目录，不是本局背包：",
                  "身份：" + ("已解锁" if ranks.get(("identity", build.identity)) else "未解锁")]
        lines += [_name(s) + f"：已解L{ranks[('skill', s)]}" if ("skill", s) in ranks else _name(s) + "：未解锁" for s in skills]
        lines += [EQUIPMENT[e].name + (f"：已解{ranks[('equipment', e)]}品阶" if ("equipment", e) in ranks else "：未解锁") for e in build.equipment]
        lines += ["参考技能优先序：" + " → ".join(_name(s) for s in guide.pvp_order), guide.pvp_note,
                  "不是逐回合脚本：每回合同快照取首个合法技能，不自动等层/预判意图。均衡/进攻/防守主要改变生命药阈值50%/25%/65%。",
                  "急救药 → 固定净化顺序解厄/澄心/明目 → 缺能药 → 前3回合功能物 → 技能 → 普攻；道具顺序不能覆写固定净化优先级。",
                  "此页只读，不自动保存或借用未解锁内容；先在PVP编辑中配齐合法技能，再调整顺序。"]
    screen = Screen(lines)
    screen.links = [(name, command(f"构筑建议 {index} {name}")) for name in SECTIONS if name != section]
    screen.links.append(("主菜单", "虚空幻境"))
    return screen
